///|
fn parcel_recording(
  payload : Bytes,
  checksums~ : Bool = true,
) -> Bytes raise @moonmcap.McapError {
  @moonmcap.write_log(
    {
      ..@moonmcap.empty_log(),
      attachments: [
        {
          name: "calibration",
          media_type: "application/octet-stream",
          log_time: 18446744073709551614UL,
          create_time: 0UL,
          data: payload,
        },
      ],
    },
    checksums~,
  )
}

///|
fn parcel_ref(
  payload : Bytes,
  checksums~ : Bool = true,
) -> @moonmcap.AttachmentRef raise @moonmcap.McapError {
  let file = parcel_recording(payload, checksums~)
  let reader = @moonmcap.open_reader(@moonmcap.memory_source(file))
  reader.attachment_catalog().select().items()[0]
}

///|
fn parcel_rejects(action : () -> Unit raise @moonmcap.McapError) -> Bool {
  try action() catch {
    @moonmcap.Invalid(_) => true
  } noraise {
    _ => false
  }
}

///|
fn parcel_flip(data : Bytes, position : Int32) -> Bytes {
  Bytes::makei(data.length(), i => {
    if i == position {
      data[i] ^ 1
    } else {
      data[i]
    }
  })
}

///|
fn parcel_memory(
  data : Map[UInt64, Bytes],
  id~ : String = "stage",
) -> @moonmcap.ParcelStore raise @moonmcap.McapError {
  @moonmcap.new_parcel_store(
    id,
    (offset, size) => data.get(offset).unwrap_or(Bytes::make(size, 0)),
    (offset, bytes) => data[offset] = bytes,
  )
}

///|
test "parcel reassembles out of order with duplicate and restart" {
  let payload = b"abcdefghijklmnopqrstuvwxyz"
  let attachment = parcel_ref(payload)
  let sender = attachment.parcel_sender("capture", block_bytes=6)
  let wire = sender.manifest().encode()
  let manifest = @moonmcap.decode_parcel_manifest(wire)
  assert_eq(manifest.encode(), wire)
  assert_eq(manifest.index.log_time, 18446744073709551614UL)
  assert_eq(manifest.block(4).length, 2)
  let data = Map([])
  let stage = parcel_memory(data)
  let receiver = manifest.receiver(stage)
  for i in [4, 1, 1, 3] {
    ignore(receiver.accept(sender.packet(i)))
  }
  assert_eq(receiver.progress().received_blocks, 3)
  assert_eq(receiver.progress().received_bytes, 14UL)
  assert_eq(receiver.preview(20UL, 6), b"uvwxyz")
  assert_true(parcel_rejects(() => ignore(receiver.preview(11UL, 8))))
  assert_true(parcel_rejects(() => ignore(receiver.finish())))
  let saved = receiver.checkpoint()
  let resumed = manifest.resume_receiver(stage, saved)
  let request = resumed.missing()
  assert_eq(request.runs().map(r => (r.first, r.count)), [(0, 1), (2, 1)])
  let rebound = manifest.bind(attachment, "capture")
  let sent = rebound.dispatch(request.encode(), (_, packet) => {
    ignore(resumed.accept(packet))
    true
  })
  assert_eq(sent.sent_bytes, 12UL)
  let result = resumed.finish()
  assert_true(result.crc_verified)
  assert_eq(result.payload_bytes, 26UL)
  assert_eq(resumed.preview(0UL, 26), payload)
  let receipt = manifest.read_receipt(result.encode(), "stage")
  assert_eq(receipt.record_crc, result.record_crc)
  assert_true(
    parcel_rejects(() => ignore(manifest.read_receipt(result.encode(), "other"))),
  )
  let out = @buffer.Buffer()
  let writer = @moonmcap.new_stream_writer(
    @moonmcap.new_write_sink(b => out.write_bytesview(b[:])),
  )
  ignore(resumed.append_to(writer))
  ignore(writer.finish())
  let copy = @moonmcap.read_log(out.to_bytes()).attachments[0]
  assert_eq(copy.data, payload)
  assert_eq(copy.create_time, 0UL)
  assert_eq(copy.log_time, manifest.index.log_time)
}

///|
test "parcel restore validates all acknowledged bytes and can reopen damaged slots" {
  let source = parcel_ref(b"abcdefghijk").parcel_sender("r", block_bytes=3)
  let manifest = source.manifest()
  let data = Map([])
  let store = parcel_memory(data)
  let receiver = manifest.receiver(store)
  for i in [0, 1, 3] {
    ignore(receiver.accept(source.packet(i)))
  }
  let saved = receiver.checkpoint()
  ignore(receiver.accept(source.packet(2)))
  data[3UL] = b"xxx"
  assert_true(
    parcel_rejects(() => ignore(manifest.resume_receiver(store, saved))),
  )
  assert_true(
    parcel_rejects(() => {
      ignore(
        manifest.resume_receiver(parcel_memory(data, id="elsewhere"), saved),
      )
    }),
  )
  assert_true(
    parcel_rejects(() => {
      ignore(manifest.resume_receiver(store, parcel_flip(saved, 12)))
    }),
  )
  let resume_ = manifest.resume_receiver(store, saved, repair=true)
  assert_eq(resume_.progress().received_blocks, 2)
  let page = resume_.scrub(max_blocks=2, discover=true)
  assert_eq(page.next, Some(2))
  let next = resume_.scrub(start=2, discover=true)
  assert_eq(next.recovered_blocks, 1)
  assert_eq(next.next, None)
  assert_false(resume_.has_block(1))
  ignore(resume_.accept(source.packet(1)))
  assert_true(resume_.finish().crc_verified)
  data[0UL] = b"bad"
  assert_true(parcel_rejects(() => ignore(resume_.finish())))
  assert_eq(resume_.progress().missing_bytes, 3UL)
  assert_eq(resume_.invalidate(0, 2).missing_blocks, 2)
  assert_true(parcel_rejects(() => ignore(resume_.invalidate(1, 2147483647))))
}

///|
test "parcel requests respect all budgets and support sender backpressure" {
  let sender = parcel_ref(b"abcde12345").parcel_sender("source", block_bytes=2)
  let manifest = sender.manifest()
  let recv = manifest.receiver(parcel_memory(Map([])))
  ignore(recv.accept(sender.packet(1)))
  ignore(recv.accept(sender.packet(3)))
  assert_true(parcel_rejects(() => ignore(recv.missing(max_bytes=1UL))))
  let page = recv.missing(max_runs=1)
  assert_eq(page.next, Some(2))
  assert_eq(page.payload_bytes, 2UL)
  let next = recv.missing(start=2, end=Some(4))
  assert_eq(next.blocks, 1)
  assert_eq(next.runs()[0].first, 2)
  let request = recv.missing().encode()
  assert_true(
    parcel_rejects(() => ignore(manifest.read_request(request, max_runs=2))),
  )
  assert_true(
    parcel_rejects(() => ignore(manifest.read_request(request, max_bytes=5UL))),
  )
  let ids = []
  let paused = sender.dispatch(request, (i, _) => {
    ids.push(i)
    false
  })
  assert_eq(paused.next_ordinal, Some(1))
  let done = sender.dispatch(
    request,
    (i, _) => {
      ids.push(i)
      true
    },
    start_ordinal=1,
  )
  assert_eq(done.next_ordinal, None)
  assert_eq(ids, [0, 2, 4])
  assert_eq(done.sent_blocks, 2)
  assert_true(
    parcel_rejects(() => {
      ignore(sender.dispatch(request, (_, _) => true, start_ordinal=4))
    }),
  )
}

///|
test "parcel parity repairs one hole or a changed stored block including the short tail" {
  let sender = parcel_ref(b"ABCD1234ZY").parcel_sender("s", block_bytes=4)
  let data = Map([])
  let receiver = sender.manifest().receiver(parcel_memory(data))
  let parity = sender.parity(0, 3)
  ignore(receiver.accept(sender.packet(0)))
  assert_eq(receiver.repair(parity).remaining, 2)
  ignore(receiver.accept(sender.packet(1)))
  assert_eq(receiver.repair(parity).repaired, Some(2))
  assert_eq(data[8UL], b"ZY")
  data[0UL] = b"WXYZ"
  assert_eq(receiver.repair(parity).repaired, Some(0))
  assert_eq(data[0UL], b"ABCD")
  assert_eq(receiver.repair(parity).repaired, None)
  assert_true(receiver.finish().crc_verified)
  assert_true(
    parcel_rejects(() => ignore(receiver.repair(parcel_flip(parity, 20)))),
  )
  assert_true(parcel_rejects(() => ignore(sender.parity(1, 3))))
}

///|
test "parcel missing source checksum and zero-length data remain distinct" {
  for payload in [b"", b"x"] {
    for checksums in [true, false] {
      let item = parcel_ref(payload, checksums~)
      let sender = item.parcel_sender("empty")
      let manifest = @moonmcap.decode_parcel_manifest(
        sender.manifest().encode(),
      )
      let receiver = manifest.receiver(parcel_memory(Map([])))
      let saved = receiver.checkpoint()
      let restored = manifest.resume_receiver(parcel_memory(Map([])), saved)
      if payload.is_empty() {
        assert_true(parcel_rejects(() => ignore(sender.packet(0))))
        assert_eq(restored.missing().blocks, 0)
      } else {
        ignore(restored.accept(sender.packet(0)))
      }
      let done = restored.finish()
      assert_eq(done.crc_verified, checksums)
      assert_eq(restored.preview(done.payload_bytes, 0), b"")
      assert_eq(
        manifest.read_receipt(done.encode(), "stage").crc_verified,
        checksums,
      )
    }
  }
}

///|
test "parcel rejects malformed wire data and cross-record packets before staging" {
  let item = parcel_ref(b"0123456789")
  let sender = item.parcel_sender("r", block_bytes=3)
  let manifest = sender.manifest()
  let other = item.parcel_sender("s", block_bytes=3)
  let staged = Map([])
  let receiver = manifest.receiver(parcel_memory(staged))
  let wire = manifest.encode()
  assert_true(
    parcel_rejects(() => {
      ignore(@moonmcap.decode_parcel_manifest(wire, max_blocks=3))
    }),
  )
  assert_true(
    parcel_rejects(() => {
      ignore(@moonmcap.decode_parcel_manifest(wire, max_payload=9UL))
    }),
  )
  assert_true(parcel_rejects(() => ignore(manifest.bind(item, "s"))))
  assert_true(
    parcel_rejects(() => ignore(item.parcel_sender("", block_bytes=3))),
  )
  assert_true(
    parcel_rejects(() => ignore(item.parcel_sender("r", block_bytes=65537))),
  )
  for n in 0..<wire.length() {
    assert_true(
      parcel_rejects(() => {
        ignore(@moonmcap.decode_parcel_manifest(wire[:n].to_owned()))
      }),
    )
  }
  for broken in [other.packet(0), parcel_flip(sender.packet(0), 25), b"", wire] {
    assert_true(parcel_rejects(() => ignore(receiver.accept(broken))))
  }
  assert_eq(staged.length(), 0)
  assert_eq(receiver.progress().received_blocks, 0)
  assert_true(
    parcel_rejects(() => ignore(receiver.preview(18446744073709551615UL, 2))),
  )
  assert_true(
    parcel_rejects(() => ignore(manifest.request_range(0, 2147483647))),
  )
}

///|
test "parcel cancellation and failed staging callbacks do not acknowledge partial data" {
  let sender = parcel_ref(b"abc").parcel_sender("s")
  let packet = sender.packet(0)
  let mut halt = false
  let mut bad = true
  let mut fail_flush = true
  let mut stage = b""
  let cells : Array[@moonmcap.ParcelReceiver] = []
  let receiver = sender
    .manifest()
    .receiver(
      @moonmcap.new_parcel_store(
        "disk",
        (_, _) => stage,
        (_, data) => {
          if !parcel_rejects(() => ignore(cells[0].accept(packet))) {
            raise @moonmcap.io_error("accepted reentrant packet")
          }
          stage = if bad { b"bad" } else { data }
          halt = true
        },
        flush=() => if fail_flush { raise @moonmcap.io_error("flush failed") },
      ),
    )
  cells.push(receiver)
  assert_true(
    parcel_rejects(() => ignore(receiver.accept(packet, cancelled=() => halt))),
  )
  assert_true(parcel_rejects(() => ignore(receiver.accept(packet))))
  assert_eq(receiver.progress().received_bytes, 0UL)
  bad = false
  ignore(receiver.accept(packet))
  assert_true(parcel_rejects(() => ignore(receiver.checkpoint())))
  assert_true(parcel_rejects(() => ignore(receiver.finish())))
  fail_flush = false
  assert_eq(receiver.finish().payload_bytes, 3UL)
}

///|
test "parcel indexing supports independent steps and detects source replacement" {
  let original = parcel_recording(b"abcdef")
  let mut bytes = original
  let input = @moonmcap.new_read_source(original.length().to_uint64(), (
    pos,
    size,
  ) => bytes[pos.to_int():pos.to_int() + size].to_owned())
  let item = @moonmcap.open_reader(input, cache_bytes=0)
    .attachment_catalog()
    .select()
    .items()[0]
  let index = item.start_parcel_index("source", block_bytes=2)
  assert_true(parcel_rejects(() => ignore(index.sender())))
  assert_true(parcel_rejects(() => ignore(index.step(max_blocks=0))))
  assert_eq(index.step(max_blocks=1).scanned_bytes, 2UL)
  assert_true(parcel_rejects(() => ignore(index.step(cancelled=() => true))))
  assert_eq(index.progress().scanned_bytes, 2UL)
  assert_true(index.step(max_blocks=2).ready)
  let sender = index.sender()
  let descriptor = item.info()
  let last = (descriptor.offset + descriptor.length).to_int() - 1
  bytes = parcel_flip(original, last - 4)
  assert_true(parcel_rejects(() => ignore(sender.packet(2))))
  assert_true(parcel_rejects(() => ignore(item.parcel_sender("source"))))
  bytes = parcel_flip(original, last)
  assert_true(parcel_rejects(() => ignore(sender.packet(0))))
}

///|
fn parcel_bundle(
  sender : @moonmcap.ParcelSender,
  first : Int32,
  count : Int32,
) -> Bytes raise @moonmcap.McapError {
  let out = @buffer.Buffer()
  ignore(
    sender.write_bundle(
      sender.manifest().request_range(first, count).encode(),
      @moonmcap.new_write_sink(bytes => out.write_bytesview(bytes[:])),
    ),
  )
  out.to_bytes()
}

///|
test "parcel collection imports verified files atomically and accepts overlapping runs" {
  let payload = b"0123456789!"
  let sender = parcel_ref(payload).parcel_sender("sample", block_bytes=3)
  let collection = sender.manifest().collection("file set")
  let left = parcel_bundle(sender, 0, 3)
  let right = parcel_bundle(sender, 2, 2)
  let bad = parcel_flip(right, right.length() - 1)
  assert_true(
    parcel_rejects(() => {
      ignore(collection.import_bundle(@moonmcap.memory_source(bad)))
    }),
  )
  assert_eq(collection.progress().received_blocks, 0)
  assert_true(
    parcel_rejects(() => {
      ignore(
        collection.import_bundle(@moonmcap.memory_source(left), max_bytes=8UL),
      )
    }),
  )
  assert_eq(
    collection.import_bundle(@moonmcap.memory_source(right)).new_blocks,
    2,
  )
  assert_eq(collection.window(3UL, 7UL).missing_blocks, 1)
  assert_eq(collection.preview(6UL, 4), b"6789")
  assert_eq(collection.missing().blocks, 2)
  assert_eq(
    collection.import_bundle(@moonmcap.memory_source(left)).duplicate_blocks,
    1,
  )
  let out = @buffer.Buffer()
  let receipt = collection.extract(
    @moonmcap.new_write_sink(bytes => out.write_bytesview(bytes[:])),
  )
  assert_true(receipt.crc_verified)
  assert_eq(out.to_bytes(), payload)
}

///|
fn parcel_reseal(data : Bytes, position : Int32, value : Byte) -> Bytes {
  let n = data.length() - 4
  let body = Bytes::makei(n, i => if i == position { value } else { data[i] })
  let frame = @buffer.Buffer()
  frame.write_bytesview(body[:])
  frame.write_uint_le(@moonmcap.crc32(body))
  frame.to_bytes()
}

///|
test "parcel valid envelope CRC does not hide malformed ranges, hashes or bitmap padding" {
  let sender = parcel_ref(b"abcdefghijk").parcel_sender("record", block_bytes=4)
  let manifest = sender.manifest()
  let store = parcel_memory(Map([]))
  let receiver = manifest.receiver(store)
  ignore(receiver.accept(sender.packet(1)))
  let request = receiver.missing().encode()
  // Header + run count + first pair = 28 bytes. The second run must
  // start at 2, not be adjacent to or overlap the [0,1) run.
  for start in [0, 1, 3] {
    let changed = parcel_reseal(request, 28, start.to_byte())
    assert_true(parcel_rejects(() => ignore(manifest.read_request(changed))))
  }
  let saved = receiver.checkpoint()
  let changed = parcel_reseal(saved, saved.length() - 5, 0x82)
  assert_true(
    parcel_rejects(() => ignore(manifest.resume_receiver(store, changed))),
  )
  let packet = sender.packet(0)
  let bad_payload = parcel_reseal(packet, 24, 0)
  let bad_size = parcel_reseal(packet, 20, 3)
  for bad in [bad_payload, bad_size] {
    assert_true(parcel_rejects(() => ignore(receiver.accept(bad))))
  }
  assert_eq(receiver.progress().received_blocks, 1)
  let parity = sender.parity(1, 2)
  let padding = parcel_reseal(parity, parity.length() - 5, 0)
  assert_true(parcel_rejects(() => ignore(receiver.repair(padding))))
  assert_false(receiver.has_block(2))
}

///|
test "parcel writer cancellation on the last CRC cannot publish an output" {
  let sender = parcel_ref(b"123456789").parcel_sender("record", block_bytes=5)
  let receiver = sender.manifest().receiver(parcel_memory(Map([])))
  for i in 0..<2 {
    ignore(receiver.accept(sender.packet(i)))
  }
  let mut armed = false
  let mut cancel = false
  let writer = @moonmcap.new_stream_writer(
    @moonmcap.new_write_sink(bytes => {
      if armed && bytes.length() == 4 {
        cancel = true
      }
      if bytes == b"6789" {
        armed = true
      }
    }),
  )
  assert_true(
    parcel_rejects(() => {
      ignore(receiver.append_to(writer, cancelled=() => cancel))
    }),
  )
  assert_true(cancel)
  assert_eq(writer.progress().state, @moonmcap.WriterCancelled)
  assert_true(parcel_rejects(() => ignore(writer.finish())))
}

///|
test "parcel bitmap and paged retries cover every tail alignment" {
  for size in 0..<35 {
    let payload = Bytes::makei(size, n => (n * 7).to_byte())
    let sender = parcel_ref(payload).parcel_sender("check", block_bytes=2)
    let manifest = sender.manifest()
    let store = parcel_memory(Map([]))
    let receiver = manifest.receiver(store)
    for i in 0..<manifest.blocks {
      if i % 3 == 1 {
        ignore(receiver.accept(sender.packet(i)))
      }
    }
    let copy = manifest.resume_receiver(store, receiver.checkpoint())
    let mut start = 0
    while true {
      let page = copy.missing(start~, max_runs=2, max_blocks=3, max_bytes=5UL)
      let sent = sender.dispatch(page.encode(), (_, packet) => {
        ignore(copy.accept(packet))
        true
      })
      assert_true(sent.sent_bytes <= 5UL)
      guard page.next is Some(next) else { break }
      assert_true(next > start)
      start = next
    }
    assert_eq(copy.finish().payload_bytes, size.to_uint64())
    assert_eq(copy.preview(0UL, size), payload)
  }
}

///|
test "parcel streaming stops before delivery if read callback cancels" {
  let recording = parcel_recording(b"abcdefghijk")
  let mut armed = false
  let mut cancel = false
  let source = @moonmcap.new_read_source(recording.length().to_uint64(), (
    position,
    size,
  ) => {
    if armed && size == 7 {
      cancel = true
    }
    recording[position.to_int():position.to_int() + size].to_owned()
  })
  let reader = @moonmcap.open_reader(source, cache_bytes=0)
  let item = reader.attachment_catalog().select().items()[0]
  let sender = item.parcel_sender("s", block_bytes=7)
  let request = sender.manifest().request_range(0, 2)
  let mut delivered = false
  armed = true
  assert_true(
    parcel_rejects(() => {
      ignore(
        sender.dispatch(
          request.encode(),
          (_, _) => {
            delivered = true
            true
          },
          cancelled=() => cancel,
        ),
      )
    }),
  )
  assert_true(cancel)
  assert_false(delivered)
}

///|
test "parcel import does not trust deferred bundle bytes once changed" {
  let sender = parcel_ref(b"abcdefg").parcel_sender("r", block_bytes=4)
  let mut data = parcel_bundle(sender, 0, 2)
  let source = @moonmcap.new_read_source(data.length().to_uint64(), (
    position,
    size,
  ) => {
    let start = position.to_int()
    data[start:start + size.min(3)].to_owned()
  })
  let collection = sender.manifest().collection("mapped")
  assert_true(collection.import_bundle(source).progress.complete)
  data = parcel_flip(data, 48)
  let mut count = 0
  let sink = @moonmcap.new_write_sink(_ => count += 1)
  assert_true(parcel_rejects(() => ignore(collection.extract(sink))))
  assert_eq(count, 0)
  assert_eq(collection.missing().blocks, 1)
}

///|
test "parcel total CRC rejects a valid but misplaced equal-size block before committing coverage" {
  let sender = parcel_ref(b"ABCDEFGHI").parcel_sender("sample", block_bytes=3)
  let first = parcel_bundle(sender, 0, 2)
  let next = parcel_bundle(sender, 1, 2)
  let frame = 24 + 3 + 4
  let mixed = Bytes::makei(first.length(), i => {
    if i >= 24 + frame && i < 24 + 2 * frame {
      next[i]
    } else {
      first[i]
    }
  })
  let collection = sender.manifest().collection("staging")
  assert_true(
    parcel_rejects(() => {
      ignore(collection.import_bundle(@moonmcap.memory_source(mixed)))
    }),
  )
  assert_eq(collection.progress().received_blocks, 0)
  assert_eq(
    collection.import_bundle(@moonmcap.memory_source(first)).new_blocks,
    2,
  )
  assert_eq(
    collection.import_bundle(@moonmcap.memory_source(next)).new_blocks,
    1,
  )
}

///|
test "opaque source IDs preserve leading FEFF and completed work honors cancellation" {
  let id = "\u{feff}标定-A"
  let index = parcel_ref(b"one").start_parcel_index(id)
  assert_true(index.step().ready)
  assert_true(parcel_rejects(() => ignore(index.step(cancelled=() => true))))
  let source = @moonmcap.write_log({
    ..@moonmcap.empty_log(),
    attachments: [
      {
        name: id,
        media_type: "application/octet-stream",
        log_time: 10UL,
        create_time: 0UL,
        data: b"one",
      },
    ],
  })
  let reader = @moonmcap.open_reader(@moonmcap.memory_source(source))
  let item = reader.attachment_catalog().select().items()[0]
  assert_eq(item.index.name, id)
  let sender = item.parcel_sender(id)
  let manifest = @moonmcap.decode_parcel_manifest(sender.manifest().encode())
  assert_eq(manifest.source_id, id)
  assert_eq(manifest.index.name, id)
  let request = manifest.request_range(0, 1).encode()
  assert_true(
    parcel_rejects(() => {
      ignore(
        sender.dispatch(request, (_, _) => true, start_ordinal=1, cancelled=() => {
          true
        }),
      )
    }),
  )
}
