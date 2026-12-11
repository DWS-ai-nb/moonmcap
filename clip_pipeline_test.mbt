///|
fn clip_test_options() -> @moonmcap.ExternalOptions {
  {
    ..@moonmcap.external_options(),
    limits: attachment_test_limits,
    output: attachment_test_options,
    spool_bytes: 16384UL,
  }
}

///|
test "stream_slice keeps duplicate names and empty records within a small spool" {
  let data = Bytes::makei(150003, i => (i % 251).to_byte())
  let bytes = attachment_test_recording(data)
  let files : Map[Int32, @buffer.Buffer] = Map([])
  let closed = [false]
  let sink = @buffer.Buffer::Buffer()
  let observed = []
  let sizes = []
  let mut largest_read = 0
  let source = @moonmcap.new_read_source(bytes.length().to_uint64(), (
    offset,
    length,
  ) => {
    largest_read = largest_read.max(length)
    if length > 65536 {
      raise @moonmcap.io_error("oversized read")
    }
    let start = offset.to_int()
    bytes[start:start + length.min(4093)].to_owned()
  })
  let report = @moonmcap.stream_slice(
    source,
    memory_sort_storage(files, closed),
    @moonmcap.new_write_sink(part => {
      if part.length() > 65536 {
        raise @moonmcap.io_error("oversized write")
      }
      sink.write_bytesview(part[:])
    }),
    { ..@moonmcap.all_query(), descending: true, limit: 2, },
    external=clip_test_options(),
    on_message=m => observed.push((m.log_time, m.sequence)),
    on_attachment=a => sizes.push(a.data_size),
  )
  assert_true(files.is_empty() && closed[0])
  assert_eq(report.output_messages, 2)
  assert_true(report.peak_temporary_bytes < 16384UL)
  assert_eq(observed, [(5UL, 2U), (5UL, 1U)])
  assert_eq(sizes, [150003UL, 0UL])
  assert_eq(largest_read, 65536)
  let result = @moonmcap.read_log(sink.to_bytes())
  assert_eq(result.attachments.map(a => a.data), [data, b""])
  assert_eq(result.messages.map(m => m.sequence), [2U, 1U])
}

///|
test "stream_slice preserves interleaving when no messages match" {
  let bytes = @buffer.Buffer::Buffer()
  let writer = @moonmcap.new_stream_writer(
    @moonmcap.new_write_sink(part => bytes.write_bytesview(part[:])),
  )
  for name in ["first", "last"] {
    writer.add_attachment_from(@moonmcap.memory_source(b""), name, "bin")
    writer.add_metadata({ name, entries: [], })
  }
  writer.add_attachment_from(@moonmcap.memory_source(b"end"), "end", "bin")
  ignore(writer.finish())
  let output = @buffer.Buffer::Buffer()
  let files : Map[Int32, @buffer.Buffer] = Map([])
  let report = @moonmcap.stream_slice(
    @moonmcap.memory_source(bytes.to_bytes()),
    memory_sort_storage(files, [false]),
    @moonmcap.new_write_sink(b => output.write_bytesview(b[:])),
    { ..@moonmcap.all_query(), topics: ["/absent"], },
  )
  let events = []
  ignore(
    @moonmcap.scan_source_streaming(
      @moonmcap.memory_source(output.to_bytes()),
      @moonmcap.source_visitor(metadata=m => events.push("M" + m.name)),
      attachment_ref=a => events.push("A" + a.info().name),
    ),
  )
  assert_eq(events, ["Afirst", "Mfirst", "Alast", "Mlast", "Aend"])
  assert_eq(report.output_messages, 0)
  assert_true(files.is_empty())
}

///|
test "stream_slice cleans scratch after cancellation and a failed destination" {
  let source = @moonmcap.memory_source(
    attachment_test_recording(Bytes::make(160000, 7)),
  )
  for cancel in [false, true] {
    let files : Map[Int32, @buffer.Buffer] = Map([])
    let closed = [false]
    let mut windows = 0
    let sink = @moonmcap.new_write_sink(b => {
      if b.length() == 65536 {
        windows += 1
        if !cancel {
          raise @moonmcap.io_error("sink rejected attachment")
        }
      }
    })
    try
      @moonmcap.stream_slice(
        source,
        memory_sort_storage(files, closed),
        sink,
        @moonmcap.all_query(),
        external=clip_test_options(),
        cancelled=fn() { cancel && windows > 0 },
      )
    catch {
      @moonmcap.Invalid(reason) =>
        assert_true(
          reason.contains(if cancel { "cancel" } else { "sink rejected" }),
        )
    } noraise {
      _ => fail("interrupted output must not be reported as success")
    }
    assert_eq(windows, 1)
    assert_true(closed[0] && files.is_empty())
  }
}

///|
test "open_clip_source handles unindexed messages without whole-file reads" {
  let log = example_log()
  log.attachments.push({
    log_time: 0UL,
    create_time: 0UL,
    name: "large",
    media_type: "bin",
    data: Bytes::make(170003, 3),
  })
  for
    bytes in [
      @moonmcap.write_log(log),
      @moonmcap.write_chunked(log, compression=@moonmcap.Zstd),
    ] {
    let source = @moonmcap.new_read_source(bytes.length().to_uint64(), (
      offset,
      length,
    ) => {
      if length > 65536 {
        raise @moonmcap.io_error("whole-file read")
      }
      bytes[offset.to_int():offset.to_int() + length].to_owned()
    })
    let provider = @moonmcap.open_clip_source(
      source,
      limits=attachment_test_limits,
    )
    let query = { ..@moonmcap.all_query(), descending: true, offset: 1, }
    let stream = provider.stream(query~)
    let messages = []
    while stream.next() is Some(message) {
      messages.push(message)
    }
    assert_eq(messages, @moonmcap.build_query_index(log).query(query))
    try @moonmcap.open_clip_source(source, index_bytes=1) catch {
      @moonmcap.Invalid(reason) => assert_true(reason.contains("budget"))
    } noraise {
      _ => fail("unindexed source requires a location budget")
    }
  }
}

///|
test "filtered-out attachments still require input CRC validation" {
  let bytes = attachment_test_recording(Bytes::make(120003, 99))
  let reader = @moonmcap.open_reader(@moonmcap.memory_source(bytes))
  let mut last = 0
  reader.visit_attachments(a => {
    let info = a.info()
    last = (info.offset + info.length - 5UL).to_int()
    false
  })
  let bad = Bytes::makei(bytes.length(), i => {
    if i == last {
      0
    } else {
      bytes[i]
    }
  })
  let files : Map[Int32, @buffer.Buffer] = Map([])
  let closed = [false]
  let mut wrote = false
  try
    @moonmcap.stream_transform(
      @moonmcap.memory_source(bad),
      memory_sort_storage(files, closed),
      @moonmcap.new_write_sink(_ => wrote = true),
      { ..@moonmcap.transform_options(), attachment_names: ["other"], },
      external=clip_test_options(),
    )
  catch {
    @moonmcap.Invalid(reason) =>
      assert_true(reason.contains("attachment CRC mismatch"))
  } noraise {
    _ => fail("excluded payload is corrupt")
  }
  assert_true(files.is_empty() && closed[0] && !wrote)
}
