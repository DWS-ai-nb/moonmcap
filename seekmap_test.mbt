///|
fn seek_test_log(times : Array[UInt64]) -> @moonmcap.Log {
  let log = @moonmcap.empty_log()
  for id in 1..<4 {
    log.channels.push({
      id,
      schema_id: 0,
      topic: if id == 3 {
        "/empty"
      } else {
        "/joint"
      },
      message_encoding: "raw",
      metadata: [],
    })
  }
  for i, time in times {
    log.messages.push({
      channel_id: i % 2 + 1,
      sequence: i.reinterpret_as_uint(),
      log_time: time,
      publish_time: time,
      data: Bytes::make(16, i.to_byte()),
    })
  }
  log
}

///|
fn seek_test_map(bytes : Bytes) -> @moonmcap.SeekMap raise @moonmcap.McapError {
  @moonmcap.build_seek_map(@moonmcap.memory_source(bytes), () => "fixture", options={
    ..@moonmcap.seek_map_options(),
    flat_messages: 3,
  })
}

///|
fn seek_reject(f : () -> Unit raise @moonmcap.McapError) -> Bool {
  try f() catch {
    @moonmcap.Invalid(_) => true
  } noraise {
    _ => false
  }
}

///|
test "sparse seek unordered pages match a full query in direct and compressed recordings" {
  let log = cursor_fixture()
  let expected = @moonmcap.build_query_index(log)
  for
    bytes in [
      @moonmcap.write_log(log),
      @moonmcap.write_chunked(
        log,
        compression=@moonmcap.Zstd,
        messages_per_chunk=17,
      ),
      @moonmcap.write_indexed(
        log,
        compression=@moonmcap.Lz4,
        messages_per_chunk=27,
      ),
    ] {
    let built = seek_test_map(bytes)
    let index = @moonmcap.open_seek_map(
      @moonmcap.memory_source(bytes),
      built.encode(),
      () => "fixture",
      verify_directory=true,
    )
    assert_eq(index.stats().messages, 257)
    assert_eq(index.declaration_log().channels, log.channels)
    assert_eq(index.encode(), built.encode())
    for descending in [false, true] {
      let topics = ["/shared", "/topic/4"]
      let request = @moonmcap.seek_request(
        start_time=2UL,
        end_time=20UL,
        topics~,
        descending~,
      )
      let results = []
      let mut after : Bytes? = None
      for page_no in 0..<100 {
        let timeline = @moonmcap.seek_timeline([
          @moonmcap.seek_track("robot", index),
        ])
        let page = timeline.page(request, page_size=7 + page_no % 8, after?)
        for row in page.rows {
          assert_eq(row.track, "robot")
          assert_eq(row.time, row.message.log_time)
          assert_eq(log.messages[row.ordinal], row.message)
          results.push(row.message)
        }
        after = page.next
        if after is None {
          break
        }
      }
      assert_true(after is None)
      assert_eq(
        results,
        expected.query({
          ..@moonmcap.all_query(),
          start_time: 2UL,
          end_time: 20UL,
          topics,
          descending,
        }),
      )
    }
  }
}

///|
test "sparse seek skips large attachments and never fetches rejected direct payloads" {
  let log = seek_test_log(Array::makei(120, i => i.to_uint64()))
  log.attachments.push({
    name: "factory",
    media_type: "application/octet-stream",
    log_time: 2UL,
    create_time: 0UL,
    data: Bytes::make(16384, 0xab),
  })
  let bytes = @moonmcap.write_log(log)
  let memory = @moonmcap.memory_source(bytes)
  let lengths = []
  let source = @moonmcap.new_read_source(memory.size(), (offset, length) => {
    lengths.push(length)
    if length > 1024 {
      raise @moonmcap.io_error("unexpected large read")
    }
    memory.read_exact(offset, length)
  })
  let options = {
    ..@moonmcap.seek_map_options(),
    flat_messages: 8,
    limits: { ..@moonmcap.default_limits(), max_record_bytes: 1024, },
  }
  let index = @moonmcap.build_seek_map(source, () => "flat", options~)
  assert_eq(index.stats().blocks, 15)
  assert_true(index.stats().skipped_attachment_record_bytes > 16384UL)
  assert_true(!lengths.contains(16))
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("sim", index)])
  let before = lengths.length()
  let q = @moonmcap.seek_request(start_time=100UL, end_time=101UL)
  assert_eq(timeline.plan(q).candidate_blocks, 1)
  assert_eq(lengths.length(), before)
  let page = timeline.page(q, page_size=2)
  assert_eq(page.stats.scanned_blocks, 1)
  assert_eq(page.stats.examined_messages, 8)
  assert_eq(page.stats.bytes_read, 280UL)
  assert_eq(page.rows.map(r => r.message), [
    log.messages[100],
    log.messages[101],
  ])
  assert_true(page.next is None)
  let empty = timeline.page(@moonmcap.seek_request(topics=["/unknown"]))
  assert_true(empty.rows.is_empty())
  assert_eq(empty.stats.requests, 0UL)
}

///|
test "sparse seek pages merge calibrated sensors without losing ties" {
  let a = seek_test_map(
    @moonmcap.write_log(seek_test_log([2UL, 1UL, 2UL, 4UL])),
  )
  let b = seek_test_map(
    @moonmcap.write_chunked(
      seek_test_log([10UL, 11UL, 12UL, 14UL]),
      messages_per_chunk=1,
    ),
  )
  let clock = @moonmcap.clock_map([
    { source: 10UL, target: 1UL, },
    { source: 14UL, target: 3UL, },
  ])
  let left = @moonmcap.seek_track("left", a)
  let right = @moonmcap.seek_track("right", b, clock~)
  let timeline = @moonmcap.seek_timeline([left, right])
  let query = @moonmcap.seek_request()
  let mut after : Bytes? = None
  let values = []
  for _ in 0..<8 {
    let page = timeline.page(query, page_size=1, after?)
    let row = page.rows[0]
    values.push((row.track, row.time, row.ordinal))
    if row.track == "right" {
      assert_true(row.message.log_time >= 10UL)
    }
    after = page.next
  }
  assert_eq(values, [
    ("left", 1UL, 1),
    ("right", 1UL, 0),
    ("right", 1UL, 1),
    ("left", 2UL, 0),
    ("left", 2UL, 2),
    ("right", 2UL, 2),
    ("right", 3UL, 3),
    ("left", 4UL, 3),
  ])
  assert_true(after is None)
  let rev = timeline.page(@moonmcap.seek_request(descending=true))
  assert_eq(
    rev.rows.map(row => (row.track, row.time, row.ordinal)),
    values.rev(),
  )
  let after = timeline.page(query, page_size=1).next.unwrap()
  let changed = @moonmcap.seek_timeline([right, left])
  assert_true(seek_reject(() => ignore(changed.page(query, after~))))
  assert_true(
    seek_reject(() => {
      ignore(timeline.page(@moonmcap.seek_request(topics=["/joint"]), after~))
    }),
  )
  assert_true(
    seek_reject(() => ignore(timeline.page(query, after=after[:20].to_owned()))),
  )
  assert_true(seek_reject(() => ignore(@moonmcap.seek_timeline([left, left]))))
}

///|
test "sparse seek context uses physical ties per channel, missing channels and clipped time boundaries" {
  let max = 18446744073709551615UL
  let index = seek_test_map(
    @moonmcap.write_log(seek_test_log([0UL, 7UL, 6UL, 7UL, 9UL, max])),
  )
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("rig", index)])
  let context = timeline.warmup(7UL)
  assert_eq(context.rows.map(row => row.ordinal), [2, 3])
  assert_eq(context.missing.map(row => row.channel_id), [3])
  let fresh = timeline.warmup(7UL, max_age=0UL, topics=["/joint"])
  assert_eq(fresh.rows.map(row => row.ordinal), [3])
  assert_eq(fresh.missing.map(row => row.channel_id), [1])
  let near = timeline.neighbors(8UL, tolerance=2UL)
  assert_eq(near.earlier.unwrap().ordinal, 3)
  assert_eq(near.later.unwrap().ordinal, 4)
  assert_eq(near.nearest.unwrap().ordinal, 3)
  assert_eq(near.distance, Some(1UL))
  assert_eq(timeline.neighbors(0UL).nearest.unwrap().time, 0UL)
  assert_eq(timeline.neighbors(max, tolerance=99UL).nearest.unwrap().time, max)
  assert_true(timeline.neighbors(200UL, tolerance=5UL).nearest is None)
}

///|
test "sparse seek refuses stale directories, malformed tokens and partial pages" {
  let bytes = @moonmcap.write_log(seek_test_log([9UL, 7UL, 6UL, 5UL]))
  let source = @moonmcap.memory_source(bytes)
  let generation = ["v1"]
  let index = @moonmcap.build_seek_map(source, () => generation[0])
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("sim", index)])
  let q = @moonmcap.seek_request()
  let budget = @moonmcap.seek_budget()
  assert_true(
    seek_reject(() => {
      ignore(timeline.page(q, budget={ ..budget, max_result_bytes: 15, }))
    }),
  )
  assert_true(
    seek_reject(() => {
      ignore(timeline.page(q, budget={ ..budget, max_scan_messages: 2, }))
    }),
  )
  assert_true(
    seek_reject(() => {
      ignore(timeline.warmup(9UL, budget={ ..budget, max_page_size: 2, }))
    }),
  )
  assert_true(seek_reject(() => ignore(timeline.page(q, cancelled=() => true))))
  assert_true(
    seek_reject(() => {
      ignore(timeline.plan(@moonmcap.seek_request(tracks=["unknown"])))
    }),
  )
  assert_true(
    seek_reject(() => {
      ignore(@moonmcap.open_seek_map(source, index.encode(), () => "v2"))
    }),
  )
  let encoded = index.encode()
  for i in [0, 12, encoded.length() - 1] {
    let corrupt = encoded.to_array()
    corrupt[i] = corrupt[i] ^ 0x80
    assert_true(
      seek_reject(() => {
        ignore(
          @moonmcap.open_seek_map(source, Bytes::from_array(corrupt), () => "v1"),
        )
      }),
    )
  }
  generation[0] = "v2"
  assert_true(seek_reject(() => ignore(timeline.page(q))))
  assert_true(seek_reject(() => ignore(timeline.plan(q))))
}

///|
test "seek track owns validated clock anchors across page and cursor boundaries" {
  let index = seek_test_map(
    @moonmcap.write_log(seek_test_log([10UL, 20UL, 30UL])),
  )
  let clock = @moonmcap.clock_map([
    { source: 10UL, target: 10UL, },
    { source: 30UL, target: 30UL, },
  ])
  let track = @moonmcap.seek_track("rig", index, clock~)
  let timeline = @moonmcap.seek_timeline([track])
  let request = @moonmcap.seek_request()
  let first = timeline.page(request, page_size=1)
  assert_eq(first.rows[0].time, 10UL)
  clock.anchors[0] = { source: 10UL, target: 1UL, }
  clock.anchors[1] = { source: 30UL, target: 3UL, }
  let continued = timeline.page(request, page_size=2, after=first.next.unwrap())
  assert_eq(continued.rows.map(row => row.time), [20UL, 30UL])
  let changed = @moonmcap.seek_timeline([
    @moonmcap.seek_track("rig", index, clock~),
  ])
  assert_true(
    (Some(changed.page(request, after=first.next.unwrap())) catch { _ => None })
    is None,
  )
  clock.anchors.clear()
  assert_true(
    (Some(@moonmcap.seek_track("rig", index, clock~)) catch { _ => None })
    is None,
  )
  assert_eq(timeline.page(request).rows.map(row => row.time), [10UL, 20UL, 30UL])
}
