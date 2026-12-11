///|
test "sparse seek player commits only complete jumps and keeps context separate" {
  let log = seek_test_log([0UL, 1UL, 2UL, 3UL, 4UL, 4UL, 4UL, 8UL])
  let index = seek_test_map(@moonmcap.write_chunked(log, messages_per_chunk=2))
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("rig", index)])
  let request = @moonmcap.seek_request(start_time=1UL, end_time=7UL, topics=[
    "/joint",
  ])
  let player = timeline.player(request, page_size=2)
  request.topics[0] = "/empty"
  let first = player.next().unwrap()
  assert_eq(first.rows.map(row => row.ordinal), [1, 2])
  let saved = player.position()
  assert_true(seek_reject(() => ignore(player.jump(8UL))))
  assert_true(seek_reject(() => ignore(player.next(cancelled=() => true))))
  assert_eq(player.position().after, saved.after)
  let second = player.next().unwrap()
  assert_eq(second.rows.map(row => row.ordinal), [3, 4])
  let jump = player.jump(4UL, context_topics=["/joint"], max_age=2UL)
  assert_eq(jump.context.unwrap().rows.map(row => row.ordinal), [2, 3])
  assert_eq(jump.page.rows.map(row => row.ordinal), [4, 5])
  let point = player.position()
  assert_eq(point.start_time, 4UL)
  assert_eq(point.delivered, 2UL)
  let restored = timeline.player(
    @moonmcap.seek_request(start_time=point.start_time, end_time=7UL, topics=[
      "/joint",
    ]),
    page_size=8,
    after=point.after.unwrap(),
  )
  assert_eq(restored.next().unwrap().rows.map(row => row.ordinal), [6])
  assert_true(restored.next() is None)
  assert_true(restored.position().exhausted)
  let bounded = timeline.player(@moonmcap.seek_request(), page_size=2, budget={
    ..@moonmcap.seek_budget(),
    max_result_bytes: 48,
  })
  assert_true(
    seek_reject(() => ignore(bounded.jump(4UL, context_topics=["/joint"]))),
  )
  assert_eq(bounded.position().delivered, 0UL)
  assert_eq(bounded.position().start_time, 0UL)
  assert_true(bounded.jump(0UL, context_topics=["/joint"]).context is None)
}

///|
test "sparse seek catches cancellation and revision changes during final payload read" {
  let bytes = @moonmcap.write_log(seek_test_log([111UL, 112UL]))
  let raw = @moonmcap.memory_source(bytes)
  let generation = ["original"]
  let stage = [0]
  let stop = [false]
  let source = @moonmcap.new_read_source(raw.size(), (at, n) => {
    let block = raw.read_exact(at, n)
    if n == 16 {
      if stage[0] == 1 {
        stop[0] = true
      }
      if stage[0] == 2 {
        generation[0] = "changed"
      }
    }
    block
  })
  let index = @moonmcap.build_seek_map(source, () => generation[0])
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("t", index)])
  let player = timeline.player(@moonmcap.seek_request(), page_size=1)
  stage[0] = 1
  assert_true(seek_reject(() => ignore(player.next(cancelled=() => stop[0]))))
  assert_eq(player.position().delivered, 0UL)
  stage[0] = 2
  assert_true(seek_reject(() => ignore(player.next())))
  assert_eq(player.position().delivered, 0UL)
  stage[0] = 0
  generation[0] = "original"
  assert_eq(player.next().unwrap().rows[0].time, 111UL)
}

///|
test "sparse seek validates a changed direct header and a tampered map even with recomputed CRC" {
  let log = seek_test_log([1UL, 2UL, 3UL])
  let bytes = @moonmcap.write_log(log)
  let encoded = seek_test_map(bytes).encode()
  let other = @moonmcap.write_log(seek_test_log([1UL, 7UL, 3UL]))
  let index = @moonmcap.open_seek_map(@moonmcap.memory_source(other), encoded, () => {
    "fixture"
  })
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("rig", index)])
  assert_true(
    seek_reject(() => ignore(timeline.page(@moonmcap.seek_request()))),
  )
  let body = encoded[:encoded.length() - 4].to_owned().to_array()
  // Last 22 bytes describe the second channel. Change its equal time bounds
  // while keeping the envelope checksum and directory geometry valid.
  body[body.length() - 20] = 4
  body[body.length() - 12] = 4
  let altered = Bytes::from_array(body)
  let checksum = @moonmcap.crc32(altered).to_uint64().to_le_bytes()
  let framed = altered + checksum[:4].to_owned()
  let trusted = @moonmcap.open_seek_map(
    @moonmcap.memory_source(bytes),
    framed,
    () => "fixture",
  )
  assert_eq(trusted.stats().last_time, Some(4UL))
  assert_true(
    seek_reject(() => {
      ignore(
        @moonmcap.open_seek_map(
          @moonmcap.memory_source(bytes),
          framed,
          () => "fixture",
          verify_directory=true,
        ),
      )
    }),
  )
}

///|
test "sparse seek empty captures and resource limits" {
  let empty = @moonmcap.write_log(@moonmcap.empty_log())
  let map = seek_test_map(empty)
  let timeline = @moonmcap.seek_timeline([@moonmcap.seek_track("no-data", map)])
  assert_eq(map.stats().messages, 0)
  assert_true(map.stats().first_time is None)
  assert_true(timeline.page(@moonmcap.seek_request()).rows.is_empty())
  assert_true(timeline.warmup(0UL).rows.is_empty())
  let source = @moonmcap.memory_source(
    @moonmcap.write_log(seek_test_log([2UL, 1UL, 0UL])),
  )
  let options = @moonmcap.seek_map_options()
  for
    bad in [
      { ..options, flat_messages: 0, },
      { ..options, flat_messages: 1, max_blocks: 1, },
      { ..options, declaration_bytes: 1, },
      { ..options, max_index_bytes: 128, },
      { ..options, limits: { ..options.limits, max_records: 3, }, },
    ] {
    assert_true(
      seek_reject(() => {
        ignore(@moonmcap.build_seek_map(source, () => "a", options=bad))
      }),
    )
  }
  assert_true(
    seek_reject(() => ignore(@moonmcap.build_seek_map(source, () => ""))),
  )
}
