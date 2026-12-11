///|
fn clip_clock_log(created : UInt64) -> @moonmcap.Log {
  let log = example_log()
  log.attachments.push({
    name: "clock",
    media_type: "raw",
    data: b"abc",
    log_time: 17UL,
    create_time: created,
  })
  log
}

///|
fn aligned_clock_log(
  log : @moonmcap.Log,
  target : UInt64,
  streaming : Bool,
) -> @moonmcap.Log raise @moonmcap.McapError {
  let options = { ..@moonmcap.transform_options(), align_start: Some(target), }
  if !streaming {
    return @moonmcap.transform_log(log, options)
  }
  let files : Map[Int32, @buffer.Buffer] = Map([])
  let closed = [false]
  let output = @buffer.Buffer::Buffer()
  ignore(
    @moonmcap.stream_transform(
      @moonmcap.memory_source(@moonmcap.write_log(log)),
      memory_sort_storage(files, closed),
      @moonmcap.new_write_sink(bytes => output.write_bytesview(bytes[:])),
      options,
    ),
  )
  @moonmcap.read_log(output.to_bytes())
}

///|
test "attachment alignment preserves unavailable creation time only" {
  for streaming in [true, false] {
    for target in [5UL, 100UL] {
      let original = clip_clock_log(0UL)
      let aligned = aligned_clock_log(original, target, streaming)
      assert_eq(aligned.messages[0].log_time, target)
      assert_eq(aligned.attachments[0].log_time, target + 7UL)
      assert_eq(aligned.attachments[0].create_time, 0UL)
      assert_eq(original.attachments[0].log_time, 17UL)
      let known = aligned_clock_log(clip_clock_log(8UL), target, streaming)
      assert_eq(known.attachments[0].create_time, target - 2UL)
    }
  }
}

///|
test "known creation time and zero log clock still obey unsigned bounds" {
  for streaming in [true, false] {
    let zero_log = clip_clock_log(0UL)
    zero_log.attachments[0] = { ..zero_log.attachments[0], log_time: 0UL, }
    for original in [clip_clock_log(4UL), zero_log] {
      try aligned_clock_log(original, 5UL, streaming) catch {
        @moonmcap.Invalid(reason) => assert_true(reason.contains("underflow"))
      } noraise {
        _ => fail("expected underflow")
      }
    }
    let at_epoch = aligned_clock_log(clip_clock_log(5UL), 5UL, streaming)
    assert_eq(at_epoch.attachments[0].create_time, 0UL)
  }
}

///|
test "calibration maps known creation times and skips unavailable values outside the domain" {
  let mapping = @moonmcap.clock_map([
    { source: 1UL, target: 101UL, },
    { source: 50UL, target: 150UL, },
  ])
  for created in [0UL, 8UL] {
    let log = clip_clock_log(created)
    let aligned = @moonmcap.calibrate_log(log, mapping, same_publish_clock=true)
    assert_eq(aligned.attachments[0].log_time, 117UL)
    assert_eq(
      aligned.attachments[0].create_time,
      if created == 0UL {
        0UL
      } else {
        108UL
      },
    )
    assert_eq(
      @moonmcap.calibrate_log(log, mapping).attachments[0].create_time,
      created,
    )
  }
}
