///|
fn edit_fixture() -> ReadSource raise McapError {
  let buf = @buffer.Buffer::Buffer()
  let writer = new_stream_writer(new_write_sink(b => buf.write_bytesview(b[:])))
  writer.add_channel({
    id: 1,
    topic: "/position",
    schema_id: 0,
    message_encoding: "raw",
    metadata: [],
  })
  for time in [3UL, 10UL, 13UL, 15UL, 19UL, 29UL, 31UL, 32UL] {
    writer.append({
      channel_id: 1,
      log_time: time,
      publish_time: time - 1UL,
      sequence: time.to_uint(),
      data: b"sample",
    })
  }
  for time in [2UL, 7UL, 24UL, 24UL] {
    let attachment = writer.begin_attachment(
      "lens",
      "raw",
      3UL,
      log_time=time,
      create_time=0UL,
    )
    attachment.write(b"xyz")
    attachment.finish()
  }
  writer.add_metadata({ name: "run", entries: [("site", "B")], })
  ignore(writer.finish())
  memory_source(buf.to_bytes())
}

///|
fn edit_recipe() -> ReelRecipe {
  let windows : Array[ReelWindow] = [
    { id: "second", start: 29UL, end: 31UL, },
    { id: "first", start: 10UL, end: 13UL, },
    { id: "also", start: 13UL, end: 15UL, },
  ]
  {
    ..reel_recipe(windows),
    clock: Packed(1UL),
    assets: [
      {
        name: "lens",
        media_type: None,
        required: true,
        policy: CarryLatest,
        max_age: None,
      },
    ],
    shift_publish: true,
  }
}

///|
test "reel inclusive windows merge overlaps and translate gaps without floating point" {
  let plan = plan_reel(edit_fixture(), edit_recipe())
  assert_eq(plan.timeline.sections.length(), 2)
  assert_eq(plan.timeline.forward(13UL).unwrap().events, ["first", "also"])
  assert_true(plan.timeline.forward(18UL) is None)
  assert_true(plan.timeline.reverse(16UL) is None)
  assert_eq(plan.timeline.reverse(17UL).unwrap().original_time, 29UL)
  let ranges = plan.timeline.original_ranges(12UL, 17UL)
  assert_eq(ranges.length(), 2)
  assert_eq((ranges[0].start, ranges[0].end), (12UL, 15UL))
  assert_eq((ranges[1].start, ranges[1].end), (29UL, 29UL))
  assert_eq(plan.assets().map(a => a.original.log_time), [7UL, 24UL])
  assert_eq(plan.assets().map(a => a.output_time), [10UL, 17UL])
}

///|
test "reel verification compares message fields and indexed attachment bytes" {
  let plan = plan_reel(edit_fixture(), edit_recipe())
  let report = plan.preview(verify_assets=true)
  assert_eq(report.messages, 5UL)
  assert_eq(report.checksums_verified, 2)
  let buf = @buffer.Buffer::Buffer()
  let written = plan.write(new_write_sink(b => buf.write_bytesview(b[:])))
  let copy = memory_source(buf.to_bytes())
  let proof = plan.verify(copy)
  assert_eq(written.output_bytes, copy.size())
  assert_eq(proof.messages, 5UL)
  assert_eq(proof.asset_bytes, 6UL)
  assert_eq(proof.metadata, 2)
  let timeline = read_reel_timeline(copy)
  assert_eq(timeline.reverse(19UL).unwrap().original_time, 31UL)
  let messages = open_reader(copy).query_scan(all_query()).messages
  assert_eq(messages.map(m => m.log_time), [10UL, 13UL, 15UL, 17UL, 19UL])
  assert_eq(messages.map(m => m.publish_time), [9UL, 12UL, 14UL, 16UL, 18UL])
  assert_true((Some(plan.verify(edit_fixture())) catch { _ => None }) is None)
}

///|
test "reel validates cuts, limits and stale references before committing data" {
  let source = edit_fixture()
  let recipe = edit_recipe()
  let rule = recipe.assets[0]
  for
    invalid in [
      { ..recipe, topics: ["/other"], },
      { ..recipe, windows: [], },
      { ..recipe, windows: [recipe.windows[0], recipe.windows[0]], },
      { ..recipe, assets: [rule, rule], },
      { ..recipe, assets: [{ ..rule, max_age: Some(2UL), }], },
      { ..recipe, assets: [{ ..rule, policy: InSections, }], },
    ] {
    assert_true((Some(plan_reel(source, invalid)) catch { _ => None }) is None)
  }
  assert_true(
    (Some(
      plan_reel(source, recipe, limits={ ..reel_limits(), asset_bytes: 5UL, }),
    ) catch {
      _ => None
    })
    is None,
  )
  let limited = plan_reel(source, recipe, limits={
    ..reel_limits(),
    messages: 4UL,
  })
  assert_true((Some(limited.preview()) catch { _ => None }) is None)
  let defaults = reel_limits()
  let tight = plan_reel(source, recipe, limits={
    ..defaults,
    writer: { ..defaults.writer, chunk_bytes: 36, },
  })
  assert_true((Some(tight.preview()) catch { _ => None }) is None)
  let exact = plan_reel(source, recipe, limits={
    ..defaults,
    writer: { ..defaults.writer, chunk_bytes: 37, },
  })
  assert_eq(exact.preview().messages, 5UL)
  let mut revision = "old"
  let plan = plan_reel(source, recipe, revision=() => revision)
  revision = "changed"
  let mut writes = 0
  assert_true(
    (Some(plan.write(new_write_sink(_ => writes += 1))) catch { _ => None })
    is None,
  )
  assert_eq(writes, 0)
}

///|
test "reel cancellation and late auxiliary failure never finish a valid prefix" {
  let plan = plan_reel(edit_fixture(), edit_recipe())
  let mut calls = 0
  let buf = @buffer.Buffer::Buffer()
  let partial = Some(
    plan.write(
      new_write_sink(b => {
        buf.write_bytesview(b[:])
        calls += 1
      }),
      cancelled=() => calls >= 2,
    ),
  ) catch {
    _ => None
  }
  assert_true(partial is None)
  assert_true((Some(read_log(buf.to_bytes())) catch { _ => None }) is None)
  let dest = new_write_sink(fn(_) { () })
  dest.write(b"x")
  assert_true((Some(plan.write(dest)) catch { _ => None }) is None)
  assert_eq(dest.position(), 1UL)
}

///|
test "reel timeline saturates pre and post roll and preserves UInt64 endpoints" {
  let max = 18446744073709551615UL
  let events : Array[EventSpan] = [
    { start: 0UL, confirmed: 1UL, end: 2UL, closed: true, },
    { start: max - 5UL, confirmed: max, end: max, closed: false, },
  ]
  let windows = reel_events(events[:], before=2UL, after=4UL)
  let map = reel_timeline(windows[:], clock=Packed(0UL))
  assert_eq(map.forward(max).unwrap().output_time, 14UL)
  assert_eq(map.reverse(14UL).unwrap().original_time, max)
  assert_eq(reel_events(events[:], closed_only=true).length(), 1)
  assert_true((Some(map.original_ranges(5UL, 1UL)) catch { _ => None }) is None)
}

///|
test "a single sensor cannot vote twice and clipped multi-sensor trigger boundaries are inclusive" {
  let rules = [
    event_rule("a", "true"),
    event_rule("b", "true"),
    event_rule("c", "true"),
  ]
  let trigger = {
    ..reel_trigger(rules, 2),
    before: 8UL,
    after: 10UL,
    end: 30UL,
  }
  fn span(t : UInt64, u : UInt64) -> EventSpan {
    { start: t, confirmed: t, end: u, closed: true, }
  }
  let groups = [
    [span(2UL, 18UL), span(4UL, 8UL)],
    [span(10UL, 15UL)],
    [span(16UL, 30UL)],
  ]
  let discovery = combine_reel_events(trigger, groups[:])
  assert_eq(discovery.spans, 4)
  assert_eq(discovery.coincidences.length(), 1)
  let hit = discovery.coincidences[0]
  assert_eq((hit.start, hit.end), (10UL, 18UL))
  assert_eq(hit.peak_topics, 2)
  assert_eq(hit.contributors, ["a", "b", "c"])
  assert_eq((hit.window.start, hit.window.end), (2UL, 28UL))
  assert_true(
    combine_reel_events({ ..trigger, minimum_span: 9UL, }, groups[:])
    .windows()
    .is_empty(),
  )
  assert_true(
    (Some(combine_reel_events({ ..trigger, max_events: 3, }, groups[:])) catch {
      _ => None
    })
    is None,
  )
}

///|
test "coincidence sweep handles an unfinished sensor and the final nanosecond" {
  let max = 18446744073709551615UL
  let sample : EventSpan = {
    start: max,
    confirmed: max,
    end: max,
    closed: false,
  }
  let groups = [[sample], [{ ..sample, closed: true, }]]
  let trigger = reel_trigger(
    [event_rule("a", "true"), event_rule("b", "true")],
    2,
  )
  let strict = combine_reel_events(trigger, groups[:])
  assert_true(strict.coincidences.is_empty())
  assert_eq(strict.incomplete, 1)
  let permissive = combine_reel_events(
    { ..trigger, closed_only: false, },
    groups[:],
  )
  assert_eq(permissive.windows()[0].end, max)
}
