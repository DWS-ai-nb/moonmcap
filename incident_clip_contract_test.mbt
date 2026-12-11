///|
test "context clipping honors the requested message limit beyond interactive pagination" {
  let template = @moonmcap.empty_log()
  template.channels.push(attachment_test_channel())
  let source = @moonmcap.query_source(template, (query, _) => {
    let mut position = 0
    let size = query.limit.min(100001)
    @moonmcap.message_stream(
      fn() {
        if position >= size {
          return None
        }
        let i = position
        position += 1
        Some({
          channel_id: 1,
          log_time: i.to_uint64(),
          publish_time: i.to_uint64(),
          sequence: i.reinterpret_as_uint(),
          data: if i == 0 {
            b"first"
          } else if i == 100000 {
            b"last"
          } else {
            b""
          },
        })
      },
      fn() { () },
    )
  })
  try @moonmcap.extract_context_clip(source, 0UL, 100000UL) catch {
    @moonmcap.Invalid(reason) => assert_true(reason.contains("budget"))
  } noraise {
    _ => fail("an over-budget selection must not report truncated success")
  }
  let clip = @moonmcap.extract_context_clip(
    source,
    0UL,
    100000UL,
    message_limit=100001,
  )
  assert_eq(clip.log.messages.length(), 100001)
  assert_eq(clip.log.messages[0].data, b"first")
  assert_eq(clip.log.messages[100000].sequence, 100000U)
  assert_eq(clip.log.messages[100000].data, b"last")
}

///|
test "context clipping checks cancellation before output and after copying auxiliary records" {
  let provider = @moonmcap.build_query_index(example_log()).query_source()
  for initial in [false, true] {
    let mut cancelled = initial
    let mut bytes = 0
    try
      @moonmcap.stream_context_clip(
        provider,
        @moonmcap.new_write_sink(part => bytes += part.length()),
        0UL,
        100UL,
        auxiliary=writer => {
          writer.add_attachment_from(
            @moonmcap.memory_source(b"fixture"),
            "test",
            "binary",
          )
          cancelled = true
        },
        cancelled=fn() { cancelled },
      )
    catch {
      @moonmcap.Invalid(reason) => assert_true(reason.contains("cancel"))
    } noraise {
      _ => fail("a cancellation must not produce success")
    }
    assert_eq(bytes == 0, initial)
  }
}

///|
test "clip sources preserve duplicate times and pagination across layouts" {
  let log = @moonmcap.empty_log()
  log.channels.push(attachment_test_channel())
  for sequence in [11U, 12U, 13U, 14U] {
    log.messages.push({
      channel_id: 1,
      log_time: if sequence == 12U {
        1UL
      } else {
        5UL
      },
      publish_time: 0UL,
      sequence,
      data: b"event",
    })
  }
  for
    bytes in [
      @moonmcap.write_log(log),
      @moonmcap.write_chunked(
        log,
        messages_per_chunk=1,
        compression=@moonmcap.Lz4,
      ),
      @moonmcap.write_indexed(
        log,
        messages_per_chunk=1,
        compression=@moonmcap.Zstd,
      ),
    ] {
    let provider = @moonmcap.open_clip_source(
      @moonmcap.memory_source(bytes),
      cache_bytes=0,
    )
    for descending in [true, false] {
      let stream = provider.stream(query={
        topics: ["/events"],
        start_time: 5UL,
        end_time: 5UL,
        descending,
        offset: 1,
        limit: 2,
      })
      let sequence = []
      while stream.next() is Some(message) {
        sequence.push(message.sequence)
      }
      assert_eq(sequence, if descending { [13U, 11U] } else { [13U, 14U] })
    }
  }
}
