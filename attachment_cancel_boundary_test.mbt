///|
test "one-shot extraction stops before writing the window cancelled by its source" {
  let payload = Bytes::make(65537, 53)
  let recording = @moonmcap.write_log({
    ..@moonmcap.empty_log(),
    attachments: [
      {
        name: "calibration",
        media_type: "binary",
        log_time: 1UL,
        create_time: 0UL,
        data: payload,
      },
    ],
  })
  let mut cancel_at = recording.length().to_uint64()
  let mut cancelled = false
  let source = @moonmcap.new_read_source(recording.length().to_uint64(), (
    offset,
    size,
  ) => {
    if offset == cancel_at {
      cancelled = true
    }
    recording[offset.to_int():offset.to_int() + size].to_owned()
  })
  let reader = @moonmcap.open_reader(source)
  let item = reader.attachment_catalog(verify_coverage=true).select().items()[0]
  let index = item.info()
  cancel_at = index.offset + index.length - 5UL
  let output = @buffer.Buffer::Buffer()
  try
    ignore(
      item.copy_to(
        @moonmcap.new_write_sink(b => output.write_bytesview(b[:])),
        cancelled=() => cancelled,
      ),
    )
  catch {
    @moonmcap.Invalid(reason) => assert_true(reason.contains("cancel"))
  } noraise {
    _ => fail("cancelled copy completed")
  }
  assert_eq(output.length(), 65536)
  cancel_at = recording.length().to_uint64()
  let retry = @buffer.Buffer::Buffer()
  assert_true(
    item.copy_to(@moonmcap.new_write_sink(b => retry.write_bytesview(b[:]))),
  )
  assert_eq(retry.to_bytes(), payload)
}

///|
test "writer does not forward a payload after a cooperative source cancellation" {
  let mut cancelled = false
  let mut written_after_cancel = 0
  let writer = @moonmcap.new_stream_writer(
    @moonmcap.new_write_sink(bytes => {
      if cancelled {
        written_after_cancel += bytes.length()
      }
    }),
  )
  let source = @moonmcap.new_read_source(65536UL, (_, size) => {
    cancelled = true
    Bytes::make(size, 42)
  })
  let stopped = () => cancelled
  try
    writer.add_attachment_from(
      source,
      "calibration",
      "binary",
      cancelled=stopped,
    )
  catch {
    @moonmcap.Invalid(reason) => assert_true(reason.contains("cancel"))
  } noraise {
    _ => fail("cancelled write completed")
  }
  assert_eq(written_after_cancel, 0)
  assert_eq(writer.progress().state, @moonmcap.WriterFailed)
}

///|
test "attachment enumeration never reports an early success after cancellation" {
  let recording = @moonmcap.write_log({
    ..@moonmcap.empty_log(),
    attachments: [
      {
        name: "calibration",
        media_type: "binary",
        log_time: 1UL,
        create_time: 0UL,
        data: b"x",
      },
    ],
  })
  let mut cancelled = false
  let mut cancel_at = recording.length().to_uint64()
  let source = @moonmcap.new_read_source(recording.length().to_uint64(), (
    offset,
    size,
  ) => {
    if offset == cancel_at {
      cancelled = true
    }
    recording[offset.to_int():offset.to_int() + size].to_owned()
  })
  let reader = @moonmcap.open_reader(source)
  let item = reader.attachment_catalog(verify_coverage=true).select().items()[0]
  let info = item.info()
  let stopped = () => cancelled
  for during_read in [true, false] {
    cancelled = false
    cancel_at = if during_read {
      info.offset + info.length - 13UL
    } else {
      recording.length().to_uint64()
    }
    let mut seen = 0
    try
      reader.visit_attachments(
        _ => {
          seen += 1
          cancelled = true
          false
        },
        cancelled=stopped,
      )
    catch {
      @moonmcap.Invalid(reason) => assert_true(reason.contains("cancel"))
    } noraise {
      _ => fail("an early-stop visitor hid a cancelled scan")
    }
    assert_eq(seen, if during_read { 0 } else { 1 })
  }
  cancelled = false
  let mut count = 0
  reader.visit_attachments(
    _ => {
      count += 1
      false
    },
    cancelled=stopped,
  )
  assert_eq(count, 1)
}
