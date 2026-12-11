///|
async test "async extraction observes cancellation before forwarding a returned window" {
  let payload = Bytes::make(65537, 77)
  let recording = async_attachment_fixture(payload)
  let cancel_at = [recording.length().to_uint64()]
  let cancelled = [false]
  let source = @asyncio.new_source(recording.length().to_uint64(), async fn(
    offset,
    size,
  ) {
    if offset == cancel_at[0] {
      @async.pause()
      cancelled[0] = true
    }
    recording[offset.to_int():offset.to_int() + size].to_owned()
  })
  let reader = @asyncio.open_attachment_reader(source)
  let items = []
  reader.visit_attachments(item => {
    items.push(item)
    true
  })
  let index = items[0].info()
  cancel_at[0] = index.offset + index.length - 5UL
  let output = @buffer.Buffer::Buffer()
  let aborted = [0]
  let sink = @asyncio.new_sink(b => output.write_bytesview(b[:]), abort=() => {
    aborted[0] += 1
  })
  try ignore(items[0].copy_to(sink, cancelled=() => cancelled[0])) catch {
    @mcap.Invalid(reason) => assert_true(reason.contains("cancel"))
    error => fail("\{error}")
  } noraise {
    _ => fail("cancelled copy completed")
  }
  assert_eq(aborted[0], 1)
  assert_eq(output.length(), 65536)
  cancel_at[0] = recording.length().to_uint64()
  let retry = @buffer.Buffer::Buffer()
  let report = items[0].copy_to(
    @asyncio.new_sink(b => retry.write_bytesview(b[:])),
  )
  assert_true(report.crc_verified)
  assert_eq(retry.to_bytes(), payload)
}

///|
async test "async writer does not enqueue a cooperatively cancelled payload" {
  let cancelled = [false]
  let written_after_cancel = [0]
  let aborted = [0]
  let sink = @asyncio.new_sink(
    b => if cancelled[0] { written_after_cancel[0] += b.length() },
    abort=() => aborted[0] += 1,
  )
  let writer = @asyncio.new_writer(sink)
  let source = @asyncio.new_source(65536UL, async fn(_, size) {
    @async.pause()
    cancelled[0] = true
    Bytes::make(size, 42)
  })
  try
    writer.add_attachment_from(source, "calibration", "binary", cancelled=() => {
      cancelled[0]
    })
  catch {
    @mcap.Invalid(reason) => assert_true(reason.contains("cancel"))
    error => fail("\{error}")
  } noraise {
    _ => fail("cancelled write completed")
  }
  assert_eq(aborted[0], 1)
  assert_eq(written_after_cancel[0], 0)
  assert_eq(writer.progress().queued_bytes, 0)
}
