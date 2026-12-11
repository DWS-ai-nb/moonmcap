///|
test "slice callbacks and declarations retain physical channel and schema order" {
  let log = @moonmcap.empty_log()
  for id in [7, 3, 5] {
    log.schemas.push({ id, name: "schema-\{id}", encoding: "raw", data: b"", })
  }
  for (id, schema_id) in [(4, 7), (2, 3), (6, 7), (1, 5)] {
    log.channels.push({
      id,
      schema_id,
      topic: "/topic-\{id}",
      message_encoding: "raw",
      metadata: [],
    })
  }
  for i, id in [2, 6, 4, 1] {
    log.messages.push({
      channel_id: id,
      sequence: i.reinterpret_as_uint(),
      log_time: i.to_uint64(),
      publish_time: i.to_uint64(),
      data: b"raw",
    })
  }
  for
    bytes in [
      @moonmcap.write_log(log),
      @moonmcap.write_indexed(
        log,
        compression=@moonmcap.Zstd,
        messages_per_chunk=1,
      ),
    ] {
    let files : Map[Int32, @buffer.Buffer] = Map([])
    let out = @buffer.Buffer::Buffer()
    let channels = []
    let schemas = []
    let query = { ..@moonmcap.all_query(), end_time: 2UL, }
    let report = @moonmcap.stream_slice(
      @moonmcap.memory_source(bytes),
      memory_sort_storage(files, [false]),
      @moonmcap.new_write_sink(b => out.write_bytesview(b[:])),
      query,
      on_channel=ch => channels.push(ch.id),
      on_schema=s => schemas.push(s.id),
    )
    let result = @moonmcap.read_log(out.to_bytes())
    assert_eq(report.output_messages, 3)
    assert_eq(channels, [4, 2, 6])
    assert_eq(schemas, [7, 3])
    assert_eq(result.channels.map(c => c.id), channels)
    assert_eq(result.schemas.map(s => s.id), schemas)
    assert_eq(result.messages.map(m => m.channel_id), [2, 6, 4])
    assert_true(files.is_empty())
  }
}

///|
test "sorted transform drains one tied chunk before reading the next in either direction" {
  let log = example_log()
  log.messages.clear()
  for i in 0..<24 {
    log.messages.push({
      channel_id: if i % 3 == 0 {
        1
      } else {
        2
      },
      sequence: i.reinterpret_as_uint(),
      log_time: if i == 0 {
        1UL
      } else {
        99UL
      },
      publish_time: i.to_uint64(),
      data: b"x",
    })
  }
  let input = @moonmcap.write_chunked(
    log,
    compression=@moonmcap.Lz4,
    messages_per_chunk=4,
  )
  for descending in [false, true] {
    let files : Map[Int32, @buffer.Buffer] = Map([])
    let closed = [false]
    let mut delivered = 0
    let mut reads = 0
    let storage = @moonmcap.sort_storage(
      id => {
        let buf = @buffer.Buffer::Buffer()
        files[id] = buf
        @moonmcap.new_write_sink(b => buf.write_bytesview(b[:]))
      },
      id => {
        let bytes = files[id].to_bytes()
        if id != -2 {
          return @moonmcap.memory_source(bytes)
        }
        // The selected-message spool uses one message per chunk. An eager
        // heap merge over equal times would retain the entire selection.
        let chunks = @moonmcap.scan_file(bytes)
          .filter(r => r.opcode == 0x06)
          .map(r => r.offset.to_uint64())
        @moonmcap.new_read_source(bytes.length().to_uint64(), (offset, length) => {
          if chunks.contains(offset) {
            if reads > delivered {
              raise @moonmcap.io_error("prefetched tied chunks")
            }
            reads += 1
          }
          bytes[offset.to_int():offset.to_int() + length].to_owned()
        })
      },
      id => files.remove(id),
      finish=fn() { closed[0] = true },
    )
    let out = @buffer.Buffer::Buffer()
    let query : @moonmcap.Query = {
      topics: ["/events"],
      start_time: 99UL,
      end_time: 99UL,
      descending,
      offset: 2,
      limit: 6,
    }
    ignore(
      @moonmcap.stream_slice(
        @moonmcap.memory_source(input),
        storage,
        @moonmcap.new_write_sink(b => out.write_bytesview(b[:])),
        query,
        external={
          ..@moonmcap.external_options(),
          run_bytes: 100,
          merge_bytes: 250,
          fan_in: 2,
          output: { ..@moonmcap.stream_options(), chunk_messages: 1, },
        },
        on_message=_ => delivered += 1,
      ),
    )
    let result = @moonmcap.read_log(out.to_bytes())
    let expected : Array[UInt32] = if descending {
      [20U, 19U, 17U, 16U, 14U, 13U]
    } else {
      [4U, 5U, 7U, 8U, 10U, 11U]
    }
    assert_eq(result.messages.map(m => m.sequence), expected)
    assert_eq(reads, 6)
    assert_eq(delivered, 6)
    assert_true(files.is_empty() && closed[0])
  }
}

///|
test "stream slice detects a replaced selection and cancels between tied messages" {
  let log = example_log()
  for i in 0..<log.messages.length() {
    log.messages[i] = { ..log.messages[i], log_time: 99UL, }
  }
  let original = @moonmcap.write_log(log)
  let empty_spool = @moonmcap.write_log(@moonmcap.empty_log())
  for replace in [true, false] {
    let files : Map[Int32, @buffer.Buffer] = Map([])
    let mut closed = false
    let mut delivered = 0
    let storage = @moonmcap.sort_storage(
      id => {
        let buf = @buffer.Buffer::Buffer()
        files[id] = buf
        @moonmcap.new_write_sink(b => buf.write_bytesview(b[:]))
      },
      id => {
        @moonmcap.memory_source(
          if replace && id == -2 {
            empty_spool
          } else {
            files[id].to_bytes()
          },
        )
      },
      id => files.remove(id),
      finish=fn() { closed = true },
    )
    try
      @moonmcap.stream_slice(
        @moonmcap.memory_source(original),
        storage,
        @moonmcap.new_write_sink(fn(_) { () }),
        @moonmcap.all_query(),
        cancelled=fn() { delivered > 0 },
        on_message=_ => delivered += 1,
      )
    catch {
      @moonmcap.Invalid(reason) =>
        assert_true(
          reason.contains(
            if replace {
              "lost selected messages"
            } else {
              "cancel"
            },
          ),
        )
    } noraise {
      _ => fail("lost messages or cancellation must not yield a success report")
    }
    assert_eq(delivered, if replace { 0 } else { 1 })
    assert_true(closed && files.is_empty())
  }
}
