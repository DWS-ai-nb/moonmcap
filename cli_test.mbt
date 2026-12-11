///|
test "command parser preserves UInt64 time and repeated topics" {
  let options = @moonmcap.parse_command([
    "query", "input.mcap", "--topic", "/a", "--topic", "/b", "--start", "18446744073709551614",
    "--end", "18446744073709551615", "--descending", "--offset", "3", "--limit",
    "8", "--format", "csv",
  ])
  assert_eq(options.query.topics, ["/a", "/b"])
  assert_eq(options.query.start_time, 18446744073709551614UL)
  assert_eq(options.query.end_time, 18446744073709551615UL)
  assert_true(options.query.descending)
  assert_eq(options.query.offset, 3)
  assert_eq(options.query.limit, 8)
  assert_eq(options.format, "csv")
  assert_eq(@moonmcap.parse_command(["query", "--", "--input"]).inputs, [
    "--input",
  ])
}

///|
test "command parser rejects invalid options overflow and missing output" {
  for
    args in [
      ["query"],
      ["unknown", "file"],
      ["query", "f", "--typo", "1"],
      ["query", "f", "--start"],
      ["query", "f", "--start", "-1"],
      ["query", "f", "--end", "18446744073709551616"],
      ["query", "f", "--limit", "2147483648"],
      ["query", "f", "--start", "2", "--end", "1"],
      ["query", "f", "--limit", "1", "--limit", "2"],
      ["slice", "f"],
      ["slice", "f", "--output", "x", "--temp-dir", ""],
      ["slice", "f", "--output", "x", "--max-file-bytes", "-1"],
      ["slice", "f", "--output", "x", "--chunk-bytes", "30"],
      ["slice", "f", "--output", "x", "--chunk-bytes", "16777089"],
      ["slice", "f", "--output", "x", "--chunk-bytes", "2147483648"],
      [
        "slice", "f", "--output", "x", "--chunk-bytes", "31", "--chunk-bytes", "32",
      ],
      [
        "stream-transform", "f", "--output", "x", "--temp-dir", "t", "--chunk-bytes",
        "0",
      ],
      ["rewrite", "f", "--output", "x", "--chunk-bytes", "1024"],
      [
        "external-merge", "a", "b", "--temp-dir", "t", "--output", "x", "--chunk-bytes",
        "1024",
      ],
      ["query", "f", "--chunk-bytes", "1024"],
      ["inspect", "f", "--spool-bytes", "1024"],
      ["rewrite", "f", "--output", "x", "--compression", "gzip"],
      ["merge", "a", "--output", "x"],
      ["query", "f", "--chunk-messages", "0"],
      ["slice", "f", "--output", "x", "--format", "json"],
      ["diff", "a", "b", "--compression", "zstd"],
      ["job-clean", "job", "--output", "x"],
      ["job-inspect", "job", "--compression", "none"],
      ["index-query", "f", "--index", "i", "--max-file-bytes", "1"],
      ["dataset-query", "f", "--index", "i", "--max-file-bytes", "1"],
      ["recover-blocks", "f", "--output", "x", "--max-file-bytes", "1"],
      ["dataset-query", "f", "--index-bytes", "1"],
    ] {
    try @moonmcap.parse_command(args) catch {
      @moonmcap.Invalid(_) => ()
    } noraise {
      _ => fail("invalid command accepted")
    }
  }
}

///|
test "slice defaults to range input and retains explicit size and storage limits" {
  let defaults = @moonmcap.parse_command(["slice", "input", "--output", "out"])
  assert_eq(defaults.max_file_bytes, -1)
  assert_eq(defaults.temp_dir, "")
  assert_eq(defaults.external.output.chunk_bytes, 2 * 1024 * 1024 - 12)
  let limited = @moonmcap.parse_command([
    "slice", "input", "--output", "out", "--temp-dir", "scratch", "--spool-bytes",
    "123456", "--max-file-bytes", "0", "--chunk-messages", "3", "--compression",
    "lz4",
  ])
  assert_eq(limited.max_file_bytes, 0)
  assert_eq(limited.temp_dir, "scratch")
  assert_eq(limited.external.spool_bytes, 123456UL)
  assert_eq(limited.external.output.chunk_messages, 3)
  assert_true(limited.external.output.compression is @moonmcap.Lz4)
  let custom = @moonmcap.parse_command([
    "slice", "input", "--output", "out", "--run-bytes", "4194304",
  ])
  assert_eq(custom.external.output.chunk_bytes, 4194304 - 12)
  let original = @moonmcap.parse_command([
    "stream-transform", "input", "--output", "out", "--temp-dir", "tmp",
  ])
  assert_eq(original.external.output.chunk_bytes, 256 * 1024)
  for command in ["slice", "stream-transform"] {
    let explicit = @moonmcap.parse_command([
      command, "input", "--output", "out", "--temp-dir", "tmp", "--chunk-bytes",
      "1048576",
    ])
    assert_eq(explicit.external.output.chunk_bytes, 1048576)
  }
  assert_eq(
    @moonmcap.parse_command(["inspect", "input"]).max_file_bytes,
    64 * 1024 * 1024,
  )
}

///|
test "CSV quotes multiline topics and JSON exports UInt64 clocks as strings" {
  let log = @moonmcap.empty_log()
  log.channels.push({
    id: 1,
    schema_id: 0,
    topic: "/a,\"b\n",
    message_encoding: "raw",
    metadata: [],
  })
  log.messages.push({
    channel_id: 1,
    sequence: 4294967295U,
    log_time: 18446744073709551615UL,
    publish_time: 18446744073709551614UL,
    data: b"\x00\xff",
  })
  assert_eq(
    @moonmcap.messages_csv(log.messages, log.channels),
    "channel_id,topic,sequence,log_time,publish_time,data_hex\r\n1,\"/a,\"\"b\n\",4294967295,18446744073709551615,18446744073709551614,00ff\r\n",
  )
  let expected : Json = [
    {
      "channel_id": 1,
      "topic": "/a,\"b\n",
      "sequence": Json(4294967295U),
      "log_time": "18446744073709551615",
      "publish_time": "18446744073709551614",
      "data_hex": "00ff",
    },
  ]
  assert_eq(@moonmcap.messages_json(log.messages, log.channels), expected)
}
