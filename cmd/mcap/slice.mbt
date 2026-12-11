///|
extern "js" fn output_directory(target : String) -> String =
  #| target => process.getBuiltinModule('node:path').dirname(target)

///|
priv struct SliceTopic {
  topic : String
  id : Int32
  mut count : Int32
  mut first : UInt64
  mut last : UInt64
}

///|
/// Preserve the slice report without retaining messages or attachment payloads.
/// The transaction remains private until all CRC checks and scratch cleanup pass.
fn run_slice(
  options : @core.CommandOptions,
  source : @core.ReadSource,
) -> Unit raise @core.McapError {
  if options.max_file_bytes >= 0 &&
    source.size() > options.max_file_bytes.to_uint64() {
    raise @core.io_error("slice input exceeds --max-file-bytes")
  }
  let temp_dir = if options.temp_dir == "" {
    output_directory(options.output)
  } else {
    options.temp_dir
  }
  let original = @core.open_reader(
    source,
    cache_bytes=0,
    fallback_bytes=0,
    summary_bytes=options.external.declaration_bytes,
  ).declaration_log()
  let topics : Map[Int32, SliceTopic] = Map([])
  let ordered : Array[SliceTopic] = []
  let mut schemas = 0
  let mut attachments = 0
  let mut metadata = 0
  let mut payload_bytes = 0UL
  let transaction = @nodeio.output_transaction(options.output)
  errdefer transaction.abort()
  let report = @core.stream_slice(
    source,
    @nodeio.sort_directory(temp_dir),
    transaction.sink(),
    options.query,
    external=options.external,
    on_schema=_ => schemas += 1,
    on_channel=channel => {
      let topic : SliceTopic = {
        topic: channel.topic,
        id: channel.id,
        count: 0,
        first: 18446744073709551615UL,
        last: 0UL,
      }
      topics[channel.id] = topic
      ordered.push(topic)
    },
    on_message=message => {
      let topic = topics[message.channel_id]
      topic.count += 1
      if message.log_time < topic.first {
        topic.first = message.log_time
      }
      if message.log_time > topic.last {
        topic.last = message.log_time
      }
      payload_bytes += message.data.length().to_uint64()
    },
    on_metadata=_ => metadata += 1,
    on_attachment=_ => attachments += 1,
  )
  let summary : Json = {
    "profile": original.header.profile,
    "library": original.header.library,
    "schemas": schemas,
    "channels": ordered.length(),
    "messages": report.output_messages,
    "payload_bytes": payload_bytes.to_string(),
    "attachments": attachments,
    "metadata": metadata,
    "topics": ordered.map(fn(t) -> Json {
      {
        "topic": t.topic,
        "channel_id": t.id,
        "messages": t.count,
        "first_time": t.first.to_string(),
        "last_time": t.last.to_string(),
      }
    }),
  }
  transaction.publish()
  println(summary.stringify())
}
