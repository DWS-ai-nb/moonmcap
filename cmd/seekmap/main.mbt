///|
extern "js" fn seek_args() -> FixedArray[String] =
  #| () => process.argv.slice(2)

///|
extern "js" fn reject(text : String) -> Unit =
  #| text => { process.stderr.write(text+'\n'); process.exitCode=2; }

///|
fn fields(
  value : Json,
  allowed : Array[String],
) -> Map[String, Json] raise @mcap.McapError {
  guard value is Object(items) else {
    raise @mcap.io_error("expected seek configuration object")
  }
  for name in items.keys() {
    if !allowed.contains(name) {
      raise @mcap.io_error("unexpected seek option " + name)
    }
  }
  items
}

///|
fn string_field(
  config : Map[String, Json],
  key : String,
) -> String raise @mcap.McapError {
  guard config.get(key) is Some(String(value)) else {
    raise @mcap.io_error("expected string " + key)
  }
  value
}

///|
fn time_field(
  config : Map[String, Json],
  key : String,
  fallback : UInt64,
) -> UInt64 raise @mcap.McapError {
  if config.contains(key) {
    @mcap.parse_decimal(string_field(config, key))
  } else {
    fallback
  }
}

///|
fn list_field(
  config : Map[String, Json],
  key : String,
) -> Array[String] raise @mcap.McapError {
  match config.get(key) {
    None => []
    Some(Array(values)) =>
      values.map(item => {
        guard item is String(text) else {
          raise @mcap.io_error("expected string in " + key)
        }
        text
      })
    _ => raise @mcap.io_error("expected list " + key)
  }
}

///|
/// Allow long recordings without relaxing per-record, decompression,
/// summary, or directory byte ceilings. Apply the same policy on reopen.
fn command_options() -> @mcap.SeekMapOptions {
  let options = @mcap.seek_map_options()
  { ..options, limits: { ..options.limits, max_records: 2000000, }, }
}

///|
fn source_track(
  value : Json,
  scope : @nodeio.FileScope,
  available : Int32,
) -> (@mcap.SeekTrack, Int32) raise @mcap.McapError {
  let config = fields(value, ["name", "source", "index", "anchors"])
  let name = string_field(config, "name")
  let path = string_field(config, "source")
  let payload = @nodeio.read_file(
    string_field(config, "index"),
    maximum=available.min(32 * 1024 * 1024),
  )
  let index = @mcap.open_seek_map(
    scope.open(path),
    payload,
    () => @nodeio.file_identity_token(path),
    options=command_options(),
  )
  let clock = match config.get("anchors") {
    None => None
    Some(Array(values)) => {
      let anchors : Array[@mcap.ClockAnchor] = values.map(item => {
        let pair = fields(item, ["source", "target"])
        {
          source: @mcap.parse_decimal(string_field(pair, "source")),
          target: @mcap.parse_decimal(string_field(pair, "target")),
        }
      })
      Some(@mcap.clock_map(anchors))
    }
    _ => raise @mcap.io_error("expected array of clock anchors")
  }
  (@mcap.seek_track(name, index, clock?), payload.length())
}

///|
fn source_timeline(
  config : Map[String, Json],
  scope : @nodeio.FileScope,
) -> @mcap.SeekTimeline raise @mcap.McapError {
  guard config.get("inputs") is Some(Array(inputs)) &&
    !inputs.is_empty() &&
    inputs.length() <= 32 else {
    raise @mcap.io_error("seekmap needs 1..32 inputs")
  }
  let mut available = 128 * 1024 * 1024
  let tracks = []
  for input in inputs {
    let (track, bytes) = source_track(input, scope, available)
    tracks.push(track)
    available -= bytes
  }
  @mcap.seek_timeline(tracks)
}

///|
fn maybe_time(value : UInt64?) -> Json {
  match value {
    Some(t) => Json::string(t.to_string())
    None => Json::null()
  }
}

///|
fn map_json(index : @mcap.SeekMap) -> Json {
  let stats = index.stats()
  {
    "messages": stats.messages,
    "blocks": stats.blocks,
    "chunks": stats.chunk_blocks,
    "bands": stats.bands,
    "first": maybe_time(stats.first_time),
    "last": maybe_time(stats.last_time),
    "source_bytes": stats.recording_bytes.to_string(),
    "attachment_record_bytes": stats.skipped_attachment_record_bytes.to_string(),
    "index_bytes": stats.index_bytes,
  }
}

///|
fn plan_json(plan : @mcap.SeekPlan) -> Json {
  {
    "candidate_blocks": plan.candidate_blocks,
    "excluded_blocks": plan.excluded_blocks.to_string(),
    "message_bound": plan.candidate_messages.to_string(),
    "span_bound": plan.candidate_span_bytes.to_string(),
    "first": maybe_time(plan.earliest),
    "last": maybe_time(plan.latest),
  }
}

///|
fn stats_json(stats : @mcap.SeekReadStats) -> Json {
  {
    "blocks": stats.scanned_blocks,
    "examined": stats.examined_messages,
    "decodes": stats.decoded_chunks,
    "payload_bytes": stats.selected_payload_bytes,
    "reads": stats.requests.to_string(),
    "bytes": stats.bytes_read.to_string(),
  }
}

///|
fn row_json(row : @mcap.SeekMessage) -> Json {
  {
    "track": row.track,
    "topic": row.topic,
    "ordinal": row.ordinal,
    "time": row.time.to_string(),
    "channel": row.message.channel_id,
    "sequence": row.message.sequence.to_string(),
    "log_time": row.message.log_time.to_string(),
    "publish_time": row.message.publish_time.to_string(),
    "hex": @mcap.encode_hex(row.message.data),
  }
}

///|
fn maybe_row(row : @mcap.SeekMessage?) -> Json {
  match row {
    None => Json::null()
    Some(value) => row_json(value)
  }
}

///|
fn query(
  operation : String,
  path : String,
  scope : @nodeio.FileScope,
) -> Json raise @mcap.McapError {
  let payload = @nodeio.read_file(path, maximum=1024 * 1024)
  let wrapper = @mcap.json_filter("true", max_bytes=1024 * 1024).project(
    payload,
  )
  guard wrapper is Object(root) && root.get("data") is Some(config) else {
    raise @mcap.io_error("invalid sparse seek request")
  }
  let common = ["inputs", "tracks", "topics"]
  let allowed = match operation {
    "page" => common + ["start", "end", "reverse", "after", "limit"]
    "plan" => common + ["start", "end", "reverse", "after"]
    "warmup" => common + ["at", "max_age"]
    "neighbors" => common + ["at", "tolerance"]
    _ => raise @mcap.io_error("unknown seekmap operation")
  }
  let options = fields(config, allowed)
  let timeline = source_timeline(options, scope)
  let topics = list_field(options, "topics")
  let tracks = list_field(options, "tracks")
  let maximum = 18446744073709551615UL
  let budget = {
    ..@mcap.seek_budget(),
    max_result_bytes: 4 * 1024 * 1024,
    max_page_size: 4096,
  }
  if operation == "warmup" || operation == "neighbors" {
    let at = @mcap.parse_decimal(string_field(options, "at"))
    if operation == "neighbors" {
      let found = timeline.neighbors(
        at,
        topics~,
        tracks~,
        budget~,
        tolerance=time_field(options, "tolerance", maximum),
      )
      return {
        "earlier": maybe_row(found.earlier),
        "later": maybe_row(found.later),
        "nearest": maybe_row(found.nearest),
        "distance": maybe_time(found.distance),
      }
    }
    let state = timeline.warmup(
      at,
      topics~,
      tracks~,
      budget~,
      max_age=time_field(options, "max_age", maximum),
    )
    let missing : Array[Json] = state.missing.map(fn(item) {
      { "track": item.track, "channel": item.channel_id, "topic": item.topic }
    })
    return {
      "rows": state.rows.map(row_json),
      "missing": missing,
      "plan": plan_json(state.plan),
      "io": stats_json(state.stats),
    }
  }
  let descending = match options.get("reverse") {
    None | Some(False) => false
    Some(True) => true
    _ => raise @mcap.io_error("reverse must be boolean")
  }
  let after = if options.contains("after") {
    Some(@mcap.decode_hex(string_field(options, "after"), max_bytes=28))
  } else {
    None
  }
  let request = @mcap.seek_request(
    topics~,
    tracks~,
    descending~,
    start_time=time_field(options, "start", 0UL),
    end_time=time_field(options, "end", maximum),
  )
  if operation == "plan" {
    return plan_json(timeline.plan(request, budget~, after?))
  }
  let size = match options.get("limit") {
    None => 100
    Some(Number(_, ..) as value) => {
      let n = @mcap.parse_decimal(value.stringify())
      if n < 1UL || n > 4096UL {
        raise @mcap.io_error("page limit must be 1..4096")
      }
      n.to_int()
    }
    _ => raise @mcap.io_error("limit must be an integer")
  }
  let page = timeline.page(request, page_size=size, budget~, after?)
  let next = match page.next {
    None => Json::null()
    Some(bytes) => Json::string(@mcap.encode_hex(bytes))
  }
  {
    "rows": page.rows.map(row_json),
    "next": next,
    "plan": plan_json(page.plan),
    "io": stats_json(page.stats),
  }
}

///|
fn execute(
  args : Array[String],
  scope : @nodeio.FileScope,
) -> Json raise @mcap.McapError {
  match args {
    ["build", path, destination, .. rest] => {
      let flat_messages = match rest {
        [] => 128
        [value] => {
          let n = @mcap.parse_decimal(value)
          if n < 1UL || n > 65536UL {
            raise @mcap.io_error("block length must be 1..65536")
          }
          n.to_int()
        }
        _ => raise @mcap.io_error("expected one optional block length")
      }
      let index = @mcap.build_seek_map(
        scope.open(path),
        () => @nodeio.file_identity_token(path),
        options={ ..command_options(), flat_messages, },
      )
      @nodeio.write_atomic_new(destination, index.encode())
      map_json(index)
    }
    ["verify", path, directory] => {
      let bytes = @nodeio.read_file(directory, maximum=32 * 1024 * 1024)
      map_json(
        @mcap.open_seek_map(
          scope.open(path),
          bytes,
          () => @nodeio.file_identity_token(path),
          verify_directory=true,
          options=command_options(),
        ),
      )
    }
    [operation, request] => query(operation, request, scope)
    _ =>
      raise @mcap.io_error(
        "usage: seekmap build INPUT NEW_MAP [GROUP] | verify INPUT MAP | plan|page|warmup|neighbors REQUEST.json",
      )
  }
}

///|
fn main {
  let scope = @nodeio.file_scope(max_open=32, read_ahead_bytes=0)
  let result = try execute(Array::from_fixed_array(seek_args()), scope) catch {
    @mcap.Invalid(reason) => {
      reject(reason)
      None
    }
  } noraise {
    value => Some(value)
  }
  try scope.close() catch {
    @mcap.Invalid(reason) => reject(reason)
  } noraise {
    _ => if result is Some(value) { println(value.stringify()) }
  }
}
