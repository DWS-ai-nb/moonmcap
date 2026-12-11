///|
fn reel_object(
  value : Json,
  allowed : Array[String],
) -> Map[String, Json] raise McapError {
  guard value is Object(fields) else {
    raise Invalid("expected reel configuration object")
  }
  for key in fields.keys() {
    if !allowed.contains(key) {
      raise Invalid("unrecognized reel field " + key)
    }
  }
  fields
}

///|
fn reel_text(
  fields : Map[String, Json],
  key : String,
) -> String raise McapError {
  guard fields.get(key) is Some(String(text)) else {
    raise Invalid("expected reel string " + key)
  }
  text
}

///|
fn reel_decimal(
  fields : Map[String, Json],
  key : String,
) -> UInt64 raise McapError {
  let value = reel_text(fields, key)
  if value.is_empty() || value.length() > 20 {
    raise Invalid("invalid reel timestamp or byte count")
  }
  for c in value {
    if c < '0' || c > '9' {
      raise Invalid("expected unsigned reel decimal " + key)
    }
  }
  parse_decimal(value)
}

///|
fn reel_optional_decimal(
  fields : Map[String, Json],
  key : String,
  fallback : UInt64,
) -> UInt64 raise McapError {
  if fields.contains(key) {
    reel_decimal(fields, key)
  } else {
    fallback
  }
}

///|
fn reel_flag(
  fields : Map[String, Json],
  key : String,
  fallback : Bool,
) -> Bool raise McapError {
  match fields.get(key) {
    None => fallback
    Some(True) => true
    Some(False) => false
    _ => raise Invalid("expected boolean reel " + key)
  }
}

///|
fn reel_array(
  fields : Map[String, Json],
  key : String,
) -> Array[Json] raise McapError {
  match fields.get(key) {
    None => []
    Some(Array(values)) => values
    _ => raise Invalid("expected reel array " + key)
  }
}

///|
fn reel_windows(
  fields : Map[String, Json],
) -> Array[ReelWindow] raise McapError {
  reel_array(fields, "windows").map(value => {
    let item = reel_object(value, ["id", "start", "end"])
    {
      id: reel_text(item, "id"),
      start: reel_decimal(item, "start"),
      end: reel_decimal(item, "end"),
    }
  })
}

///|
fn reel_clock(fields : Map[String, Json]) -> ReelClock raise McapError {
  match fields.get("max_gap_ns") {
    Some(Null) | None => Original
    _ => Packed(reel_decimal(fields, "max_gap_ns"))
  }
}

///|
fn reel_asset_specs(
  fields : Map[String, Json],
) -> Array[ReelAsset] raise McapError {
  reel_array(fields, "assets").map(value => {
    let item = reel_object(value, [
      "name", "media_type", "policy", "required", "max_age",
    ])
    let policy : ReelAttachmentPolicy = match reel_text(item, "policy") {
      "during" => InSections
      "latest" => CarryLatest
      _ => raise Invalid("unknown reel asset policy")
    }
    {
      name: reel_text(item, "name"),
      policy,
      media_type: if item.contains("media_type") {
        Some(reel_text(item, "media_type"))
      } else {
        None
      },
      required: reel_flag(item, "required", false),
      max_age: if item.contains("max_age") {
        Some(reel_decimal(item, "max_age"))
      } else {
        None
      },
    }
  })
}

///|
fn reel_limit_int(
  fields : Map[String, Json],
  key : String,
  fallback : Int32,
) -> Int32 raise McapError {
  let n = reel_optional_decimal(fields, key, fallback.to_uint64())
  if n > 2147483647UL {
    raise Invalid("reel limit exceeds Int32: " + key)
  }
  n.to_int()
}

///|
fn reel_limit_settings(value : Json) -> ReelLimits raise McapError {
  let fields = reel_object(value, [
    "messages", "message_bytes", "asset_bytes", "asset_records", "index_bytes", "auxiliary_bytes",
    "pending_bytes", "chunk_bytes", "compression", "summary_bytes", "declaration_bytes",
  ])
  let defaults = reel_limits()
  let compression : Compression = match fields.get("compression") {
    Some(String("zstd")) => Zstd
    Some(String("lz4")) => Lz4
    Some(String("none")) => Uncompressed
    None => defaults.writer.compression
    _ => raise Invalid("unknown reel compression")
  }
  let limits : ReelLimits = {
    ..defaults,
    messages: reel_optional_decimal(fields, "messages", defaults.messages),
    message_bytes: reel_optional_decimal(
      fields,
      "message_bytes",
      defaults.message_bytes,
    ),
    asset_bytes: reel_optional_decimal(
      fields,
      "asset_bytes",
      defaults.asset_bytes,
    ),
    max_asset_records: reel_limit_int(
      fields,
      "asset_records",
      defaults.max_asset_records,
    ),
    index_bytes: reel_limit_int(fields, "index_bytes", defaults.index_bytes),
    auxiliary_bytes: reel_limit_int(
      fields,
      "auxiliary_bytes",
      defaults.auxiliary_bytes,
    ),
    pending_bytes: reel_limit_int(
      fields,
      "pending_bytes",
      defaults.pending_bytes,
    ),
    declaration_bytes: reel_limit_int(
      fields,
      "declaration_bytes",
      defaults.declaration_bytes,
    ),
    writer: {
      ..defaults.writer,
      chunk_bytes: reel_limit_int(
        fields,
        "chunk_bytes",
        defaults.writer.chunk_bytes,
      ),
      summary_bytes: reel_limit_int(
        fields,
        "summary_bytes",
        defaults.writer.summary_bytes,
      ),
      compression,
    },
  }
  limits
}

///|
/// Strict, duplicate-key rejecting JSON. Clock and size fields are decimal
/// strings so that browser clients never round nanosecond boundaries.
pub fn decode_reel_recipe(
  bytes : Bytes,
) -> (ReelRecipe, ReelLimits) raise McapError {
  let value = parse_json_document(bytes, 1024 * 1024, 12)
  let fields = reel_object(value, [
    "windows", "topics", "assets", "max_gap_ns", "shift_publish", "keep_metadata",
    "require_messages", "limits",
  ])
  let recipe : ReelRecipe = {
    windows: reel_windows(fields),
    topics: reel_array(fields, "topics").map(value => {
      guard value is String(topic) else {
        raise Invalid("expected reel topic string")
      }
      topic
    }),
    assets: reel_asset_specs(fields),
    clock: reel_clock(fields),
    shift_publish: reel_flag(fields, "shift_publish", false),
    keep_metadata: reel_flag(fields, "keep_metadata", true),
    require_messages: reel_flag(fields, "require_messages", true),
  }
  let limits = match fields.get("limits") {
    Some(item) => reel_limit_settings(item)
    None => reel_limits()
  }
  recipe.validate(limits)
  ignore(reel_timeline(recipe.windows[:], clock=recipe.clock))
  (recipe, limits)
}

///|
/// Rebuild the timeline from its original labelled windows rather than
/// trusting redundant output offsets in an external file.
pub fn decode_reel_timeline(bytes : Bytes) -> ReelTimeline raise McapError {
  let value = parse_json_document(bytes, 8 * 1024 * 1024, 12)
  let fields = reel_object(value, ["version", "max_gap_ns", "windows"])
  guard fields.get("version") is Some(Number(1.0, ..)) else {
    raise Invalid("unsupported reel timeline version")
  }
  reel_timeline(reel_windows(fields)[:], clock=reel_clock(fields))
}

///|
pub fn read_reel_timeline(
  source : ReadSource,
  limits~ : Limits = reel_limits().input,
  declaration_bytes~ : Int32 = reel_limits().declaration_bytes,
  cancelled~ : () -> Bool = fn() { false },
) -> ReelTimeline raise McapError {
  let mut timeline = None
  ignore(
    scan_source_streaming(
      source,
      source_visitor(metadata=record => {
        if record.name == REEL_MARKER {
          if timeline is Some(_) {
            raise Invalid("ambiguous reel metadata")
          }
          for field in record.entries {
            let (key, value) = field
            if key == "timeline" {
              if timeline is Some(_) {
                raise Invalid("duplicate reel timeline")
              }
              timeline = Some(decode_reel_timeline(@utf8.encode(value[:])))
            }
          }
          if timeline is None {
            raise Invalid("reel metadata has no timeline")
          }
        }
      }),
      attachment_ref=fn(_) { () },
      declaration_bytes~,
      limits~,
      cancelled~,
    ),
  )
  guard timeline is Some(result) else {
    raise Invalid("recording has no reel timeline")
  }
  result
}
