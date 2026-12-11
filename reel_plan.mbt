///|
/// Include every version recorded in the selected sections. CarryLatest also
/// includes the version active at the start of a section, even from a gap.
pub(all) enum ReelAttachmentPolicy {
  InSections
  CarryLatest
}

///|
pub(all) struct ReelAsset {
  name : String
  media_type : String?
  policy : ReelAttachmentPolicy
  required : Bool
  max_age : UInt64?
}

///|
pub(all) struct ReelRecipe {
  windows : Array[ReelWindow]
  topics : Array[String]
  assets : Array[ReelAsset]
  clock : ReelClock
  keep_metadata : Bool
  require_messages : Bool
  shift_publish : Bool
}

///|
pub fn reel_recipe(windows : Array[ReelWindow]) -> ReelRecipe {
  {
    windows,
    topics: [],
    assets: [],
    clock: Original,
    keep_metadata: true,
    require_messages: true,
    shift_publish: false,
  }
}

///|
/// Metadata budgets are encoded byte costs; they do not estimate heap use.
pub(all) struct ReelLimits {
  input : Limits
  index_bytes : Int32
  declaration_bytes : Int32
  auxiliary_bytes : Int32
  max_asset_records : Int32
  asset_bytes : UInt64
  pending_bytes : Int32
  message_bytes : UInt64
  messages : UInt64
  writer : StreamOptions
}

///|
pub fn reel_limits() -> ReelLimits {
  {
    input: { ..default_limits(), max_records: 30000000, },
    index_bytes: 32 * 1024 * 1024,
    declaration_bytes: 8 * 1024 * 1024,
    auxiliary_bytes: 8 * 1024 * 1024,
    max_asset_records: 65536,
    asset_bytes: 107374182400UL,
    pending_bytes: 64 * 1024 * 1024,
    message_bytes: 107374182400UL,
    messages: 10000000UL,
    writer: stream_options(),
  }
}

///|
pub struct ReelAssetUse {
  original : AttachmentIndex
  output_time : UInt64
  section : Int32
  carried : Bool
}

///|
priv struct ReelCopy {
  attachment : AttachmentRef
  usage : ReelAssetUse
}

///|
pub struct ReelPlan {
  timeline : ReelTimeline
  source_size : UInt64
  asset_bytes : UInt64
  metadata_bytes : Int32
  priv copies : Array[ReelCopy]
  priv metadata : Array[Metadata]
  priv provider : QuerySource
  priv limits : ReelLimits
  priv recipe : ReelRecipe
  priv version : String
  priv revision : () -> String raise McapError
}

///|
fn ReelRecipe::validate(
  self : ReelRecipe,
  limits : ReelLimits,
) -> Unit raise McapError {
  if limits.index_bytes < 0 ||
    limits.declaration_bytes < 1 ||
    limits.auxiliary_bytes < 1 ||
    limits.max_asset_records < 0 ||
    limits.pending_bytes < 1 ||
    limits.messages == 0UL ||
    limits.input.max_records < 1 ||
    limits.input.max_record_bytes <= 128 ||
    limits.writer.chunk_messages < 1 ||
    limits.writer.summary_bytes < 0 ||
    limits.writer.chunk_bytes > limits.input.max_decompressed_bytes ||
    limits.writer.chunk_bytes < 31 ||
    limits.writer.chunk_bytes > limits.input.max_record_bytes - 128 {
    raise Invalid("invalid reel resource limits")
  }
  if self.topics.length() > 1024 || self.assets.length() > 128 {
    raise Invalid("too many reel selectors")
  }
  let topics : Map[String, Bool] = Map([])
  for topic in self.topics {
    reel_name(topic, "topic")
    if topics.contains(topic) {
      raise Invalid("duplicate reel topic " + topic)
    }
    topics[topic] = true
  }
  for i, rule in self.assets {
    reel_name(rule.name, "attachment name")
    if rule.media_type is Some(media) {
      reel_name(media, "media type")
    }
    if rule.max_age is Some(_) && rule.policy is InSections {
      raise Invalid("max_age only applies to carried attachments")
    }
    for j in 0..<i {
      let previous = self.assets[j]
      if previous.name == rule.name &&
        (
          previous.media_type is None ||
          rule.media_type is None ||
          previous.media_type == rule.media_type
        ) {
        raise Invalid("overlapping reel attachment selectors: " + rule.name)
      }
    }
  }
}

///|
fn ReelRecipe::rule_for(self : ReelRecipe, info : AttachmentIndex) -> Int32? {
  for i, rule in self.assets {
    if rule.name == info.name &&
      (rule.media_type is None || rule.media_type == Some(info.media_type)) {
      return Some(i)
    }
  }
  None
}

///|
/// Each rule owns a disjoint set of source offsets. Within a rule, equal
/// timestamps are resolved by physical order. A source record copied in
/// one section stays active until superseded; it is never duplicated.
fn reel_assets(
  timeline : ReelTimeline,
  recipe : ReelRecipe,
  groups : Array[Array[AttachmentRef]],
  limits : ReelLimits,
  cancelled : () -> Bool,
) -> (Array[ReelCopy], UInt64) raise McapError {
  let copies : Array[ReelCopy] = []
  let mut bytes = 0UL
  let emitted : Map[UInt64, Bool] = Map([])
  fn add(
    attachment : AttachmentRef,
    section : Int32,
    output_time : UInt64,
    carried : Bool,
  ) -> Unit raise McapError {
    let original = attachment.info()
    if emitted.contains(original.offset) {
      return
    }
    if original.data_size > limits.asset_bytes - bytes {
      raise Invalid("reel attachment payload budget exceeded")
    }
    bytes += original.data_size
    emitted[original.offset] = true
    copies.push({
      attachment,
      usage: { original, output_time, section, carried, },
    })
  }
  for r, rule in recipe.assets {
    let group = groups[r]
    group.sort_by((a, b) => {
      let by_time = a.info().log_time.compare(b.info().log_time)
      if by_time != 0 {
        by_time
      } else {
        a.info().offset.compare(b.info().offset)
      }
    })
    let mut cursor = 0
    for s, segment in timeline.sections {
      check_range_cancel(cancelled)
      while cursor < group.length() &&
            group[cursor].info().log_time < segment.start {
        cursor += 1
      }
      let at_start = cursor < group.length() &&
        group[cursor].info().log_time == segment.start
      let mut satisfied = false
      if rule.policy is CarryLatest {
        if at_start {
          satisfied = true
        } else if cursor > 0 {
          let prior = group[cursor - 1]
          let age = segment.start - prior.info().log_time
          if !(rule.max_age is Some(maximum) && age > maximum) {
            let at = match timeline.clock {
              Original => prior.info().log_time
              Packed(_) => segment.output_start
            }
            add(prior, s, at, true)
            satisfied = true
          }
        }
      }
      while cursor < group.length() &&
            group[cursor].info().log_time <= segment.end {
        let entry = group[cursor]
        add(
          entry,
          s,
          segment.output_start + (entry.info().log_time - segment.start),
          false,
        )
        if rule.policy is InSections {
          satisfied = true
        }
        cursor += 1
      }
      if rule.required && !satisfied {
        raise Invalid(
          "missing required reel asset \{rule.name} in section \{s}",
        )
      }
    }
  }
  copies.sort_by((a, b) => {
    let order = a.usage.output_time.compare(b.usage.output_time)
    if order == 0 {
      a.usage.original.offset.compare(b.usage.original.offset)
    } else {
      order
    }
  })
  (copies, bytes)
}

///|
const REEL_MARKER : String = "moonmcap.reel.v1"

///|
/// Build an edit plan against one stable recording. revision is optional for
/// immutable memory. File hosts should return an identity that changes on edits.
pub fn plan_reel(
  source : ReadSource,
  recipe : ReelRecipe,
  limits~ : ReelLimits = reel_limits(),
  revision~ : () -> String raise McapError = fn() { "" },
  cancelled~ : () -> Bool = fn() { false },
) -> ReelPlan raise McapError {
  check_range_cancel(cancelled)
  recipe.validate(limits)
  let timeline = reel_timeline(recipe.windows[:], clock=recipe.clock)
  let version = revision()
  if version.length() > 4096 {
    raise Invalid("reel source identity too long")
  }
  let provider = open_clip_source(
    source,
    limits=limits.input,
    index_bytes=limits.index_bytes,
    declaration_bytes=limits.declaration_bytes,
    cancelled~,
  )
  let declared : Map[String, Bool] = Map([])
  for channel in provider.declaration_log().channels {
    declared[channel.topic] = true
  }
  for topic in recipe.topics {
    if !declared.contains(topic) {
      raise Invalid("unknown reel topic " + topic)
    }
  }
  let metadata : Array[Metadata] = []
  let groups : Array[Array[AttachmentRef]] = recipe.assets.map(_ => [])
  let mut consumed = 0
  let mut records = 0
  let mut metadata_bytes = 0
  fn reserve(length : Int32) -> Unit raise McapError {
    if length < 0 || length > limits.auxiliary_bytes - consumed {
      raise Invalid("reel auxiliary descriptor budget exceeded")
    }
    consumed += length
  }
  if recipe.keep_metadata || !recipe.assets.is_empty() {
    ignore(
      scan_source_streaming(
        source,
        source_visitor(metadata=m => {
          if recipe.keep_metadata && m.name != REEL_MARKER {
            let length = encode_metadata(m).length() + 9
            reserve(length)
            metadata_bytes += length
            metadata.push(m)
          }
        }),
        limits=limits.input,
        declaration_bytes=limits.declaration_bytes,
        cancelled~,
        attachment_ref=attachment => {
          let info = attachment.info()
          if recipe.rule_for(info) is Some(i) {
            if records >= limits.max_asset_records {
              raise Invalid("reel asset record budget exceeded")
            }
            reserve(encode_attachment_index(info).length() + 9)
            groups[i].push(attachment)
            records += 1
          }
        },
      ),
    )
  }
  let (copies, asset_bytes) = reel_assets(
    timeline, recipe, groups, limits, cancelled,
  )
  let stored = {
    ..recipe,
    topics: recipe.topics.copy(),
    windows: recipe.windows.copy(),
    assets: recipe.assets.copy(),
  }
  let plan : ReelPlan = {
    timeline,
    asset_bytes,
    metadata_bytes,
    copies,
    provider,
    metadata,
    limits,
    recipe: stored,
    revision,
    version,
    source_size: source.size(),
  }
  plan.check_source(cancelled)
  plan
}

///|
fn ReelPlan::check_source(
  self : ReelPlan,
  cancelled : () -> Bool,
) -> Unit raise McapError {
  check_range_cancel(cancelled)
  if (self.revision)() != self.version {
    raise Invalid("reel source changed during editing")
  }
  check_range_cancel(cancelled)
}

///|
pub fn ReelPlan::assets(self : ReelPlan) -> Array[ReelAssetUse] {
  self.copies.map(item => item.usage)
}
