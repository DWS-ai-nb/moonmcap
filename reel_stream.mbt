///|
pub struct ReelSectionStats {
  section : Int32
  messages : UInt64
  payload_bytes : UInt64
  first_time : UInt64?
  last_time : UInt64?
}

///|
pub struct ReelReport {
  messages : UInt64
  payload_bytes : UInt64
  attachments : Int32
  asset_bytes : UInt64
  checksums_verified : Int32
  metadata : Int32
  sections : Array[ReelSectionStats]
  output_bytes : UInt64
  peak_chunk_bytes : Int32
}

///|
fn reel_optional_time(value : UInt64?) -> Json {
  match value {
    Some(t) => Json::string(t.to_string())
    None => Json::null()
  }
}

///|
pub fn ReelReport::json(self : ReelReport) -> Json {
  {
    "messages": self.messages.to_string(),
    "payload_bytes": self.payload_bytes.to_string(),
    "attachments": self.attachments,
    "asset_bytes": self.asset_bytes.to_string(),
    "source_crcs_verified": self.checksums_verified,
    "metadata": self.metadata,
    "output_bytes": self.output_bytes.to_string(),
    "peak_chunk_bytes": self.peak_chunk_bytes,
    "sections": self.sections.map(fn(s) -> Json {
      {
        "section": s.section,
        "messages": s.messages.to_string(),
        "payload_bytes": s.payload_bytes.to_string(),
        "first_time": reel_optional_time(s.first_time),
        "last_time": reel_optional_time(s.last_time),
      }
    }),
  }
}

///|
pub fn ReelPlan::describe(self : ReelPlan) -> Json {
  {
    "timeline": self.timeline.json(),
    "source_size": self.source_size.to_string(),
    "dropped_ns": self.timeline.dropped_ns.to_string(),
    "topics": self.recipe.topics.map(t => Json::string(t)),
    "metadata_records": self.metadata.length(),
    "metadata_bytes": self.metadata_bytes,
    "asset_bytes": self.asset_bytes.to_string(),
    "shift_publish": self.recipe.shift_publish,
    "segments": self.timeline.sections.map(fn(s) -> Json {
      {
        "start": s.start.to_string(),
        "end": s.end.to_string(),
        "output_start": s.output_start.to_string(),
        "output_end": s.output_end.to_string(),
      }
    }),
    "assets": self.copies.map(fn(copy) -> Json {
      let a = copy.usage
      {
        "name": a.original.name,
        "media_type": a.original.media_type,
        "source_offset": a.original.offset.to_string(),
        "source_time": a.original.log_time.to_string(),
        "output_time": a.output_time.to_string(),
        "data_size": a.original.data_size.to_string(),
        "carried": a.carried,
        "section": a.section,
      }
    }),
  }
}

///|
fn ReelPlan::marker(self : ReelPlan) -> Metadata raise McapError {
  let metadata : Metadata = {
    name: REEL_MARKER,
    entries: [
      ("timeline", self.timeline.json().stringify()),
      ("source_size", self.source_size.to_string()),
      (
        "topic_filter",
        Json::array(self.recipe.topics.map(t => Json::string(t))).stringify(),
      ),
      (
        "publish_clock",
        if self.recipe.shift_publish {
          "shifted"
        } else {
          "original"
        },
      ),
      ("creation_clock", "original"),
    ],
  }
  let cost = encode_metadata(metadata).length()
  if cost > self.limits.input.max_record_bytes ||
    cost > self.limits.auxiliary_bytes - self.metadata_bytes {
    raise Invalid("reel provenance exceeds metadata budget")
  }
  metadata
}

///|
fn ReelSection::map_message(
  self : ReelSection,
  input : Message,
  shift_publish : Bool,
) -> Message raise McapError {
  let delta = self.start - self.output_start
  if delta == 0UL {
    return input
  }
  let publish_time = if shift_publish {
    if input.publish_time < delta {
      raise Invalid("reel publish time underflows; use original publish clock")
    }
    input.publish_time - delta
  } else {
    input.publish_time
  }
  { ..input, log_time: input.log_time - delta, publish_time, }
}

///|
fn ReelPlan::walk(
  self : ReelPlan,
  on_message : (Int32, Message) -> Unit raise McapError,
  cancelled : () -> Bool,
) -> ReelReport raise McapError {
  let stats : Array[ReelSectionStats] = []
  let mut total = 0UL
  let mut bytes = 0UL
  for i, segment in self.timeline.sections {
    check_range_cancel(cancelled)
    let stream = self.provider.stream(
      query={
        ..all_query(),
        topics: self.recipe.topics,
        start_time: segment.start,
        end_time: segment.end,
        limit: 2147483647,
      },
      pending_bytes=self.limits.pending_bytes,
    )
    defer stream.cancel()
    let begin = total
    let before = bytes
    let mut first = None
    let mut last = None
    while stream.next() is Some(item) {
      check_range_cancel(cancelled)
      if item.log_time < segment.start || item.log_time > segment.end {
        raise Invalid("reel query returned a message outside its section")
      }
      let message = segment.map_message(item, self.recipe.shift_publish)
      if last is Some(t) && message.log_time < t {
        raise Invalid("reel input not in playback order")
      }
      if message.data.length() > self.limits.writer.chunk_bytes - 31 {
        raise Invalid("selected message exceeds output chunk budget")
      }
      let length = message.data.length().to_uint64()
      if total >= self.limits.messages ||
        length > self.limits.message_bytes - bytes {
        raise Invalid("reel message count or payload budget exceeded")
      }
      if first is None {
        first = Some(message.log_time)
      }
      last = Some(message.log_time)
      on_message(i, message)
      check_range_cancel(cancelled)
      total += 1UL
      bytes += length
    }
    if self.recipe.require_messages && begin == total {
      raise Invalid("empty reel section \{i}")
    }
    stats.push({
      section: i,
      messages: total - begin,
      payload_bytes: bytes - before,
      first_time: first,
      last_time: last,
    })
  }
  {
    messages: total,
    payload_bytes: bytes,
    attachments: self.copies.length(),
    asset_bytes: self.asset_bytes,
    checksums_verified: 0,
    metadata: self.metadata.length() + 1,
    sections: stats,
    output_bytes: 0UL,
    peak_chunk_bytes: 0,
  }
}

///|
/// Read the selection without opening a destination. Optional attachment
/// verification streams each chosen payload and checks its original CRC.
pub fn ReelPlan::preview(
  self : ReelPlan,
  verify_assets~ : Bool = false,
  cancelled~ : () -> Bool = fn() { false },
) -> ReelReport raise McapError {
  self.check_source(cancelled)
  ignore(self.marker())
  let totals = self.walk(fn(_, _) { () }, cancelled)
  let mut checked = 0
  if verify_assets {
    for item in self.copies {
      let check = item.attachment.verify_payload(
        limits=self.limits.input,
        cancelled~,
      )
      if check.crc_verified {
        checked += 1
      }
    }
  }
  self.check_source(cancelled)
  { ..totals, checksums_verified: checked, }
}

///|
/// Render only to a fresh transaction. On failure the caller must discard
/// the private prefix. The creation time is a sensor clock, never a playhead.
pub fn ReelPlan::write(
  self : ReelPlan,
  sink : WriteSink,
  cancelled~ : () -> Bool = fn() { false },
) -> ReelReport raise McapError {
  self.check_source(cancelled)
  if sink.position() != 0UL {
    raise Invalid("reel needs an empty sink")
  }
  let marker = self.marker()
  let declarations = self.provider.declaration_log()
  let writer = new_stream_writer(
    sink,
    profile=declarations.header.profile,
    options=self.limits.writer,
    limits=self.limits.input,
  )
  defer writer.cancel()
  for schema in declarations.schemas {
    writer.add_schema(schema)
  }
  for channel in declarations.channels {
    writer.add_channel(channel)
  }
  let totals = self.walk((_, message) => writer.append(message), cancelled)
  for record in self.metadata {
    check_range_cancel(cancelled)
    writer.add_metadata(record)
  }
  writer.add_metadata(marker)
  let mut checked = 0
  for item in self.copies {
    check_range_cancel(cancelled)
    let usage = item.usage
    let attachment = item.attachment.recheck(self.limits.input)
    writer.write_attachment(
      { ..usage.original, log_time: usage.output_time, },
      consume => {
        let (_, has_crc) = attachment.transfer(consume, cancelled)
        if has_crc {
          checked += 1
        }
      },
    )
  }
  self.check_source(cancelled)
  let report = writer.finish()
  self.check_source(cancelled)
  {
    ..totals,
    checksums_verified: checked,
    output_bytes: report.bytes_written,
    peak_chunk_bytes: report.peak_buffered_bytes,
  }
}

///|
pub struct ReelVerification {
  messages : UInt64
  payload_bytes : UInt64
  assets : Int32
  asset_bytes : UInt64
  attachment_checksums : Int32
  metadata : Int32
  input_payload_windows : UInt64
  output_bytes : UInt64
}

///|
pub fn ReelVerification::json(self : ReelVerification) -> Json {
  {
    "messages": self.messages.to_string(),
    "payload_bytes": self.payload_bytes.to_string(),
    "attachments": self.assets,
    "asset_bytes": self.asset_bytes.to_string(),
    "attachment_crcs": self.attachment_checksums,
    "metadata": self.metadata,
    "compared_windows": self.input_payload_windows.to_string(),
    "output_bytes": self.output_bytes.to_string(),
  }
}

///|
fn ReelCopy::compare(
  self : ReelCopy,
  actual : AttachmentRef,
  cancelled : () -> Bool,
) -> (UInt64, Bool) raise McapError {
  let info = actual.info()
  let expected = self.usage.original
  if info.name != expected.name ||
    info.media_type != expected.media_type ||
    info.log_time != self.usage.output_time ||
    info.create_time != expected.create_time ||
    info.data_size != expected.data_size {
    raise Invalid("reel attachment descriptor mismatch")
  }
  let mut offset = 0UL
  let mut windows = 0UL
  let (_, checksum) = actual.transfer(
    bytes => {
      let input = self.attachment.source.read_exact(
        reel_add(self.attachment.payload_at, offset, "payload offset"),
        bytes.length(),
      )
      check_range_cancel(cancelled)
      if bytes != input {
        raise Invalid("reel attachment mismatch at payload offset \{offset}")
      }
      offset += bytes.length().to_uint64()
      windows += 1UL
    },
    cancelled,
  )
  if offset != expected.data_size {
    raise Invalid("short reel attachment")
  }
  (windows, checksum)
}

///|
/// Compare the complete emitted sequence with a fresh walk of the source.
/// Verify attachment index coverage independently of the physical records.
pub fn ReelPlan::verify(
  self : ReelPlan,
  output : ReadSource,
  cancelled~ : () -> Bool = fn() { false },
) -> ReelVerification raise McapError {
  self.check_source(cancelled)
  let reader = open_reader(
    output,
    limits=self.limits.input,
    cache_bytes=0,
    fallback_bytes=0,
    summary_bytes=self.limits.writer.summary_bytes,
  )
  let catalog = reader.attachment_catalog(
    descriptor_bytes=self.limits.auxiliary_bytes,
    summary_bytes=self.limits.writer.summary_bytes,
    // Read the actual summary index, then reconcile offsets during the physical scan below.
    verify_coverage=false,
    cancelled~,
  )
  if catalog.info().records != self.copies.length() ||
    (!self.copies.is_empty() && !catalog.info().used_index) {
    raise Invalid("reel attachment index missing or inconsistent")
  }
  let actual = open_clip_source(
    output,
    limits=self.limits.input,
    index_bytes=self.limits.index_bytes,
    declaration_bytes=self.limits.writer.summary_bytes,
    cancelled~,
  )
  let expected = self.provider.declaration_log()
  let decoded = actual.declaration_log()
  if decoded.header.profile != expected.header.profile ||
    decoded.schemas != expected.schemas ||
    decoded.channels != expected.channels {
    raise Invalid("reel profile or declarations mismatch")
  }
  let stream = actual.stream(
    query={ ..all_query(), limit: 2147483647, },
    pending_bytes=self.limits.pending_bytes,
  )
  defer stream.cancel()
  let mut number = 0UL
  let counts = self.walk(
    (_, message) => {
      guard stream.next() is Some(found) else {
        raise Invalid("missing reel message \{number}")
      }
      if found != message {
        raise Invalid("reel message mismatch at \{number}")
      }
      number += 1UL
    },
    cancelled,
  )
  if stream.next() is Some(_) {
    raise Invalid("unexpected extra reel message")
  }
  let marker = self.marker()
  let mut meta = 0
  let mut assets = 0
  let mut checksums = 0
  let mut windows = 0UL
  ignore(
    scan_source_streaming(
      output,
      source_visitor(metadata=record => {
        if meta > self.metadata.length() {
          raise Invalid("unexpected extra reel metadata")
        }
        let wanted = if meta == self.metadata.length() {
          marker
        } else {
          self.metadata[meta]
        }
        if record != wanted {
          raise Invalid("reel metadata mismatch at \{meta}")
        }
        meta += 1
      }),
      attachment_ref=attachment => {
        if assets >= self.copies.length() ||
          catalog.find(attachment.info().offset) is None {
          raise Invalid("unindexed or extra reel attachment")
        }
        let (read, checked) = self.copies[assets].compare(attachment, cancelled)
        windows = reel_add(windows, read, "comparison count")
        if checked {
          checksums += 1
        }
        assets += 1
      },
      limits=self.limits.input,
      declaration_bytes=self.limits.writer.summary_bytes,
      cancelled~,
    ),
  )
  if meta != self.metadata.length() + 1 || assets != self.copies.length() {
    raise Invalid("incomplete reel metadata or attachment set")
  }
  self.check_source(cancelled)
  {
    messages: counts.messages,
    payload_bytes: counts.payload_bytes,
    assets,
    asset_bytes: self.asset_bytes,
    attachment_checksums: checksums,
    metadata: meta,
    input_payload_windows: windows,
    output_bytes: output.size(),
  }
}
