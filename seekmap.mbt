///|
/// Bounds are independent. The directory budget covers the encoded sparse map
/// including its channel and schema definitions, not the recording payload.
pub(all) struct SeekMapOptions {
  limits : Limits
  flat_messages : Int32
  max_blocks : Int32
  max_index_bytes : Int32
  declaration_bytes : Int32
  summary_bytes : Int32
}

///|
pub fn seek_map_options() -> SeekMapOptions {
  {
    limits: default_limits(),
    flat_messages: 128,
    max_blocks: 100000,
    max_index_bytes: 32 * 1024 * 1024,
    declaration_bytes: 8 * 1024 * 1024,
    summary_bytes: 8 * 1024 * 1024,
  }
}

///|
fn SeekMapOptions::check(self : SeekMapOptions) -> Unit raise McapError {
  validate_log(empty_log(), limits=self.limits)
  if self.flat_messages < 1 ||
    self.flat_messages > 65536 ||
    self.max_blocks < 1 ||
    self.max_index_bytes < 128 ||
    self.max_index_bytes > 536870912 ||
    self.declaration_bytes < 0 ||
    self.summary_bytes < 0 {
    raise Invalid("invalid sparse seek map budgets")
  }
}

///|
priv struct SeekBand {
  channel : Int32
  first : UInt64
  last : UInt64
  count : Int32
}

///|
priv struct SeekBlock {
  offset : UInt64
  end : UInt64
  chunk : Bool
  ordinal : Int32
  count : Int32
  bands : Array[SeekBand]
  checksum : UInt32
}

///|
/// The source and its revision callback must refer to the same immutable
/// representation. A revision must change when any recording byte changes.
pub struct SeekMap {
  priv source : ReadSource
  priv options : SeekMapOptions
  priv generation : String
  priv revision : () -> String raise McapError
  priv declarations : Log
  priv names : Map[Int32, String]
  priv blocks : Array[SeekBlock]
  priv total : Int32
  priv attachment_bytes : UInt64
  priv directory : Bytes
}

///|
pub(all) struct SeekMapStats {
  messages : Int32
  blocks : Int32
  chunk_blocks : Int32
  bands : Int32
  first_time : UInt64?
  last_time : UInt64?
  recording_bytes : UInt64
  skipped_attachment_record_bytes : UInt64
  index_bytes : Int32
}

///|
pub fn SeekMap::stats(self : SeekMap) -> SeekMapStats {
  let mut chunks = 0
  let mut bands = 0
  let mut first = 18446744073709551615UL
  let mut last = 0UL
  for block in self.blocks {
    if block.chunk {
      chunks += 1
    }
    bands += block.bands.length()
    for band in block.bands {
      first = if first < band.first { first } else { band.first }
      last = if last > band.last { last } else { band.last }
    }
  }
  {
    messages: self.total,
    blocks: self.blocks.length(),
    chunk_blocks: chunks,
    bands,
    first_time: if self.total == 0 {
      None
    } else {
      Some(first)
    },
    last_time: if self.total == 0 {
      None
    } else {
      Some(last)
    },
    recording_bytes: self.source.size,
    skipped_attachment_record_bytes: self.attachment_bytes,
    index_bytes: self.directory.length(),
  }
}

///|
pub fn SeekMap::declaration_log(self : SeekMap) -> Log {
  copy_log(self.declarations)
}

///|
pub fn SeekMap::encode(self : SeekMap) -> Bytes {
  self.directory
}

///|
fn SeekMap::check_revision(self : SeekMap) -> Unit raise McapError {
  if (self.revision)() != self.generation {
    raise Invalid("sparse seek source revision changed")
  }
}

///|
fn seek_generation(
  revision : () -> String raise McapError,
) -> String raise McapError {
  let generation = revision()
  if generation.is_empty() ||
    generation.length() > 1024 ||
    @utf8.encode(generation[:]).length() > 1024 {
    raise Invalid(
      "sparse seek requires a nonempty source revision up to 1024 bytes",
    )
  }
  generation
}

///|
priv struct SeekAccumulator {
  channels : Map[Int32, Int32]
  bands : Array[SeekBand]
  mut first_offset : UInt64
  mut end : UInt64
  mut count : Int32
  mut crc : UInt32
}

///|
fn seek_accumulator() -> SeekAccumulator {
  {
    channels: Map([]),
    bands: [],
    first_offset: 0UL,
    end: 0UL,
    count: 0,
    crc: 0U,
  }
}

///|
fn SeekAccumulator::observe(
  self : SeekAccumulator,
  channel : Int32,
  time : UInt64,
) -> Unit {
  match self.channels.get(channel) {
    None => {
      self.channels[channel] = self.bands.length()
      self.bands.push({ channel, first: time, last: time, count: 1, })
    }
    Some(index) => {
      let b = self.bands[index]
      self.bands[index] = {
        channel,
        first: if b.first < time {
          b.first
        } else {
          time
        },
        last: if b.last > time {
          b.last
        } else {
          time
        },
        count: b.count + 1,
      }
    }
  }
  self.count += 1
}

///|
priv struct SeekBuilder {
  options : SeekMapOptions
  declarations : Log
  names : Map[Int32, String]
  blocks : Array[SeekBlock]
  mut pending : SeekAccumulator
  mut directory_cost : Int32
  mut declaration_cost : Int32
  mut counted : Int32
  mut total : Int32
  mut attachments : UInt64
}

///|
fn SeekBuilder::record(self : SeekBuilder) -> Unit raise McapError {
  if self.counted >= self.options.limits.max_records {
    raise Invalid("sparse seek scan record budget exceeded")
  }
  self.counted += 1
}

///|
fn SeekBuilder::ingest_declaration(
  self : SeekBuilder,
  opcode : Byte,
  bytes : Bytes,
) -> Unit raise McapError {
  let limits = self.options.limits
  let log = self.declarations
  let added = match opcode {
    0x03 => {
      let count = log.schemas.length()
      add_schema(log, decode_schema(bytes, limits~))
      count != log.schemas.length()
    }
    0x04 => {
      let count = log.channels.length()
      let channel = decode_channel(bytes, limits~)
      add_channel(log, channel)
      self.names[channel.id] = channel.topic
      count != log.channels.length()
    }
    _ => raise Invalid("unexpected sparse seek declaration type")
  }
  if added {
    if bytes.length() > self.options.declaration_bytes - self.declaration_cost {
      raise Invalid("sparse seek declaration budget exceeded")
    }
    self.declaration_cost += bytes.length()
  }
}

///|
fn SeekBuilder::message(
  self : SeekBuilder,
  header : Bytes,
) -> Unit raise McapError {
  let message = decode_message(header, limits=self.options.limits)
  if !self.names.contains(message.channel_id) {
    raise Invalid("sparse seek Message without preceding Channel")
  }
  self.pending.observe(message.channel_id, message.log_time)
}

///|
fn SeekBuilder::flush(self : SeekBuilder, chunk : Bool) -> Unit raise McapError {
  let block = self.pending
  self.pending = seek_accumulator()
  if block.count == 0 {
    return
  }
  if self.blocks.length() >= self.options.max_blocks {
    raise Invalid("sparse seek block limit exceeded")
  }
  // One block stores two byte offsets, a tag, a CRC and a band count.
  // Each band stores one channel id, two times and a message count.
  let cost = 25 + block.bands.length() * 22
  if cost > self.options.max_index_bytes - self.directory_cost {
    raise Invalid("sparse seek directory budget exceeded")
  }
  self.directory_cost += cost
  self.blocks.push({
    offset: block.first_offset,
    end: block.end,
    chunk,
    ordinal: self.total,
    count: block.count,
    bands: block.bands,
    checksum: block.crc,
  })
  self.total += block.count
}

///|
fn SeekBuilder::accept(
  self : SeekBuilder,
  source : ReadSource,
  span : RecordSpan,
  cancelled : () -> Bool,
) -> Unit raise McapError {
  self.record()
  let limits = self.options.limits
  if span.opcode != 0x05 && self.pending.count > 0 {
    self.flush(false)
  }
  match span.opcode {
    0x03 | 0x04 =>
      self.ingest_declaration(span.opcode, source.read_body(span, limits))
    0x05 => {
      // A direct Message can be located without reading its payload.
      if span.length < 22UL || span.length > limits.max_record_bytes.to_uint64() {
        raise Invalid("invalid direct Message length in sparse seek scan")
      }
      let header = source.read_exact(span.offset + 9UL, 22)
      check_range_cancel(cancelled)
      let group = self.pending
      if group.count == 0 {
        group.first_offset = span.offset
      }
      group.crc = crc32_extend(crc32_extend(group.crc, span.prefix), header)
      group.end = span.next
      self.message(header)
      if group.count == self.options.flat_messages {
        self.flush(false)
      }
    }
    0x06 => {
      let body = source.read_body(span, limits)
      check_range_cancel(cancelled)
      let decoded = decode_chunk(body, limits~)
      self.pending.first_offset = span.offset
      self.pending.end = span.next
      self.pending.crc = crc32(body)
      for record in decoded.records {
        check_range_cancel(cancelled)
        self.record()
        match record.opcode {
          0x03 | 0x04 => self.ingest_declaration(record.opcode, record.body)
          0x05 => {
            if record.body.length() < 22 {
              raise Invalid("truncated Message inside sparse seek Chunk")
            }
            self.message(record.body[:22].to_owned())
          }
          _ => ()
        }
      }
      self.flush(true)
    }
    0x09 => self.attachments += span.next - span.offset
    _ => ()
  }
}

///|
/// Scan once, grouping consecutive direct Messages and keeping each nonempty
/// Chunk atomic. Attachment bodies and flat payloads are never materialized.
/// This is a selective operation, not validation of the entire data-section CRC.
pub fn build_seek_map(
  source : ReadSource,
  revision : () -> String raise McapError,
  options~ : SeekMapOptions = seek_map_options(),
  cancelled~ : () -> Bool = fn() { false },
) -> SeekMap raise McapError {
  options.check()
  check_range_cancel(cancelled)
  let generation = seek_generation(revision)
  let reader = open_reader(
    source,
    limits=options.limits,
    cache_bytes=0,
    summary_bytes=options.summary_bytes,
    fallback_bytes=0,
  )
  let state : SeekBuilder = {
    options,
    declarations: { ..empty_log(), header: reader.declarations.header, },
    names: Map([]),
    blocks: [],
    pending: seek_accumulator(),
    directory_cost: 0,
    declaration_cost: 0,
    counted: 0,
    total: 0,
    attachments: 0UL,
  }
  reader.visit_data_spans(
    span => {
      state.accept(source, span, cancelled)
      true
    },
    cancelled,
  )
  state.flush(false)
  let directory = state.serialize(source.size, generation, cancelled)
  let result : SeekMap = {
    source,
    options,
    generation,
    revision,
    declarations: state.declarations,
    names: state.names,
    blocks: state.blocks,
    total: state.total,
    attachment_bytes: state.attachments,
    directory,
  }
  result.check_revision()
  check_range_cancel(cancelled)
  result
}
