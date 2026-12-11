///|
/// All envelope lengths are little endian. CRC is mandatory here: an encoded
/// zero is checked, unlike an omitted checksum in an MCAP record.
fn seek_seal(out : @buffer.Buffer) -> Bytes {
  let content = out.to_bytes()
  content + crc32(content).mcap_le_bytes()
}

///|
fn seek_payload(
  bytes : Bytes,
  magic_bytes : Bytes,
  maximum : Int32,
  limits : Limits,
) -> Cursor raise McapError {
  let end = bytes.length() - 4
  if end < magic_bytes.length() ||
    bytes.length() > maximum ||
    bytes[:magic_bytes.length()].to_owned() != magic_bytes {
    raise Invalid("invalid sparse seek envelope or size")
  }
  let expected = cursor(bytes[end:].to_owned(), limits).u32()
  let data = bytes[:end].to_owned()
  if crc32(data) != expected {
    raise Invalid("sparse seek checksum mismatch")
  }
  { data, pos: magic_bytes.length(), limits, }
}

///|
fn seek_put_count(out : @buffer.Buffer, count : Int32) -> Unit {
  out.write_uint_le(count.reinterpret_as_uint())
}

///|
fn seek_get_count(
  input : Cursor,
  upper : Int32,
  label : String,
) -> Int32 raise McapError {
  bounded_length(input.u32().to_uint64(), upper, label)
}

///|
fn SeekBuilder::serialize(
  self : SeekBuilder,
  size : UInt64,
  revision : String,
  cancelled : () -> Bool,
) -> Bytes raise McapError {
  let out = @buffer.Buffer::Buffer()
  out.write_bytesview(b"MSK1\r\n\x00\x01"[:])
  out.write_uint64_le(size)
  put_text(out, revision)
  out.write_uint64_le(self.attachments)
  seek_put_count(out, self.options.flat_messages)
  let log = self.declarations
  seek_put_count(out, log.schemas.length())
  seek_put_count(out, log.channels.length())
  seek_put_count(out, self.blocks.length())
  // Each schema and channel has a four-byte length prefix. Check the size
  // before allocating a second copy of the declarations.
  let room = self.options.max_index_bytes -
    out.length() -
    4 -
    self.directory_cost -
    4 * (log.schemas.length() + log.channels.length())
  if room < self.declaration_cost {
    raise Invalid("sparse seek directory exceeds encoded byte budget")
  }
  for schema in log.schemas {
    check_range_cancel(cancelled)
    put_blob(out, encode_schema(schema))
  }
  for channel in log.channels {
    check_range_cancel(cancelled)
    put_blob(out, encode_channel(channel))
  }
  for block in self.blocks {
    check_range_cancel(cancelled)
    out.write_uint64_le(block.offset)
    out.write_uint64_le(block.end)
    out.write_byte(if block.chunk { 1 } else { 0 })
    out.write_uint_le(block.checksum)
    seek_put_count(out, block.bands.length())
    for band in block.bands {
      put_u16(out, band.channel)
      out.write_uint64_le(band.first)
      out.write_uint64_le(band.last)
      seek_put_count(out, band.count)
    }
  }
  if out.length() > self.options.max_index_bytes - 4 {
    raise Invalid("sparse seek encoding exceeds configured budget")
  }
  seek_seal(out)
}

///|
fn seek_band_range(
  input : Cursor,
  names : Map[Int32, String],
  seen : Map[Int32, Bool],
  left : Int32,
) -> SeekBand raise McapError {
  let channel = input.u16()
  let first = input.u64()
  let last = input.u64()
  let count = seek_get_count(input, left, "sparse seek message count")
  if first > last ||
    count == 0 ||
    (count == 1 && first != last) ||
    seen.contains(channel) ||
    !names.contains(channel) {
    raise Invalid("invalid sparse seek channel band")
  }
  seen[channel] = true
  { channel, first, last, count, }
}

///|
fn SeekBuilder::parse_block(
  self : SeekBuilder,
  input : Cursor,
  earliest : UInt64,
  boundary : UInt64,
) -> UInt64 raise McapError {
  let offset = input.u64()
  let end = input.u64()
  let chunk = match input.take(1)[0] {
    0 => false
    1 => true
    _ => raise Invalid("unknown sparse seek block layout")
  }
  let checksum = input.u32()
  let n = seek_get_count(input, self.names.length(), "sparse seek bands")
  if n == 0 ||
    n > (input.data.length() - input.pos) / 22 ||
    offset < earliest ||
    offset >= end ||
    end > boundary {
    raise Invalid("sparse seek block outside the data section")
  }
  let bands = []
  let seen : Map[Int32, Bool] = Map([])
  let mut count = 0
  let limits = self.options.limits
  for _ in 0..<n {
    let band = seek_band_range(
      input,
      self.names,
      seen,
      limits.max_records - self.total - count,
    )
    count += band.count
    bands.push(band)
  }
  let length = end - offset
  if chunk {
    if length < 41UL ||
      length - 9UL > limits.max_record_bytes.to_uint64() ||
      count > limits.max_decompressed_bytes / 31 {
      raise Invalid("impossible sparse seek Chunk geometry")
    }
  } else if count > self.options.flat_messages ||
    length < count.to_uint64() * 31UL ||
    length > count.to_uint64() * (9UL + limits.max_record_bytes.to_uint64()) {
    raise Invalid("impossible sparse seek direct Message geometry")
  }
  self.blocks.push({
    offset,
    end,
    chunk,
    checksum,
    bands,
    ordinal: self.total,
    count,
  })
  self.total += count
  end
}

///|
/// Reopen a trusted directory against a matching source version. With
/// verify_directory=true, rebuild the directory from the original records
/// to detect omissions as well as altered block bounds or channel names.
pub fn open_seek_map(
  source : ReadSource,
  bytes : Bytes,
  revision : () -> String raise McapError,
  options~ : SeekMapOptions = seek_map_options(),
  verify_directory~ : Bool = false,
  cancelled~ : () -> Bool = fn() { false },
) -> SeekMap raise McapError {
  options.check()
  check_range_cancel(cancelled)
  let generation = seek_generation(revision)
  let input = seek_payload(
    bytes,
    b"MSK1\r\n\x00\x01",
    options.max_index_bytes,
    options.limits,
  )
  if input.u64() != source.size {
    raise Invalid("sparse seek source size changed")
  }
  let n = seek_get_count(input, 1024, "sparse seek version")
  if input.take(n) != @utf8.encode(generation[:]) {
    raise Invalid("sparse seek saved revision no longer matches")
  }
  let attachments = input.u64()
  let flat_messages = seek_get_count(
    input, 65536, "sparse seek flat block length",
  )
  if flat_messages == 0 {
    raise Invalid("invalid saved sparse seek block size")
  }
  let options = { ..options, flat_messages, }
  let schemas = seek_get_count(input, 65535, "sparse seek schema count")
  let channels = seek_get_count(input, 65536, "sparse seek channel count")
  let count = seek_get_count(
    input,
    options.max_blocks,
    "sparse seek block count",
  )
  let reader = open_reader(
    source,
    limits=options.limits,
    cache_bytes=0,
    summary_bytes=options.summary_bytes,
    fallback_bytes=0,
  )
  if attachments > reader.data_end - reader.data_start ||
    count > (input.data.length() - input.pos) / 47 ||
    schemas + channels > options.limits.max_records {
    raise Invalid("impossible sparse seek directory counts")
  }
  let state : SeekBuilder = {
    options,
    attachments,
    declarations: { ..empty_log(), header: reader.declarations.header, },
    names: Map([]),
    blocks: [],
    pending: seek_accumulator(),
    directory_cost: 0,
    declaration_cost: 0,
    counted: 0,
    total: 0,
  }
  for _ in 0..<schemas {
    check_range_cancel(cancelled)
    state.ingest_declaration(0x03, input.blob())
  }
  for _ in 0..<channels {
    check_range_cancel(cancelled)
    state.ingest_declaration(0x04, input.blob())
  }
  if schemas != state.declarations.schemas.length() ||
    channels != state.declarations.channels.length() {
    raise Invalid("duplicate sparse seek declaration")
  }
  let mut end = reader.data_start
  let mut consumed = 0UL
  for _ in 0..<count {
    check_range_cancel(cancelled)
    end = state.parse_block(input, end, reader.data_end)
    let block = state.blocks[state.blocks.length() - 1]
    consumed += block.end - block.offset
  }
  input.finish()
  if consumed > reader.data_end - reader.data_start - attachments ||
    state.total > options.limits.max_records - schemas - channels {
    raise Invalid("inconsistent saved seek map occupancy")
  }
  if verify_directory {
    let reference = build_seek_map(source, revision, options~, cancelled~)
    if reference.directory != bytes {
      raise Invalid("persisted directory disagrees with sparse source scan")
    }
    return reference
  }
  let map : SeekMap = {
    source,
    options,
    generation,
    revision,
    declarations: state.declarations,
    names: state.names,
    blocks: state.blocks,
    total: state.total,
    attachment_bytes: attachments,
    directory: bytes,
  }
  map.check_revision()
  check_range_cancel(cancelled)
  map
}
