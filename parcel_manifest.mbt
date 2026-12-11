///|
/// Indexing one digest per block bounds the state even when the attachment
/// is larger than a backend's addressable byte array. No payload is retained.
const PARCEL_MAX_BLOCKS : Int32 = 1048576

///|
const PARCEL_MAX_MANIFEST : Int32 = 12582912

///|
const PARCEL_MAX_ID : Int32 = 4096

///|
const PARCEL_MAX_REQUEST_RANGES : Int32 = 4096

///|
/// The immutable wire manifest can travel independently from the recording.
/// Its fingerprint detects mixed transfers. It is not a signature.
pub struct ParcelManifest {
  source_id : String
  source_bytes : UInt64
  index : AttachmentIndex
  block_bytes : Int32
  blocks : Int32
  header_crc : UInt32
  record_crc : UInt32
  calculated_crc : UInt32
  payload_hash : UInt64
  fingerprint : UInt64
  priv hashes : Array[UInt64]
}

///|
pub struct ParcelBlock {
  number : Int32
  offset : UInt64
  length : Int32
  hash : UInt64
}

///|
fn parcel_identity(value : String) -> Unit raise McapError {
  if value.is_empty() ||
    value.length() > PARCEL_MAX_ID ||
    @utf8.encode(value[:]).length() > PARCEL_MAX_ID {
    raise Invalid("parcel identity must contain 1 to 4096 UTF-8 bytes")
  }
}

///|
fn parcel_count(
  size : UInt64,
  width : Int32,
  limit : Int32,
) -> Int32 raise McapError {
  if width < 1 || width > ATTACHMENT_WINDOW {
    raise Invalid("parcel block size must be in 1..65536")
  }
  if limit < 0 || limit > PARCEL_MAX_BLOCKS {
    raise Invalid("invalid parcel block budget")
  }
  if size == 0UL {
    return 0
  }
  let count = (size - 1UL) / width.to_uint64() + 1UL
  bounded_length(count, limit, "parcel block count")
}

///|
fn parcel_span(
  size : UInt64,
  width : Int32,
  number : Int32,
  count : Int32,
) -> (UInt64, Int32) raise McapError {
  if number < 0 || number >= count {
    raise Invalid("parcel block outside payload")
  }
  let start = number.to_uint64() * width.to_uint64()
  let remaining = size - start
  let length = if remaining < width.to_uint64() {
    remaining.to_int()
  } else {
    width
  }
  (start, length)
}

///|
/// Derive byte offsets from the validated grid. Peers never choose an
/// arbitrary write address or a variable-sized interior block.
pub fn ParcelManifest::block(
  self : ParcelManifest,
  number : Int32,
) -> ParcelBlock raise McapError {
  let (offset, length) = parcel_span(
    self.index.data_size,
    self.block_bytes,
    number,
    self.blocks,
  )
  { number, offset, length, hash: self.hashes[number], }
}

///|
fn parcel_record_header(index : AttachmentIndex) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_uint64_le(index.log_time)
  out.write_uint64_le(index.create_time)
  put_text(out, index.name)
  put_text(out, index.media_type)
  out.write_uint64_le(index.data_size)
  out.to_bytes()
}

///|
fn parcel_validate_descriptor(
  index : AttachmentIndex,
  source_bytes : UInt64,
  header_crc : UInt32,
  record_crc : UInt32,
  calculated_crc : UInt32,
  payload_hash : UInt64,
) -> Unit raise McapError {
  if index.offset > source_bytes ||
    index.length > source_bytes - index.offset ||
    index.data_size > index.length {
    raise Invalid("parcel descriptor exceeds recording size")
  }
  let header = parcel_record_header(index)
  let overhead = header.length().to_uint64() + 13UL
  if index.length - index.data_size != overhead || crc32(header) != header_crc {
    raise Invalid("parcel descriptor does not match its MCAP header")
  }
  if record_crc != 0U && calculated_crc != record_crc {
    raise Invalid("parcel descriptor disagrees with the supplied MCAP checksum")
  }
  if index.data_size == 0UL &&
    (payload_hash != @checksum.xxh64(b""[:]) || calculated_crc != header_crc) {
    raise Invalid("parcel checksum mismatch for empty attachment")
  }
}

///|
fn parcel_seal(out : @buffer.Buffer) -> Bytes {
  out.write_uint_le(crc32(out.to_bytes()))
  out.to_bytes()
}

///|
/// A zero CRC is a real value here, unlike the optional MCAP record CRC.
fn parcel_open(
  bytes : Bytes,
  magic : Bytes,
  budget : Int32,
) -> Cursor raise McapError {
  if bytes.length() > budget ||
    bytes.length() < magic.length() + 4 ||
    bytes[:magic.length()].to_owned() != magic {
    raise Invalid("bad parcel envelope, version or length")
  }
  let end = bytes.length() - 4
  let limits = default_limits()
  let stored = cursor(bytes[end:].to_owned(), limits).u32()
  if crc32(bytes[:end].to_owned()) != stored {
    raise Invalid("parcel envelope CRC mismatch")
  }
  cursor(bytes[magic.length():end].to_owned(), limits)
}

///|
fn ParcelManifest::wire(self : ParcelManifest) -> @buffer.Buffer {
  let out = @buffer.Buffer::Buffer()
  out.write_bytesview(b"MCPMAN01"[:])
  put_text(out, self.source_id)
  out.write_uint64_le(self.source_bytes)
  put_blob(out, encode_attachment_index(self.index))
  out.write_uint_le(self.block_bytes.reinterpret_as_uint())
  out.write_uint_le(self.header_crc)
  out.write_uint_le(self.record_crc)
  out.write_uint_le(self.calculated_crc)
  out.write_uint64_le(self.payload_hash)
  out.write_uint_le(self.blocks.reinterpret_as_uint())
  for digest in self.hashes {
    out.write_uint64_le(digest)
  }
  out
}

///|
pub fn ParcelManifest::encode(self : ParcelManifest) -> Bytes {
  parcel_seal(self.wire())
}

///|
fn parcel_make_manifest(
  source_id : String,
  source_bytes : UInt64,
  index : AttachmentIndex,
  block_bytes : Int32,
  header_crc : UInt32,
  record_crc : UInt32,
  calculated_crc : UInt32,
  payload_hash : UInt64,
  hashes : Array[UInt64],
) -> ParcelManifest raise McapError {
  parcel_validate_descriptor(
    index, source_bytes, header_crc, record_crc, calculated_crc, payload_hash,
  )
  let manifest : ParcelManifest = {
    source_id,
    source_bytes,
    index,
    block_bytes,
    blocks: hashes.length(),
    header_crc,
    record_crc,
    calculated_crc,
    payload_hash,
    fingerprint: 0UL,
    hashes,
  }
  let wire = manifest.wire().to_bytes()
  if wire.length() > PARCEL_MAX_MANIFEST - 4 {
    raise Invalid("parcel manifest exceeds encoding budget")
  }
  { ..manifest, fingerprint: @checksum.xxh64(wire[:]), }
}

///|
/// Apply the local block and length budgets before allocating the digest
/// table. The index decoder is also used for legacy MCAP indexes, where
/// extension bytes are tolerated. This format requires a canonical descriptor.
pub fn decode_parcel_manifest(
  bytes : Bytes,
  max_blocks~ : Int32 = PARCEL_MAX_BLOCKS,
  max_payload~ : UInt64 = 18446744073709551615UL,
) -> ParcelManifest raise McapError {
  let fields = parcel_open(bytes, b"MCPMAN01", PARCEL_MAX_MANIFEST)
  // Identifiers are opaque. Preserve a leading U+FEFF rather than treating
  // it as an encoding marker at the start of a text document.
  let n = bounded_length(
    fields.u32().to_uint64(),
    PARCEL_MAX_ID,
    "parcel source identity",
  )
  let source_id = @utf8.decode(fields.take(n)[:], ignore_bom=false) catch {
    _ => raise Invalid("invalid UTF-8 parcel source identity")
  }
  parcel_identity(source_id)
  let source_bytes = fields.u64()
  let descriptor = fields.blob()
  let index = decode_attachment_index(descriptor)
  if descriptor != encode_attachment_index(index) ||
    index.data_size > max_payload {
    raise Invalid("noncanonical or oversized parcel attachment")
  }
  let width = bounded_length(
    fields.u32().to_uint64(),
    ATTACHMENT_WINDOW,
    "block",
  )
  let expected = parcel_count(index.data_size, width, max_blocks)
  let header_crc = fields.u32()
  let record_crc = fields.u32()
  let calculated_crc = fields.u32()
  let payload_hash = fields.u64()
  let count = fields.u32().to_uint64()
  if count != expected.to_uint64() ||
    fields.data.length() - fields.pos != expected * 8 {
    raise Invalid("parcel digest table does not match block geometry")
  }
  let hashes = Array(capacity=expected)
  for _ in 0..<expected {
    hashes.push(fields.u64())
  }
  fields.finish()
  let manifest = parcel_make_manifest(
    source_id, source_bytes, index, width, header_crc, record_crc, calculated_crc,
    payload_hash, hashes,
  )
  if @checksum.xxh64(bytes[:bytes.length() - 4]) != manifest.fingerprint {
    raise Invalid("noncanonical parcel manifest")
  }
  manifest
}

///|
fn ParcelManifest::open_bound(
  self : ParcelManifest,
  bytes : Bytes,
  magic : Bytes,
  budget : Int32,
) -> Cursor raise McapError {
  let fields = parcel_open(bytes, magic, budget)
  if fields.u64() != self.fingerprint {
    raise Invalid("parcel belongs to another manifest")
  }
  fields
}

///|
fn ParcelManifest::envelope(
  self : ParcelManifest,
  magic : Bytes,
) -> @buffer.Buffer {
  let out = @buffer.Buffer::Buffer()
  out.write_bytesview(magic[:])
  out.write_uint64_le(self.fingerprint)
  out
}
