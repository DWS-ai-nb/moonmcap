///|
/// Random-access payload staging supplied by the application. Offsets are
/// relative to the attachment data, never to an MCAP file. Use exclusive
/// storage, a stable staging generation ID, and an exact-length read adapter.
pub struct ParcelStore {
  identity : String
  priv read_at : (UInt64, Int32) -> Bytes raise McapError
  priv write_at : (UInt64, Bytes) -> Unit raise McapError
  priv flush : () -> Unit raise McapError
}

///|
pub fn new_parcel_store(
  identity : String,
  read_at : (UInt64, Int32) -> Bytes raise McapError,
  write_at : (UInt64, Bytes) -> Unit raise McapError,
  flush~ : () -> Unit raise McapError = fn() { () },
) -> ParcelStore raise McapError {
  parcel_identity(identity)
  { identity, read_at, write_at, flush, }
}

///|
pub struct ParcelProgress {
  received_blocks : Int32
  received_bytes : UInt64
  missing_blocks : Int32
  missing_bytes : UInt64
  complete : Bool
}

///|
/// This is a historical measurement from a complete staging pass. MCAP
/// checksum coverage is distinguished from the always-present payload hash.
pub struct ParcelReceipt {
  source_id : String
  store_id : String
  fingerprint : UInt64
  payload_bytes : UInt64
  payload_hash : UInt64
  blocks : Int32
  record_crc : UInt32
  crc_verified : Bool
}

///|
pub struct ParcelReceiver {
  manifest : ParcelManifest
  priv store : ParcelStore
  priv have : FixedArray[Bool]
  priv mut accepted : Int32
  priv mut bytes : UInt64
  priv mut busy : Bool
}

///|
pub fn ParcelManifest::receiver(
  self : ParcelManifest,
  store : ParcelStore,
) -> ParcelReceiver {
  {
    manifest: self,
    store,
    have: FixedArray::make(self.blocks, false),
    accepted: 0,
    bytes: 0UL,
    busy: false,
  }
}

///|
/// Complete means that every block was acknowledged. It is not a receipt.
/// Call finish before publishing a reconstructed payload.
pub fn ParcelReceiver::progress(self : ParcelReceiver) -> ParcelProgress {
  {
    received_blocks: self.accepted,
    received_bytes: self.bytes,
    missing_blocks: self.manifest.blocks - self.accepted,
    missing_bytes: self.manifest.index.data_size - self.bytes,
    complete: self.accepted == self.manifest.blocks,
  }
}

///|
pub fn ParcelReceiver::has_block(
  self : ParcelReceiver,
  number : Int32,
) -> Bool raise McapError {
  ignore(self.manifest.block(number))
  self.have[number]
}

///|
fn ParcelReceiver::enter(self : ParcelReceiver) -> Unit raise McapError {
  if self.busy {
    raise Invalid("parcel receiver is already in use")
  }
  self.busy = true
}

///|
fn ParcelReceiver::mark(
  self : ParcelReceiver,
  block : ParcelBlock,
  present : Bool,
) -> Unit {
  if self.have[block.number] == present {
    return
  }
  self.have[block.number] = present
  if present {
    self.accepted += 1
    self.bytes += block.length.to_uint64()
  } else {
    self.accepted -= 1
    self.bytes -= block.length.to_uint64()
  }
}

///|
fn ParcelReceiver::read_stage(
  self : ParcelReceiver,
  block : ParcelBlock,
  cancelled : () -> Bool,
) -> Bytes raise McapError {
  check_range_cancel(cancelled)
  let data = (self.store.read_at)(block.offset, block.length)
  check_range_cancel(cancelled)
  if data.length() != block.length {
    raise Invalid("parcel staging read returned an unexpected length")
  }
  data
}

///|
fn ParcelReceiver::confirmed(
  self : ParcelReceiver,
  block : ParcelBlock,
  cancelled : () -> Bool,
) -> Bytes raise McapError {
  let data = self.read_stage(block, cancelled)
  if @checksum.xxh64(data[:]) != block.hash {
    self.mark(block, false)
    raise Invalid("parcel staged block \{block.number} failed verification")
  }
  data
}

///|
/// Only full aligned grid cells can be supplied. Overlapping retransmission
/// requests are harmless since every frame addresses exactly one cell.
fn ParcelReceiver::store_block(
  self : ParcelReceiver,
  block : ParcelBlock,
  data : Bytes,
  cancelled : () -> Bool,
) -> Unit raise McapError {
  if data.length() != block.length || @checksum.xxh64(data[:]) != block.hash {
    raise Invalid("parcel block payload mismatch")
  }
  if self.have[block.number] {
    let previous = self.read_stage(block, cancelled)
    if previous == data {
      return
    }
    // Never overwrite two different inputs with the same digest.
    if @checksum.xxh64(previous[:]) == block.hash {
      raise Invalid("conflicting duplicate parcel block")
    }
    self.mark(block, false)
  }
  check_range_cancel(cancelled)
  (self.store.write_at)(block.offset, data)
  check_range_cancel(cancelled)
  let verified = self.read_stage(block, cancelled)
  if verified != data || @checksum.xxh64(verified[:]) != block.hash {
    raise Invalid("parcel staging write did not round-trip")
  }
  self.mark(block, true)
}

///|
/// Accept a single packet, in any order. CRC, identity, exact length and
/// digest are checked before invoking the first write callback.
pub fn ParcelReceiver::accept(
  self : ParcelReceiver,
  packet : Bytes,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelProgress raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  let fields = self.manifest.open_bound(
    packet,
    b"MCPBLK01",
    self.manifest.block_bytes + 28,
  )
  let number = bounded_length(
    fields.u32().to_uint64(),
    self.manifest.blocks,
    "packet number",
  )
  let block = self.manifest.block(number)
  let data = fields.blob()
  fields.finish()
  self.store_block(block, data, cancelled)
  self.progress()
}

///|
/// Explicitly discard receipts affected by a storage failure, even if the
/// old file can no longer be read. No bytes are erased by this operation.
pub fn ParcelReceiver::invalidate(
  self : ParcelReceiver,
  first : Int32,
  count : Int32,
) -> ParcelProgress raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  if first < 0 ||
    first > self.manifest.blocks ||
    count < 0 ||
    count > self.manifest.blocks - first {
    raise Invalid("invalid parcel invalidation interval")
  }
  for i in first..<(first + count) {
    self.mark(self.manifest.block(i), false)
  }
  self.progress()
}

///|
fn ParcelReceiver::check_complete(
  self : ParcelReceiver,
  cancelled : () -> Bool,
) -> ParcelReceipt raise McapError {
  let manifest = self.manifest
  if self.accepted != manifest.blocks || self.bytes != manifest.index.data_size {
    raise Invalid("parcel is incomplete")
  }
  check_range_cancel(cancelled)
  (self.store.flush)()
  check_range_cancel(cancelled)
  let hash = @checksum.XXH64::new()
  let mut crc = manifest.header_crc
  for number in 0..<manifest.blocks {
    let block = manifest.block(number)
    let data = self.confirmed(block, cancelled)
    hash.update(data[:])
    crc = crc32_extend(crc, data)
  }
  let payload_hash = hash.checksum64()
  if payload_hash != manifest.payload_hash {
    raise Invalid("reassembled parcel payload hash mismatch")
  }
  if crc != manifest.calculated_crc {
    raise Invalid("reassembled MCAP attachment CRC mismatch")
  }
  {
    source_id: manifest.source_id,
    store_id: self.store.identity,
    fingerprint: manifest.fingerprint,
    payload_bytes: self.bytes,
    payload_hash,
    blocks: manifest.blocks,
    record_crc: crc,
    crc_verified: manifest.record_crc != 0U,
  }
}

///|
/// Flush and read the complete payload in original order. Never reuse a
/// previous receipt, as the underlying staging device may have changed.
pub fn ParcelReceiver::finish(
  self : ParcelReceiver,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelReceipt raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  self.check_complete(cancelled)
}

///|
/// Append the recovered attachment to a new recording. Verify the complete
/// stage before opening the writer, then recheck every block while emitting.
/// The destination writer is invalidated if a failure occurs mid-attachment.
pub fn ParcelReceiver::append_to(
  self : ParcelReceiver,
  writer : StreamWriter,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelReceipt raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  let receipt = self.check_complete(cancelled)
  let index = self.manifest.index
  check_range_cancel(cancelled)
  let part = writer.begin_attachment(
    index.name,
    index.media_type,
    index.data_size,
    log_time=index.log_time,
    create_time=index.create_time,
  )
  errdefer part.cancel()
  for i in 0..<self.manifest.blocks {
    let block = self.manifest.block(i)
    let data = self.confirmed(block, cancelled)
    part.write(data)
    check_range_cancel(cancelled)
  }
  check_range_cancel(cancelled)
  part.finish()
  if cancelled() {
    writer.cancel()
    raise Invalid("parcel transfer cancelled during the final attachment write")
  }
  receipt
}
