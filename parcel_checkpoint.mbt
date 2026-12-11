///|
/// A scrub page can report both lost data and previously unacknowledged
/// writes discovered during recovery after a power interruption.
pub struct ParcelScrub {
  scanned : Int32
  read_bytes : UInt64
  recovered_blocks : Int32
  lost_blocks : Int32
  next : Int32?
  progress : ParcelProgress
}

///|
fn parcel_bitmap_bytes(blocks : Int32) -> Int32 {
  (blocks + 7) / 8
}

///|
/// Low bits correspond to lower block numbers. The final unused bits are
/// always zero. Progress counters are derived from bits on restoration.
fn ParcelReceiver::bitmap(self : ParcelReceiver) -> Bytes {
  let blocks = self.manifest.blocks
  Bytes::makei(parcel_bitmap_bytes(blocks), byte => {
    let start = byte * 8
    let end = (start + 8).min(blocks)
    let mut v = 0
    for i in start..<end {
      if self.have[i] {
        v = v | (1 << (i - start))
      }
    }
    v.to_byte()
  })
}

///|
/// Save only acknowledged blocks. The supplied flush operation is completed
/// before creating the checkpoint. The caller must persist it atomically.
pub fn ParcelReceiver::checkpoint(
  self : ParcelReceiver,
  cancelled~ : () -> Bool = fn() { false },
) -> Bytes raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  check_range_cancel(cancelled)
  (self.store.flush)()
  check_range_cancel(cancelled)
  let out = self.manifest.envelope(b"MCPACK01")
  put_text(out, self.store.identity)
  out.write_uint_le(self.manifest.blocks.reinterpret_as_uint())
  put_blob(out, self.bitmap())
  parcel_seal(out)
}

///|
fn ParcelManifest::saved_bits(
  self : ParcelManifest,
  store : ParcelStore,
  snapshot : Bytes,
) -> Bytes raise McapError {
  let extent = parcel_bitmap_bytes(self.blocks)
  let fields = self.open_bound(
    snapshot,
    b"MCPACK01",
    32 + PARCEL_MAX_ID + extent,
  )
  let id = fields.blob()
  if id != @utf8.encode(store.identity[:]) {
    raise Invalid("parcel checkpoint staging identity changed")
  }
  if fields.u32().to_uint64() != self.blocks.to_uint64() {
    raise Invalid("parcel checkpoint has another block count")
  }
  let bits = fields.blob()
  fields.finish()
  if bits.length() != extent {
    raise Invalid("parcel checkpoint bitmap size mismatch")
  }
  let tail = self.blocks % 8
  if tail != 0 && bits[extent - 1].to_int() >> tail != 0 {
    raise Invalid("parcel checkpoint sets out-of-range block bits")
  }
  bits
}

///|
fn parcel_bit(data : Bytes, i : Int32) -> Bool {
  (data[i / 8].to_int() & (1 << (i % 8))) != 0
}

///|
/// Re-read every saved block. In repair mode a digest mismatch reopens only
/// that block. An I/O failure remains an error, never a successful restore.
pub fn ParcelManifest::resume_receiver(
  self : ParcelManifest,
  store : ParcelStore,
  snapshot : Bytes,
  repair~ : Bool = false,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelReceiver raise McapError {
  check_range_cancel(cancelled)
  let bits = self.saved_bits(store, snapshot)
  let receiver = self.receiver(store)
  for i in 0..<self.blocks {
    if parcel_bit(bits, i) {
      let block = self.block(i)
      let data = receiver.read_stage(block, cancelled)
      if @checksum.xxh64(data[:]) == block.hash {
        receiver.mark(block, true)
      } else if !repair {
        raise Invalid("saved parcel block \{i} no longer matches staging")
      }
    }
  }
  check_range_cancel(cancelled)
  receiver
}

///|
/// Sweep part of a receiver without trusting earlier acknowledgements.
/// With discover=true, also inspect unmarked regions of a pre-sized stage.
/// This can recover data written between the last checkpoint and a crash.
/// A requested but unreadable region is an adapter error. Pages always
/// advance by inspected slots, even if no block in a page was marked.
pub fn ParcelReceiver::scrub(
  self : ParcelReceiver,
  start~ : Int32 = 0,
  max_blocks~ : Int32 = 128,
  discover~ : Bool = false,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelScrub raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  if start < 0 || start > self.manifest.blocks || max_blocks <= 0 {
    raise Invalid("invalid parcel scrub page")
  }
  check_range_cancel(cancelled)
  let end = start + max_blocks.min(self.manifest.blocks - start)
  let mut read_bytes = 0UL
  let mut lost = 0
  let mut recovered = 0
  for i in start..<end {
    let present = self.have[i]
    if present || discover {
      let block = self.manifest.block(i)
      let bytes = self.read_stage(block, cancelled)
      read_bytes += block.length.to_uint64()
      let valid = @checksum.xxh64(bytes[:]) == block.hash
      if valid && !present {
        recovered += 1
      } else if !valid && present {
        lost += 1
      }
      self.mark(block, valid)
    }
  }
  {
    scanned: end - start,
    read_bytes,
    recovered_blocks: recovered,
    lost_blocks: lost,
    next: if end == self.manifest.blocks {
      None
    } else {
      Some(end)
    },
    progress: self.progress(),
  }
}

///|
/// A receipt can accompany the extracted file across machines. It attests
/// to a concrete stage and records whether the source carried a CRC.
pub fn ParcelReceipt::encode(self : ParcelReceipt) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_bytesview(b"MCPFIN01"[:])
  out.write_uint64_le(self.fingerprint)
  put_text(out, self.store_id)
  out.write_uint64_le(self.payload_bytes)
  out.write_uint64_le(self.payload_hash)
  out.write_uint_le(self.blocks.reinterpret_as_uint())
  out.write_uint_le(self.record_crc)
  out.write_byte(if self.crc_verified { 1 } else { 0 })
  parcel_seal(out)
}

///|
/// Validate a remote completion receipt before discarding a local transfer
/// queue. CRC and XXH64 detect accidental corruption, not an untrusted peer.
pub fn ParcelManifest::read_receipt(
  self : ParcelManifest,
  data : Bytes,
  store_id : String,
) -> ParcelReceipt raise McapError {
  parcel_identity(store_id)
  let fields = self.open_bound(data, b"MCPFIN01", PARCEL_MAX_ID + 49)
  if fields.blob() != @utf8.encode(store_id[:]) ||
    fields.u64() != self.index.data_size ||
    fields.u64() != self.payload_hash ||
    fields.u32().to_uint64() != self.blocks.to_uint64() {
    raise Invalid("parcel receipt does not describe this transfer")
  }
  let record_crc = fields.u32()
  let checked = fields.take(1)[0]
  fields.finish()
  if checked > 1 ||
    (checked == 1) != (self.record_crc != 0U) ||
    record_crc != self.calculated_crc {
    raise Invalid("parcel receipt does not confirm the source checksum")
  }
  {
    source_id: self.source_id,
    store_id,
    fingerprint: self.fingerprint,
    payload_bytes: self.index.data_size,
    payload_hash: self.payload_hash,
    blocks: self.blocks,
    record_crc,
    crc_verified: checked == 1,
  }
}
