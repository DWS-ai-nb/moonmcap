///|
/// Limit read amplification to 64 input blocks for one recovery packet.
const PARCEL_MAX_STRIPE : Int32 = 64

///|
fn ParcelManifest::stripe(
  self : ParcelManifest,
  first : Int32,
  count : Int32,
) -> ParcelRun raise McapError {
  if count < 2 || count > PARCEL_MAX_STRIPE {
    raise Invalid("parcel parity requires between two and 64 blocks")
  }
  self.run(first, count)
}

///|
fn parcel_xor(accumulator : FixedArray[Byte], data : Bytes) -> Unit {
  for i in 0..<data.length() {
    accumulator[i] = accumulator[i] ^ data[i]
  }
}

///|
/// Compute one optional XOR repair packet for a contiguous block group.
/// A short final block contributes zeros beyond its actual length. This
/// protects against one unavailable packet without storing the input group.
pub fn ParcelSender::parity(
  self : ParcelSender,
  first : Int32,
  count : Int32,
  cancelled~ : () -> Bool = fn() { false },
) -> Bytes raise McapError {
  let run = self.descriptor.stripe(first, count)
  self.enter(cancelled)
  defer {
    self.busy = false
  }
  let width = self.descriptor.block_bytes
  let parity = FixedArray::make(width, b'\x00')
  for i in run.first..<(run.first + run.count) {
    let data = self.fetch_block(i, cancelled)
    parcel_xor(parity, data)
  }
  check_range_cancel(cancelled)
  self.attachment.parcel_version(
    self.limits,
    self.descriptor.record_crc,
    cancelled,
  )
  let out = self.descriptor.envelope(b"MCPXOR01")
  out.write_uint_le(first.reinterpret_as_uint())
  out.write_uint_le(count.reinterpret_as_uint())
  put_blob(out, Bytes::makei(width, i => parity[i]))
  parcel_seal(out)
}

///|
pub struct ParcelRepair {
  first : Int32
  count : Int32
  repaired : Int32?
  remaining : Int32
  progress : ParcelProgress
}

///|
/// Count missing and damaged blocks as erasures. Two or more erasures leave
/// the stage unchanged and the receiver can request additional data. With
/// zero erasures, verify the parity packet against the complete group.
pub fn ParcelReceiver::repair(
  self : ParcelReceiver,
  parity : Bytes,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelRepair raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  check_range_cancel(cancelled)
  let width = self.manifest.block_bytes
  let input = self.manifest.open_bound(parity, b"MCPXOR01", width + 32)
  let first = bounded_length(
    input.u32().to_uint64(),
    self.manifest.blocks,
    "parcel stripe start",
  )
  let count = bounded_length(
    input.u32().to_uint64(),
    PARCEL_MAX_STRIPE,
    "parcel stripe width",
  )
  let run = self.manifest.stripe(first, count)
  let payload = input.blob()
  input.finish()
  if payload.length() != width {
    raise Invalid("parcel parity length mismatch")
  }
  let result = FixedArray::makei(width, i => payload[i])
  let mut missing = 0
  let mut hole = -1
  for i in run.first..<(run.first + run.count) {
    let block = self.manifest.block(i)
    if self.have[i] {
      let data = self.read_stage(block, cancelled)
      if @checksum.xxh64(data[:]) == block.hash {
        parcel_xor(result, data)
        continue
      }
      self.mark(block, false)
    }
    missing += 1
    hole = i
  }
  let mut repaired = None
  if missing <= 1 {
    let length = if missing == 1 { self.manifest.block(hole).length } else { 0 }
    // The padding is part of the parity convention, not attachment data.
    for i in length..<width {
      if result[i] != 0 {
        raise Invalid("parcel parity mismatch or nonzero tail padding")
      }
    }
    if missing == 1 {
      let bytes = Bytes::makei(length, i => result[i])
      self.store_block(self.manifest.block(hole), bytes, cancelled)
      repaired = Some(hole)
      missing = 0
    }
  }
  { first, count, repaired, remaining: missing, progress: self.progress(), }
}
