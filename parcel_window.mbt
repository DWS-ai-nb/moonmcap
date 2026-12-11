///|
/// A verified partial read. Coverage refers to the blocks touched by this
/// range only and says nothing about the complete attachment checksum.
pub struct ParcelWindow {
  offset : UInt64
  length : UInt64
  first_block : Int32
  block_count : Int32
  covered_bytes : UInt64
  missing_blocks : Int32
  missing_bytes : UInt64
}

///|
fn ParcelReceiver::plan_window(
  self : ParcelReceiver,
  offset : UInt64,
  length : UInt64,
) -> ParcelWindow raise McapError {
  let total = self.manifest.index.data_size
  if offset > total || length > total - offset {
    raise Invalid("parcel window exceeds attachment")
  }
  let width = self.manifest.block_bytes.to_uint64()
  let first = (offset / width).to_int()
  let end = if length == 0UL {
    first
  } else {
    ((offset + length - 1UL) / width + 1UL).to_int()
  }
  let mut covered = 0UL
  let mut missing = 0UL
  let mut holes = 0
  for i in first..<end {
    let block = self.manifest.block(i)
    covered += block.length.to_uint64()
    if !self.have[i] {
      missing += block.length.to_uint64()
      holes += 1
    }
  }
  {
    offset,
    length,
    first_block: first,
    block_count: end - first,
    covered_bytes: covered,
    missing_blocks: holes,
    missing_bytes: missing,
  }
}

///|
/// Determine how many whole packets are needed before a partial preview.
/// Pass first_block and first_block + block_count as the missing page bounds.
pub fn ParcelReceiver::window(
  self : ParcelReceiver,
  offset : UInt64,
  length : UInt64,
) -> ParcelWindow raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  self.plan_window(offset, length)
}

///|
/// A preview never emits an unverified byte. Re-read complete blocks, verify
/// their hashes, then trim to the requested interval. An incomplete range
/// fails before the first read. The output budget is independent of file size.
pub fn ParcelReceiver::preview(
  self : ParcelReceiver,
  offset : UInt64,
  length : Int32,
  max_bytes~ : Int32 = ATTACHMENT_WINDOW,
  cancelled~ : () -> Bool = fn() { false },
) -> Bytes raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  if length < 0 ||
    length > max_bytes ||
    max_bytes > default_limits().max_record_bytes {
    raise Invalid("parcel preview exceeds allocation budget")
  }
  check_range_cancel(cancelled)
  let plan = self.plan_window(offset, length.to_uint64())
  if plan.missing_blocks != 0 {
    raise Invalid("parcel preview has missing blocks")
  }
  let out = @buffer.Buffer::Buffer()
  let stop = offset + plan.length
  for i in plan.first_block..<(plan.first_block + plan.block_count) {
    let block = self.manifest.block(i)
    let bytes = self.confirmed(block, cancelled)
    let at = if block.offset < offset {
      (offset - block.offset).to_int()
    } else {
      0
    }
    let end = if stop - block.offset < block.length.to_uint64() {
      (stop - block.offset).to_int()
    } else {
      block.length
    }
    out.write_bytesview(bytes[at:end])
  }
  out.to_bytes()
}

///|
pub fn ParcelCollection::window(
  self : ParcelCollection,
  offset : UInt64,
  length : UInt64,
) -> ParcelWindow raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  self.receiver.window(offset, length)
}

///|
pub fn ParcelCollection::preview(
  self : ParcelCollection,
  offset : UInt64,
  length : Int32,
  max_bytes~ : Int32 = ATTACHMENT_WINDOW,
  cancelled~ : () -> Bool = fn() { false },
) -> Bytes raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  self.receiver.preview(offset, length, max_bytes~, cancelled~)
}
