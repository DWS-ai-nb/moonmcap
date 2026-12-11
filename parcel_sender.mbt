///|
/// An incremental first pass pins the original header and checksum while
/// computing independent block hashes. A cancelled pass may continue later.
pub struct ParcelIndexing {
  priv attachment : AttachmentRef
  priv source_id : String
  priv width : Int32
  priv count : Int32
  priv limits : Limits
  priv expected : UInt32
  priv hashes : Array[UInt64]
  priv digest : @checksum.XXH64
  priv mut scanned : UInt64
  priv mut crc : UInt32
  priv mut completed : ParcelSender?
  priv mut busy : Bool
}

///|
pub struct ParcelIndexProgress {
  scanned_bytes : UInt64
  total_bytes : UInt64
  indexed_blocks : Int32
  total_blocks : Int32
  ready : Bool
}

///|
pub struct ParcelSender {
  priv attachment : AttachmentRef
  priv limits : Limits
  priv descriptor : ParcelManifest
  priv mut busy : Bool
}

///|
pub fn AttachmentRef::start_parcel_index(
  self : AttachmentRef,
  source_id : String,
  block_bytes~ : Int32 = ATTACHMENT_WINDOW,
  max_blocks~ : Int32 = PARCEL_MAX_BLOCKS,
  limits~ : Limits = default_limits(),
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelIndexing raise McapError {
  parcel_identity(source_id)
  let count = parcel_count(self.index.data_size, block_bytes, max_blocks)
  let ordinary = default_limits()
  if block_bytes > limits.max_record_bytes ||
    @utf8.encode(self.index.name[:]).length() > ordinary.max_string_bytes ||
    @utf8.encode(self.index.media_type[:]).length() > ordinary.max_string_bytes {
    raise Invalid("parcel block or descriptor exceeds configured bounds")
  }
  check_range_cancel(cancelled)
  let attachment = self.recheck(limits)
  check_range_cancel(cancelled)
  let expected = attachment.checksum()
  check_range_cancel(cancelled)
  {
    attachment,
    source_id,
    width: block_bytes,
    count,
    limits,
    expected,
    hashes: Array(capacity=count),
    digest: @checksum.XXH64::new(),
    scanned: 0UL,
    crc: attachment.header_crc,
    completed: None,
    busy: false,
  }
}

///|
pub fn ParcelIndexing::progress(self : ParcelIndexing) -> ParcelIndexProgress {
  {
    scanned_bytes: self.scanned,
    total_bytes: self.attachment.index.data_size,
    indexed_blocks: self.hashes.length(),
    total_blocks: self.count,
    ready: self.completed is Some(_),
  }
}

///|
fn AttachmentRef::parcel_version(
  self : AttachmentRef,
  limits : Limits,
  expected : UInt32,
  cancelled : () -> Bool,
) -> Unit raise McapError {
  check_range_cancel(cancelled)
  let current = self.recheck(limits)
  check_range_cancel(cancelled)
  if current.checksum() != expected {
    raise Invalid("parcel source attachment checksum field changed")
  }
  check_range_cancel(cancelled)
}

///|
/// Scans at most max_blocks payload windows. Header and trailer probes are
/// separate. An I/O exception never commits a partial block to the digests.
pub fn ParcelIndexing::step(
  self : ParcelIndexing,
  max_blocks~ : Int32 = 16,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelIndexProgress raise McapError {
  if self.busy || max_blocks <= 0 {
    raise Invalid("parcel indexer is busy or step budget is invalid")
  }
  if self.completed is Some(_) {
    check_range_cancel(cancelled)
    return self.progress()
  }
  self.busy = true
  defer {
    self.busy = false
  }
  let entry = self.attachment
  let total = entry.index.data_size
  entry.parcel_version(self.limits, self.expected, cancelled)
  let until = self.hashes.length() +
    max_blocks.min(self.count - self.hashes.length())
  while self.hashes.length() < until {
    let (start, len) = parcel_span(
      total,
      self.width,
      self.hashes.length(),
      self.count,
    )
    check_range_cancel(cancelled)
    let data = entry.source.read_exact(entry.payload_at + start, len)
    check_range_cancel(cancelled)
    self.hashes.push(@checksum.xxh64(data[:]))
    self.digest.update(data[:])
    self.crc = crc32_extend(self.crc, data)
    self.scanned += len.to_uint64()
  }
  if self.hashes.length() == self.count {
    entry.parcel_version(self.limits, self.expected, cancelled)
    if self.expected != 0U && self.crc != self.expected {
      raise Invalid("attachment CRC mismatch during parcel indexing")
    }
    let descriptor = parcel_make_manifest(
      self.source_id,
      entry.source.size,
      entry.index,
      self.width,
      entry.header_crc,
      self.expected,
      self.crc,
      self.digest.checksum64(),
      self.hashes,
    )
    self.completed = Some({
      attachment: entry,
      limits: self.limits,
      descriptor,
      busy: false,
    })
  }
  self.progress()
}

///|
pub fn ParcelIndexing::sender(
  self : ParcelIndexing,
) -> ParcelSender raise McapError {
  guard self.completed is Some(sender) else {
    raise Invalid("parcel index is not complete")
  }
  sender
}

///|
/// Build a sender from an MCAP attachment with a bounded payload working set.
pub fn AttachmentRef::parcel_sender(
  self : AttachmentRef,
  source_id : String,
  block_bytes~ : Int32 = ATTACHMENT_WINDOW,
  max_blocks~ : Int32 = PARCEL_MAX_BLOCKS,
  limits~ : Limits = default_limits(),
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelSender raise McapError {
  let task = self.start_parcel_index(
    source_id,
    block_bytes~,
    max_blocks~,
    limits~,
    cancelled~,
  )
  ignore(task.step(max_blocks=PARCEL_MAX_BLOCKS, cancelled~))
  task.sender()
}

///|
pub fn ParcelSender::manifest(self : ParcelSender) -> ParcelManifest {
  self.descriptor
}

///|
/// Reuse a saved digest table after a sender restart. No full payload scan
/// is needed. Every requested block is still checked against the saved hash.
pub fn ParcelManifest::bind(
  self : ParcelManifest,
  attachment : AttachmentRef,
  source_id : String,
  limits~ : Limits = default_limits(),
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelSender raise McapError {
  if self.source_id != source_id ||
    self.source_bytes != attachment.source.size ||
    self.header_crc != attachment.header_crc ||
    self.block_bytes > limits.max_record_bytes ||
    !same_attachment_index(self.index, attachment.index) {
    raise Invalid("parcel manifest and recording do not match")
  }
  attachment.parcel_version(limits, self.record_crc, cancelled)
  { attachment, descriptor: self, limits, busy: false, }
}

///|
fn ParcelSender::enter(
  self : ParcelSender,
  cancelled : () -> Bool,
) -> Unit raise McapError {
  if self.busy {
    raise Invalid("parcel sender callback reentered the sender")
  }
  self.busy = true
  errdefer {
    self.busy = false
  }
  self.attachment.parcel_version(
    self.limits,
    self.descriptor.record_crc,
    cancelled,
  )
}

///|
fn ParcelSender::fetch_block(
  self : ParcelSender,
  number : Int32,
  cancelled : () -> Bool,
) -> Bytes raise McapError {
  let block = self.descriptor.block(number)
  check_range_cancel(cancelled)
  let bytes = self.attachment.source.read_exact(
    self.attachment.payload_at + block.offset,
    block.length,
  )
  check_range_cancel(cancelled)
  if @checksum.xxh64(bytes[:]) != block.hash {
    raise Invalid("parcel source block \{number} changed since indexing")
  }
  bytes
}

///|
fn ParcelSender::encode_packet(
  self : ParcelSender,
  number : Int32,
  cancelled : () -> Bool,
) -> Bytes raise McapError {
  let bytes = self.fetch_block(number, cancelled)
  let out = self.descriptor.envelope(b"MCPBLK01")
  out.write_uint_le(number.reinterpret_as_uint())
  put_blob(out, bytes)
  parcel_seal(out)
}

///|
pub fn ParcelSender::packet(
  self : ParcelSender,
  number : Int32,
  cancelled~ : () -> Bool = fn() { false },
) -> Bytes raise McapError {
  ignore(self.descriptor.block(number))
  self.enter(cancelled)
  defer {
    self.busy = false
  }
  let packet = self.encode_packet(number, cancelled)
  self.attachment.parcel_version(
    self.limits,
    self.descriptor.record_crc,
    cancelled,
  )
  packet
}
