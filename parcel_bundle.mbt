///|
/// A packet bundle is an immutable transport file. Keep its ReadSource
/// available until the collection has been exported. Only offset references
/// are retained in memory, never the attachment or the entire bundle.
priv struct ParcelLocation {
  source : ReadSource
  payload : UInt64
}

///|
pub struct ParcelCollection {
  manifest : ParcelManifest
  priv locations : Map[Int32, ParcelLocation]
  priv receiver : ParcelReceiver
  priv mut busy : Bool
}

///|
pub struct ParcelImport {
  blocks : Int32
  new_blocks : Int32
  duplicate_blocks : Int32
  payload_bytes : UInt64
  progress : ParcelProgress
}

///|
pub fn ParcelManifest::collection(
  self : ParcelManifest,
  identity : String,
) -> ParcelCollection raise McapError {
  let locations : Map[Int32, ParcelLocation] = Map([])
  let store = new_parcel_store(
    identity,
    (offset, length) => {
      let number = bounded_length(
        offset / self.block_bytes.to_uint64(),
        self.blocks,
        "bundle block",
      )
      let block = self.block(number)
      if offset != block.offset || length != block.length {
        raise Invalid("parcel bundle read is not grid aligned")
      }
      guard locations.get(number) is Some(location) else {
        raise Invalid("parcel packet has not been imported")
      }
      location.source.read_exact(location.payload, length)
    },
    (_, _) => raise Invalid("parcel bundle sources are immutable"),
  )
  { manifest: self, locations, receiver: self.receiver(store), busy: false, }
}

///|
/// Start an arbitrary contiguous request, for example for an offline split
/// where the receiver cannot send a list of missing blocks yet.
pub fn ParcelManifest::request_range(
  self : ParcelManifest,
  first : Int32,
  count : Int32,
) -> ParcelRequest raise McapError {
  if first == 0 && count == 0 && self.blocks == 0 {
    return {
      fingerprint: self.fingerprint,
      blocks: 0,
      payload_bytes: 0UL,
      next: None,
      groups: [],
    }
  }
  let run = self.run(first, count)
  {
    fingerprint: self.fingerprint,
    blocks: count,
    payload_bytes: run.length,
    next: None,
    groups: [run],
  }
}

///|
/// Write to a new staged sink. Each header, data region and checksum is
/// transferred separately so the largest payload write stays at 64 KiB.
/// A failed sink may contain a prefix and must not be published.
pub fn ParcelSender::write_bundle(
  self : ParcelSender,
  request : Bytes,
  sink : WriteSink,
  max_blocks~ : Int32 = 4096,
  max_bytes~ : UInt64 = 268435456UL,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelDispatch raise McapError {
  if self.busy || sink.position() != 0UL {
    raise Invalid("parcel bundle needs an idle sender and a fresh sink")
  }
  let plan = self.descriptor.read_request(request, max_blocks~, max_bytes~)
  let header = self.descriptor.envelope(b"MCPBND02")
  header.write_uint_le(plan.blocks.reinterpret_as_uint())
  let prefix = parcel_seal(header)
  // A complete CRC-framed message has a constant residue. The outer CRC
  // must cover the ordered header/data bytes without the nested checksums.
  let mut total_crc = crc32(prefix[:20].to_owned())
  let mut written = 0UL
  // Hold the sender for the entire emission, including host callbacks.
  self.enter(cancelled)
  defer {
    self.busy = false
  }
  sink.write(prefix)
  check_range_cancel(cancelled)
  for run in plan.groups {
    for number in run.first..<(run.first + run.count) {
      let packet = self.encode_packet(number, cancelled)
      let tail = packet.length() - 4
      total_crc = crc32_extend(total_crc, packet[:tail].to_owned())
      check_range_cancel(cancelled)
      sink.write(packet[:24].to_owned())
      check_range_cancel(cancelled)
      sink.write(packet[24:tail].to_owned())
      check_range_cancel(cancelled)
      sink.write(packet[tail:].to_owned())
      check_range_cancel(cancelled)
      written += packet.length().to_uint64()
    }
  }
  self.attachment.parcel_version(
    self.limits,
    self.descriptor.record_crc,
    cancelled,
  )
  sink.write(total_crc.mcap_le_bytes())
  check_range_cancel(cancelled)
  if sink.position() != written + 28UL {
    raise Invalid("parcel bundle sink advanced outside the transfer")
  }
  {
    sent_blocks: plan.blocks,
    sent_bytes: plan.payload_bytes,
    wire_bytes: sink.position(),
    next_ordinal: None,
  }
}

///|
fn ParcelCollection::enter(self : ParcelCollection) -> Unit raise McapError {
  if self.busy {
    raise Invalid("parcel collection is already in use")
  }
  self.busy = true
}

///|
fn parcel_bundle_read(
  source : ReadSource,
  pos : UInt64,
  length : Int32,
  cancelled : () -> Bool,
) -> Bytes raise McapError {
  check_range_cancel(cancelled)
  let bytes = source.read_exact(pos, length)
  check_range_cancel(cancelled)
  bytes
}

///|
fn ParcelManifest::bundle_header(
  self : ParcelManifest,
  prefix : Bytes,
  source_bytes : UInt64,
  max_blocks : Int32,
  max_bytes : UInt64,
) -> Int32 raise McapError {
  if max_blocks <= 0 || max_bytes == 0UL {
    raise Invalid("invalid parcel bundle import budgets")
  }
  let fields = self.open_bound(prefix, b"MCPBND02", 24)
  let count = bounded_length(
    fields.u32().to_uint64(),
    max_blocks.min(self.blocks),
    "parcel bundle blocks",
  )
  fields.finish()
  let overhead = 28UL + count.to_uint64() * 28UL
  if overhead > source_bytes || source_bytes - overhead > max_bytes {
    raise Invalid("parcel bundle length or byte budget exceeded")
  }
  let maximum = count.to_uint64() * self.block_bytes.to_uint64()
  let actual = source_bytes - overhead
  if actual > maximum ||
    (count > 0 && maximum - actual >= self.block_bytes.to_uint64()) {
    raise Invalid("parcel bundle payload size is inconsistent with block count")
  }
  count
}

///|
fn ParcelManifest::packet_header(
  self : ParcelManifest,
  header : Bytes,
  previous : Int32,
) -> ParcelBlock raise McapError {
  let fields = cursor(header, default_limits())
  if fields.take(8) != b"MCPBLK01" || fields.u64() != self.fingerprint {
    raise Invalid("unexpected parcel packet in bundle")
  }
  let number = bounded_length(
    fields.u32().to_uint64(),
    self.blocks,
    "block number",
  )
  let block = self.block(number)
  if number <= previous || fields.u32().to_uint64() != block.length.to_uint64() {
    raise Invalid("unordered, repeated or truncated parcel packet")
  }
  fields.finish()
  block
}

///|
/// Import a complete bundle or none of it. Validate length, order, MCAP
/// manifest identity, per-block hashes, frame CRCs and aggregate CRC before
/// mutating the collection. Overlaps between different files are accepted.
pub fn ParcelCollection::import_bundle(
  self : ParcelCollection,
  source : ReadSource,
  max_blocks~ : Int32 = 4096,
  max_bytes~ : UInt64 = 268435456UL,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelImport raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  let prefix = parcel_bundle_read(source, 0UL, 24, cancelled)
  let count = self.manifest.bundle_header(
    prefix,
    source.size,
    max_blocks,
    max_bytes,
  )
  let mut pos = 24UL
  let mut previous = -1
  let mut crc = crc32(prefix[:20].to_owned())
  let mut payload_bytes = 0UL
  let pending : Array[(ParcelBlock, UInt64)] = Array(capacity=count)
  for _ in 0..<count {
    let header = parcel_bundle_read(source, pos, 24, cancelled)
    let block = self.manifest.packet_header(header, previous)
    pos += 24UL
    let start = pos
    let payload = parcel_bundle_read(source, pos, block.length, cancelled)
    if @checksum.xxh64(payload[:]) != block.hash {
      raise Invalid("parcel bundle block \{block.number} hash mismatch")
    }
    pos += block.length.to_uint64()
    let trailer = parcel_bundle_read(source, pos, 4, cancelled)
    if crc32_extend(crc32(header), payload) !=
      cursor(trailer, default_limits()).u32() {
      raise Invalid("parcel bundle packet CRC mismatch")
    }
    pos += 4UL
    crc = crc32_extend(crc32_extend(crc, header), payload)
    payload_bytes += block.length.to_uint64()
    previous = block.number
    pending.push((block, start))
  }
  if source.size - pos != 4UL {
    raise Invalid("parcel bundle has trailing or missing data")
  }
  let checksum = parcel_bundle_read(source, pos, 4, cancelled)
  if cursor(checksum, default_limits()).u32() != crc {
    raise Invalid("parcel bundle total CRC mismatch")
  }
  let before = self.receiver.accepted
  for entry in pending {
    let (block, payload) = entry
    self.locations[block.number] = { source, payload, }
    self.receiver.mark(block, true)
  }
  let added = self.receiver.accepted - before
  {
    blocks: count,
    new_blocks: added,
    duplicate_blocks: count - added,
    payload_bytes,
    progress: self.receiver.progress(),
  }
}

///|
pub fn ParcelCollection::progress(self : ParcelCollection) -> ParcelProgress {
  self.receiver.progress()
}

///|
/// Plan another bounded request for blocks not covered by the imported files.
pub fn ParcelCollection::missing(
  self : ParcelCollection,
  start~ : Int32 = 0,
  max_runs~ : Int32 = 64,
  max_blocks~ : Int32 = 256,
  max_bytes~ : UInt64 = 16777216UL,
) -> ParcelRequest raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  self.receiver.missing(start~, max_runs~, max_blocks~, max_bytes~)
}

///|
pub fn ParcelCollection::append_to(
  self : ParcelCollection,
  writer : StreamWriter,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelReceipt raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  self.receiver.append_to(writer, cancelled~)
}

///|
/// Stream just the payload to a fresh output only after a successful full
/// verification. Never publish the destination if an I/O callback fails.
pub fn ParcelCollection::extract(
  self : ParcelCollection,
  sink : WriteSink,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelReceipt raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  if sink.position() != 0UL {
    raise Invalid("parcel extraction requires an empty sink")
  }
  let receipt = self.receiver.finish(cancelled~)
  for i in 0..<self.manifest.blocks {
    let block = self.manifest.block(i)
    if sink.position() != block.offset {
      raise Invalid("parcel payload sink was advanced externally")
    }
    sink.write(self.receiver.confirmed(block, cancelled))
    check_range_cancel(cancelled)
  }
  if sink.position() != receipt.payload_bytes {
    raise Invalid("unexpected parcel extraction length")
  }
  receipt
}
