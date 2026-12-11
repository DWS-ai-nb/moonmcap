///|
/// Missing blocks in a contiguous, non-empty interval. Byte offsets are
/// payload-relative. The last interval may end with a short block.
pub struct ParcelRun {
  first : Int32
  count : Int32
  offset : UInt64
  length : UInt64
}

///|
/// One bounded request page. Advance to next only after saving the request
/// or its replies. Restart at zero to retry packets lost in transit.
pub struct ParcelRequest {
  fingerprint : UInt64
  blocks : Int32
  payload_bytes : UInt64
  next : Int32?
  priv groups : Array[ParcelRun]
}

///|
pub fn ParcelRequest::runs(self : ParcelRequest) -> Array[ParcelRun] {
  self.groups.copy()
}

///|
pub fn ParcelRequest::encode(self : ParcelRequest) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_bytesview(b"MCPREQ01"[:])
  out.write_uint64_le(self.fingerprint)
  out.write_uint_le(self.groups.length().reinterpret_as_uint())
  for run in self.groups {
    out.write_uint_le(run.first.reinterpret_as_uint())
    out.write_uint_le(run.count.reinterpret_as_uint())
  }
  parcel_seal(out)
}

///|
fn ParcelManifest::run(
  self : ParcelManifest,
  first : Int32,
  count : Int32,
) -> ParcelRun raise McapError {
  if first < 0 ||
    first >= self.blocks ||
    count < 1 ||
    count > self.blocks - first {
    raise Invalid("parcel run outside block grid")
  }
  let offset = first.to_uint64() * self.block_bytes.to_uint64()
  let end = if first + count == self.blocks {
    self.index.data_size
  } else {
    (first + count).to_uint64() * self.block_bytes.to_uint64()
  }
  { first, count, offset, length: end - offset, }
}

///|
fn parcel_request_budgets(
  max_runs : Int32,
  max_blocks : Int32,
  max_bytes : UInt64,
) -> Unit raise McapError {
  if max_runs < 1 ||
    max_runs > PARCEL_MAX_REQUEST_RANGES ||
    max_blocks < 1 ||
    max_bytes == 0UL {
    raise Invalid("invalid parcel request budgets")
  }
}

///|
/// Select missing portions in ascending order. The byte budget counts
/// actual payload size. Empty or already-complete spans produce no packets.
pub fn ParcelReceiver::missing(
  self : ParcelReceiver,
  start~ : Int32 = 0,
  end~ : Int32? = None,
  max_runs~ : Int32 = 64,
  max_blocks~ : Int32 = 256,
  max_bytes~ : UInt64 = 16777216UL,
) -> ParcelRequest raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  let stop = end.unwrap_or(self.manifest.blocks)
  if start < 0 || start > stop || stop > self.manifest.blocks {
    raise Invalid("invalid parcel request interval")
  }
  parcel_request_budgets(max_runs, max_blocks, max_bytes)
  let runs = []
  let mut pos = start
  let mut count = 0
  let mut total = 0UL
  while pos < stop {
    if self.have[pos] {
      pos += 1
      continue
    }
    if runs.length() == max_runs || count == max_blocks {
      break
    }
    let first = pos
    while pos < stop && !self.have[pos] && count < max_blocks {
      let len = self.manifest.block(pos).length.to_uint64()
      if len > max_bytes - total {
        break
      }
      total += len
      count += 1
      pos += 1
    }
    if first == pos {
      if count == 0 {
        raise Invalid("parcel request budget cannot hold the next block")
      }
      break
    }
    runs.push(self.manifest.run(first, pos - first))
  }
  {
    fingerprint: self.manifest.fingerprint,
    blocks: count,
    payload_bytes: total,
    next: if pos == stop {
      None
    } else {
      Some(pos)
    },
    groups: runs,
  }
}

///|
/// Decode and bound the entire request before opening the source. Reject
/// unsorted, intersecting or uncoalesced ranges, even with a valid wire CRC.
pub fn ParcelManifest::read_request(
  self : ParcelManifest,
  bytes : Bytes,
  max_runs~ : Int32 = PARCEL_MAX_REQUEST_RANGES,
  max_blocks~ : Int32 = 256,
  max_bytes~ : UInt64 = 16777216UL,
) -> ParcelRequest raise McapError {
  parcel_request_budgets(max_runs, max_blocks, max_bytes)
  let fields = self.open_bound(bytes, b"MCPREQ01", 24 + max_runs * 8)
  let groups = bounded_length(fields.u32().to_uint64(), max_runs, "parcel runs")
  if fields.data.length() - fields.pos != 8 * groups {
    raise Invalid("parcel run count does not match request size")
  }
  let runs = Array(capacity=groups)
  let mut last_end = -1
  let mut count = 0
  let mut total = 0UL
  for _ in 0..<groups {
    let first = bounded_length(
      fields.u32().to_uint64(),
      self.blocks,
      "parcel run start",
    )
    let length = bounded_length(
      fields.u32().to_uint64(),
      self.blocks,
      "parcel run length",
    )
    let run = self.run(first, length)
    if first <= last_end {
      raise Invalid("parcel request runs overlap or are not canonical")
    }
    if length > max_blocks - count || run.length > max_bytes - total {
      raise Invalid("parcel request exceeds sender budget")
    }
    runs.push(run)
    count += length
    total += run.length
    last_end = first + length
  }
  fields.finish()
  {
    fingerprint: self.fingerprint,
    blocks: count,
    payload_bytes: total,
    next: None,
    groups: runs,
  }
}

///|
pub struct ParcelDispatch {
  sent_blocks : Int32
  sent_bytes : UInt64
  wire_bytes : UInt64
  next_ordinal : Int32?
}

///|
/// Emit one packet per requested block. Entries are independent and may be
/// reordered on the wire. Returning false accepts the current packet and
/// pauses before the next. Resume with the same request and next_ordinal.
pub fn ParcelSender::dispatch(
  self : ParcelSender,
  request : Bytes,
  send : (Int32, Bytes) -> Bool raise McapError,
  start_ordinal~ : Int32 = 0,
  max_runs~ : Int32 = PARCEL_MAX_REQUEST_RANGES,
  max_blocks~ : Int32 = 256,
  max_bytes~ : UInt64 = 16777216UL,
  cancelled~ : () -> Bool = fn() { false },
) -> ParcelDispatch raise McapError {
  let page = self.descriptor.read_request(
    request,
    max_runs~,
    max_blocks~,
    max_bytes~,
  )
  if start_ordinal < 0 || start_ordinal > page.blocks {
    raise Invalid("invalid parcel response continuation")
  }
  if start_ordinal == page.blocks {
    check_range_cancel(cancelled)
    return {
      sent_blocks: 0,
      sent_bytes: 0UL,
      wire_bytes: 0UL,
      next_ordinal: None,
    }
  }
  self.enter(cancelled)
  defer {
    self.busy = false
  }
  let mut skip = start_ordinal
  let mut sent = 0
  let mut total = 0UL
  let mut wire = 0UL
  let mut active = true
  for run in page.groups {
    if !active {
      break
    }
    if skip >= run.count {
      skip -= run.count
      continue
    }
    let first = run.first + skip
    skip = 0
    let end = run.first + run.count
    for i in first..<end {
      let packet = self.encode_packet(i, cancelled)
      check_range_cancel(cancelled)
      active = send(i, packet)
      check_range_cancel(cancelled)
      total += self.descriptor.block(i).length.to_uint64()
      wire += packet.length().to_uint64()
      sent += 1
      if !active {
        break
      }
    }
  }
  self.attachment.parcel_version(
    self.limits,
    self.descriptor.record_crc,
    cancelled,
  )
  let next = start_ordinal + sent
  {
    sent_blocks: sent,
    sent_bytes: total,
    wire_bytes: wire,
    next_ordinal: if next == page.blocks {
      None
    } else {
      Some(next)
    },
  }
}
