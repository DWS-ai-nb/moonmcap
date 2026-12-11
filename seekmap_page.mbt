///|
/// Keep the original Message intact. time is the aligned log time and
/// ordinal is the zero-based physical Message number within its track.
pub(all) struct SeekMessage {
  track : String
  topic : String
  time : UInt64
  ordinal : Int32
  message : Message
}

///|
pub(all) struct SeekReadStats {
  scanned_blocks : Int32
  examined_messages : Int32
  decoded_chunks : Int32
  selected_payload_bytes : Int32
  requests : UInt64
  bytes_read : UInt64
}

///|
pub(all) struct SeekPage {
  rows : Array[SeekMessage]
  next : Bytes?
  plan : SeekPlan
  stats : SeekReadStats
}

///|
priv struct SeekHit {
  key : SeekKey
  header : Message
  topic : String
  block : Int32
  payload_offset : UInt64
  length : Int32
  inner : Int32?
}

///|
/// Worst-first heap. Only header metadata survives a block scan. A single
/// extra entry distinguishes a full final page from a page with successors.
priv struct SeekHeap {
  values : Array[SeekHit]
  capacity : Int32
  reverse : Bool
}

///|
fn SeekHeap::worse(self : SeekHeap, left : SeekHit, right : SeekHit) -> Bool {
  left.key.order(right.key, self.reverse) > 0
}

///|
fn SeekHeap::offer(self : SeekHeap, hit : SeekHit) -> Unit {
  let heap = self.values
  if heap.length() < self.capacity {
    let mut index = heap.length()
    heap.push(hit)
    while index > 0 {
      let parent = (index - 1) / 2
      if !self.worse(hit, heap[parent]) {
        break
      }
      heap[index] = heap[parent]
      index = parent
    }
    heap[index] = hit
    return
  }
  if !self.worse(heap[0], hit) {
    return
  }
  let mut index = 0
  while index * 2 + 1 < heap.length() {
    let left = index * 2 + 1
    let right = left + 1
    let child = if right < heap.length() && self.worse(heap[right], heap[left]) {
      right
    } else {
      left
    }
    if !self.worse(heap[child], hit) {
      break
    }
    heap[index] = heap[child]
    index = child
  }
  heap[index] = hit
}

///|
fn SeekHeap::finished(self : SeekHeap, best : SeekKey) -> Bool {
  self.values.length() == self.capacity &&
  best.order(self.values[0].key, self.reverse) >= 0
}

///|
priv struct SeekRun {
  schedule : SeekSchedule
  cancelled : () -> Bool
  budget : SeekBudget
  heap : SeekHeap
  warm : Array[Map[Int32, SeekHit]]?
  mut checked_blocks : Int32
  mut examined : Int32
  mut decoded : Int32
  mut retained : Int32
  mut requests : UInt64
  mut read_bytes : UInt64
}

///|
fn seek_run(
  schedule : SeekSchedule,
  budget : SeekBudget,
  cancelled : () -> Bool,
  page_size : Int32,
  warm : Array[Map[Int32, SeekHit]]?,
) -> SeekRun {
  {
    schedule,
    cancelled,
    budget,
    warm,
    heap: {
      values: [],
      capacity: page_size + 1,
      reverse: schedule.filter.reverse,
    },
    checked_blocks: 0,
    examined: 0,
    decoded: 0,
    retained: 0,
    requests: 0UL,
    read_bytes: 0UL,
  }
}

///|
fn SeekRun::stats(self : SeekRun) -> SeekReadStats {
  {
    scanned_blocks: self.checked_blocks,
    examined_messages: self.examined,
    decoded_chunks: self.decoded,
    selected_payload_bytes: self.retained,
    requests: self.requests,
    bytes_read: self.read_bytes,
  }
}

///|
fn SeekRun::read(
  self : SeekRun,
  map : SeekMap,
  offset : UInt64,
  length : Int32,
) -> Bytes raise McapError {
  check_range_cancel(self.cancelled)
  let before = map.source.calls
  let bytes = map.source.read_exact(offset, length)
  self.requests += (map.source.calls - before).to_uint64()
  self.read_bytes += length.to_uint64()
  check_range_cancel(self.cancelled)
  bytes
}

///|
fn SeekRun::chunk(
  self : SeekRun,
  index : SeekMap,
  block : SeekBlock,
) -> Chunk raise McapError {
  let limits = index.options.limits
  let length = bounded_length(
    block.end - block.offset - 9UL,
    limits.max_record_bytes,
    "sparse seek Chunk",
  )
  let head = cursor(self.read(index, block.offset, 9), limits)
  if head.take(1)[0] != 0x06 || head.u64() != length.to_uint64() {
    raise Invalid("sparse seek Chunk boundary changed")
  }
  let body = self.read(index, block.offset + 9UL, length)
  if crc32(body) != block.checksum {
    raise Invalid("sparse seek Chunk changed")
  }
  let chunk = decode_chunk(body, limits~)
  self.decoded += 1
  check_range_cancel(self.cancelled)
  chunk
}

///|
fn SeekRun::consider(
  self : SeekRun,
  candidate : SeekCandidate,
  track : SeekTrack,
  header : Bytes,
  payload_offset : UInt64,
  length : Int32,
  inner : Int32?,
  ordinal : Int32,
) -> Unit raise McapError {
  let filter = self.schedule.filter
  let msg = decode_message(header, limits=track.index.options.limits)
  guard track.index.names.get(msg.channel_id) is Some(topic) else {
    raise Invalid("sparse seek row references an absent Channel")
  }
  if !filter.topics.is_empty() && !filter.topics.contains(topic) {
    return
  }
  let time = track.aligned(msg.log_time)
  if time < filter.start || time > filter.end {
    return
  }
  let key : SeekKey = { time, track: candidate.best.track, ordinal, }
  if self.schedule.after is Some(previous) &&
    key.order(previous, filter.reverse) <= 0 {
    return
  }
  let hit : SeekHit = {
    key,
    header: msg,
    topic,
    block: candidate.block,
    payload_offset,
    length,
    inner,
  }
  match self.warm {
    None => self.heap.offer(hit)
    Some(latest) => {
      let state = latest[key.track]
      if state.get(msg.channel_id) is Some(old) && old.key.order(key, true) <= 0 {
        return
      }
      state[msg.channel_id] = hit
    }
  }
}

///|
fn SeekRun::scan_flat(
  self : SeekRun,
  candidate : SeekCandidate,
  track : SeekTrack,
  block : SeekBlock,
) -> Unit raise McapError {
  let index = track.index
  let limits = index.options.limits
  let mut offset = block.offset
  let mut sum = 0U
  for pos in 0..<block.count {
    if block.end - offset < 31UL {
      raise Invalid("truncated sparse seek direct record")
    }
    let prefix = self.read(index, offset, 31)
    let input = cursor(prefix, limits)
    if input.take(1)[0] != 0x05 {
      raise Invalid("sparse seek record is no longer a direct Message")
    }
    let size = input.u64()
    if size < 22UL ||
      size > block.end - offset - 9UL ||
      size > limits.max_record_bytes.to_uint64() {
      raise Invalid("invalid sparse seek Message span")
    }
    sum = crc32_extend(sum, prefix)
    self.consider(
      candidate,
      track,
      input.take(22),
      offset + 31UL,
      size.to_int() - 22,
      None,
      block.ordinal + pos,
    )
    offset += size + 9UL
  }
  if sum != block.checksum || offset != block.end {
    raise Invalid("sparse seek direct Message directory changed")
  }
}

///|
fn SeekRun::scan_chunk(
  self : SeekRun,
  candidate : SeekCandidate,
  track : SeekTrack,
  block : SeekBlock,
) -> Unit raise McapError {
  let chunk = self.chunk(track.index, block)
  let mut seen = 0
  for inner, record in chunk.records {
    check_range_cancel(self.cancelled)
    if record.opcode != 0x05 {
      continue
    }
    if seen >= block.count || record.body.length() < 22 {
      raise Invalid("inconsistent sparse seek Chunk Message count")
    }
    self.consider(
      candidate,
      track,
      record.body[:22].to_owned(),
      0UL,
      record.body.length() - 22,
      Some(inner),
      block.ordinal + seen,
    )
    seen += 1
  }
  if seen != block.count {
    raise Invalid("sparse seek Chunk lost Messages")
  }
}

///|
fn SeekRun::select(
  self : SeekRun,
  tracks : Array[SeekTrack],
) -> Unit raise McapError {
  for candidate in self.schedule.candidates {
    check_range_cancel(self.cancelled)
    if self.warm is None && self.heap.finished(candidate.best) {
      break
    }
    let track = tracks[candidate.best.track]
    let block = track.index.blocks[candidate.block]
    if self.warm is Some(latest) &&
      !self.can_improve(track, block, latest[candidate.best.track]) {
      continue
    }
    if block.count > self.budget.max_scan_messages - self.examined {
      raise Invalid("sparse seek scan budget exceeded before a complete page")
    }
    self.examined += block.count
    self.checked_blocks += 1
    if block.chunk {
      self.scan_chunk(candidate, track, block)
    } else {
      self.scan_flat(candidate, track, block)
    }
  }
}

///|
fn SeekRun::materialize(
  self : SeekRun,
  tracks : Array[SeekTrack],
  hits : Array[SeekHit],
) -> Array[SeekMessage] raise McapError {
  // Check the complete page allocation before requesting direct payloads.
  for hit in hits {
    if hit.length > self.budget.max_result_bytes - self.retained {
      raise Invalid("sparse seek page payload byte budget exceeded")
    }
    self.retained += hit.length
  }
  // Group by physical block for the second pass. The logical order of the
  // result remains time order even when different cameras interleave.
  let order = Array::makei(hits.length(), i => i)
  order.sort_by(fn(a, b) {
    let x = hits[a].key
    let y = hits[b].key
    if x.track == y.track {
      x.ordinal.compare(y.ordinal)
    } else {
      x.track.compare(y.track)
    }
  })
  let mut cached_track = -1
  let mut cached_block = -1
  let mut chunk : Chunk? = None
  let payloads = Array::make(hits.length(), b"")
  for slot in order {
    check_range_cancel(self.cancelled)
    let hit = hits[slot]
    let index = tracks[hit.key.track].index
    match hit.inner {
      None => payloads[slot] = self.read(index, hit.payload_offset, hit.length)
      Some(inner) => {
        if cached_track != hit.key.track || cached_block != hit.block {
          chunk = Some(self.chunk(index, index.blocks[hit.block]))
          cached_track = hit.key.track
          cached_block = hit.block
        }
        let records = chunk.unwrap().records
        if inner < 0 ||
          inner >= records.length() ||
          records[inner].opcode != 0x05 ||
          records[inner].body.length() != 22 + hit.length {
          raise Invalid("sparse seek Chunk payload changed between passes")
        }
        let body = records[inner].body
        if decode_message(body[:22].to_owned(), limits=index.options.limits) !=
          hit.header {
          raise Invalid("sparse seek Chunk header changed between passes")
        }
        payloads[slot] = body[22:].to_owned()
      }
    }
  }
  hits.mapi(fn(i, hit) {
    let message : Message = { ..hit.header, data: payloads[i], }
    let result : SeekMessage = {
      track: tracks[hit.key.track].name,
      topic: hit.topic,
      time: hit.key.time,
      ordinal: hit.key.ordinal,
      message,
    }
    result
  })
}

///|
/// Select and deliver one page. Each block is scanned at most once for
/// selection, then at most once for materialization. No cursor state is
/// committed on failure. Repeating the same request and token is safe.
pub fn SeekTimeline::page(
  self : SeekTimeline,
  request : SeekRequest,
  page_size~ : Int32 = 100,
  after? : Bytes,
  budget~ : SeekBudget = seek_budget(),
  cancelled~ : () -> Bool = fn() { false },
) -> SeekPage raise McapError {
  if page_size < 1 || page_size > budget.max_page_size {
    raise Invalid("invalid sparse seek page size")
  }
  let schedule = self.schedule(request, after, budget, cancelled)
  let filter = schedule.filter
  let run = seek_run(schedule, budget, cancelled, page_size, None)
  run.select(self.tracks)
  let hits = run.heap.values
  hits.sort_by(fn(a, b) { a.key.order(b.key, filter.reverse) })
  let next = if hits.length() > page_size {
    ignore(hits.pop())
    Some(filter.bookmark(hits[page_size - 1].key))
  } else {
    None
  }
  let rows = run.materialize(self.tracks, hits)
  for track in self.tracks {
    if filter.tracks.is_empty() || filter.tracks.contains(track.name) {
      track.index.check_revision()
    }
  }
  check_range_cancel(cancelled)
  { rows, next, plan: schedule.plan, stats: run.stats(), }
}
