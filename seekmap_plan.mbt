///|
/// Channel identifiers remain local to each recording. Track names distinguish
/// identical topic/id pairs recorded by separate devices.
pub struct SeekTrack {
  name : String
  priv index : SeekMap
  priv clock : ClockMap?
}

///|
pub fn seek_track(
  name : String,
  index : SeekMap,
  clock? : ClockMap,
) -> SeekTrack raise McapError {
  if name.is_empty() || name.length() > 1024 {
    raise Invalid("invalid sparse seek track name")
  }
  index.check_revision()
  // Anchor arrays are public and mutable. A bookmark must use precisely
  // the validated mapping that was used to compute the timeline key.
  let clock = match clock {
    Some(mapping) =>
      Some(clock_map(mapping.anchors, extrapolate=mapping.extrapolate))
    None => None
  }
  { name, index, clock, }
}

///|
fn SeekTrack::aligned(
  self : SeekTrack,
  time : UInt64,
) -> UInt64 raise McapError {
  match self.clock {
    Some(mapping) => mapping.map(time)
    None => time
  }
}

///|
pub fn SeekTrack::declaration_log(self : SeekTrack) -> Log {
  self.index.declaration_log()
}

///|
pub struct SeekTimeline {
  priv tracks : Array[SeekTrack]
  priv identities : Map[String, Int32]
  priv key : UInt32
}

///|
/// Time order is defined by mapped log time, input track order and original
/// physical Message order. Source log and publish timestamps remain unchanged.
pub fn seek_timeline(tracks : Array[SeekTrack]) -> SeekTimeline raise McapError {
  if tracks.is_empty() || tracks.length() > 1024 {
    raise Invalid("sparse seek timeline accepts 1..1024 tracks")
  }
  let identities : Map[String, Int32] = Map([])
  let mut key = 0U
  for i, track in tracks {
    if identities.contains(track.name) {
      raise Invalid("duplicate sparse seek track name")
    }
    identities[track.name] = i
    let index = track.index
    index.check_revision()
    let identity = @buffer.Buffer::Buffer()
    put_text(identity, track.name)
    put_text(identity, index.generation)
    identity.write_uint64_le(index.source.size)
    // Hash only the trailer field. CRC of a whole CRC-framed packet would
    // always produce the same residue.
    let end = index.directory.length()
    identity.write_bytesview(index.directory[end - 4:])
    match track.clock {
      None => identity.write_byte(0)
      Some(value) => {
        identity.write_byte(if value.extrapolate { 2 } else { 1 })
        seek_put_count(identity, value.anchors.length())
        for anchor in value.anchors {
          identity.write_uint64_le(anchor.source)
          identity.write_uint64_le(anchor.target)
        }
        // A track must be calibrated over its complete time domain.
        let stats = index.stats()
        if stats.first_time is Some(first) {
          ignore(value.map(first))
          ignore(value.map(stats.last_time.unwrap()))
        }
      }
    }
    key = crc32_extend(key, identity.to_bytes())
  }
  { tracks: tracks.copy(), identities, key, }
}

///|
pub fn SeekTimeline::track(
  self : SeekTimeline,
  name : String,
) -> SeekTrack raise McapError {
  guard self.identities.get(name) is Some(i) else {
    raise Invalid("unknown sparse seek track")
  }
  self.tracks[i]
}

///|
pub(all) struct SeekRequest {
  start_time : UInt64
  end_time : UInt64
  descending : Bool
  topics : Array[String]
  tracks : Array[String]
}

///|
/// Time bounds are inclusive in the common clock. Empty lists select all.
pub fn seek_request(
  start_time~ : UInt64 = 0UL,
  end_time~ : UInt64 = 18446744073709551615UL,
  descending~ : Bool = false,
  topics~ : Array[String] = [],
  tracks~ : Array[String] = [],
) -> SeekRequest {
  {
    start_time,
    end_time,
    descending,
    topics: topics.copy(),
    tracks: tracks.copy(),
  }
}

///|
pub(all) struct SeekBudget {
  max_candidates : Int32
  max_result_bytes : Int32
  max_page_size : Int32
  max_scan_messages : Int32
}

///|
pub fn seek_budget() -> SeekBudget {
  {
    max_candidates: 100000,
    max_result_bytes: 64 * 1024 * 1024,
    max_page_size: 10000,
    max_scan_messages: 1000000,
  }
}

///|
fn SeekBudget::check(self : SeekBudget) -> Unit raise McapError {
  if self.max_candidates < 1 ||
    self.max_page_size < 1 ||
    self.max_page_size > 1000000 ||
    self.max_result_bytes < 0 ||
    self.max_scan_messages < 1 {
    raise Invalid("invalid sparse seek query budgets")
  }
}

///|
priv struct SeekFilter {
  start : UInt64
  end : UInt64
  reverse : Bool
  tracks : Map[String, Bool]
  topics : Map[String, Bool]
  signature : UInt32
}

///|
fn seek_filter_names(
  names : Array[String],
  envelope : @buffer.Buffer,
) -> Map[String, Bool] raise McapError {
  if names.length() > 65536 {
    raise Invalid("too many sparse seek filters")
  }
  let seen : Map[String, Bool] = Map([])
  seek_put_count(envelope, names.length())
  for name in names {
    if name.length() > 65536 || seen.contains(name) {
      raise Invalid("long or repeated sparse seek filter")
    }
    put_text(envelope, name)
    if envelope.length() > 1024 * 1024 {
      raise Invalid("sparse seek filters exceed one MiB")
    }
    seen[name] = true
  }
  seen
}

///|
fn SeekTimeline::filter(
  self : SeekTimeline,
  request : SeekRequest,
) -> SeekFilter raise McapError {
  if request.start_time > request.end_time {
    raise Invalid("inverted sparse seek time interval")
  }
  let out = @buffer.Buffer::Buffer()
  out.write_uint64_le(request.start_time)
  out.write_uint64_le(request.end_time)
  out.write_byte(if request.descending { 1 } else { 0 })
  let tracks = seek_filter_names(request.tracks, out)
  let topics = seek_filter_names(request.topics, out)
  for name in request.tracks {
    ignore(self.track(name))
  }
  {
    start: request.start_time,
    end: request.end_time,
    reverse: request.descending,
    tracks,
    topics,
    signature: crc32_extend(self.key, out.to_bytes()),
  }
}

///|
priv struct SeekKey {
  time : UInt64
  track : Int32
  ordinal : Int32
}

///|
fn SeekKey::order(self : SeekKey, other : SeekKey, reverse : Bool) -> Int32 {
  let diff = if self.time != other.time {
    self.time.compare(other.time)
  } else if self.track != other.track {
    self.track.compare(other.track)
  } else {
    self.ordinal.compare(other.ordinal)
  }
  if reverse {
    -diff
  } else {
    diff
  }
}

///|
fn SeekFilter::bookmark(self : SeekFilter, key : SeekKey) -> Bytes {
  let out = @buffer.Buffer::Buffer()
  out.write_bytesview(b"MSP1"[:])
  out.write_uint_le(self.signature)
  out.write_uint64_le(key.time)
  seek_put_count(out, key.track)
  seek_put_count(out, key.ordinal)
  seek_seal(out)
}

///|
fn SeekTimeline::resume_point(
  self : SeekTimeline,
  filter : SeekFilter,
  bookmark : Bytes?,
) -> SeekKey? raise McapError {
  guard bookmark is Some(bytes) else { return None }
  let input = seek_payload(bytes, b"MSP1", 28, default_limits())
  if input.u32() != filter.signature {
    raise Invalid("resume token belongs to another recording, clock or query")
  }
  let time = input.u64()
  let track = seek_get_count(
    input,
    self.tracks.length() - 1,
    "seek bookmark track",
  )
  let selected = self.tracks[track]
  let ordinal = seek_get_count(
    input,
    selected.index.total - 1,
    "seek bookmark ordinal",
  )
  input.finish()
  if time < filter.start ||
    time > filter.end ||
    (!filter.tracks.is_empty() && !filter.tracks.contains(selected.name)) {
    raise Invalid("seek bookmark outside request")
  }
  Some({ time, track, ordinal, })
}

///|
priv struct SeekCandidate {
  block : Int32
  best : SeekKey
  latest : UInt64
  earliest : UInt64
  possible : Int32
}

///|
/// Candidate counts and spans are conservative upper bounds, not exact
/// transfer estimates: direct records need only headers until selected.
pub(all) struct SeekPlan {
  candidate_blocks : Int32
  candidate_messages : UInt64
  candidate_span_bytes : UInt64
  excluded_blocks : UInt64
  earliest : UInt64?
  latest : UInt64?
}

///|
priv struct SeekSchedule {
  filter : SeekFilter
  after : SeekKey?
  candidates : Array[SeekCandidate]
  plan : SeekPlan
}

///|
fn SeekTrack::candidate(
  self : SeekTrack,
  id : Int32,
  pos : Int32,
  filter : SeekFilter,
  after : SeekKey?,
) -> SeekCandidate? raise McapError {
  let block = self.index.blocks[pos]
  let mut earliest = 18446744073709551615UL
  let mut latest = 0UL
  let mut possible = 0
  for band in block.bands {
    if !filter.topics.is_empty() &&
      !filter.topics.contains(self.index.names[band.channel]) {
      continue
    }
    let first = self.aligned(band.first)
    let last = self.aligned(band.last)
    if last < filter.start || first > filter.end {
      continue
    }
    if first < earliest {
      earliest = first
    }
    if last > latest {
      latest = last
    }
    possible += band.count
  }
  if possible == 0 {
    return None
  }
  if earliest < filter.start {
    earliest = filter.start
  }
  if latest > filter.end {
    latest = filter.end
  }
  let low : SeekKey = { time: earliest, track: id, ordinal: block.ordinal, }
  let high : SeekKey = {
    time: latest,
    track: id,
    ordinal: block.ordinal + block.count - 1,
  }
  let (best, worst) = if filter.reverse { (high, low) } else { (low, high) }
  if after is Some(key) && worst.order(key, filter.reverse) <= 0 {
    return None
  }
  Some({ block: pos, best, earliest, latest, possible, })
}

///|
fn SeekTimeline::schedule(
  self : SeekTimeline,
  request : SeekRequest,
  bookmark : Bytes?,
  budget : SeekBudget,
  cancelled : () -> Bool,
) -> SeekSchedule raise McapError {
  budget.check()
  check_range_cancel(cancelled)
  let filter = self.filter(request)
  let after = self.resume_point(filter, bookmark)
  let candidates = []
  let mut excluded = 0UL
  let mut span = 0UL
  let mut possible = 0UL
  let mut earliest = 18446744073709551615UL
  let mut latest = 0UL
  for id, track in self.tracks {
    if !filter.tracks.is_empty() && !filter.tracks.contains(track.name) {
      continue
    }
    track.index.check_revision()
    for pos, block in track.index.blocks {
      check_range_cancel(cancelled)
      match track.candidate(id, pos, filter, after) {
        None => excluded += 1UL
        Some(item) => {
          if candidates.length() >= budget.max_candidates {
            raise Invalid("sparse seek candidate block budget exceeded")
          }
          let size = block.end - block.offset
          if size > 18446744073709551615UL - span {
            raise Invalid("combined sparse seek source span overflow")
          }
          if item.earliest < earliest {
            earliest = item.earliest
          }
          if item.latest > latest {
            latest = item.latest
          }
          possible += item.possible.to_uint64()
          span += size
          candidates.push(item)
        }
      }
    }
  }
  candidates.sort_by(fn(a, b) { a.best.order(b.best, filter.reverse) })
  check_range_cancel(cancelled)
  let plan : SeekPlan = {
    candidate_blocks: candidates.length(),
    candidate_messages: possible,
    candidate_span_bytes: span,
    excluded_blocks: excluded,
    earliest: if candidates.is_empty() {
      None
    } else {
      Some(earliest)
    },
    latest: if candidates.is_empty() {
      None
    } else {
      Some(latest)
    },
  }
  { filter, after, candidates, plan, }
}

///|
/// Plan from the sparse directory only. The revision callback may perform a
/// metadata lookup, but no message payloads are needed by the planner.
pub fn SeekTimeline::plan(
  self : SeekTimeline,
  request : SeekRequest,
  after? : Bytes,
  budget~ : SeekBudget = seek_budget(),
  cancelled~ : () -> Bool = fn() { false },
) -> SeekPlan raise McapError {
  self.schedule(request, after, budget, cancelled).plan
}
