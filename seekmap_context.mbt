///|
/// A channel may exist but have no sample before the requested time. Report
/// the absence explicitly instead of silently replacing it with another device.
pub(all) struct SeekMissing {
  track : String
  channel_id : Int32
  topic : String
}

///|
pub(all) struct SeekWarmup {
  rows : Array[SeekMessage]
  missing : Array[SeekMissing]
  plan : SeekPlan
  stats : SeekReadStats
}

///|
/// Examine the band for each channel independently. A camera with a late
/// timestamp must not force older, already resolved IMU state to be decoded.
fn SeekRun::can_improve(
  self : SeekRun,
  track : SeekTrack,
  block : SeekBlock,
  latest : Map[Int32, SeekHit],
) -> Bool raise McapError {
  let filter = self.schedule.filter
  for band in block.bands {
    let topic = track.index.names[band.channel]
    if !filter.topics.is_empty() && !filter.topics.contains(topic) {
      continue
    }
    let earliest = track.aligned(band.first)
    let latest_possible = track.aligned(band.last)
    if earliest > filter.end || latest_possible < filter.start {
      continue
    }
    guard latest.get(band.channel) is Some(old) else { return true }
    let upper = if latest_possible > filter.end {
      filter.end
    } else {
      latest_possible
    }
    if upper > old.key.time ||
      (
        upper == old.key.time &&
        block.ordinal + block.count - 1 > old.key.ordinal
      ) {
      return true
    }
  }
  false
}

///|
/// Last state from each selected Channel within an inclusive pre-roll
/// interval. This is a separate operation from ordinary paging: no page
/// offset or global top-k is allowed to discard a slowly updated channel.
/// The returned rows are ordered for replay, oldest to newest.
pub fn SeekTimeline::warmup(
  self : SeekTimeline,
  at : UInt64,
  max_age~ : UInt64 = 18446744073709551615UL,
  topics~ : Array[String] = [],
  tracks~ : Array[String] = [],
  budget~ : SeekBudget = seek_budget(),
  cancelled~ : () -> Bool = fn() { false },
) -> SeekWarmup raise McapError {
  let start_time = if max_age >= at { 0UL } else { at - max_age }
  let request = seek_request(
    start_time~,
    end_time=at,
    topics~,
    tracks~,
    descending=true,
  )
  let schedule = self.schedule(request, None, budget, cancelled)
  let filter = schedule.filter
  let states : Array[Map[Int32, SeekHit]] = Array::makei(self.tracks.length(), fn(
    _,
  ) {
    Map([])
  })
  let selected : Array[(Int32, Channel)] = []
  for id, track in self.tracks {
    if !filter.tracks.is_empty() && !filter.tracks.contains(track.name) {
      continue
    }
    for channel in track.index.declarations.channels {
      if !filter.topics.is_empty() && !filter.topics.contains(channel.topic) {
        continue
      }
      if selected.length() >= budget.max_page_size {
        raise Invalid("sparse seek warmup channel limit exceeded")
      }
      selected.push((id, channel))
    }
  }
  let run = seek_run(schedule, budget, cancelled, 0, Some(states))
  run.select(self.tracks)
  let hits = []
  let missing = []
  for pair in selected {
    let (id, channel) = pair
    match states[id].get(channel.id) {
      None =>
        missing.push({
          track: self.tracks[id].name,
          topic: channel.topic,
          channel_id: channel.id,
        })
      Some(hit) => hits.push(hit)
    }
  }
  hits.sort_by(fn(a, b) { a.key.order(b.key, false) })
  let rows = run.materialize(self.tracks, hits)
  for track in self.tracks {
    if filter.tracks.is_empty() || filter.tracks.contains(track.name) {
      track.index.check_revision()
    }
  }
  check_range_cancel(cancelled)
  { rows, missing, plan: schedule.plan, stats: run.stats(), }
}

///|
/// The earlier sample is strictly before the target. The later one may
/// coincide. Equal distances resolve to the earlier sample.
pub(all) struct SeekNeighbors {
  earlier : SeekMessage?
  later : SeekMessage?
  nearest : SeekMessage?
  distance : UInt64?
}

///|
/// Bound each direction separately. Each side requires at most one result
/// payload and a second header for lookahead, independent of the time gap.
pub fn SeekTimeline::neighbors(
  self : SeekTimeline,
  at : UInt64,
  tolerance~ : UInt64 = 18446744073709551615UL,
  topics~ : Array[String] = [],
  tracks~ : Array[String] = [],
  budget~ : SeekBudget = seek_budget(),
  cancelled~ : () -> Bool = fn() { false },
) -> SeekNeighbors raise McapError {
  let lower = if at > tolerance { at - tolerance } else { 0UL }
  let upper = if tolerance > 18446744073709551615UL - at {
    18446744073709551615UL
  } else {
    at + tolerance
  }
  let topics = topics.copy()
  let tracks = tracks.copy()
  let earlier = if lower == at {
    None
  } else {
    self.page(
      seek_request(
        start_time=lower,
        end_time=at - 1UL,
        descending=true,
        topics~,
        tracks~,
      ),
      page_size=1,
      budget~,
      cancelled~,
    ).rows.get(0)
  }
  let later = self.page(
    seek_request(start_time=at, end_time=upper, topics~, tracks~),
    page_size=1,
    budget~,
    cancelled~,
  ).rows.get(0)
  let nearest = match (earlier, later) {
    (Some(left), Some(right)) =>
      if at - left.time <= right.time - at {
        earlier
      } else {
        later
      }
    (None, _) => later
    (_, None) => earlier
  }
  let distance = nearest.map(fn(row) {
    if row.time < at {
      at - row.time
    } else {
      row.time - at
    }
  })
  { earlier, later, nearest, distance, }
}
