///|
/// A forward event player keeps a fixed source/filter domain. Seeking changes
/// only the active lower time bound and commits the new cursor after both
/// pre-roll and the first event page are ready.
pub struct SeekPlayer {
  priv timeline : SeekTimeline
  priv domain : SeekRequest
  priv page_size : Int32
  priv budget : SeekBudget
  priv mut start : UInt64
  priv mut after : Bytes?
  priv mut exhausted : Bool
  priv mut busy : Bool
  priv mut delivered : UInt64
}

///|
pub(all) struct SeekPosition {
  start_time : UInt64
  after : Bytes?
  exhausted : Bool
  delivered : UInt64
}

///|
pub(all) struct SeekJump {
  context : SeekWarmup?
  page : SeekPage
}

///|
pub fn SeekTimeline::player(
  self : SeekTimeline,
  request : SeekRequest,
  page_size~ : Int32 = 100,
  budget~ : SeekBudget = seek_budget(),
  after? : Bytes,
) -> SeekPlayer raise McapError {
  budget.check()
  if request.descending || page_size < 1 || page_size > budget.max_page_size {
    raise Invalid(
      "sparse seek player requires ascending pages of a permitted size",
    )
  }
  let domain = {
    ..request,
    topics: request.topics.copy(),
    tracks: request.tracks.copy(),
  }
  let filter = self.filter(domain)
  ignore(self.resume_point(filter, after))
  {
    timeline: self,
    domain,
    page_size,
    budget,
    start: domain.start_time,
    after,
    exhausted: false,
    busy: false,
    delivered: 0UL,
  }
}

///|
pub fn SeekPlayer::position(self : SeekPlayer) -> SeekPosition {
  {
    start_time: self.start,
    after: self.after,
    exhausted: self.exhausted,
    delivered: self.delivered,
  }
}

///|
fn SeekPlayer::enter(self : SeekPlayer) -> Unit raise McapError {
  if self.busy {
    raise Invalid("cannot reenter a sparse seek player during a read")
  }
  self.busy = true
}

///|
fn SeekPlayer::commit_page(self : SeekPlayer, page : SeekPage) -> Unit {
  self.delivered += page.rows.length().to_uint64()
  self.after = page.next
  self.exhausted = page.next is None
}

///|
/// A failed read or cancellation leaves the previous bookmark available.
pub fn SeekPlayer::next(
  self : SeekPlayer,
  cancelled~ : () -> Bool = fn() { false },
) -> SeekPage? raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  if self.exhausted {
    return None
  }
  let request = { ..self.domain, start_time: self.start, }
  let after = self.after
  let page = self.timeline.page(
    request,
    after?,
    page_size=self.page_size,
    budget=self.budget,
    cancelled~,
  )
  self.commit_page(page)
  Some(page)
}

///|
/// Context covers [at-max_age, at), clipped at zero, including samples
/// before the player's domain when necessary. It is kept separate from
/// the first page so equal timestamps at the jump are never emitted twice.
/// Each operation has its own scan budget; retained payloads share one cap.
pub fn SeekPlayer::jump(
  self : SeekPlayer,
  at : UInt64,
  context_topics~ : Array[String] = [],
  max_age~ : UInt64 = 18446744073709551615UL,
  cancelled~ : () -> Bool = fn() { false },
) -> SeekJump raise McapError {
  self.enter()
  defer {
    self.busy = false
  }
  if at < self.domain.start_time || at > self.domain.end_time {
    raise Invalid("sparse seek jump is outside the player domain")
  }
  let context = if at == 0UL || max_age == 0UL || context_topics.is_empty() {
    None
  } else {
    Some(
      self.timeline.warmup(
        at - 1UL,
        max_age=max_age - 1UL,
        topics=context_topics,
        tracks=self.domain.tracks,
        budget=self.budget,
        cancelled~,
      ),
    )
  }
  let used = context.map(item => item.stats.selected_payload_bytes).unwrap_or(0)
  let budget = {
    ..self.budget,
    max_result_bytes: self.budget.max_result_bytes - used,
  }
  let page = self.timeline.page(
    { ..self.domain, start_time: at, },
    page_size=self.page_size,
    budget~,
    cancelled~,
  )
  check_range_cancel(cancelled)
  self.start = at
  self.delivered = 0UL
  self.commit_page(page)
  { context, page, }
}
