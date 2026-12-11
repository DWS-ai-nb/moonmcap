///|
/// Multi-sensor triggers use the confirmed part of each event, never the
/// tentative samples before the hold time elapsed. Each topic gets one vote.
pub(all) struct ReelTrigger {
  rules : Array[EventRule]
  minimum_topics : Int32
  minimum_span : UInt64
  before : UInt64
  after : UInt64
  start : UInt64
  end : UInt64
  closed_only : Bool
  max_events : Int32
}

///|
pub fn reel_trigger(
  rules : Array[EventRule],
  minimum_topics : Int32,
) -> ReelTrigger {
  {
    rules,
    minimum_topics,
    minimum_span: 0UL,
    before: 0UL,
    after: 0UL,
    start: 0UL,
    end: 18446744073709551615UL,
    closed_only: true,
    max_events: 4096,
  }
}

///|
pub struct ReelCoincidence {
  start : UInt64
  end : UInt64
  peak_topics : Int32
  contributors : Array[String]
  window : ReelWindow
}

///|
pub struct ReelDiscovery {
  messages : UInt64
  spans : Int32
  incomplete : Int32
  coincidences : Array[ReelCoincidence]
}

///|
priv struct ReelEdge {
  time : UInt64
  delta : Int32
  topic : Int32
}

///|
priv struct ReelSweep {
  trigger : ReelTrigger
  edges : Array[ReelEdge]
  counts : Array[Int32]
  mut active : Int32
  mut peak : Int32
  mut started : UInt64?
  mut spans : Int32
  mut incomplete : Int32
  contributors : Array[Bool]
  results : Array[ReelCoincidence]
}

///|
fn ReelTrigger::validate(self : ReelTrigger) -> Unit raise McapError {
  if self.rules.is_empty() ||
    self.rules.length() > 128 ||
    self.minimum_topics < 1 ||
    self.minimum_topics > self.rules.length() ||
    self.max_events < 1 ||
    self.max_events > 65536 ||
    self.start > self.end {
    raise Invalid(
      "invalid coincidence interval, vote threshold or event budget",
    )
  }
  let names : Map[String, Bool] = Map([])
  for rule in self.rules {
    if names.contains(rule.topic) {
      raise Invalid("coincidence rules must refer to distinct topics")
    }
    if rule.pre != 0UL || rule.post != 0UL {
      raise Invalid(
        "apply pre/post roll after consensus, not to individual rules",
      )
    }
    names[rule.topic] = true
  }
}

///|
fn make_reel_sweep(trigger : ReelTrigger) -> ReelSweep raise McapError {
  trigger.validate()
  {
    trigger,
    edges: [],
    counts: Array::make(trigger.rules.length(), 0),
    active: 0,
    peak: 0,
    started: None,
    spans: 0,
    incomplete: 0,
    contributors: Array::make(trigger.rules.length(), false),
    results: [],
  }
}

///|
fn ReelSweep::record(
  self : ReelSweep,
  topic : Int32,
  event : EventSpan,
) -> Unit raise McapError {
  if self.spans >= self.trigger.max_events {
    raise Invalid("coincidence span budget exceeded")
  }
  self.spans += 1
  if !event.closed {
    self.incomplete += 1
    if self.trigger.closed_only {
      return
    }
  }
  if event.confirmed < event.start || event.end < event.confirmed {
    raise Invalid("invalid coincidence span")
  }
  let first = if event.confirmed > self.trigger.start {
    event.confirmed
  } else {
    self.trigger.start
  }
  let last = if event.end < self.trigger.end {
    event.end
  } else {
    self.trigger.end
  }
  if first > last {
    return
  }
  self.edges.push({ time: first, delta: 1, topic, })
  // Endpoints are inclusive. Never use UInt64::max_value + 1 as a sentinel.
  if last < self.trigger.end {
    self.edges.push({ time: last + 1UL, delta: -1, topic, })
  }
}

///|
fn ReelSweep::close(self : ReelSweep, end : UInt64) -> Unit raise McapError {
  guard self.started is Some(start) else { return }
  if end - start >= self.trigger.minimum_span {
    if self.results.length() >= 4096 {
      raise Invalid("too many coincidence windows")
    }
    let contributors = []
    for i, seen in self.contributors {
      if seen {
        contributors.push(self.trigger.rules[i].topic)
      }
    }
    let window : ReelWindow = {
      id: "coincidence-\{self.results.length()}",
      start: start -
      (if self.trigger.before < start - self.trigger.start {
        self.trigger.before
      } else {
        start - self.trigger.start
      }),
      end: end +
      (if self.trigger.after < self.trigger.end - end {
        self.trigger.after
      } else {
        self.trigger.end - end
      }),
    }
    self.results.push({
      start,
      end,
      peak_topics: self.peak,
      contributors,
      window,
    })
  }
  self.started = None
  self.peak = 0
  for i in 0..<self.contributors.length() {
    self.contributors[i] = false
  }
}

///|
fn ReelSweep::finish(
  self : ReelSweep,
  messages : UInt64,
  cancelled : () -> Bool,
) -> ReelDiscovery raise McapError {
  self.edges.sort_by((a, b) => a.time.compare(b.time))
  let mut cursor = 0
  while cursor < self.edges.length() {
    check_range_cancel(cancelled)
    let time = self.edges[cursor].time
    // Apply a whole equal-time group before examining support. A sensor
    // switching off and another switching on at t must not split the run.
    while cursor < self.edges.length() && self.edges[cursor].time == time {
      let edge = self.edges[cursor]
      let prior = self.counts[edge.topic]
      let next = prior + edge.delta
      if next < 0 {
        raise Invalid("unbalanced coincidence events")
      }
      if prior == 0 && next > 0 {
        self.active += 1
      }
      if prior > 0 && next == 0 {
        self.active -= 1
      }
      self.counts[edge.topic] = next
      cursor += 1
    }
    if self.active >= self.trigger.minimum_topics {
      if self.started is None {
        self.started = Some(time)
      }
      self.peak = self.peak.max(self.active)
      for i, count in self.counts {
        if count > 0 {
          self.contributors[i] = true
        }
      }
    } else if self.started is Some(_) {
      self.close(time - 1UL)
    }
  }
  self.close(self.trigger.end)
  check_range_cancel(cancelled)
  {
    messages,
    spans: self.spans,
    incomplete: self.incomplete,
    coincidences: self.results,
  }
}

///|
/// Combine externally decoded spans, e.g. binary sensors decoded by a ROS
/// application. The outer array is parallel to trigger.rules.
pub fn combine_reel_events(
  trigger : ReelTrigger,
  spans : ArrayView[Array[EventSpan]],
  cancelled~ : () -> Bool = fn() { false },
) -> ReelDiscovery raise McapError {
  let sweep = make_reel_sweep(trigger)
  if spans.length() != trigger.rules.length() {
    raise Invalid("expected one event series per sensor")
  }
  for i, series in spans {
    for event in series {
      check_range_cancel(cancelled)
      sweep.record(i, event)
    }
  }
  sweep.finish(0UL, cancelled)
}

///|
/// Evaluate all JSON topic rules in a single chronological walk. Every
/// named sensor must be declared; silent sensors contribute zero votes.
pub fn discover_reel(
  source : QuerySource,
  trigger : ReelTrigger,
  pending_bytes~ : Int32 = 64 * 1024 * 1024,
  cancelled~ : () -> Bool = fn() { false },
) -> ReelDiscovery raise McapError {
  check_range_cancel(cancelled)
  let sweep = make_reel_sweep(trigger)
  let channels : Map[Int32, Int32] = Map([])
  let detectors : Array[EventDetector] = []
  let topics = []
  let declarations = source.declaration_log()
  for i, rule in trigger.rules {
    let mut found = false
    for channel in declarations.channels {
      if channel.topic == rule.topic {
        if found {
          raise Invalid("ambiguous sensor topic " + rule.topic)
        }
        channels[channel.id] = i
        found = true
      }
    }
    if !found {
      raise Invalid("unknown sensor topic " + rule.topic)
    }
    topics.push(rule.topic)
    detectors.push(event_detector(rule))
  }
  let stream = source.stream(
    query={
      ..all_query(),
      topics,
      start_time: trigger.start,
      end_time: trigger.end,
      limit: 2147483647,
    },
    pending_bytes~,
  )
  defer stream.cancel()
  let mut messages = 0UL
  while stream.next() is Some(message) {
    check_range_cancel(cancelled)
    guard channels.get(message.channel_id) is Some(index) else {
      raise Invalid("unexpected sensor in coincidence stream")
    }
    for signal in detectors[index].feed(message) {
      if signal is EventClosed(event) {
        sweep.record(index, event)
      }
    }
    messages += 1UL
  }
  for index, detector in detectors {
    if detector.finish() is Some(event) {
      sweep.record(index, event)
    }
  }
  sweep.finish(messages, cancelled)
}

///|
pub fn ReelDiscovery::windows(self : ReelDiscovery) -> Array[ReelWindow] {
  self.coincidences.map(item => item.window)
}

///|
pub fn ReelDiscovery::json(self : ReelDiscovery) -> Json {
  {
    "messages": self.messages.to_string(),
    "spans": self.spans,
    "incomplete": self.incomplete,
    "coincidences": self.coincidences.map(fn(hit) -> Json {
      {
        "id": hit.window.id,
        "start": hit.start.to_string(),
        "end": hit.end.to_string(),
        "peak_topics": hit.peak_topics,
        "contributors": hit.contributors.map(name => Json::string(name)),
      }
    }),
    "windows": self
    .windows()
    .map(fn(window) -> Json {
      {
        "id": window.id,
        "start": window.start.to_string(),
        "end": window.end.to_string(),
      }
    }),
  }
}

///|
pub fn decode_reel_trigger(bytes : Bytes) -> ReelTrigger raise McapError {
  let config = reel_object(parse_json_document(bytes, 1024 * 1024, 12), [
    "rules", "minimum_topics", "minimum_span", "before", "after", "start", "end",
    "closed_only", "max_events",
  ])
  let rules : Array[EventRule] = reel_array(config, "rules").map(value => {
    let fields = reel_object(value, [
      "topic", "enter", "leave", "duration", "max_gap", "cooldown",
    ])
    let rule = event_rule(
      reel_text(fields, "topic"),
      reel_text(fields, "enter"),
    )
    {
      ..rule,
      duration: reel_optional_decimal(fields, "duration", 0UL),
      max_gap: reel_optional_decimal(fields, "max_gap", rule.max_gap),
      cooldown: reel_optional_decimal(fields, "cooldown", 0UL),
      leave: if fields.contains("leave") {
        Some(reel_text(fields, "leave"))
      } else {
        None
      },
    }
  })
  let trigger : ReelTrigger = {
    rules,
    minimum_topics: reel_limit_int(config, "minimum_topics", 1),
    minimum_span: reel_optional_decimal(config, "minimum_span", 0UL),
    start: reel_optional_decimal(config, "start", 0UL),
    end: reel_optional_decimal(config, "end", 18446744073709551615UL),
    before: reel_optional_decimal(config, "before", 0UL),
    after: reel_optional_decimal(config, "after", 0UL),
    closed_only: reel_flag(config, "closed_only", true),
    max_events: reel_limit_int(config, "max_events", 4096),
  }
  trigger.validate()
  for rule in trigger.rules {
    ignore(event_detector(rule))
  }
  trigger
}
