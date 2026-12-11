///|
/// An inclusive event in the original recording. IDs survive coalescing.
pub(all) struct ReelWindow {
  id : String
  start : UInt64
  end : UInt64
}

///|
/// Original preserves timestamps. Packed drops idle time, keeping at most
/// the requested number of empty nanoseconds between adjacent sections.
pub(all) enum ReelClock {
  Original
  Packed(UInt64)
}

///|
pub struct ReelSection {
  start : UInt64
  end : UInt64
  output_start : UInt64
  output_end : UInt64
  events : ArrayView[ReelWindow]
}

///|
pub struct ReelTimeline {
  sections : ArrayView[ReelSection]
  clock : ReelClock
  events : Int32
  dropped_ns : UInt64
}

///|
pub struct ReelPosition {
  section : Int32
  original_time : UInt64
  output_time : UInt64
  events : Array[String]
}

///|
fn reel_add(a : UInt64, b : UInt64, what : String) -> UInt64 raise McapError {
  if b > 18446744073709551615UL - a {
    raise Invalid("reel " + what + " overflow")
  }
  a + b
}

///|
/// Expand event detections without wrapping either end of the recording.
pub fn reel_events(
  detections : ArrayView[EventSpan],
  before~ : UInt64 = 0UL,
  after~ : UInt64 = 0UL,
  closed_only~ : Bool = false,
) -> Array[ReelWindow] raise McapError {
  if detections.length() > 4096 {
    raise Invalid("too many reel detections")
  }
  let windows = []
  for i, event in detections {
    if event.confirmed < event.start || event.end < event.confirmed {
      raise Invalid("inconsistent reel detection")
    }
    if closed_only && !event.closed {
      continue
    }
    let first = time_before(event.start, before)
    let last = time_after(event.end, after)
    windows.push({ id: "event-\{i}", start: first, end: last, })
  }
  windows
}

///|
fn reel_name(value : String, field : String) -> Unit raise McapError {
  if value.trim().is_empty() ||
    value.length() > 1024 ||
    value.contains("\u0000") {
    raise Invalid("invalid reel " + field)
  }
}

///|
/// Merge intersecting and adjacent intervals exactly once. In packed mode
/// the gap is a ceiling: a short natural gap is never made longer.
pub fn reel_timeline(
  windows : ArrayView[ReelWindow],
  clock~ : ReelClock = Original,
) -> ReelTimeline raise McapError {
  if windows.is_empty() || windows.length() > 4096 {
    raise Invalid("expected 1 to 4096 reel windows")
  }
  let ids : Map[String, Bool] = Map([])
  let sorted : Array[ReelWindow] = []
  for event in windows {
    reel_name(event.id, "event ID")
    if event.start > event.end || ids.contains(event.id) {
      raise Invalid("reversed reel window or duplicate event ID")
    }
    ids[event.id] = true
    sorted.push(event)
  }
  sorted.sort_by((a, b) => {
    let order = a.start.compare(b.start)
    if order != 0 {
      order
    } else if a.end != b.end {
      a.end.compare(b.end)
    } else {
      a.id.compare(b.id)
    }
  })
  let sections : Array[ReelSection] = []
  let mut first = 0
  let mut previous = 0UL
  let mut dropped = 0UL
  while first < sorted.length() {
    let start = sorted[first].start
    let mut stop = sorted[first].end
    let mut next = first + 1
    while next < sorted.length() {
      let item = sorted[next]
      if item.start > stop && item.start - stop > 1UL {
        break
      }
      if item.end > stop {
        stop = item.end
      }
      next += 1
    }
    if first != 0 && clock is Packed(ceiling) {
      let gap = start - previous - 1UL
      if gap > ceiling {
        dropped += gap - ceiling
      }
    }
    sections.push({
      start,
      end: stop,
      output_start: start - dropped,
      output_end: stop - dropped,
      events: sorted[first:next],
    })
    previous = stop
    first = next
  }
  {
    sections: sections[:],
    clock,
    events: sorted.length(),
    dropped_ns: dropped,
  }
}

///|
fn ReelTimeline::locate(
  self : ReelTimeline,
  t : UInt64,
  inverse : Bool,
) -> Int32? {
  let mut left = 0
  let mut right = self.sections.length()
  while left < right {
    let mid = left + (right - left) / 2
    let current = self.sections[mid]
    let stop = if inverse { current.output_end } else { current.end }
    if stop < t {
      left = mid + 1
    } else {
      right = mid
    }
  }
  if left == self.sections.length() {
    return None
  }
  let first = self.sections[left]
  if t < (if inverse { first.output_start } else { first.start }) {
    return None
  }
  Some(left)
}

///|
fn ReelSection::position(
  self : ReelSection,
  number : Int32,
  original : UInt64,
) -> ReelPosition {
  let labels = []
  for event in self.events {
    if event.start > original {
      break
    }
    if original <= event.end {
      labels.push(event.id)
    }
  }
  {
    section: number,
    original_time: original,
    output_time: self.output_start + (original - self.start),
    events: labels,
  }
}

///|
/// Find the destination of a retained timestamp. Gaps have no destination.
pub fn ReelTimeline::forward(
  self : ReelTimeline,
  original : UInt64,
) -> ReelPosition? {
  guard self.locate(original, false) is Some(i) else { return None }
  Some(self.sections[i].position(i, original))
}

///|
/// Resolve an exported timestamp back into the original file, including every
/// overlapping event label. A timestamp in a retained gap returns None.
pub fn ReelTimeline::reverse(
  self : ReelTimeline,
  output : UInt64,
) -> ReelPosition? {
  guard self.locate(output, true) is Some(i) else { return None }
  let section = self.sections[i]
  Some(section.position(i, section.start + (output - section.output_start)))
}

///|
pub struct ReelInterval {
  section : Int32
  start : UInt64
  end : UInt64
  output_start : UInt64
  output_end : UInt64
}

///|
/// Convert a player's inclusive range to disjoint requests against the input.
/// This never requests bytes for time removed by the editor.
pub fn ReelTimeline::original_ranges(
  self : ReelTimeline,
  start : UInt64,
  end : UInt64,
) -> Array[ReelInterval] raise McapError {
  if end < start {
    raise Invalid("reversed playback interval")
  }
  let result = []
  for i, section in self.sections {
    if section.output_end < start {
      continue
    }
    if section.output_start > end {
      break
    }
    let first = if start > section.output_start {
      start
    } else {
      section.output_start
    }
    let last = if end < section.output_end { end } else { section.output_end }
    result.push({
      section: i,
      start: section.start + (first - section.output_start),
      end: section.start + (last - section.output_start),
      output_start: first,
      output_end: last,
    })
  }
  result
}

///|
pub fn ReelTimeline::json(self : ReelTimeline) -> Json {
  let clock : Json = match self.clock {
    Original => Json::null()
    Packed(gap) => Json::string(gap.to_string())
  }
  let windows : Array[Json] = []
  for section in self.sections {
    for event in section.events {
      windows.push({
        "id": event.id,
        "start": event.start.to_string(),
        "end": event.end.to_string(),
      })
    }
  }
  { "version": 1, "max_gap_ns": clock, "windows": windows }
}

///|
pub fn ReelPosition::json(self : ReelPosition) -> Json {
  {
    "section": self.section,
    "original": self.original_time.to_string(),
    "output": self.output_time.to_string(),
    "events": self.events.map(id => Json::string(id)),
  }
}
