///|
pub(all) struct TransformReport {
  input_messages : UInt64
  sampled_messages : Int32
  output_messages : Int32
  output_bytes : UInt64
  peak_temporary_bytes : UInt64
}

///|
fn transform_clock(
  time : UInt64,
  origin : UInt64,
  target : UInt64,
) -> UInt64 raise McapError {
  if target >= origin {
    let delta = target - origin
    if time > 18446744073709551615UL - delta {
      raise Invalid("transform timestamp overflow")
    }
    time + delta
  } else {
    let delta = origin - target
    if time < delta {
      raise Invalid("transform timestamp underflow")
    }
    time - delta
  }
}

///|
fn sampled_message(
  message : Message,
  options : TransformOptions,
  buckets : Map[Int32, UInt64],
) -> Bool {
  if options.sample_period == 0UL {
    return true
  }
  if message.log_time < options.sample_origin {
    return false
  }
  let bucket = (message.log_time - options.sample_origin) /
    options.sample_period
  if buckets.get(message.channel_id) == Some(bucket) {
    return false
  }
  buckets[message.channel_id] = bucket
  true
}

///|
/// Only the transform's own stable sort output and selected-message spool
/// satisfy this invariant. Their chunks are already in nondecreasing physical
/// time order, even across equal timestamps. Reversing both levels preserves
/// the inverse physical tie order without queueing every equal-time chunk.
/// Filtering is applied before the caller's sampling and pagination.
fn RangeReader::visit_sorted_spool(
  self : RangeReader,
  query : Query,
  cancelled : () -> Bool,
  visit : (Message) -> Bool raise McapError,
) -> Unit raise McapError {
  let allowed : Map[Int32, Bool] = Map([])
  for channel in self.declarations.channels {
    if query.topics.is_empty() || query.topics.contains(channel.topic) {
      allowed[channel.id] = true
    }
  }
  if allowed.is_empty() {
    return
  }
  let mut previous : UInt64? = None
  for i in 0..<self.indexes.length() {
    check_range_cancel(cancelled)
    let index = self.indexes[if query.descending {
        self.indexes.length() - 1 - i
      } else {
        i
      }]
    if index.end_time < query.start_time ||
      index.start_time > query.end_time ||
      (
        !index.message_index_offsets.is_empty() &&
        !index.message_index_offsets.any(pair => allowed.contains(pair.0))
      ) {
      continue
    }
    let records = self.load_chunk(index).records
    for j in 0..<records.length() {
      check_range_cancel(cancelled)
      let record = records[if query.descending {
          records.length() - 1 - j
        } else {
          j
        }]
      if record.opcode != 0x05 {
        continue
      }
      let message = decode_message(record.body, limits=self.limits)
      if previous is Some(time) &&
        (if query.descending {
          message.log_time > time
        } else {
          message.log_time < time
        }) {
        raise Invalid("transform spool timestamps are not sorted")
      }
      previous = Some(message.log_time)
      if allowed.contains(message.channel_id) &&
        message.log_time >= query.start_time &&
        message.log_time <= query.end_time &&
        !visit(message) {
        return
      }
    }
  }
}

///|
/// Multi-pass bounded transformation. Sorting, selected messages and merge runs
/// share the same physical temporary-space budget. No historical Message array.
pub fn stream_transform(
  source : ReadSource,
  storage : SortStorage,
  output : WriteSink,
  options : TransformOptions,
  external~ : ExternalOptions = external_options(),
  content? : JsonFilter,
  cancelled~ : () -> Bool = fn() { false },
) -> TransformReport raise McapError {
  stream_transform_impl(
    source,
    storage,
    output,
    options,
    external,
    cancelled,
    content?,
  )
}

///|
/// Select messages in Query order, prune unused declarations and keep all
/// auxiliary records, as in slice_log. The source must be stable and seekable.
/// Observers are provisional until success. Attachment positions refer to the
/// input. Discard partial output on any error, including late CRC failure.
pub fn stream_slice(
  source : ReadSource,
  storage : SortStorage,
  output : WriteSink,
  query : Query,
  external~ : ExternalOptions = external_options(),
  cancelled~ : () -> Bool = fn() { false },
  on_schema? : (Schema) -> Unit,
  on_channel? : (Channel) -> Unit,
  on_message? : (Message) -> Unit,
  on_metadata? : (Metadata) -> Unit,
  on_attachment? : (AttachmentIndex) -> Unit,
) -> TransformReport raise McapError {
  stream_transform_impl(
    source,
    storage,
    output,
    { ..transform_options(), query, },
    external,
    cancelled,
    on_schema?,
    on_channel?,
    on_message?,
    on_metadata?,
    on_attachment?,
  )
}

///|
fn stream_transform_impl(
  source : ReadSource,
  storage : SortStorage,
  output : WriteSink,
  options : TransformOptions,
  external : ExternalOptions,
  cancelled : () -> Bool,
  content? : JsonFilter,
  on_schema? : (Schema) -> Unit,
  on_channel? : (Channel) -> Unit,
  on_message? : (Message) -> Unit,
  on_metadata? : (Metadata) -> Unit,
  on_attachment? : (AttachmentIndex) -> Unit,
) -> TransformReport raise McapError {
  let work : TemporaryWorkspace = {
    storage,
    maximum: external.spool_bytes,
    live: Map([]),
    bytes: 0UL,
    peak: 0UL,
  }
  let result = try {
    let checked = { ..options, align_start: None, }
    // Existing validation checks mappings against source declarations after normalization.
    if options.query.start_time > options.query.end_time ||
      options.query.offset < 0 ||
      options.query.limit < 0 {
      raise Invalid("invalid streaming transform query")
    }
    let normalized_sink = work.create(-1)
    let nested = sort_storage(id => work.create(id), id => (storage.open)(id), id => {
      work.remove(id)
    })
    let attachments : Array[(UInt32, AttachmentRef)] = []
    let sorted = merge_for_transform(
      [source],
      nested,
      normalized_sink,
      external,
      cancelled,
      true,
      Some(attachments),
    )
    let normalized = (storage.open)(-1)
    let reader = open_reader(
      normalized,
      limits=external.limits,
      cache_bytes=0,
      summary_bytes=external.declaration_bytes,
      fallback_bytes=0,
    )
    let declarations = reader.declarations
    ignore(transform_log(declarations, checked))
    let query = {
      ..options.query,
      descending: false,
      offset: 0,
      limit: external.limits.max_records,
    }
    let buckets : Map[Int32, UInt64] = Map([])
    fn matches(message : Message) -> Bool raise McapError {
      (match content {
        None => true
        Some(filter) =>
          matches_json_message(message, declarations.channels, filter)
      }) &&
      sampled_message(message, options, buckets)
    }
    let mut count = 0
    reader.visit_sorted_spool(query, cancelled, message => {
      if matches(message) {
        count += 1
      }
      true
    })
    let skipped = options.query.offset.min(count)
    let selected = options.query.limit.min(count - skipped)
    if selected == 0 && options.align_start is Some(_) {
      raise Invalid("cannot align an empty message selection")
    }
    let begin = if options.query.descending {
      count - skipped - selected
    } else {
      skipped
    }
    let ending = begin + selected
    let staged = new_stream_writer(
      work.create(-2),
      profile=declarations.header.profile,
      options={ ..external.output, compression: Uncompressed, },
      limits=external.limits,
    )
    let used : Map[Int32, Channel] = Map([])
    let used_schemas : Map[Int32, Bool] = Map([])
    let origin = [0UL]
    buckets.clear()
    let ordinal = [0]
    if selected > 0 {
      reader.visit_sorted_spool(query, cancelled, message => {
        if !matches(message) {
          return true
        }
        let index = ordinal[0]
        ordinal[0] += 1
        if index < begin {
          return true
        }
        if index == begin {
          origin[0] = message.log_time
        }
        if !used.contains(message.channel_id) {
          let channel = declarations.channels
            .iter()
            .find_first(fn(c) { c.id == message.channel_id })
            .unwrap()
          if channel.schema_id != 0 && !used_schemas.contains(channel.schema_id) {
            let schema = declarations.schemas
              .iter()
              .find_first(fn(s) { s.id == channel.schema_id })
              .unwrap()
            staged.add_schema(schema)
            used_schemas[schema.id] = true
          }
          let rename = options.topic_map
            .iter()
            .find_first(fn(pair) { pair.0 == channel.topic })
          let renamed = {
            ..channel,
            topic: rename.map(fn(pair) { pair.1 }).unwrap_or(channel.topic),
          }
          staged.add_channel(renamed)
          used[channel.id] = renamed
        }
        let mapped = match options.align_start {
          None => message
          Some(target) =>
            {
              ..message,
              log_time: transform_clock(message.log_time, origin[0], target),
              publish_time: transform_clock(
                message.publish_time,
                origin[0],
                target,
              ),
            }
        }
        staged.append(mapped)
        ordinal[0] < ending
      })
    }
    ignore(staged.finish())
    let prepared = open_reader(
      (storage.open)(-2),
      limits=external.limits,
      summary_bytes=external.declaration_bytes,
      cache_bytes=0,
      fallback_bytes=0,
    )
    let writer = new_stream_writer(
      output,
      profile=declarations.header.profile,
      options=external.output,
      limits=external.limits,
    )
    // Keep declaration order independent of the first selected message.
    // A summary may be absent or have its own order, so use the declarations
    // collected during physical ingestion of the source.
    for schema in declarations.schemas {
      if used_schemas.contains(schema.id) {
        writer.add_schema(schema)
        if on_schema is Some(notify) {
          notify(schema)
        }
      }
    }
    for original in declarations.channels {
      if used.get(original.id) is Some(channel) {
        writer.add_channel(channel)
        if on_channel is Some(notify) {
          notify(channel)
        }
      }
    }
    let mut emitted = 0
    prepared.visit_sorted_spool(
      { ..all_query(), descending: options.query.descending, },
      cancelled,
      message => {
        if emitted >= selected {
          raise Invalid("unexpected extra staged message")
        }
        writer.append(message)
        emitted += 1
        if on_message is Some(notify) {
          notify(message)
        }
        true
      },
    )
    if emitted != selected {
      raise Invalid("transform spool lost selected messages")
    }
    // Replay the original interleaving. Only the attachment index/offset was
    // retained during normalization; no payload ever enters the sort spool.
    let mut at = 0
    let mut metadata_seen = 0U
    fn emit_attachments() -> Unit raise McapError {
      while at < attachments.length() && attachments[at].0 == metadata_seen {
        check_range_cancel(cancelled)
        let attachment = attachments[at].1
        at += 1
        let value = attachment.info()
        if (
            !options.attachment_names.is_empty() &&
            !options.attachment_names.contains(value.name)
          ) ||
          (
            !options.attachment_media_types.is_empty() &&
            !options.attachment_media_types.contains(value.media_type)
          ) ||
          value.log_time < options.attachment_start ||
          value.log_time > options.attachment_end {
          continue
        }
        let mapped = match options.align_start {
          None => value
          Some(target) =>
            {
              ..value,
              log_time: transform_clock(value.log_time, origin[0], target),
              // Preserve the MCAP unknown creation time in both record and index.
              create_time: if value.create_time == 0UL {
                0UL
              } else {
                transform_clock(value.create_time, origin[0], target)
              },
            }
        }
        writer.write_attachment(mapped, consume => {
          ignore(attachment.transfer(consume, cancelled))
        })
        if on_attachment is Some(notify) {
          notify(mapped)
        }
      }
    }
    ignore(
      scan_source_streaming(
        normalized,
        source_visitor(metadata=value => {
          emit_attachments()
          metadata_seen += 1U
          if (
              options.metadata_names.is_empty() ||
              options.metadata_names.contains(value.name)
            ) &&
            options.metadata_entries.all(fn(pair) {
              value.entries.contains(pair)
            }) {
            writer.add_metadata(value)
            if on_metadata is Some(notify) {
              notify(value)
            }
          }
        }),
        attachment_ref=_ => {
          raise Invalid("unexpected attachment in transform spool")
        },
        limits=external.limits,
        declaration_bytes=external.declaration_bytes,
        cancelled~,
      ),
    )
    emit_attachments()
    if at != attachments.length() {
      raise Invalid("transform spool lost metadata")
    }
    check_range_cancel(cancelled)
    let progress = writer.finish()
    Ok({
      input_messages: sorted.messages,
      sampled_messages: count,
      output_messages: selected,
      output_bytes: progress.bytes_written,
      peak_temporary_bytes: work.peak,
    })
  } catch {
    error => Err(error)
  }
  work.finish() catch {
    Invalid(cleanup) =>
      match result {
        Err(Invalid(reason)) => raise Invalid("\{reason}; \{cleanup}")
        Ok(_) => raise Invalid(cleanup)
      }
  }
  match result {
    Ok(report) => report
    Err(error) => raise error
  }
}

///|
pub fn transform_report_json(report : TransformReport) -> Json {
  {
    "input_messages": report.input_messages.to_string(),
    "sampled_messages": report.sampled_messages,
    "output_messages": report.output_messages,
    "output_bytes": report.output_bytes.to_string(),
    "peak_temporary_bytes": report.peak_temporary_bytes.to_string(),
  }
}

///|
pub fn FileCursor::write_ndjson(
  self : FileCursor,
  sink : WriteSink,
) -> Int32 raise McapError {
  let mut count = 0
  while self.next() is Some(message) {
    let text = messages_json([message], self.reader.declarations.channels).stringify()
    // Remove the one-element array wrapper, retaining one JSON object per line.
    sink.write(@utf8.encode((text[1:text.length() - 1].to_owned() + "\n")[:]))
    count += 1
  }
  count
}
