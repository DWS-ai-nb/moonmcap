///|
extern "js" fn host_arguments() -> FixedArray[String] =
  #| () => process.argv.slice(2)

///|
extern "js" fn fail_command(reason : String) -> Unit =
  #| message => { process.stderr.write(JSON.stringify({ error: message }) + "\n"); process.exitCode = 2; }

///|
fn count(text : String, maximum : Int32) -> Int32 raise @mcap.McapError {
  let value = @mcap.parse_decimal(text)
  if value > maximum.to_uint64() {
    raise @mcap.io_error("parcel argument exceeds \{maximum}")
  }
  value.to_int()
}

///|
fn load_manifest(path : String) -> @mcap.ParcelManifest raise @mcap.McapError {
  @mcap.decode_parcel_manifest(@nodeio.read_file(path, maximum=12582912))
}

///|
fn select_attachment(
  scope : @nodeio.FileScope,
  input : String,
  offset : UInt64,
) -> @mcap.AttachmentRef raise @mcap.McapError {
  let reader = @mcap.open_reader(scope.open(input), cache_bytes=0)
  let mut selected = None
  reader.visit_attachments(item => {
    let position = item.info().offset
    if position == offset {
      selected = Some(item)
    }
    position < offset
  })
  guard selected is Some(item) else {
    raise @mcap.io_error(
      "no top-level attachment at the requested record offset",
    )
  }
  item
}

///|
fn describe(manifest : @mcap.ParcelManifest) -> Json {
  {
    "source": manifest.source_id,
    "source_bytes": manifest.source_bytes.to_string(),
    "record_offset": manifest.index.offset.to_string(),
    "name": manifest.index.name,
    "media_type": manifest.index.media_type,
    "log_time": manifest.index.log_time.to_string(),
    "create_time": manifest.index.create_time.to_string(),
    "payload_bytes": manifest.index.data_size.to_string(),
    "blocks": manifest.blocks,
    "block_bytes": manifest.block_bytes,
    "source_crc_present": manifest.record_crc != 0U,
    "fingerprint": manifest.fingerprint.to_string(),
  }
}

///|
fn load_collection(
  scope : @nodeio.FileScope,
  path : String,
  parts : ArrayView[String],
) -> @mcap.ParcelCollection raise @mcap.McapError {
  let manifest = load_manifest(path)
  let collection = manifest.collection("local-bundles")
  for bundle in parts {
    ignore(collection.import_bundle(scope.open(bundle)))
  }
  collection
}

///|
fn request_json(request : @mcap.ParcelRequest) -> Json {
  let groups = request
    .runs()
    .map(run => {
      Json::object({
        "first": run.first,
        "count": run.count,
        "offset": run.offset.to_string(),
        "length": run.length.to_string(),
      })
    })
  {
    "blocks": request.blocks,
    "payload_bytes": request.payload_bytes.to_string(),
    "runs": groups,
    "next": match request.next {
      None => Json::null()
      Some(next) => Json::number(next.to_double())
    },
  }
}

///|
fn emit_bundle(
  scope : @nodeio.FileScope,
  input : String,
  manifest : @mcap.ParcelManifest,
  source_id : String,
  request : Bytes,
  output : String,
) -> Json raise @mcap.McapError {
  let attachment = select_attachment(scope, input, manifest.index.offset)
  let sender = manifest.bind(attachment, source_id)
  let transaction = @nodeio.output_transaction(output)
  errdefer transaction.abort()
  let sent = sender.write_bundle(request, transaction.sink())
  scope.close()
  transaction.publish()
  {
    "packets": sent.sent_blocks,
    "payload_bytes": sent.sent_bytes.to_string(),
    "bundle_bytes": sent.wire_bytes.to_string(),
  }
}

///|
fn reconstruct(
  scope : @nodeio.FileScope,
  collection : @mcap.ParcelCollection,
  output : String,
  recording : Bool,
) -> Json raise @mcap.McapError {
  let progress = collection.progress()
  if !progress.complete {
    raise @mcap.io_error(
      "missing \{progress.missing_blocks} blocks, run request first",
    )
  }
  let transaction = @nodeio.output_transaction(output)
  errdefer transaction.abort()
  let receipt = if recording {
    let writer = @mcap.new_stream_writer(transaction.sink())
    let receipt = collection.append_to(writer)
    ignore(writer.finish())
    receipt
  } else {
    collection.extract(transaction.sink())
  }
  scope.close()
  transaction.publish()
  {
    "blocks": receipt.blocks,
    "payload_bytes": receipt.payload_bytes.to_string(),
    "payload_xxh64": receipt.payload_hash.to_string(),
    "source_crc_verified": receipt.crc_verified,
    "recording": recording,
  }
}

///|
fn run(
  args : ArrayView[String],
  scope : @nodeio.FileScope,
) -> Json raise @mcap.McapError {
  match args {
    ["index", input, offset, source_id, width, output] => {
      let attachment = select_attachment(
        scope,
        input,
        @mcap.parse_decimal(offset),
      )
      let sender = attachment.parcel_sender(
        source_id,
        block_bytes=count(width, 65536),
      )
      let manifest = sender.manifest()
      scope.close()
      @nodeio.write_atomic_new(output, manifest.encode())
      describe(manifest)
    }
    ["inspect", manifest] => describe(load_manifest(manifest))
    ["split", input, source_id, path, first, blocks, output] => {
      let manifest = load_manifest(path)
      let request = manifest.request_range(
        count(first, manifest.blocks),
        count(blocks, 4096),
      )
      emit_bundle(scope, input, manifest, source_id, request.encode(), output)
    }
    ["serve", input, source_id, path, request, output] => {
      let manifest = load_manifest(path)
      let bytes = @nodeio.read_file(request, maximum=32792)
      emit_bundle(scope, input, manifest, source_id, bytes, output)
    }
    ["request", path, start, limit, target, ..] => {
      let collection = load_collection(scope, path, args[5:])
      let gaps = collection.missing(
        start=count(start, collection.manifest.blocks),
        max_blocks=count(limit, 4096),
        max_bytes=268435456UL,
        max_runs=4096,
      )
      scope.close()
      @nodeio.write_atomic_new(target, gaps.encode())
      request_json(gaps)
    }
    ["status", path, ..] => {
      let collection = load_collection(scope, path, args[2:])
      let progress = collection.progress()
      {
        "covered": progress.complete,
        "received_blocks": progress.received_blocks,
        "received_bytes": progress.received_bytes.to_string(),
        "missing_blocks": progress.missing_blocks,
        "missing_bytes": progress.missing_bytes.to_string(),
      }
    }
    ["preview", path, start, length, ..] => {
      let collection = load_collection(scope, path, args[4:])
      let offset = @mcap.parse_decimal(start)
      let size = count(length, 65536)
      let plan = collection.window(offset, size.to_uint64())
      let data = if plan.missing_blocks == 0 {
        Json::string(@mcap.encode_hex(collection.preview(offset, size)))
      } else {
        Json::null()
      }
      {
        "first": plan.first_block,
        "count": plan.block_count,
        "missing_blocks": plan.missing_blocks,
        "data_hex": data,
        "full_payload_crc_verified": false,
      }
    }
    ["extract", path, target, ..] | ["repack", path, target, ..] => {
      let collection = load_collection(scope, path, args[3:])
      reconstruct(scope, collection, target, args[0] == "repack")
    }
    _ =>
      raise @mcap.io_error(
        "parcel commands: index, inspect, split, request, serve, status, preview, extract, repack. See docs/parcel.md",
      )
  }
}

///|
fn main {
  let scope = @nodeio.file_scope(max_open=256, read_ahead_bytes=0)
  let args = Array::from_fixed_array(host_arguments())
  let action = () => {
    errdefer scope.close()
    let result = run(args[:], scope)
    scope.close()
    println(result.stringify())
  }
  action() catch {
    @mcap.Invalid(reason) => fail_command(reason)
  }
}
