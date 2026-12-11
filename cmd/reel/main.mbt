///|
extern "js" fn host_args() -> FixedArray[String] =
  #| () => process.argv.slice(2)

///|
extern "js" fn report_error(message : String) -> Unit =
  #| message => { process.stderr.write(message+'\n'); process.exitCode=2; }

///|
fn check_identity(
  path : String,
  identity : String,
) -> Unit raise @mcap.McapError {
  if @nodeio.file_identity_token(path) != identity {
    raise @mcap.io_error("reel file changed during operation")
  }
}

///|
fn verify_file(
  plan : @mcap.ReelPlan,
  path : String,
) -> @mcap.ReelVerification raise @mcap.McapError {
  let token = @nodeio.file_identity_token(path)
  let scope = @nodeio.file_scope(read_ahead_bytes=0)
  defer scope.close()
  let report = plan.verify(scope.open(path))
  check_identity(path, token)
  report
}

///|
fn lookup(
  timeline : @mcap.ReelTimeline,
  command : String,
  args : Array[String],
) -> Json raise @mcap.McapError {
  if command == "timeline" {
    return timeline.json()
  }
  let start = @mcap.parse_decimal(args[2])
  if command == "ranges" {
    let end = @mcap.parse_decimal(args[3])
    let ranges = timeline.original_ranges(start, end)
    return Json::array(
      ranges.map(fn(r) -> Json {
        {
          "section": r.section,
          "start": r.start.to_string(),
          "end": r.end.to_string(),
          "output_start": r.output_start.to_string(),
          "output_end": r.output_end.to_string(),
        }
      }),
    )
  }
  let position = if command == "forward" {
    timeline.forward(start)
  } else {
    timeline.reverse(start)
  }
  match position {
    Some(p) => p.json()
    None => Json::null()
  }
}

///|
fn run(args : Array[String]) -> Json raise @mcap.McapError {
  let command = args[0]
  let expected = match command {
    "timeline" => 2
    "plan" | "preview" | "discover" | "forward" | "reverse" => 3
    "write" | "verify" | "ranges" => 4
    _ => raise @mcap.io_error("unknown reel operation")
  }
  if args.length() != expected || args.iter().any(a => a.is_empty()) {
    raise @mcap.io_error("expected reel input and arguments; see --help")
  }
  let path = args[1]
  let identity = @nodeio.file_identity_token(path)
  let scope = @nodeio.file_scope(read_ahead_bytes=0)
  errdefer scope.close()
  let source = scope.open(path)
  if command is ("forward" | "reverse" | "timeline" | "ranges") {
    let result = lookup(@mcap.read_reel_timeline(source), command, args)
    scope.close()
    check_identity(path, identity)
    return result
  }
  if command == "discover" {
    let rules = @mcap.decode_reel_trigger(
      @nodeio.read_file(args[2], maximum=1024 * 1024),
    )
    let result = @mcap.discover_reel(
      @mcap.open_clip_source(source, limits=@mcap.reel_limits().input),
      rules,
    )
    scope.close()
    check_identity(path, identity)
    return result.json()
  }
  let (recipe, limits) = @mcap.decode_reel_recipe(
    @nodeio.read_file(args[2], maximum=1024 * 1024),
  )
  let plan = @mcap.plan_reel(source, recipe, limits~, revision=() => {
    @nodeio.file_identity_token(path)
  })
  if command == "write" {
    let transaction = @nodeio.output_transaction(args[3])
    errdefer transaction.abort()
    let report = plan.write(transaction.sink())
    let proof = verify_file(plan, transaction.temporary)
    scope.close()
    check_identity(path, identity)
    transaction.publish()
    return {
      "written": report.json(),
      "verified": proof.json(),
      "file": args[3],
    }
  }
  let result = match command {
    "verify" => verify_file(plan, args[3]).json()
    "preview" => plan.preview(verify_assets=true).json()
    _ => plan.describe()
  }
  scope.close()
  check_identity(path, identity)
  result
}

///|
fn main {
  let args = Array::from_fixed_array(host_args())
  if args.is_empty() || args == ["--help"] {
    println("reel discover INPUT TRIGGERS.json")
    println("reel plan|preview INPUT RECIPE.json")
    println("reel write|verify INPUT RECIPE.json OUTPUT")
    println("reel timeline OUTPUT")
    println("reel forward|reverse OUTPUT TIME_NS")
    println("reel ranges OUTPUT PLAY_START_NS PLAY_END_NS")
    return
  }
  println(run(args).stringify()) catch {
    @mcap.Invalid(reason) => report_error(reason)
  }
}
