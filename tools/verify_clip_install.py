"""Run a clean external consumer against the actual archive, or the public registry.

Default mode seeds a private, temporary offline cache from the candidate ZIP.
--registry starts with an empty cache and fetches the exact public version.
Both use moon add in a new standalone module without workspace/path overrides.
Neither mode publishes or changes the login.
"""
from pathlib import Path, PurePosixPath
import argparse
import hashlib
import json
import os
import re
import shutil
import urllib.request
import subprocess
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
MOON = os.environ.get("MOON", "moon")
MODULE = "DWS-ai-nb/moonmcap"
API = [
    "stream_slice", "open_clip_source", "stream_transform", "scan_source_streaming",
    "RangeReader::attachment_catalog", "RangeReader::query_scan",
    "AttachmentRef::copy_to", "StreamWriter::begin_attachment", "copy_clip_auxiliary",
    "build_seek_map", "open_seek_map", "SeekMap::encode", "SeekMap::stats",
    "seek_track", "seek_timeline", "seek_request", "SeekTimeline::page",
    "SeekTimeline::player", "SeekPlayer::jump",
    "AttachmentRef::parcel_sender", "ParcelSender::manifest", "ParcelManifest::encode",
    "decode_parcel_manifest", "new_parcel_store", "ParcelManifest::receiver",
    "ParcelSender::packet", "ParcelReceiver::accept", "ParcelReceiver::checkpoint",
    "ParcelManifest::resume_receiver", "ParcelReceiver::progress", "ParcelReceiver::missing",
    "ParcelRequest::encode", "ParcelSender::dispatch", "ParcelReceiver::finish",
    "reel_recipe", "plan_reel", "ReelPlan::assets", "ReelPlan::write", "ReelPlan::verify",
    "read_reel_timeline", "ReelTimeline::reverse",
]
CHECKS = ("CLIP", "SEEKMAP", "PARCEL", "REEL")

CONSUMER = r'''///|
test "verify the installed clip API with a 17 MiB payload" {
  let encoded = @buffer.Buffer::Buffer()
  let writer = @mcap.new_stream_writer(@mcap.new_write_sink(b => encoded.write_bytesview(b[:])))
  writer.add_channel({
    id: 1, schema_id: 0, topic: "/sensor", message_encoding: "raw", metadata: [],
  })
  let upload = writer.begin_attachment(
    "calibration", "application/octet-stream", 17825792UL,
    log_time=10UL, create_time=7UL,
  )
  for i in 0..<272 {
    upload.write(Bytes::make(65536, (i % 251).to_byte()))
  }
  upload.finish()
  for n in [10UL, 20UL] {
    writer.append({ channel_id: 1, sequence: 1U, log_time: n, publish_time: n, data: b"ok", })
  }
  ignore(writer.finish())
  let input = encoded.to_bytes()
  let mut read_bytes = 0UL
  let source = @mcap.new_read_source(input.length().to_uint64(), (offset, size) => {
    if size > 65536 { raise @mcap.io_error("oversized source request") }
    read_bytes += size.to_uint64()
    input[offset.to_int():offset.to_int() + size].to_owned()
  })
  // Build, persist and reopen the sparse index without reading the calibration.
  let sparse = @mcap.build_seek_map(source, () => "input-v1")
  let reopened = @mcap.open_seek_map(
    source, sparse.encode(), () => "input-v1", verify_directory=true,
  )
  assert_eq(reopened.stats().messages, 2)
  assert_true(reopened.stats().skipped_attachment_record_bytes > 17825792UL)
  let timeline = @mcap.seek_timeline([@mcap.seek_track("rig", reopened)])
  let request = @mcap.seek_request(topics=["/sensor"])
  let first = timeline.page(request, page_size=1)
  assert_eq(first.rows.map(r => r.message.log_time), [10UL])
  let last = timeline.page(request, page_size=1, after=first.next.unwrap())
  assert_eq(last.rows.map(r => r.message.log_time), [20UL])
  assert_true(last.next is None)
  let jump = timeline.player(request, page_size=1).jump(20UL, context_topics=["/sensor"])
  assert_eq(jump.context.unwrap().rows.map(r => r.time), [10UL])
  assert_eq(jump.page.rows.map(r => r.time), [20UL])
  assert_true(read_bytes < 65536UL)
  println("MOONMCAP_SEEKMAP_17M_OK")
  let mut seen = 0
  let count = @mcap.scan_source_streaming(
    source, @mcap.source_visitor(), attachment_ref=_ => seen += 1,
  )
  assert_eq((count, seen), (2UL, 1))
  let selected = { ..@mcap.all_query(), start_time: 20UL, topics: ["/sensor"], }
  let events = @mcap.open_clip_source(source).stream(query=selected)
  assert_true(events.next() is Some(_))
  assert_true(events.next() is None)
  let runs : Map[Int32, @buffer.Buffer] = Map([])
  let storage = @mcap.sort_storage(
    id => {
      let buf = @buffer.Buffer::Buffer()
      runs[id] = buf
      @mcap.new_write_sink(b => buf.write_bytesview(b[:]))
    },
    id => @mcap.memory_source(runs[id].to_bytes()),
    id => runs.remove(id),
  )
  let result = @buffer.Buffer::Buffer()
  let report = @mcap.stream_slice(
    source, storage,
    @mcap.new_write_sink(b => {
      if b.length() > 65536 { raise @mcap.io_error("oversized destination write") }
      result.write_bytesview(b[:])
    }),
    selected,
    external={ ..@mcap.external_options(), spool_bytes: 1048576UL, },
  )
  assert_true(runs.is_empty())
  assert_eq(report.output_messages, 1)
  let reader = @mcap.open_reader(@mcap.memory_source(result.to_bytes()), fallback_bytes=0)
  assert_eq(reader.query_scan(@mcap.all_query()).messages.map(m => m.log_time), [20UL])
  let files = reader.attachment_catalog(verify_coverage=true).select().items()
  assert_eq(files.length(), 1)
  assert_eq(files[0].info().data_size, 17825792UL)
  let mut blocks = 0
  let valid = files[0].copy_to(@mcap.new_write_sink(b => {
    if b != Bytes::make(65536, (blocks % 251).to_byte()) {
      raise @mcap.io_error("wrong attachment payload")
    }
    blocks += 1
  }))
  assert_true(valid)
  assert_eq(blocks, 272)
  // Download the second half backwards. After restart request only the missing half.
  let sender = files[0].parcel_sender("clipped-v1", block_bytes=65536)
  let manifest = @mcap.decode_parcel_manifest(sender.manifest().encode())
  assert_eq(manifest.blocks, 272)
  let data : Map[UInt64, Bytes] = Map([])
  let store = @mcap.new_parcel_store(
    "stage", (offset, _size) => data[offset], (offset, b) => data[offset] = b,
  )
  let receiver = manifest.receiver(store)
  for i in 0..<136 {
    ignore(receiver.accept(sender.packet(271 - i)))
  }
  let resumed = manifest.resume_receiver(store, receiver.checkpoint())
  assert_eq(resumed.progress().received_blocks, 136)
  let sent = sender.dispatch(resumed.missing().encode(), (_, packet) => {
    ignore(resumed.accept(packet))
    true
  })
  assert_eq(sent.sent_bytes, 8912896UL)
  let receipt = resumed.finish()
  assert_true(receipt.crc_verified)
  assert_eq(receipt.payload_bytes, 17825792UL)
  for i in 0..<272 {
    assert_eq(data[i.to_uint64() * 65536UL], Bytes::make(65536, (i % 251).to_byte()))
  }
  println("MOONMCAP_PARCEL_17M_OK")
  // Verify the API, not only the interface file. Reject all attachments
  // during transform, then exercise the auxiliary-copy path separately.
  let filtered = @buffer.Buffer::Buffer()
  let transformed = @mcap.stream_transform(
    source, storage, @mcap.new_write_sink(b => filtered.write_bytesview(b[:])),
    { ..@mcap.transform_options(), query: selected, attachment_names: ["absent"], },
    external={ ..@mcap.external_options(), spool_bytes: 1048576UL, },
  )
  assert_eq(transformed.output_messages, 1)
  assert_true(@mcap.read_log(filtered.to_bytes()).attachments.is_empty())
  assert_true(runs.is_empty())
  let mut parts = 0
  let auxiliary = @mcap.new_stream_writer(@mcap.new_write_sink(b => {
    if b.length() == 65536 { parts += 1 }
  }))
  assert_eq(@mcap.copy_clip_auxiliary(source, auxiliary), 2UL)
  ignore(auxiliary.finish())
  assert_eq(parts, 272)
  println("MOONMCAP_CLIP_17M_OK")
  // Carry the last calibration into a section starting after its record time.
  let plan = @mcap.plan_reel(source, {
    ..@mcap.reel_recipe([{ id: "late", start: 20UL, end: 20UL, }]),
    topics: ["/sensor"], clock: @mcap.Packed(0UL),
    assets: [{
      name: "calibration", media_type: Some("application/octet-stream"),
      policy: @mcap.CarryLatest, required: true, max_age: Some(10UL),
    }],
  })
  assert_true(plan.assets()[0].carried)
  assert_eq(plan.assets()[0].output_time, 20UL)
  let reel = @buffer.Buffer::Buffer()
  let output = plan.write(@mcap.new_write_sink(b => {
    if b.length() > 65536 { raise @mcap.io_error("oversized reel write") }
    reel.write_bytesview(b[:])
  }))
  let copy = @mcap.memory_source(reel.to_bytes())
  let proof = plan.verify(copy)
  assert_eq(proof.output_bytes, output.output_bytes)
  assert_eq(proof.messages, 1UL)
  assert_eq(proof.asset_bytes, 17825792UL)
  assert_eq(proof.attachment_checksums, 1)
  assert_eq(proof.input_payload_windows, 272UL)
  assert_eq(@mcap.read_reel_timeline(copy).reverse(20UL).unwrap().events, ["late"])
  println("MOONMCAP_REEL_17M_OK")
}
'''


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def run(cwd, *args, env=None):
    p = subprocess.run([MOON, *args], cwd=cwd, env=env, capture_output=True,
                       text=True, encoding="utf-8", errors="replace", timeout=600)
    if p.returncode:
        raise RuntimeError(f"moon {args} failed\n{p.stdout[-2000:]}\n{p.stderr[-2000:]}")
    return p.stdout + p.stderr


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def seed(home, record, archive):
    # A local test fixture only. Never write the caller's index or login.
    require(sha(archive) == record["checksum"], "cached archive checksum mismatch")
    name = record["name"]
    index = home / "registry/index/user" / (name + ".index")
    target = home / "registry/cache" / name / (record["version"] + ".zip")
    target.parent.mkdir(parents=True, exist_ok=True)
    index.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(archive, target)
    index.write_bytes((json.dumps(record) + "\n").encode())


def prepare_offline(home, archive, version, manifest):
    cache = Path(os.environ.get("MOON_HOME") or Path.home() / ".moon") / "registry"
    deps = dict(re.findall(r'^\s*"([\w.-]+/[\w.-]+)@(\d+\.\d+\.\d+)",', manifest, re.M))
    require(set(deps) == {"moonbitlang/async"}, "review changed dependency closure")
    for name, ver in deps.items():
        lines = (cache / "index/user" / (name + ".index")).read_text(encoding="utf-8").splitlines()
        dep, = [row for row in map(json.loads, lines) if row["version"] == ver and not row["yanked"]]
        require(dep["name"] == name and not dep.get("deps"), "unexpected async dependencies")
        seed(home, dep, cache / "cache" / name / (ver + ".zip"))
    seed(home, {"name": MODULE, "version": version, "deps": deps, "yanked": False,
                "license": "MIT", "preferred_target": "js", "checksum": sha(archive)}, archive)


def check_installed(archive, dependency):
    require(dependency.is_dir() and dependency.resolve() == dependency.absolute(),
            "expected a physical installation inside the new consumer")
    with zipfile.ZipFile(archive) as package:
        files = [n for n in package.namelist() if not n.endswith("/")]
        require(len(files) == len(set(files)) and "moon.mod" in files, "invalid archive inventory")
        for name in files:
            path = PurePosixPath(name)
            require(not path.is_absolute() and ".." not in path.parts and "\\" not in name
                    and ":" not in name, "invalid archive path")
            installed = dependency / name
            require(installed.resolve().is_relative_to(dependency)
                    and installed.read_bytes() == package.read(name),
                    "installed file differs from the archive: " + name)
        require(set(files) == {p.relative_to(dependency).as_posix()
                               for p in dependency.rglob("*") if p.is_file()},
                "installed tree has extra or missing files")
    return len(files)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--audited", action="store_true", help="require the ZIP from package_audit.py")
    modes.add_argument("--registry", action="store_true", help="install publicly released version")
    modes.add_argument("--archive", type=Path, help="test an existing local ZIP without rebuilding")
    args = parser.parse_args()
    manifest = (ROOT / "moon.mod").read_text(encoding="utf-8")
    require(f'name = "{MODULE}"' in manifest, "unexpected module owner")
    version = re.search(r'^version = "(\d+\.\d+\.\d+)"$', manifest, re.M)[1]
    coordinate = f"{MODULE}@{version}"
    work = ROOT / "_interop/clip-install"
    work.mkdir(parents=True, exist_ok=True)
    mode = "registry" if args.registry else "archive"
    output = work / (mode + ".json")
    output.unlink(missing_ok=True)
    report = {"mode": mode, "module": MODULE, "version": version, "registry_install": args.registry,
              "source_checkout_as_dependency": False, "attachment_bytes": 17825792, "targets": [],
              "workspace_override": False, "private_moon_home": True,
              "resolution": "public registry" if args.registry else "offline fixture from candidate ZIP"}
    with tempfile.TemporaryDirectory(dir=work) as temp:
        root = Path(temp).resolve()
        home = root / "home"
        consumer = root / "consumer"
        home.mkdir()
        consumer.mkdir()
        require(not any((p / "moon.work").exists() for p in [consumer, *consumer.parents]),
                "a moon.work could override the candidate")
        env = dict(os.environ, MOON_HOME=str(home))
        (consumer / "moon.mod").write_text(
            'name = "local/clip-verification"\nversion = "0.0.1"\n', encoding="utf-8")
        (consumer / "moon.pkg").write_text(
            f'import {{ "{MODULE}" @mcap, "moonbitlang/core/buffer", }} for "test"\n', encoding="utf-8")
        (consumer / "verify_test.mbt").write_text(CONSUMER, encoding="utf-8")
        if args.registry:
            with urllib.request.urlopen("https://mooncakes.io/api/v0/modules/" + coordinate,
                                        timeout=60) as response:
                public = json.load(response)
            require(public["module"] == MODULE and public["version"] == version
                    and public["build_status"] == "success" and not public["yanked"],
                    "requested release not available")
            expected = public["metadata"]["checksum"].lower()
            require(re.fullmatch(r"[0-9a-f]{64}", expected), "invalid registry checksum")
            run(consumer, "update", env=env)
        else:
            if args.audited:
                audit = json.loads((ROOT / "_interop/package/report.json").read_text(encoding="utf-8"))
                candidate = ROOT / f"_build/publish/DWS-ai-nb-moonmcap-{version}.zip"
                require(audit["version"] == version and audit["all_members_match_index"]
                        and audit["sha256"] == sha(candidate), "audit and install ZIP differ")
            elif args.archive:
                candidate = args.archive.resolve(strict=True)
            else:
                run(ROOT, "package", "--frozen")
                candidate = ROOT / f"_build/publish/DWS-ai-nb-moonmcap-{version}.zip"
            require(candidate.is_file(), "candidate ZIP missing")
            expected = sha(candidate)
            with zipfile.ZipFile(candidate) as package:
                packaged_manifest = package.read("moon.mod").decode("utf-8")
            require(packaged_manifest.replace("\r\n", "\n") == manifest,
                    "candidate moon.mod differs from the release manifest")
            prepare_offline(home, candidate, version, packaged_manifest)
        run(consumer, "add", "--no-update", coordinate, env=env)
        tree = run(consumer, "tree", env=env)
        require(re.search(re.escape(coordinate) + r"\s*$", tree, re.M),
                "resolver selected the wrong dependency")
        dependency = consumer / ".mooncakes" / MODULE
        archive = home / "registry/cache" / MODULE / (version + ".zip")
        require(sha(archive) == expected, "resolved ZIP differs from the requested release")
        report["archive_sha256"] = expected
        report["installed_files_compared"] = check_installed(archive, dependency)
        report["dependency"] = coordinate
        mod = (dependency / "moon.mod").read_text(encoding="utf-8")
        require(re.findall(r'^name = "([^"]+)"$', mod, re.M) == [MODULE]
                and re.findall(r'^version = "([^"]+)"$', mod, re.M) == [version],
                "unexpected module metadata")
        interface = (dependency / "pkg.generated.mbti").read_text(encoding="utf-8")
        for symbol in API:
            require("pub fn " + symbol + "(" in interface, symbol + " missing from package")
        report["public_api"] = API
        for target in ["js", "wasm"]:
            run(consumer, "check", "--target", target, "--deny-warn", env=env)
            text = run(consumer, "test", "verify_test.mbt", "--target", target, "--deny-warn", env=env)
            require("passed: 1" in text, text[-800:])
            for scenario in CHECKS:
                require(f"MOONMCAP_{scenario}_17M_OK" in text,
                        f"{target} did not finish {scenario}: {text[-800:]}")
            report["targets"].append(target)
    report["scenarios"] = list(CHECKS)
    report["result"] = "passed"
    output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"{coordinate} {mode} consumer passed on JS and Wasm: 17 MiB clip, seekmap, parcel and reel")


if __name__ == "__main__":
    main()
