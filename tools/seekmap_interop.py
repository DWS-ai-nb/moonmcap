"""Test the compiled sparse replay command against independent MCAP records.

The two unsigned clocks are deliberately above the exact-integer range of JS.
The saved directory must skip a 17 MiB calibration attachment. Each page runs
in a fresh Node process with only a cursor and the original input files.
"""
from pathlib import Path
import io
import json
import os
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "_interop_deps"))
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer

CLI = ROOT / "_build/js/debug/build/cmd/seekmap/seekmap.js"
EPOCH = 2**60 + 333
ATTACHMENT = 17 * 1024 * 1024
PROBE = r"""
const fs = require("node:fs");
const {openSync,closeSync,readSync,readFileSync} = fs;
const file = process.env.SEEK_CAPTURE;
const active = new Set();
let bytes = 0;
fs.openSync = function(path, ...args) {
  const fd = openSync(path, ...args);
  if (path === file) active.add(fd);
  return fd;
};
fs.closeSync = function(fd) {
  active.delete(fd);
  return closeSync(fd);
};
fs.readFileSync = function(path, ...args) {
  if (path === file) throw Error("whole recording read");
  return readFileSync(path, ...args);
};
fs.readSync = function(fd, ...args) {
  const n = readSync(fd, ...args);
  if (active.has(fd)) {
    bytes += n;
    if (bytes > 65536) throw Error("unexpected large attachment read");
  }
  return n;
};
process.on("exit", () => fs.writeFileSync(process.env.SEEK_OBSERVED, String(bytes)));
"""


def command(*args, fail=False, probe=None):
    cmd = ["node"]
    env = dict(os.environ)
    if probe:
        script, file, observed = probe
        env.update(SEEK_CAPTURE=str(file), SEEK_OBSERVED=str(observed))
        cmd += ["--require", str(script)]
    result = subprocess.run([*cmd, str(CLI), *map(str, args)], cwd=ROOT, env=env,
                            capture_output=True, encoding="utf-8", timeout=45)
    if fail:
        assert result.returncode == 2 and result.stderr and not result.stdout, result
        return result.stderr
    assert result.returncode == 0 and not result.stderr, (args[0], result.stderr[:500])
    return json.loads(result.stdout)


def capture(path, offset, chunked):
    with path.open("wb") as out:
        writer = Writer(out, chunk_size=180, compression=CompressionType.ZSTD if chunked else CompressionType.NONE,
                        use_chunking=chunked, index_types=IndexType.NONE, use_statistics=False,
                        use_summary_offsets=False, repeat_channels=False, repeat_schemas=False,
                        enable_crcs=True, enable_data_crcs=True)
        writer.start()
        ids = [writer.register_channel(topic, "raw", 0) for topic in ("/joint", "/tf", "/idle")]
        for pos in range(80):
            if pos == 28:
                writer.add_attachment(0, EPOCH + offset, "factory", "raw", bytes(ATTACHMENT))
            # Scramble log time inside groups; identical timestamps cross pages.
            time = EPOCH + offset + pos // 8 * 10 + ((pos * 7) % 4)
            writer.add_message(ids[pos % 2], time, pos.to_bytes(4, "big"), time - 2, pos)
        writer.finish()
    reader = make_reader(io.BytesIO(path.read_bytes()), validate_crcs=True)
    assert reader.get_summary() is None
    return [(item.log_time - offset, i, channel.topic, item)
            for i, (_, channel, item) in enumerate(reader.iter_messages(log_time_order=False))]


def long_recording(directory):
    source, index = directory / "long.mcap", directory / "long.msk"
    with source.open("wb") as out:
        writer = Writer(out, chunk_size=65536, compression=CompressionType.ZSTD, use_chunking=True,
                        index_types=IndexType.NONE, use_statistics=False, use_summary_offsets=False,
                        repeat_channels=False, repeat_schemas=False, enable_crcs=True, enable_data_crcs=True)
        writer.start()
        channel = writer.register_channel("/tick", "raw", 0)
        for i in range(100001):
            writer.add_message(channel, EPOCH + i, i.to_bytes(4, "big"), EPOCH + i, i)
        writer.finish()
    stats = command("build", source, index)
    assert stats["messages"] == 100001 and stats["blocks"] > 20
    config = directory / "last.json"
    params = dict(inputs=[dict(name="clock", source=str(source), index=str(index))],
                  start=str(EPOCH + 100000), end=str(EPOCH + 100000), limit=1)
    config.write_text(json.dumps(params), encoding="utf-8")
    page = command("page", config)
    assert page["io"]["blocks"] == 1 and page["next"] is None
    assert [r["ordinal"] for r in page["rows"]] == [100000]
    assert page["rows"][0]["hex"] == (100000).to_bytes(4, "big").hex()
    return dict(messages=stats["messages"], blocks=stats["blocks"], selected_blocks=page["io"]["blocks"])


def main():
    if not __debug__:
        raise SystemExit("Enable Python assertions")
    subprocess.run(["moon", "build", "cmd/seekmap", "--target", "js", "--deny-warn"],
                   cwd=ROOT, check=True)
    work = ROOT / "_interop/seekmap"
    work.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=work) as d:
        directory = Path(d).resolve()
        config = directory / "query.json"
        script = directory / "probe.cjs"
        observed = directory / "observed.txt"
        script.write_text(PROBE, encoding="utf-8")
        tracks, truth, sizes = [], [], []
        for number, offset in enumerate([0, 200]):
            name = f"device-{number}"
            source = directory / f"{name}.mcap"
            index = directory / f"{name}.msk"
            rows = capture(source, offset, bool(number))
            truth.extend((t, name, i, topic, msg) for t, i, topic, msg in rows)
            stats = command("build", source, index, 8, probe=(script, source, observed))
            read = int(observed.read_text())
            assert 0 < read <= 65536 and read < source.stat().st_size // 1000
            assert stats["messages"] == 80 and stats["blocks"] < 80
            assert int(stats["attachment_record_bytes"]) > ATTACHMENT
            assert command("verify", source, index) == stats
            before = index.read_bytes()
            command("build", source, index, 8, fail=True)
            assert index.read_bytes() == before
            track = dict(name=name, source=str(source), index=str(index))
            if offset:
                track["anchors"] = [dict(source=str(EPOCH + offset + n), target=str(EPOCH + n))
                                    for n in (0, 100)]
            tracks.append(track)
            sizes.append(dict(build_bytes=read, map_bytes=len(before), blocks=stats["blocks"]))
        truth.sort()

        def request(op, fail=False, **kwargs):
            config.write_text(json.dumps(dict(inputs=tracks, **kwargs)), encoding="utf-8")
            return command(op, config, fail=fail)

        filters = dict(start=str(EPOCH + 19), end=str(EPOCH + 44), topics=["/joint"])
        plan = request("plan", **filters)
        assert int(plan["excluded_blocks"]) > 0
        expected = [(t, name, i, topic, msg.log_time, msg.publish_time, msg.data)
                    for t, name, i, topic, msg in truth if EPOCH + 19 <= t <= EPOCH + 44 and topic == "/joint"]
        for reverse in [False, True]:
            got = []
            options = dict(filters, reverse=reverse)
            for step in range(40):
                page = request("page", **options, limit=3 + step % 3)
                got.extend((int(r["time"]), r["track"], r["ordinal"], r["topic"],
                            int(r["log_time"]), int(r["publish_time"]), bytes.fromhex(r["hex"]))
                           for r in page["rows"])
                if page["next"] is None:
                    break
                options["after"] = page["next"]
            assert got == (expected[::-1] if reverse else expected)
        token = request("page", limit=1)["next"]
        assert "another" in request("page", fail=True, after=token, reverse=True)
        state = request("warmup", at=str(EPOCH + 27))
        latest = {}
        for t, name, i, topic, msg in truth:
            if t <= EPOCH + 27:
                latest[name, topic] = i
        assert len(state["missing"]) == 2
        assert latest == {(r["track"], r["topic"]): r["ordinal"] for r in state["rows"]}
        neighbors = request("neighbors", at=str(EPOCH + 27))
        assert int(neighbors["earlier"]["time"]) == EPOCH + 23
        assert int(neighbors["later"]["time"]) == EPOCH + 30
        assert int(neighbors["distance"]) == 3
        request("page", fail=True, start=EPOCH)
        request("page", fail=True, unexpected=True)
        source = Path(tracks[0]["source"])
        with source.open("ab") as stream:
            stream.write(b"x")
        request("page", fail=True, after=token)
        report = dict(long_recording=long_recording(directory), source_layouts=["flat", "zstd"], attachment_bytes=ATTACHMENT,
                      sizes=sizes, reference_rows=len(truth), page_rows_each_direction=len(expected),
                      warm_channels=len(latest), missing_channels=len(state["missing"]),
                      skipped_blocks=int(plan["excluded_blocks"]), result="passed")
        (work / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report))


if __name__ == "__main__":
    main()
