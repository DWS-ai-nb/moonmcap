"""Generate indexed and summary-free edits, then check the actual file with Python MCAP."""
import hashlib
import json
import os
import subprocess
import tempfile
from pathlib import Path

from large_clip_interop import BUILD, ROOT, PROBE, Writer, IndexType, CompressionType, make_reader, corrupt

ORIGIN = (1 << 53) + 7000
CLI = BUILD / "reel/reel.js"


def stamp(delta):
    return str(ORIGIN + delta)


def create(path, indexed, payload):
    with path.open("wb") as stream:
        w = Writer(stream, use_chunking=indexed, enable_data_crcs=True, enable_crcs=True,
                   compression=CompressionType.ZSTD if indexed else CompressionType.NONE,
                   index_types=IndexType.ALL if indexed else IndexType.NONE, chunk_size=90,
                   use_summary_offsets=indexed, use_statistics=indexed,
                   repeat_channels=indexed, repeat_schemas=indexed)
        w.start(profile="robot", library="independent edit check")
        camera = w.register_channel("/camera", "raw", 0)
        w.register_channel("/imu", "raw", 0)
        w.add_metadata("rig", {"serial": "A"})
        w.add_attachment(0, ORIGIN - 3, "cal.bin", "application/octet-stream", payload)
        w.add_attachment(0, ORIGIN - 2, "ignore", "raw", b"other")
        # Two equally recent revisions. The last physical version wins.
        w.add_attachment(ORIGIN, ORIGIN + 50, "cal.bin", "application/octet-stream", b"v2")
        w.add_attachment(ORIGIN, ORIGIN + 50, "cal.bin", "application/octet-stream", b"v3")
        for seq, t in enumerate([3, 10, 13, 14, 14, 15, 17, 19, 40, 80, 82, 100, 110]):
            w.add_message(camera, ORIGIN + t, bytes([seq]), ORIGIN + t - 1, seq)
            w.add_message(2, ORIGIN + t, b"not selected", ORIGIN + t, seq)
        w.finish()


def config():
    return dict(windows=[dict(id=name, start=stamp(lo), end=stamp(hi))
                         for name, lo, hi in [("brake", 80, 82), ("impact", 10, 14),
                                             ("spin", 13, 17), ("reset", 100, 100)]],
                topics=["/camera"], max_gap_ns="2", shift_publish=True,
                assets=[dict(name="cal.bin", policy="latest", required=True)],
                limits=dict(chunk_bytes="256", compression="zstd"))


def invoke(work, *args, failure=False):
    metrics = work / "io.json"
    metrics.unlink(missing_ok=True)
    proc = subprocess.run(["node", "--require", str(work / "probe.cjs"), str(CLI), *map(str, args)],
                          env=dict(os.environ, CLIP_ROOT=str(work), CLIP_METRICS=str(metrics)),
                          text=True, capture_output=True, timeout=120, cwd=work)
    assert proc.returncode == (2 if failure else 0), (args[0], proc.stdout[:300], proc.stderr[:500])
    if failure:
        assert proc.stderr and not proc.stdout
        return proc.stderr.strip()
    return json.loads(proc.stdout)


def check_output(path, payload):
    with path.open("rb") as stream:
        reader = make_reader(stream, validate_crcs=True)
        summary = reader.get_summary()
        assert summary.statistics.message_count == 9
        assert len(summary.attachment_indexes) == 2
        selected = [(c.topic, m.sequence, m.log_time - ORIGIN, m.publish_time - ORIGIN, m.data)
                    for _, c, m in reader.iter_messages(log_time_order=False)]
        expected = [(1, 10), (2, 13), (3, 14), (4, 14), (5, 15), (6, 17), (9, 20), (10, 22), (11, 25)]
        assert selected == [("/camera", seq, t, t - 1, bytes([seq])) for seq, t in expected], selected
        assets = list(reader.iter_attachments())
        assert len(assets) == 2
        for i, (t, created, data) in enumerate([(10, 0, payload), (20, ORIGIN, b"v3")]):
            record = assets[i]
            assert (record.name, record.log_time, record.create_time, record.data) == (
                "cal.bin", ORIGIN + t, created, data)
            index = summary.attachment_indexes[i]
            assert index.data_size == len(data) and index.log_time == record.log_time
        meta = {m.name: m.metadata for m in reader.iter_metadata()}
        assert meta["rig"] == {"serial": "A"}
        assert len(json.loads(meta["moonmcap.reel.v1"]["timeline"])["windows"]) == 4


def exercise(work, indexed, payload):
    src, dst = work / "input.mcap", work / "new.mcap"
    recipe = work / "recipe.json"
    recipe.write_text(json.dumps(config()), encoding="utf-8")
    create(src, indexed, payload)
    before = hashlib.sha256(src.read_bytes()).hexdigest()
    plan = invoke(work, "plan", src, recipe)
    assert len(plan["segments"]) == 3 and len(plan["assets"]) == 2
    assert invoke(work, "preview", src, recipe)["messages"] == "9"
    output = invoke(work, "write", src, recipe, dst)
    metrics = json.loads((work / "io.json").read_text())
    assert 0 < metrics["max_read"] <= 65536 and 0 < metrics["max_write"] <= 65536, metrics
    assert output["verified"]["compared_windows"] == "274", output
    assert invoke(work, "verify", src, recipe, dst) == output["verified"]
    check_output(dst, payload)
    assert invoke(work, "reverse", dst, stamp(20))["original"] == stamp(80)
    assert invoke(work, "forward", dst, stamp(14))["events"] == ["impact", "spin"]
    assert invoke(work, "reverse", dst, stamp(18)) is None
    assert len(invoke(work, "ranges", dst, stamp(14), stamp(25))) == 3
    assert len(invoke(work, "timeline", dst)["windows"]) == 4
    digest = hashlib.sha256(dst.read_bytes()).hexdigest()
    invoke(work, "write", src, recipe, dst, failure=True)
    assert hashlib.sha256(dst.read_bytes()).hexdigest() == digest
    bad = work / "bad.mcap"
    corrupt(src, bad)
    out = work / "failed.mcap"
    invoke(work, "write", bad, recipe, out, failure=True)
    assert not out.exists()
    recipe.write_text(json.dumps({**config(), "limits": {"chunk_bytes": "31"}}))
    invoke(work, "preview", src, recipe, failure=True)
    invoke(work, "write", src, recipe, out, failure=True)
    assert not out.exists()
    for item in [dict(limits={"asset_bytes": "17"}), dict(topics=["/missing"]),
                 dict(assets=[dict(name="absent", policy="latest", required=True)]),
                 dict(max_gap_ns=1), dict(typo="1"), dict(windows=[])]:
        recipe.write_text(json.dumps({**config(), **item}))
        invoke(work, "write", src, recipe, out, failure=True)
        assert not out.exists() and not list(work.glob("*.part"))
    assert before == hashlib.sha256(src.read_bytes()).hexdigest()
    return dict(indexed=indexed, verification=output["verified"], io=metrics, sha256=digest)


def discover(work):
    path, spec, out = work / "sensors.mcap", work / "rules.json", work / "event.mcap"
    with path.open("wb") as f:
        writer = Writer(f)
        writer.start()
        a, b = [writer.register_channel(topic, "json", 0) for topic in ("/a", "/b")]
        for cid, t, value in [(a, 10, 1), (b, 12, 1), (a, 18, 0), (b, 20, 0)]:
            writer.add_message(cid, t, json.dumps({"v": value}).encode(), t)
        writer.finish()
    predicate = json.dumps({"path": "/v", "op": ">", "value": 0})
    rules = [dict(topic=x, enter=predicate) for x in ("/a", "/b")]
    trigger = dict(rules=rules, minimum_topics="2", before="3", after="1")
    spec.write_text(json.dumps(trigger))
    result = invoke(work, "discover", path, spec)
    hit, = result["coincidences"]
    assert (hit["start"], hit["end"], hit["peak_topics"]) == ("12", "18", 2), result
    assert result["windows"] == [dict(id=hit["id"], start="9", end="19")]
    spec.write_text(json.dumps({"windows": result["windows"]}))
    invoke(work, "write", path, spec, out)
    with out.open("rb") as f:
        reader = make_reader(f, validate_crcs=True)
        assert [m.log_time for _, _, m in reader.iter_messages()] == [10, 12, 18]
    for bad in [dict(rules=[rules[0], rules[0]]), dict(minimum_topics="3"), dict(extra=True)]:
        spec.write_text(json.dumps({**trigger, **bad}))
        invoke(work, "discover", path, spec, failure=True)
    return result


def main():
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/reel", "--target", "js", "--deny-warn"],
                   check=True, cwd=ROOT)
    base = ROOT / "_interop/reel"
    base.mkdir(parents=True, exist_ok=True)
    payload = bytes(range(251)) * 71021
    payload = (payload + bytes(65536))[:17 * 1024 * 1024 + 17]
    assert len(payload) == 17825809
    reports = []
    for indexed in (True, False):
        with tempfile.TemporaryDirectory(dir=base) as d:
            work = Path(d)
            (work / "probe.cjs").write_text(PROBE)
            reports.append(exercise(work, indexed, payload))
    with tempfile.TemporaryDirectory(dir=base) as d:
        work = Path(d)
        (work / "probe.cjs").write_text(PROBE)
        discovery = discover(work)
    (base / "report.json").write_text(json.dumps(dict(layouts=reports, discovery=discovery), indent=2))
    print(json.dumps(reports))


if __name__ == "__main__":
    main()
