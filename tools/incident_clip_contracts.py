"""Independent incident clip checks, including implicit copies and pagination."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "_interop_deps"))
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer

CLI = ROOT / "_build/js/debug/build/cmd/incident/incident.js"
FRAME = hashlib.shake_256(b"independent incident frame").digest(512 * 1024)
ATTACHMENT = hashlib.shake_256(b"independent incident calibration").digest(17 * 1024 * 1024)


def fixture(path, *, indexed, repeat=True):
    with path.open("wb") as handle:
        writer = Writer(handle, compression=CompressionType.ZSTD, use_chunking=indexed,
                        repeat_channels=repeat, repeat_schemas=repeat, use_statistics=False,
                        index_types=IndexType.ALL if indexed else IndexType.NONE,
                        use_summary_offsets=indexed, enable_data_crcs=True)
        writer.start()
        sensor = writer.register_channel("/sensor", "raw", 0)
        events = writer.register_channel("/trigger", "json", 0)
        writer.add_message(events, 10, b'{"v":1}', 10, 0)
        writer.add_message(sensor, 10, FRAME, 11, 1)
        writer.add_attachment(7, 8, "calibration.bin", "application/octet-stream", ATTACHMENT)
        writer.add_metadata("device", {"id": "independent"})
        writer.add_message(sensor, 10, b"tie", 12, 2)
        writer.add_message(events, 20, b'{"v":0}', 20, 3)
        writer.finish()


def check_copy(output):
    with output.open("rb") as handle:
        reader = make_reader(handle, validate_crcs=True)
        messages = [(c.topic, m.sequence, m.log_time, m.publish_time, m.data)
                    for _, c, m in reader.iter_messages(log_time_order=False)]
        assert messages == [("/sensor", 1, 10, 11, FRAME), ("/sensor", 2, 10, 12, b"tie")]
        attachment, = reader.iter_attachments()
        assert (attachment.name, attachment.log_time, attachment.create_time) == ("calibration.bin", 8, 7)
        assert attachment.data == ATTACHMENT
        assert ("device", {"id": "independent"}) in [(m.name, m.metadata) for m in reader.iter_metadata()]


def main():
    reports = ROOT / "_interop/incident-clip-contracts"
    reports.mkdir(exist_ok=True, parents=True)
    report = reports / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/incident", "--target", "js",
                    "--deny-warn"], check=True, cwd=ROOT)
    results = []
    with tempfile.TemporaryDirectory(dir=reports) as temp:
        work = Path(temp)
        config = work / "config.json"

        def run(label, src, recipe, out=None, mode="clip", error=None):
            config.write_text(json.dumps(recipe), encoding="utf-8")
            before = set(work.iterdir())
            command = [os.environ.get("NODE", "node"), str(CLI), mode, str(src), str(config)]
            if out is not None:
                command.append(str(out))
            p = subprocess.run(command, cwd=ROOT, capture_output=True, text=True,
                               encoding="utf-8", timeout=180)
            assert p.returncode == (2 if error else 0), (label, p.stderr, p.stdout[:300])
            results.append({"case": label, "exit": p.returncode})
            if error:
                assert error.lower() in p.stderr.lower(), (label, p.stderr)
                assert before == set(work.iterdir()), (label, "unexpected output or temporary file")
                return None
            return json.loads(p.stdout)

        flat, indexed, malformed = [work / (name + ".mcap") for name in ("flat", "indexed", "malformed")]
        fixture(flat, indexed=False, repeat=False)
        fixture(indexed, indexed=True)
        fixture(malformed, indexed=True, repeat=False)
        original = {p: hashlib.sha256(p.read_bytes()).digest() for p in [flat, indexed]}
        common = {"topics": ["/sensor"], "chunk_bytes": len(FRAME) + 31, "copy_auxiliary": True}
        clip = {**common, "start": "10", "end": "10"}
        output = work / "clip.mcap"
        for name, src, opts in [("flat", flat, {}), ("indexed", indexed, {"stream": True, "index_bytes": 0})]:
            run(name + " copy", src, {**clip, **opts}, output)
            check_copy(output)
            output.unlink()
        # A Chunk Index referencing messages without summary Channels violates MCAP 0.
        run("missing indexed channel", malformed, clip, output, error="channel")
        run("short chunk", flat, {**clip, "chunk_bytes": len(FRAME) + 30}, output, error="chunk")
        run("no location budget", flat, {**clip, "index_bytes": 0}, output, error="budget")
        run("explicit nonstream copy", flat, {**clip, "stream": False}, output, error="copy_auxiliary")
        run("invalid copy type", flat, {**clip, "copy_auxiliary": "true"}, output, error="expected boolean")
        run("ignored memory budget", flat, {**clip, "clip_bytes": 1}, output, error="clip_bytes")
        run("ignored stream budget", flat, {"start": "10", "end": "10", "output_messages": "1"},
            output, error="output_messages")
        run("overflow", flat, {**clip, "chunk_bytes": 2147483648}, output, error="overflow")
        events = {**common, "rule": {"topic": "/trigger", "enter": {"path": "/v", "op": ">", "value": 0},
                                     "leave": {"path": "/v", "op": "<", "value": 1}}}
        run("event copy without destination", flat, events, mode="events", error="output")
        run("event copy", flat, events, work / "event", mode="events")
        check_copy(work / "event-0.mcap")
        batch = {**common, "windows": [{"start": "10", "end": "10"}]}
        job = work / "batch"
        run("invalid batch chunk", indexed, {**batch, "chunk_bytes": 0}, job,
            mode="batch", error="chunk_bytes")
        assert run("batch copy", indexed, batch, job, mode="batch")["complete"]
        check_copy(job / "clip-0.mcap")
        assert run("resume without replacing", indexed, batch, job, mode="resume-batch")["reused"] == 1
        check_copy(job / "clip-0.mcap")
        for path, digest in original.items():
            assert hashlib.sha256(path.read_bytes()).digest() == digest

        many = work / "many.mcap"
        with many.open("wb") as handle:
            writer = Writer(handle, compression=CompressionType.ZSTD, chunk_size=65536, enable_data_crcs=True)
            writer.start()
            channel = writer.register_channel("/counter", "raw", 0)
            for n in range(100001):
                writer.add_message(channel, n, n.to_bytes(4, "little"), n, n)
            writer.finish()
        selected = {"start": "0", "end": "100000", "input_records": 200000}
        run("reject instead of truncating", many, selected, output, error="budget")
        size = run("honor explicit 100001", many, {**selected, "clip_messages": 100001}, output)
        assert size["manifest"]["window_messages"] == 100001
        with output.open("rb") as handle:
            count = 0
            for _, _, message in make_reader(handle, validate_crcs=True).iter_messages(log_time_order=False):
                assert message.sequence == message.log_time == count
                assert message.data == count.to_bytes(4, "little")
                count += 1
            assert count == 100001
    evidence = {"result": "passed", "checks": results, "attachment_bytes": len(ATTACHMENT),
                "attachment_sha256": hashlib.sha256(ATTACHMENT).hexdigest(),
                "frame_bytes": len(FRAME), "messages_checked_in_order": count}
    report.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(f"Incident clip contracts: {len(results)} cases, 17 MiB attachment and {count} ordered messages")


if __name__ == "__main__":
    main()
