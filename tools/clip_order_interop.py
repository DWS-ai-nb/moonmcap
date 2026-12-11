"""Check physical declaration order and stable sorting beyond a 64 MiB timestamp tie."""
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "_interop_deps"))
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer

CLI = ROOT / "_build/js/debug/build/cmd/mcap/mcap.js"
PAYLOAD = hashlib.shake_256(b"MoonMCAP tied timestamp").digest(65536 - 4)
COUNT = 1025


def message_bytes(sequence):
    return struct.pack("<I", sequence) + PAYLOAD


def fixture(path, large):
    with path.open("wb") as source:
        writer = Writer(source, use_chunking=False, compression=CompressionType.NONE,
                        index_types=IndexType.NONE, use_summary_offsets=False,
                        use_statistics=False, repeat_channels=False, repeat_schemas=False,
                        enable_data_crcs=True, enable_crcs=True)
        writer.start()
        first = writer.register_channel("/first", "raw", 0)
        second = writer.register_channel("/second", "raw", 0)
        if large:
            for seq in range(COUNT):
                writer.add_message(first, 99, message_bytes(seq), 90, seq)
        else:
            # Physical declarations are [first, second]. The earliest selected
            # message is on second, and equal times span multiple sort runs.
            for seq in range(12):
                channel = first if seq % 2 else second
                writer.add_message(channel, 9 if seq < 6 else 10, bytes([seq]), 7, seq)
        writer.finish()
    with path.open("rb") as source:
        assert make_reader(source).get_summary() is None


def clip(work, source, name, expected, large, options):
    output = work / (name + ".mcap")
    run = subprocess.run(
        [os.environ.get("NODE", "node"), str(CLI), "slice", str(source), "--output",
         str(output), "--temp-dir", str(work / "scratch"), *options],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=300)
    assert run.returncode == 0, (name, run.stderr[-800:])
    assert not any((work / "scratch").iterdir())
    report = json.loads(run.stdout)
    assert report["messages"] == len(expected)
    assert int(report["payload_bytes"]) == len(expected) * (65536 if large else 1)
    channels = ["/first"] if large else ["/first", "/second"]
    assert [entry["topic"] for entry in report["topics"]] == channels
    with output.open("rb") as stream:
        reader = make_reader(stream, validate_crcs=True)
        summary = reader.get_summary()
        assert [c.topic for c in summary.channels.values()] == channels
        actual = []
        for _, channel, m in reader.iter_messages(log_time_order=False):
            seq = expected[len(actual)]
            assert m.sequence == seq
            assert m.data == (message_bytes(seq) if large else bytes([seq]))
            assert m.log_time == (99 if large else 9 if seq < 6 else 10)
            assert m.publish_time == (90 if large else 7)
            assert channel.topic == ("/first" if large or seq % 2 else "/second")
            actual.append(m.sequence)
        assert actual == expected
    return {"case": name, "messages": len(expected), "first": expected[0],
            "last": expected[-1], "payload_bytes": int(report["payload_bytes"]),
            "topics": channels, "verified_each_message": True}


def main():
    out = ROOT / "_interop/clip-order"
    out.mkdir(parents=True, exist_ok=True)
    report = out / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/mcap",
                    "--target", "js", "--deny-warn"], cwd=ROOT, check=True)
    rows = []
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp).resolve()
        (work / "scratch").mkdir()
        source = work / "unindexed.mcap"
        fixture(source, False)
        options = ["--run-bytes", "100", "--merge-bytes", "250", "--fan-in", "2",
                   "--chunk-messages", "1", "--offset", "2", "--limit", "7"]
        rows.append(clip(work, source, "asc-page", list(range(2, 9)), False, options))
        rows.append(clip(work, source, "desc-page", list(range(9, 2, -1)), False,
                         options + ["--descending"]))
        source = work / "large-tie.mcap"
        fixture(source, True)
        rows.append(clip(work, source, "large-tie-asc", list(range(COUNT)), True, []))
        rows.append(clip(work, source, "large-tie-desc", list(range(COUNT - 1, -1, -1)),
                         True, ["--descending"]))
    report.write_text(json.dumps({"checks": rows}, indent=2) + "\n", encoding="utf-8")
    print("Clip order: both pages and 1,025 tied messages in both directions passed")


if __name__ == "__main__":
    main()
