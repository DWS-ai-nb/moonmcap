"""Check MCAP's unknown attachment creation time through each clock-changing CLI."""
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import zlib

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "_interop_deps"))
from mcap.opcode import Opcode
from mcap.reader import make_reader
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, Writer

CLI = ROOT / "_build/js/debug/build/cmd"


def capture(source, created, logged, payload):
    with source.open("wb") as stream:
        w = Writer(stream, compression=CompressionType.NONE, enable_data_crcs=True)
        w.start()
        channel = w.register_channel("/time", "raw", 0)
        w.add_message(channel, 200, b"sample", 199, 5)
        w.add_attachment(0, logged, "unknown.bin", "raw", payload)
        w.add_attachment(created, 211, "known.bin", "raw", b"known")
        w.finish()


def verify(output, target, created, logged, payload, selected_only):
    raw = output.read_bytes()
    list(StreamReader(io.BytesIO(raw), validate_crcs=True).records)
    reader = make_reader(io.BytesIO(raw), validate_crcs=True)
    assert [(m.log_time, m.publish_time, m.data) for _, _, m in reader.iter_messages()] == [
        (target, target - 1, b"sample")]
    delta = target - 200
    expected = [("unknown.bin", logged + delta, 0, payload)]
    if not selected_only:
        expected.append(("known.bin", 211 + delta, created + delta, b"known"))
    values = list(reader.iter_attachments())
    indexes = reader.get_summary().attachment_indexes
    assert len(values) == len(indexes) == len(expected)
    for attachment, index, (name, recorded, creation, data) in zip(values, indexes, expected):
        for item in (attachment, index):
            assert (item.name, item.log_time, item.create_time) == (name, recorded, creation)
        assert attachment.data == data and index.data_size == len(data)
        op, length = struct.unpack_from("<BQ", raw, index.offset)
        assert op == Opcode.ATTACHMENT and length + 9 == index.length
        end = index.offset + index.length - 4
        crc, = struct.unpack_from("<I", raw, end)
        assert crc == zlib.crc32(memoryview(raw)[index.offset + 9:end])
    return [m.create_time for m in values]


def main():
    if not __debug__:
        raise SystemExit("Clock verification requires assertions enabled")
    out = ROOT / "_interop/clip-clock"
    out.mkdir(exist_ok=True, parents=True)
    report = out / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "--target", "js", "--deny-warn",
                    "cmd/mcap", "cmd/incident"], cwd=ROOT, check=True)
    checks = []
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp).resolve()
        scratch = work / "scratch"
        scratch.mkdir()
        source = work / "input.mcap"
        output = work / "selected.mcap"
        cfg = work / "clock.json"

        def case(command, target, created=180, logged=210, *, error=None, selected_only=False,
                 payload=b"not dated"):
            capture(source, created, logged, payload)
            original = sha256(source.read_bytes()).hexdigest()
            if command == "clock":
                cfg.write_text(json.dumps({"same_publish_clock": True, "anchors": [
                    {"source": "150", "target": str(target - 50)},
                    {"source": "250", "target": str(target + 50)}]}), encoding="utf-8")
                args = [CLI / "incident/incident.js", command, source, cfg, output]
            else:
                args = [CLI / "mcap/mcap.js", command, source, "--align-start", str(target),
                        "--output", output]
                if command == "stream-transform":
                    args += ["--temp-dir", scratch, "--spool-bytes", "1048576"]
                if selected_only:
                    args += ["--attachment-name", "unknown.bin"]
            before = set(work.iterdir())
            run = subprocess.run([os.environ.get("NODE", "node"), *args], cwd=work,
                                 capture_output=True, text=True, encoding="utf-8", timeout=120)
            times = None
            if error:
                assert run.returncode == 2 and error in run.stderr, (command, error, run.stderr)
                assert not output.exists()
            else:
                assert run.returncode == 0, (command, target, run.stderr)
                times = verify(output, target, created, logged, payload, selected_only)
                output.unlink()
            assert sha256(source.read_bytes()).hexdigest() == original
            assert before == set(work.iterdir()) and not any(scratch.iterdir())
            checks.append({"command": command, "target": str(target), "known_create": str(created),
                           "unknown_log": str(logged), "selected_only": selected_only,
                           "unknown_bytes": len(payload), "exit": run.returncode,
                           "output_creation_times": times, "expected_error": error})

        for command in ("transform", "stream-transform", "clock"):
            case(command, 100)
            case(command, 300)
            if command == "clock":
                case(command, 100, created=149, error="outside calibrated clock domain")
            else:
                case(command, 100, created=100)
                case(command, 100, created=99, error="underflow")
                case(command, 100, created=99, selected_only=True)
                case(command, 300, created=(1 << 64) - 1, error="overflow")
                case(command, 100, logged=0, error="underflow")
                case(command, 300, logged=0)
        case("stream-transform", 100, payload=b"0123456789abcdef" * (17 * 65536))
    report.write_text(json.dumps({"result": "passed", "checks": checks}, indent=2) + "\n",
                      encoding="utf-8")
    print(f"Attachment clocks: {len(checks)} cases passed, including 17 MiB without creation time")


if __name__ == "__main__":
    main()
