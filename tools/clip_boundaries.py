"""Exercise absent checksums, duplicate names, nonaligned payloads and output reuse."""
import hashlib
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
from mcap.records import Attachment, Metadata
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, IndexType, Writer

CLI = ROOT / "_build/js/debug/build/cmd/mcap/mcap.js"
NAME = "calibration-相机.bin"
MEDIA = "application/octet-stream"
TIME = 2**53 + 1  # deliberately beyond the exact integer range of JS Number
LENGTH = 17 * 1024 * 1024 + 37


def sha(data):
    return hashlib.sha256(data).hexdigest()


def make_source(source, values):
    with source.open("wb") as f:
        w = Writer(f, use_chunking=False, compression=CompressionType.NONE,
                   index_types=IndexType.NONE, use_summary_offsets=False,
                   use_statistics=False, repeat_channels=False, repeat_schemas=False,
                   enable_crcs=False, enable_data_crcs=False)
        w.start(library="MCAP consumer boundaries")
        ch = w.register_channel("/cam", "raw", 0)
        w.add_message(ch, TIME - 1, b"discard", TIME - 2, 1)
        for i, content in enumerate(values):
            w.add_attachment(0 if i == 1 else TIME - 5 + i, TIME + i, NAME, MEDIA, content)
            w.add_metadata("boundary", {"slot": str(i)})
        w.add_message(ch, TIME, b"selected", TIME - 1, 2)
        w.add_message(ch, TIME + 1, b"discard", TIME, 3)
        w.finish()
    # Python 1.3.0 writes Attachment CRC independently of enable_crcs. Set
    # the optional checksum field to the absent sentinel only on the big file.
    raw = bytearray(source.read_bytes())
    offset = 8
    crcs = []
    while offset < len(raw) - 8:
        op, size = struct.unpack_from("<BQ", raw, offset)
        end = offset + 9 + size
        if op == Opcode.ATTACHMENT:
            if not crcs:
                struct.pack_into("<I", raw, end - 4, 0)
            crcs.append(struct.unpack_from("<I", raw, end - 4)[0])
        if op == Opcode.DATA_END:
            assert struct.unpack_from("<I", raw, offset + 9)[0] == 0
        offset = end
    assert len(crcs) == 3 and crcs[0] == 0 and all(crcs[1:])
    source.write_bytes(raw)
    reader = make_reader(io.BytesIO(raw))
    assert reader.get_summary() is None
    assert [a.data for a in reader.iter_attachments()] == values
    return sha(raw)


def verify(output, values, selected):
    raw = output.read_bytes()
    view = memoryview(raw)
    reader = make_reader(io.BytesIO(raw), validate_crcs=True)
    summary = reader.get_summary()
    assert summary.statistics.attachment_count == len(selected)
    assert summary.statistics.metadata_count == 3
    assert [(ch.topic, m.log_time, m.publish_time, m.sequence, m.data)
            for _, ch, m in reader.iter_messages()] == [("/cam", TIME, TIME - 1, 2, b"selected")]
    records = []
    for r in StreamReader(io.BytesIO(raw), validate_crcs=True).records:
        if isinstance(r, Attachment):
            records.append(("attachment", r.log_time - TIME))
        elif isinstance(r, Metadata):
            records.append(("metadata", int(r.metadata["slot"])))
    expected = []
    for i in range(3):
        if i in selected:
            expected.append(("attachment", i))
        expected.append(("metadata", i))
    assert records == expected
    indexes = summary.attachment_indexes
    attachments = list(reader.iter_attachments())
    assert len(attachments) == len(indexes) == len(selected)
    checks = []
    for i, a, ix in zip(selected, attachments, indexes):
        for record in (a, ix):
            assert (record.name, record.media_type) == (NAME, MEDIA)
            assert record.log_time == TIME + i
            assert record.create_time == (0 if i == 1 else TIME - 5 + i)
        assert a.data == values[i] and ix.data_size == len(values[i])
        op, size = struct.unpack_from("<BQ", raw, ix.offset)
        assert op == Opcode.ATTACHMENT and ix.length == 9 + size
        end = ix.offset + ix.length
        crc, = struct.unpack_from("<I", raw, end - 4)
        assert crc and crc == zlib.crc32(view[ix.offset + 9:end - 4])
        checks.append({"slot": i, "bytes": ix.data_size, "sha256": sha(a.data),
                       "log_time": str(a.log_time), "index_offset": ix.offset, "crc32": f"{crc:08x}"})
    return checks


def main():
    out = ROOT / "_interop/clip-boundaries"
    out.mkdir(parents=True, exist_ok=True)
    report = out / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/mcap",
                    "--target", "js", "--deny-warn"], cwd=ROOT, check=True)
    values = [hashlib.shake_256(b"17 MiB plus a 37 byte tail").digest(LENGTH), b"", b"last"]
    rows = []
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        work = Path(tmp).resolve()
        source = work / "capture.mcap"
        scratch = work / "scratch"
        scratch.mkdir()
        original = make_source(source, values)
        for command, selected in (("slice", [0, 1, 2]), ("stream-transform", [0, 1])):
            output = work / (command + ".mcap")
            args = [os.environ.get("NODE", "node"), str(CLI), command, str(source),
                    "--output", str(output), "--start", str(TIME), "--end", str(TIME),
                    "--temp-dir", str(scratch), "--spool-bytes", "65536"]
            if command == "stream-transform":
                args += ["--attachment-name", NAME, "--attachment-start", str(TIME),
                         "--attachment-end", str(TIME + 1)]
            existing = set(work.iterdir())
            run = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=180)
            assert run.returncode == 0, run.stderr
            checks = verify(output, values, selected)
            before = (sha(output.read_bytes()), output.stat().st_ino, output.stat().st_mtime_ns)
            # An accidental overwrite may produce identical bytes. Also compare
            # identity, modification time and a real query on the original result.
            repeat = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=180)
            assert repeat.returncode == 2 and "exist" in repeat.stderr.lower(), repeat.stderr
            assert before == (sha(output.read_bytes()), output.stat().st_ino, output.stat().st_mtime_ns)
            assert verify(output, values, selected) == checks
            assert sha(source.read_bytes()) == original
            assert set(work.iterdir()) == existing | {output} and not any(scratch.iterdir())
            rows.append({"command": command, "exit": run.returncode, "attachments": checks,
                         "existing_output_exit": repeat.returncode, "existing_output_unchanged": True,
                         "query_after_retry": "passed", "scratch_clean": True})
    evidence = {"result": "passed", "input_sha256": original, "attachment_name": NAME,
                "attachment_sizes": [len(x) for x in values], "first_input_attachment_crc": "absent",
                "input_data_crc": "absent", "payload_tail_bytes": LENGTH % 65536,
                "spool_budget_bytes": 65536, "checks": rows}
    report.write_bytes((json.dumps(evidence, indent=2, ensure_ascii=False) + "\n").encode())
    print("Clip boundaries: 17 MiB + 37 B, absent CRC, duplicate names, zero length, UInt64 and output preservation passed")


if __name__ == "__main__":
    main()
