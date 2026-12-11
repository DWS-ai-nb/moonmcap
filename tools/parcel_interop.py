"""Verify cross-process, out-of-order attachment exchange with Python MCAP."""
import hashlib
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
from mcap.reader import make_reader
from mcap.writer import CompressionType, IndexType, Writer

PROGRAM = ROOT / "_build/js/release/build/cmd/parcel/parcel.js"
SOURCE_ID = "survey-17/原始标定-v3"
LOG_TIME = 2**61 + 59
NAME = "calibration.bin"
MEDIA = "application/octet-stream"
SIZE = 17 * 1024 * 1024 + 123


def run(*args, failure=None):
    process = subprocess.run(["node", PROGRAM, *map(str, args)], cwd=ROOT,
                             capture_output=True, timeout=120)
    if failure is not None:
        assert process.returncode == 2 and not process.stdout, (args[0], process.stderr[-500:])
        error = json.loads(process.stderr)["error"]
        assert failure in error, (failure, error)
        return
    assert process.returncode == 0, (args[0], process.stderr[-500:])
    return json.loads(process.stdout)


def create(path, data, indexed):
    with path.open("wb") as output:
        writer = Writer(output, use_chunking=indexed,
                        compression=CompressionType.ZSTD if indexed else CompressionType.NONE,
                        index_types=IndexType.ALL if indexed else IndexType.NONE,
                        repeat_channels=indexed, repeat_schemas=indexed,
                        use_summary_offsets=indexed, use_statistics=indexed,
                        enable_crcs=True, enable_data_crcs=True)
        writer.start(library="Python MCAP parcel fixture")
        channel = writer.register_channel("/events", "raw", 0)
        writer.add_message(channel, 10, b"first", 9, 1)
        writer.add_attachment(0, LOG_TIME, NAME, MEDIA, data)
        writer.add_message(channel, 20, b"last", 19, 2)
        writer.finish()
    # Locate the real record with the standard MCAP opcode and uint64 size.
    with path.open("rb") as source:
        source.seek(8)
        while source.tell() < path.stat().st_size - 8:
            position = source.tell()
            opcode, size = struct.unpack("<BQ", source.read(9))
            if opcode == 0x09:
                return position
            source.seek(size, 1)
    raise AssertionError("attachment not found")


def check_output(path, data):
    with path.open("rb") as source:
        reader = make_reader(source, validate_crcs=True)
        summary = reader.get_summary()
        assert summary and len(summary.attachment_indexes) == 1
        index = summary.attachment_indexes[0]
        item, = reader.iter_attachments()
        assert item.name == NAME and item.media_type == MEDIA
        assert item.log_time == LOG_TIME and item.create_time == 0
        assert item.data == data and index.data_size == len(data)
        source.seek(index.offset)
        opcode, size = struct.unpack("<BQ", source.read(9))
        assert opcode == 0x09 and size + 9 == index.length
        body = source.read(size)
        assert zlib.crc32(body[:-4]) == struct.unpack("<I", body[-4:])[0]


def test_exchange(folder, payload, indexed):
    directory = folder / ("indexed" if indexed else "flat")
    directory.mkdir()
    src = directory / "source.mcap"
    offset = create(src, payload, indexed)
    original = hashlib.sha256(src.read_bytes()).hexdigest()
    manifest = directory / "manifest"
    report = run("index", src, offset, SOURCE_ID, 65536, manifest)
    assert report == run("inspect", manifest)
    assert report["blocks"] == 273 and int(report["payload_bytes"]) == len(payload)
    assert report["log_time"] == str(LOG_TIME) and report["source_crc_present"]
    # The second bundle starts before the first one ends. Read it first.
    left, right, tail = [directory / name for name in ("left", "right", "tail")]
    for path, first, count in [(left, 0, 65), (right, 63, 27), (tail, 150, 120)]:
        sent = run("split", src, SOURCE_ID, manifest, first, count, path)
        assert sent["packets"] == count and int(sent["bundle_bytes"]) == path.stat().st_size
    # A valid same-sized frame from a different range must not replace
    # the last frame silently. Independently check the unframed CRC.
    assembled = bytearray(left.read_bytes())
    assert assembled[:8] == b"MCPBND02"
    frame = 24 + 65536 + 4
    outer = zlib.crc32(assembled[:20])
    for k in range(65):
        begin = 24 + k * frame
        outer = zlib.crc32(assembled[begin:begin + frame - 4], outer)
    assert struct.unpack("<I", assembled[-4:])[0] == outer
    exchanged = directory / "exchanged"
    assembled[-frame - 4:-4] = tail.read_bytes()[24:24 + frame]
    exchanged.write_bytes(assembled)
    run("status", manifest, exchanged, failure="total CRC")
    parts = [right, tail, left]
    status = run("status", manifest, *parts)
    assert status["received_blocks"] == 210 and status["missing_blocks"] == 63
    preview = run("preview", manifest, 65533, 10, *parts)
    assert bytes.fromhex(preview["data_hex"]) == payload[65533:65543]
    assert run("preview", manifest, 65536 * 91, 5, *parts)["data_hex"] is None
    target = directory / "attachment-only.mcap"
    run("repack", manifest, target, *parts, failure="missing 63 blocks")
    assert not target.exists()
    request = directory / "request"
    gaps = run("request", manifest, 0, 256, request, *parts)
    assert [(span["first"], span["count"]) for span in gaps["runs"]] == [(90, 60), (270, 3)]
    assert int(gaps["payload_bytes"]) == 62 * 65536 + 123
    extra = directory / "retried"
    run("serve", src, SOURCE_ID + "x", manifest, request, extra, failure="do not match")
    assert not extra.exists()
    response = run("serve", src, SOURCE_ID, manifest, request, extra)
    assert response["packets"] == 63
    damaged = directory / "damaged"
    broken = bytearray(extra.read_bytes())
    broken[-5] ^= 1
    damaged.write_bytes(broken)
    run("repack", manifest, target, *parts, damaged, failure="CRC")
    assert not target.exists()
    broken[-5] ^= 1
    broken[49] ^= 1
    damaged.write_bytes(broken)
    run("repack", manifest, target, damaged, *parts, failure="hash")
    assert not target.exists()
    parts.insert(1, extra)
    restored = run("repack", manifest, target, *parts)
    assert restored["source_crc_verified"] and restored["recording"]
    check_output(target, payload)
    binary = directory / "已复原.bin"
    run("extract", manifest, binary, *parts)
    assert binary.read_bytes() == payload
    run("extract", manifest, binary, *parts, failure="")
    assert binary.read_bytes() == payload and not list(directory.glob("*.part"))
    assert hashlib.sha256(src.read_bytes()).hexdigest() == original
    return dict(indexed=indexed, blocks=273, overlaps=2, retried=63, gaps=2,
                retried_bytes=int(response["payload_bytes"]), independent_readback=True)


def main():
    if not __debug__:
        raise SystemExit("Enable Python assertions")
    output = ROOT / "_interop/parcel"
    output.mkdir(parents=True, exist_ok=True)
    report = output / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/parcel", "--release",
                    "--target", "js", "--deny-warn"], cwd=ROOT, check=True, timeout=240)
    payload = hashlib.shake_256(b"parcel calibrated data").digest(SIZE)
    with tempfile.TemporaryDirectory(dir=output) as temp:
        results = [test_exchange(Path(temp), payload, indexed) for indexed in (True, False)]
    evidence = dict(payload_bytes=SIZE, sha256=hashlib.sha256(payload).hexdigest(), layouts=results)
    report.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
