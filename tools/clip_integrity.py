"""Distinguish malformed attachments and bad indexes from legal missing CRCs."""
import hashlib
import io
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile
import zlib

import large_clip_interop as reference
from mcap.opcode import Opcode
from mcap.reader import make_reader

ROOT = Path(__file__).resolve().parents[1]
CLI = ROOT / "_build/js/debug/build/cmd/mcap/mcap.js"


def variants(original, length):
    index, = make_reader(io.BytesIO(original)).get_summary().attachment_indexes
    first, end = index.offset, index.offset + index.length
    size_at = end - length - 12
    assert struct.unpack_from("<Q", original, size_at) == (length,)
    offsets = {}
    pos = 8
    while pos < len(original) - 8:
        op, span = struct.unpack_from("<BQ", original, pos)
        offsets[op] = pos
        pos += 9 + span
    assert pos == len(original) - 8 and first == offsets[Opcode.ATTACHMENT]
    ix = offsets[Opcode.ATTACHMENT_INDEX] + 9
    data_end = offsets[Opcode.DATA_END]
    mutations = {
        "original": None,
        "absent-crc": ("<I", end - 4, 0),
        "bad-payload": ("<B", end - 5, original[end - 5] ^ 1),
        "size-plus-one": ("<Q", size_at, length + 1),
        "size-overflow": ("<Q", size_at, 2**64 - 1),
        "short-header": ("<Q", first + 1, 35),
        "index-offset": ("<Q", ix, first + 1),
        "index-size": ("<Q", ix + 32, length - 1),
        "index-length": ("<Q", ix + 8, index.length - 1),
    }
    for name, edit in mutations.items():
        data = bytearray(original)
        if edit:
            fmt, offset, value = edit
            struct.pack_into(fmt, data, offset, value)
        # Repair the containing checksums so that detecting a wrong index or
        # payload requires more than noticing an incidental outer CRC mismatch.
        struct.pack_into("<I", data, data_end + 9, zlib.crc32(memoryview(data)[:data_end]))
        struct.pack_into("<I", data, len(data) - 12, zlib.crc32(memoryview(data)[data_end + 13:-12]))
        yield name, data
    for name, at in [("data-crc", data_end + 9), ("summary-crc", -12)]:
        data = bytearray(original)
        data[at] ^= 1
        yield name, data
    yield "truncated-footer", original[:-1]
    yield "truncated-payload", original[:end - 6]


def main():
    directory = ROOT / "_interop/clip-integrity"
    directory.mkdir(parents=True, exist_ok=True)
    report = directory / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/mcap", "--target", "js",
                    "--deny-warn"], cwd=ROOT, check=True)
    payload = hashlib.shake_256(b"MCAP independent integrity fixture").digest(17 * 1024 * 1024 + 1)
    digest = hashlib.sha256(payload).hexdigest()
    rows = []
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        work = Path(tmp)
        source = work / "input.mcap"
        output = work / "output.mcap"
        reference.fixture(source, True, payload)
        for name, data in variants(source.read_bytes(), len(payload)):
            source.write_bytes(data)
            expected = 0 if name in ("original", "absent-crc") else 2
            for op in ("validate-range", "slice"):
                args = [os.environ.get("NODE", "node"), str(CLI), op, str(source)]
                if op == "slice":
                    args.extend(["--output", str(output), "--topic", "/events", "--start", "20", "--end", "20"])
                p = subprocess.run(args, cwd=work, capture_output=True, text=True, encoding="utf-8", timeout=120)
                assert p.returncode == expected, (name, op, p.returncode, p.stderr[:500])
                row = {"case": name, "command": op, "exit": p.returncode}
                if expected:
                    row["diagnostic"] = json.loads(p.stderr)["error"]
                    assert row["diagnostic"]
                elif op == "slice":
                    reference.verify(output, digest, 0, size=len(payload))
                    output.unlink()
                else:
                    assert json.loads(p.stdout)["valid"] is True
                assert set(work.iterdir()) == {source} and source.read_bytes() == data
                rows.append(dict(row, input_unchanged=True, staging_clean=True))
    result = {"result": "passed", "checks": rows, "payload_bytes": len(payload), "sha256": digest}
    report.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"Attachment integrity: {len(rows)} checks, including {sum(bool(r['exit']) for r in rows)} rejections")


if __name__ == "__main__":
    main()
