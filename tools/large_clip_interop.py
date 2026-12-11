"""Exercise the three public clipping paths with a real 17 MiB MCAP Attachment.

The independent Python writer/reader may materialize the reference bytes. Only
the Node CLI is instrumented, so the I/O maxima measure the implementation under
test, not Python's fixture generation or the process's resident memory.
"""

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
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, IndexType, Writer

SIZE = 17 * 1024 * 1024
NAME = "calibration.bin"
MEDIA = "application/octet-stream"
BUILD = ROOT / "_build/js/debug/build/cmd"

# Observe source, sort runs and staged outputs. Reject whole-file convenience
# calls even if a future implementation hides large reads behind readFileSync.
PROBE = r"""
const fs = require("node:fs"), path = require("node:path");
const descriptors = new Set();
const observed = {max_read: 0, max_write: 0, read: 0, write: 0};
const relevant = file => typeof file === "string" &&
  path.resolve(file).startsWith(process.env.CLIP_ROOT + path.sep) &&
  /[.](mcap|run|part|tmp)$/.test(file);
const {openSync, closeSync, readFileSync, writeFileSync} = fs;
fs.openSync = function(file, ...args) {
  const fd = openSync(file, ...args);
  if (relevant(file)) descriptors.add(fd);
  return fd;
};
fs.closeSync = function(fd) { descriptors.delete(fd); return closeSync(fd); };
for (const [name, original] of Object.entries({readFileSync, writeFileSync})) {
  fs[name] = function(file, ...args) {
    if (relevant(file) || descriptors.has(file)) throw Error("whole-file " + name);
    return original(file, ...args);
  };
}
for (const op of ["read", "write"]) {
  const original = fs[op + "Sync"];
  fs[op + "Sync"] = function(fd, data, offset, length, ...rest) {
    if (descriptors.has(fd)) {
      const n = length ?? offset?.length ?? data.byteLength;
      observed["max_" + op] = Math.max(observed["max_" + op], n);
      if (n > 65536) throw Error("oversized " + op + ": " + n);
    }
    const result = original.apply(fs, arguments);
    if (descriptors.has(fd)) observed[op] += result;
    return result;
  };
}
process.on("exit", () => writeFileSync(process.env.CLIP_METRICS, JSON.stringify(observed)));
"""


def fixture(path, indexed, payload):
    with path.open("wb") as output:
        writer = Writer(output, use_chunking=indexed,
                        compression=CompressionType.ZSTD if indexed else CompressionType.NONE,
                        index_types=IndexType.ALL if indexed else IndexType.NONE,
                        use_summary_offsets=indexed, use_statistics=indexed,
                        repeat_channels=indexed, repeat_schemas=indexed,
                        enable_data_crcs=True, enable_crcs=True)
        writer.start(library="independent Python MCAP clip fixture")
        events = writer.register_channel("/events", "raw", 0)
        other = writer.register_channel("/other", "raw", 0)
        writer.add_message(events, 10, b"before", 9, 1)
        writer.add_attachment(11, 12, NAME, MEDIA, payload)
        writer.add_metadata("run", {"id": "17MiB"})
        writer.add_message(events, 20, b"keep", 19, 2)
        writer.add_message(other, 20, b"wrong topic", 21, 3)
        writer.add_message(events, 30, b"after", 29, 4)
        writer.finish()
    with path.open("rb") as source:
        summary = make_reader(source).get_summary()
        assert bool(summary and summary.attachment_indexes) == indexed
        assert (summary is None) == (not indexed)


def corrupt(source, destination):
    # Flip the final payload byte, then repair the outer CRC. Only the
    # Attachment's own checksum is now wrong, even when the file has no index.
    data = bytearray(source.read_bytes())
    position = 8
    changed = False
    while position < len(data) - 8:
        opcode, length = struct.unpack_from("<BQ", data, position)
        end = position + 9 + length
        if opcode == Opcode.ATTACHMENT:
            data[end - 5] ^= 1
            changed = True
        if opcode == Opcode.DATA_END:
            assert changed
            struct.pack_into("<I", data, position + 9, zlib.crc32(memoryview(data)[:position]))
            destination.write_bytes(data)
            return
        position = end
    raise AssertionError("fixture missing DataEnd")


def verify(path, sha, delta, *, size=SIZE):
    data = path.read_bytes()
    view = memoryview(data)
    # Python checks chunk and DataEnd CRCs, but skips Attachment and Footer CRCs.
    for _ in StreamReader(io.BytesIO(data), validate_crcs=True).records:
        pass
    reader = make_reader(io.BytesIO(data), validate_crcs=True)
    summary = reader.get_summary()
    assert summary.statistics.message_count == summary.statistics.attachment_count == 1
    assert [(c.topic, m.log_time, m.publish_time, m.sequence, m.data)
            for _, c, m in reader.iter_messages()] == [("/events", 20 + delta, 19 + delta, 2, b"keep")]
    assert ("run", {"id": "17MiB"}) in [(m.name, m.metadata) for m in reader.iter_metadata()]
    index, = summary.attachment_indexes
    attachment, = reader.iter_attachments()
    for item in (attachment, index):
        assert (item.name, item.media_type, item.create_time, item.log_time) == (NAME, MEDIA, 11 + delta, 12 + delta)
    assert len(attachment.data) == index.data_size == size
    assert hashlib.sha256(attachment.data).hexdigest() == sha
    opcode, length = struct.unpack_from("<BQ", data, index.offset)
    assert opcode == Opcode.ATTACHMENT and index.length == 9 + length
    end = index.offset + index.length
    attachment_crc, = struct.unpack_from("<I", data, end - 4)
    assert attachment_crc and attachment_crc == zlib.crc32(view[index.offset + 9:end - 4])
    summary_start, _, footer_crc = struct.unpack_from("<QQI", data, len(data) - 28)
    assert footer_crc and footer_crc == zlib.crc32(view[summary_start:-12])
    op, length, crc = struct.unpack_from("<BQI", data, summary_start - 13)
    assert op == Opcode.DATA_END and length == 4 and crc == zlib.crc32(view[:summary_start - 13]) and crc


def run(work, command, source, output, damaged):
    args = [command, source, "--topic", "/events", "--start", "20", "--end", "20", "--output", output]
    cli = "mcap"
    if command == "stream-transform":
        # A spool smaller than the Attachment also rules out a hidden payload copy in sort runs.
        args.extend(["--temp-dir", work / "tmp", "--spool-bytes", "1048576",
                     "--align-start", "1000", "--attachment-name", NAME])
    elif command == "incident":
        cli = "incident"
        args = ["clip", source, work / "config.json", output]
    metrics = work / "metrics.json"
    metrics.unlink(missing_ok=True)
    scratch = str(work / "tmp")
    before = set(work.iterdir()) - {metrics}
    result = subprocess.run(
        [os.environ.get("NODE", "node"), "--require", str(work / "probe.cjs"),
         str(BUILD / cli / (cli + ".js")), *map(str, args)],
        cwd=ROOT, capture_output=True, text=True, encoding="utf-8", timeout=120,
        env=dict(os.environ, CLIP_ROOT=str(work), CLIP_METRICS=str(metrics),
                 TMPDIR=scratch, TEMP=scratch, TMP=scratch),
    )
    stats = json.loads(metrics.read_text())
    detail = (command, source.name, result.returncode, result.stderr, stats)
    assert 0 < stats["max_read"] <= 65536 and stats["max_write"] <= 65536, detail
    assert stats["read"] >= SIZE, detail
    if damaged:
        assert result.returncode == 2 and "attachment crc mismatch" in result.stderr.lower(), detail
        assert not output.exists(), detail
    else:
        assert result.returncode == 0 and stats["write"] >= SIZE, detail
        assert json.loads(result.stdout), detail
        before.add(output)
    assert set(work.iterdir()) - {metrics} == before and not any((work / "tmp").iterdir()), detail
    return {"command": command, "fixture": source.name, "exit": result.returncode, **stats}


def main():
    work = ROOT / "_interop/large-clip"
    work.mkdir(parents=True, exist_ok=True)
    report = work / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "--target", "js", "--deny-warn"],
                   cwd=ROOT, check=True)
    # Non-periodic test bytes detect shifted, dropped or duplicated 64 KiB windows.
    payload = hashlib.shake_256(b"MoonMCAP independent large clip").digest(SIZE)
    sha = hashlib.sha256(payload).hexdigest()
    rows = []
    with tempfile.TemporaryDirectory(dir=work) as directory:
        root = Path(directory).resolve()
        (root / "tmp").mkdir()
        (root / "probe.cjs").write_text(PROBE, encoding="utf-8")
        (root / "config.json").write_text(json.dumps({
            "start": "20", "end": "20", "topics": ["/events"], "stream": True, "copy_auxiliary": True,
        }), encoding="utf-8")
        for indexed in (True, False):
            stem = "indexed-zstd" if indexed else "unindexed-no-summary"
            source = root / (stem + ".mcap")
            damaged = root / (stem + "-corrupt.mcap")
            fixture(source, indexed, payload)
            corrupt(source, damaged)
            original = hashlib.sha256(source.read_bytes()).digest()
            for command in ("slice", "stream-transform", "incident"):
                output = root / (command + ".mcap")
                rows.append(run(root, command, source, output, False))
                verify(output, sha, 980 if command == "stream-transform" else 0)
                output.unlink()
                rows.append(run(root, command, damaged, output, True))
            assert hashlib.sha256(source.read_bytes()).digest() == original
    report.write_text(json.dumps({"attachment_bytes": SIZE, "sha256": sha, "checks": rows}, indent=2) + "\n",
                      encoding="utf-8")
    print(f"Large clip: {len(rows)} checks passed, SHA-256 {sha}, maximum read/write 64 KiB or less")


if __name__ == "__main__":
    main()
