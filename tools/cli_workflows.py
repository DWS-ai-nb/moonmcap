"""End-to-end CLI checks including independent outputs and failure atomicity."""
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "_interop_deps"))
from mcap.reader import make_reader
from mcap.stream_reader import StreamReader
from mcap.writer import CompressionType, Writer


def main():
    work = ROOT / "_interop/cli"
    work.mkdir(parents=True, exist_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "--target", "js"], cwd=ROOT, check=True, capture_output=True)
    cli = ROOT / "_build/js/debug/build/cmd/mcap/mcap.js"
    rows = []

    def run(*args, success=True):
        result = subprocess.run([os.environ.get("NODE", "node"), str(cli), *map(str, args)],
                                cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
        assert (result.returncode == 0) == success, result.stdout + result.stderr
        return result

    def messages(path):
        data = path.read_bytes()
        list(StreamReader(io.BytesIO(data), validate_crcs=True).records)
        reader = make_reader(io.BytesIO(data), validate_crcs=True)
        result = list(reader.iter_messages())
        assert reader.get_summary().statistics.message_count == len(result)
        return result

    source = ROOT / "examples/files/zstd-summary.mcap"
    info = json.loads(run("inspect", source).stdout)
    assert info["messages"] == 100 and info["attachments"] == 1
    rows.append("inspect")
    query = ["query", source, "--topic", "/imu", "--start", "20000000000", "--end", "30000000000"]
    report = json.loads(run(*query, "--descending", "--offset", "1", "--limit", "2").stdout)
    assert [m["log_time"] for m in report["messages"]] == ["27000000000", "25000000000"]
    assert not report["diagnostics"]["full_validation"]
    assert json.loads(run(*query, "--full").stdout)["diagnostics"]["full_validation"]
    rows.append("query-json-and-full")
    table = list(csv.DictReader(io.StringIO(run(*query, "--format", "csv").stdout)))
    assert [int(m["log_time"]) // 10**9 for m in table] == [21, 23, 25, 27, 29]
    rows.append("query-csv")
    for operation, expected in (("slice", 5), ("rewrite", 100), ("merge", 200), ("recover", 48)):
        output = work / (operation + " with space.mcap")
        output.unlink(missing_ok=True)
        inputs = [source] if operation != "recover" else [ROOT / "examples/files/truncated-zstd.mcap"]
        if operation == "merge":
            inputs.append(ROOT / "examples/files/lz4-no-summary.mcap")
        options = ["--topic", "/imu", "--start", "20000000000", "--end", "30000000000"] if operation == "slice" else []
        command = [operation, *inputs, "--output", output, "--compression", "lz4", "--chunk-messages", "3", *options]
        summary = json.loads(run(*command).stdout)
        actual = messages(output)
        assert len(actual) == expected
        if operation == "slice":
            assert [m.log_time // 10**9 for _, _, m in actual] == [21, 23, 25, 27, 29]
            assert summary["profile"] == info["profile"] and summary["library"] == info["library"]
            assert summary["attachments"] == info["attachments"] and summary["metadata"] == info["metadata"]
            assert summary["messages"] == 5 and summary["channels"] == 1
            assert summary["payload_bytes"] == str(sum(len(m.data) for _, _, m in actual))
            assert summary["topics"] == [{
                "topic": "/imu", "channel_id": actual[0][1].id, "messages": 5,
                "first_time": "21000000000", "last_time": "29000000000",
            }]
        digest = hashlib.sha256(output.read_bytes()).hexdigest()
        run(*command, success=False)
        assert hashlib.sha256(output.read_bytes()).hexdigest() == digest
        rows.append(operation + "-and-no-clobber")
    missing = work / "must-not-exist.mcap"
    missing.unlink(missing_ok=True)
    error = run("slice", source, "--output", missing, "--start", "9", "--end", "1", success=False)
    assert json.loads(error.stderr)["error"] and not missing.exists()
    assert not list(work.glob(".*.tmp"))
    rows.append("invalid-arguments-no-output")
    scratch = work / "slice scratch"
    scratch.mkdir(exist_ok=True)
    for flag, maximum in (("--max-file-bytes", source.stat().st_size - 1), ("--spool-bytes", 32)):
        error = run("slice", source, "--output", missing, "--temp-dir", scratch, flag, maximum, success=False)
        assert json.loads(error.stderr)["error"] and not missing.exists()
        assert not list(scratch.iterdir()) and not list(work.glob(".*.part"))
    rows.append("slice-input-and-spool-budgets")
    page = work / "descending.mcap"
    page.unlink(missing_ok=True)
    summary = json.loads(run(
        "slice", source, "--output", page, "--temp-dir", scratch, "--max-file-bytes", source.stat().st_size,
        "--topic", "/imu", "--start", "20000000000", "--end", "30000000000",
        "--descending", "--offset", "1", "--limit", "2",
    ).stdout)
    assert [m.log_time for _, _, m in make_reader(io.BytesIO(page.read_bytes())).iter_messages(log_time_order=False)] == [
        27000000000, 25000000000,
    ]
    assert summary["topics"][0]["first_time"] == "25000000000"
    assert summary["topics"][0]["last_time"] == "27000000000"
    assert not list(scratch.iterdir()) and not list(work.glob("moonmcap-sort-*"))
    rows.append("slice-descending-page-and-scratch-cleanup")
    empty = work / "no-matching-messages.mcap"
    empty.unlink(missing_ok=True)
    summary = json.loads(run("slice", source, "--output", empty, "--topic", "/absent").stdout)
    assert summary["messages"] == summary["channels"] == summary["schemas"] == 0
    assert summary["payload_bytes"] == "0" and not summary["topics"]
    assert summary["metadata"] == info["metadata"] and summary["attachments"] == info["attachments"]
    assert not messages(empty)
    rows.append("slice-retains-auxiliary-records-with-no-messages")
    # A message larger than the historical 256 KiB chunk default must survive
    # all three writers (normalization, selected rows and the final output).
    large = work / "large-message.mcap"
    payload = hashlib.shake_256(b"MoonMCAP large message").digest(512 * 1024)
    with large.open("wb") as f:
        writer = Writer(f, compression=CompressionType.NONE, enable_data_crcs=True)
        writer.start()
        channel = writer.register_channel("/image", "raw", 0)
        writer.add_message(channel, 10, payload, 9, 1)
        writer.finish()
    for operation in ("slice", "stream-transform"):
        target = work / (operation + "-large-message.mcap")
        target.unlink(missing_ok=True)
        args = [operation, large, "--temp-dir", scratch, "--output", target]
        for flag, budget in (("--chunk-bytes", len(payload) + 30), ("--run-bytes", len(payload) + 42)):
            error = run(*args, flag, budget, success=False)
            assert json.loads(error.stderr)["error"] and not target.exists()
            assert not list(scratch.iterdir()) and not list(work.glob(".*.part"))
        if operation == "slice":
            report = json.loads(run(*args).stdout)
            assert report["payload_bytes"] == str(len(payload))
            assert messages(target)[0][2].data == payload
            target.unlink()
        run(*args, "--chunk-bytes", len(payload) + 31, "--run-bytes", len(payload) + 43)
        recovered, = messages(target)
        assert recovered[2].data == payload and recovered[2].log_time == 10
        assert not list(scratch.iterdir()) and not list(work.glob(".*.part"))
        rows.append(operation + "-large-message-and-exact-budget")
    (work / "report.json").write_text(json.dumps({"result": "passed", "cases": rows}, indent=2) + "\n", encoding="utf-8")
    print(f"CLI PASS: {len(rows)} command/export/failure workflows")


if __name__ == "__main__":
    main()
