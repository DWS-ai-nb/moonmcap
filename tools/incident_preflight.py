"""Reject invalid incident options before empty scans, paused batches or output creation."""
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

CLI = ROOT / "_build/js/debug/build/cmd/incident/incident.js"
SOURCE = ROOT / "examples/files/zstd-summary.mcap"


def identity(path):
    stat = path.stat()
    return stat.st_ino, stat.st_mtime_ns, hashlib.sha256(path.read_bytes()).hexdigest()


def files(root):
    return {p.relative_to(root).as_posix(): (identity(p) if p.is_file() else None)
            for p in root.rglob("*")}


def messages(path):
    with path.open("rb") as stream:
        return [(c.topic, m.log_time, m.publish_time, m.sequence, m.data)
                for _, c, m in make_reader(stream, validate_crcs=True).iter_messages(log_time_order=False)]


def main():
    if not __debug__:
        raise SystemExit("Keep Python assertions enabled")
    folder = ROOT / "_interop/incident-preflight"
    folder.mkdir(exist_ok=True, parents=True)
    report = folder / "report.json"
    report.unlink(missing_ok=True)
    subprocess.run([os.environ.get("MOON", "moon"), "build", "cmd/incident", "--target", "js",
                    "--deny-warn"], cwd=ROOT, check=True)
    rows = []
    with tempfile.TemporaryDirectory(dir=folder) as raw:
        work = Path(raw)
        source = work / "input.mcap"
        source.write_bytes(SOURCE.read_bytes())
        original = identity(source)
        config = work / "config.json"

        def run(label, mode, recipe, output=None, error=None):
            config.write_bytes(json.dumps(recipe, separators=(",", ":"), ensure_ascii=False).encode())
            before = files(work)
            args = [os.environ.get("NODE", "node"), str(CLI), mode, str(source), str(config)]
            if output is not None:
                args.append(output)
            p = subprocess.run(args, cwd=work, text=True, encoding="utf-8",
                               capture_output=True, timeout=90)
            assert p.returncode == (2 if error else 0), (label, p.returncode, p.stderr[:300])
            assert identity(source) == original
            rows.append({"case": label, "mode": mode, "exit": p.returncode})
            if error:
                assert error in p.stderr, (label, error, p.stderr[:300])
                assert files(work) == before, (label, "changed a file or created an output")
                rows[-1]["no_output_mutation"] = True
                return None
            return json.loads(p.stdout)

        rule = {"topic": "/imu", "enter": False}
        base = {"rule": rule}
        for name, bad, reason in [
            ("wrong topic type", {"topics": 3}, "expected array: topics"),
            ("wrong context type", {"context": "bad"}, "expected array: context"),
            ("zero depth", {"context": [{"topic": "/imu", "depth": 0}]}, "context rule"),
            ("duplicate", {"context": [{"topic": "/imu"}] * 2}, "context rule"),
            ("too many", {"context": [{"topic": str(i)} for i in range(129)]}, "too many context"),
            ("wrong required flag", {"context": [{"topic": "/imu", "required": 1}]}, "expected boolean"),
            ("zero clip_bytes", {"clip_bytes": 0}, "must be positive"),
            ("string count", {"clip_messages": "42"}, "expected integer"),
            ("fractional count", {"clip_messages": 1.25}, "unsigned decimal"),
            ("stream with illegal depth", {"stream": True,
                "context": [{"topic": "/imu", "depth": 10001}]}, "context rule"),
        ]:
            run(name, "events", {**base, **bad}, "event", reason)
        run("invalid report-only topics", "events", {**base, "topics": [1]}, error="nonempty strings")
        for mode in ("capture", "events"):
            run("empty prefix", mode, {"rule": {"topic": "/imu", "enter": True}}, "", "empty output")
        no_events = run("empty selection", "events", {**base, "clip_messages": 1,
            "context": [{"topic": "/imu", "depth": 10000}]}, "event")
        assert no_events["events"] == no_events["windows"] == [] and not list(work.glob("event-*.mcap"))

        batch = {"windows": [{"start": "20000000000", "end": "30000000000"}], "topics": ["/imu"]}
        invalid = {"context": [{"topic": "/imu", "depth": 0}]}
        run("missing windows", "batch", {}, "job", "windows array")
        run("bad stop count", "batch", {**batch, "stop_after": -1}, "job", "unsigned decimal")
        run("boolean stop count", "batch", {**batch, "stop_after": False}, "job", "expected integer")
        run("invalid context", "batch", {**batch, **invalid}, "job", "context rule")
        run("invalid paused context", "batch", {**batch, **invalid, "stop_after": 0}, "job", "context rule")
        # The input fits the 1 MiB file limit, but the UTF-8 serialized plan
        # additionally includes the source identity and library version.
        oversized = {"windows": [], "topics": ["区" * ((1024 * 1024 - 40) // 3)]}
        run("oversized plan", "batch", oversized, "job", "plan exceeds")
        assert config.stat().st_size <= 1024 * 1024
        assert run("explicit empty batch", "batch", {"windows": []}, "empty")["complete"]
        paused = run("paused", "batch", {**batch, "stop_after": 0}, "job")
        assert not paused["complete"] and paused["completed"] == 0
        assert not list((work / "job").glob("clip-*"))
        assert run("resume", "resume-batch", batch, "job")["executed"] == 1
        artifact = work / "job/clip-0.mcap"
        expected = [m for m in messages(source) if m[0] == "/imu" and 20000000000 <= m[1] <= 30000000000]
        assert len(expected) == 5 and messages(artifact) == expected
        before = identity(artifact)
        run("invalid resume", "resume-batch", {**batch, "stop_after": True}, "job", "expected integer")
        assert run("reuse", "resume-batch", batch, "job")["reused"] == 1
        assert identity(artifact) == before and messages(artifact) == expected
    report.write_text(json.dumps({"result": "passed", "checks": rows,
        "source_unchanged": True, "resumed_messages_verified": len(expected),
        "existing_artifact_unchanged": True}, indent=2) + "\n", encoding="utf-8")
    print(f"Incident preflight: {len(rows)} cases, no writes on invalid input, paused job resumed and verified")


if __name__ == "__main__":
    main()
