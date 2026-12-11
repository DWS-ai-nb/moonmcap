"""Build the exact Mooncakes archive and require every entry to be Git-tracked."""
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import zipfile

ROOT = Path(__file__).resolve().parents[1]


def main():
    if not __debug__:
        raise SystemExit("Package checks require Python assertions enabled")
    work = ROOT / "_interop/package"
    work.mkdir(parents=True, exist_ok=True)
    (work / "report.json").unlink(missing_ok=True)
    run = subprocess.run([os.environ.get("MOON", "moon"), "package", "--frozen"], cwd=ROOT,
                         capture_output=True, text=True, encoding="utf-8")
    assert run.returncode == 0, "Moon package validation failed; inspect local package output"
    version = re.search(r'^version\s*=\s*"([^"]+)"', (ROOT / "moon.mod").read_text(encoding="utf-8"), re.M)[1]
    archive = ROOT / f"_build/publish/DWS-ai-nb-moonmcap-{version}.zip"
    tracked = set(subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT).decode("utf-8").split("\0"))
    index_blobs = {}
    for row in subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=ROOT).decode("utf-8").split("\0"):
        if row:
            metadata, name = row.split("\t", 1)
            mode, blob, stage = metadata.split()
            assert stage == "0", "unmerged index cannot be packaged"
            index_blobs[name] = blob
    with zipfile.ZipFile(archive) as package:
        entries = [i for i in package.infolist() if not i.is_dir()]
        assert entries and len({i.filename for i in entries}) == len(entries), "duplicate archive members"
        for info in entries:
            name = info.filename
            parts = PurePosixPath(name).parts
            assert not PurePosixPath(name).is_absolute() and ".." not in parts and "\\" not in name, "unsafe archive path"
            assert name in tracked, "archive includes an untracked file"
            data = package.read(info)
            blob = hashlib.sha1(b"blob " + str(len(data)).encode() + b"\0" + data).hexdigest()
            assert blob == index_blobs[name], "archive differs from indexed source: " + name
            assert not any(p.startswith(".") or p in ("_interop", "_interop_deps", "_build") for p in parts), "local-only directory in archive"
            assert not any(term in name for term in ("申报", "报名", "AGENTS.md", "credentials")), "private/local-only material in archive"
            if name.endswith((".md", ".mbt", ".mbti", ".py", ".cjs", ".mod", ".pkg")):
                content = package.read(info).decode("utf-8")
                assert not re.search(r"[A-Za-z0-9_.+-]+@(?:qq|163|126)\.com", content, re.I), "personal contact details in package"
        names = {i.filename for i in entries}
        # Detect omitted members as well as unintended files.
        expected = {p for p in tracked if p and not p.startswith(".") and p != "AGENTS.md"}
        assert expected == names, ("package inventory mismatch", sorted(expected ^ names))
        manifest = package.read("moon.mod").decode()
        assert 'name = "DWS-ai-nb/moonmcap"' in manifest
        assert 'repository = "https://github.com/DWS-ai-nb/moonmcap"' in manifest
        assert {"clip_pipeline_test.mbt", "stream_transform.mbt", "stream_context.mbt",
                "attachment_stream.mbt", "pkg.generated.mbti", "cmd/mcap/slice.mbt"} <= names
        assert {"third_party/Protobuf-LICENSE.txt", "third_party/Apache-2.0.txt",
                "third_party/zstd-source.json", "third_party/runtime-sources.json",
                "third_party/verify_distribution.py", "tools/large_clip_interop.py",
                "tools/clip_boundaries.py", "tools/clip_order_interop.py", "tools/incident_clip_contracts.py",
                "tools/verify_clip_install.py", "docs/distribution-provenance.md"} <= names
        assert {"moon.mod", "moon.pkg", "README.md", "LICENSE", "asyncio/moon.pkg", "third_party/README.md"} <= names
    report = {"version": version, "files": len(entries), "bytes": archive.stat().st_size,
              "sha256": hashlib.sha256(archive.read_bytes()).hexdigest(), "tracked_files_only": True,
              "private_material_excluded": True, "all_members_match_index": True, "registry_upload_performed": False}
    (work / "report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(f"Package audit passed: {len(entries)} tracked files, {archive.stat().st_size} bytes, no registry upload")


if __name__ == "__main__":
    main()
