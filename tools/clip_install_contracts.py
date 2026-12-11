"""Ensure both offline consumer verifiers reject a mismatched package or workspace."""
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from verify_clip_install import MODULE, require, sha

ROOT = Path(__file__).resolve().parents[1]


def main():
    output = ROOT / "_interop/install-contracts/report.json"
    output.parent.mkdir(exist_ok=True, parents=True)
    output.unlink(missing_ok=True)
    manifest = (ROOT / "moon.mod").read_text(encoding="utf-8")
    version = re.search(r'^version = "([^"]+)"', manifest, re.M)[1]
    archive_name = f"{MODULE.replace('/', '-')}-{version}.zip"
    original = ROOT / "_build/publish" / archive_name
    digest = sha(original)
    audit = json.loads((ROOT / "_interop/package/report.json").read_text(encoding="utf-8"))
    require(digest == audit["sha256"] and audit["all_members_match_index"], "run package_audit first")
    # Modify a disposable copy only. None of these invocations use the registry.
    checks = []
    with TemporaryDirectory(dir=output.parent) as raw:
        base = Path(raw)
        (base / "tools").mkdir()
        shutil.copyfile(ROOT / "moon.mod", base / "moon.mod")
        consumers = {"verify_clip_install.py": "clip-install", "install_smoke.py": "installed"}
        for tool in consumers:
            shutil.copyfile(ROOT / "tools" / tool, base / "tools" / tool)
        candidate = base / "_build/publish" / archive_name
        candidate.parent.mkdir(parents=True)
        report = base / "_interop/package/report.json"
        report.parent.mkdir(parents=True)
        dependency = re.search(r'^\s*"moonbitlang/async@[^"]+",', manifest, re.M)[0]
        tests = [
            ("wrong-version", manifest.replace(f'version = "{version}"', 'version = "0.0.0"'),
             "candidate moon.mod differs"),
            ("missing-dependency", manifest.replace(dependency, ""), "candidate moon.mod differs"),
            ("changed-zip", manifest, "audit and install ZIP differ"),
            ("workspace", manifest, "a moon.work could override"),
        ]
        for case, mod, reason in tests:
            if mod != manifest:
                with ZipFile(original) as source, ZipFile(candidate, "w") as target:
                    for entry in source.infolist():
                        data = mod.encode() if entry.filename == "moon.mod" else source.read(entry)
                        target.writestr(entry, data)
            else:
                shutil.copyfile(original, candidate)
            if case == "changed-zip":
                with ZipFile(candidate, "a") as package:
                    package.writestr("unexpected.txt", b"unexpected")
            if case == "workspace":
                (base / "moon.work").write_text("members = []\n", encoding="utf-8")
            # In the first two tests the digest deliberately matches a defective
            # package, so an unrelated checksum rejection cannot pass the test.
            expected = digest if case == "changed-zip" else sha(candidate)
            report.write_text(json.dumps(dict(audit, sha256=expected)), encoding="utf-8")
            for tool, folder in consumers.items():
                stale = base / "_interop" / folder / "archive.json"
                stale.parent.mkdir(exist_ok=True)
                stale.write_text('{"result":"passed"}', encoding="utf-8")
                run = subprocess.run([sys.executable, "tools/" + tool, "--audited"], cwd=base,
                                     capture_output=True, text=True, encoding="utf-8",
                                     errors="replace", timeout=90)
                require(run.returncode and reason in run.stderr, (tool, case, run.stderr[-600:]))
                require(not stale.exists(), "a stale success report survived rejection")
                checks.append({"tool": tool, "case": case, "expected_rejection": reason,
                               "exit": run.returncode, "stale_report_removed": True})
    require(sha(original) == digest, "candidate changed")
    output.write_text(json.dumps({"result": "passed", "archive_sha256": digest,
                                  "checks": checks}, indent=2) + "\n", encoding="utf-8")
    print(f"Install contracts: {len(checks)} rejected cases, no stale successes")


if __name__ == "__main__":
    main()
