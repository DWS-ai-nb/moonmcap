"""Offline archive inventory for licenses, vendored sources and test data.

Run after moon package. A changed attribution, embedded schema or unlisted
binary needs review. This does not establish unrecorded upstream provenance.
"""
import argparse
from hashlib import sha256
import json
from pathlib import Path, PurePosixPath
import re
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
NOTICES = {
    "LICENSE": "f93b12ad3bd0a1c24dd15b387c67cb84702ccdee3f83c44932c0befdc23dbc4b",
    "third_party/Apache-2.0.txt": "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30",
    "third_party/Protobuf-LICENSE.txt": "6e5e117324afd944dcf67f36cf329843bc1a92229a8cd9bb573d7a83130fea7d",
}
# These are schema bytes, not a checksum of the surrounding test code.
SCHEMAS = {
    "protojson_fixture_test.mbt": ["c22a21aa160b8767f3081e9ff8fae7dde7295e83f08efef0e43fc696004ecad8"],
    "cdr_fixture_test.mbt": ["3730de50254ec83493edda155282eac5c09b5d631e46b22abdc728de70939a48"] * 2,
}


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


# Registry metadata links and download names are documented in
# docs/distribution-provenance.md. Never download or execute code here.
UPSTREAM = {
    "bikallem/compress@0.3.4": ("compress-0.3.4.zip", 17, "5ff3d353ec33356c22f889c737105c9f4a654067d49bdd52d1866768712bce00"),
    "bikallem/blit@0.2.2": ("blit-0.2.2.zip", 3, "0d00cfab8650733b911e69dd5f4ec8e6e6f297470ae9a3ff2903653989b7eeb3"),
}


def check_sources(directory, origins):
    results = {}
    for name, (filename, count, expected) in UPSTREAM.items():
        files = origins[name]
        require(len(files) == count, f"review changed set of adapted files: {name}")
        if directory is None:
            continue
        path = directory / filename
        require(sha256(path.read_bytes()).hexdigest() == expected, f"wrong upstream ZIP: {name}")
        with ZipFile(path) as original:
            meta = json.loads(original.read("moon.mod.json"))
            require(meta["name"] + "@" + meta["version"] == name and meta["license"] == "Apache-2.0",
                    f"upstream module or license differs: {name}")
            notices = [p for p in original.namelist() if "notice" in PurePosixPath(p).name.lower()]
            require(not notices, f"review upstream NOTICE files: {notices}")
            for member, digest in files.items():
                require(sha256(original.read(member)).hexdigest() == digest,
                        f"wrong original digest: {name}/{member}")
            results[name] = {"archive_sha256": expected, "source_digests": count, "notice_files": notices}
    return results


def check(archive, upstream_dir=None):
    with ZipFile(archive) as z:
        entries = [entry.filename for entry in z.infolist() if not entry.is_dir()]
        names = set(entries)
        require(len(entries) == len(names), "duplicate ZIP member")
        for path, expected in NOTICES.items():
            require(path in names, f"missing notice: {path}")
            require(sha256(z.read(path)).hexdigest() == expected, f"review changed notice: {path}")
        credits = z.read("third_party/README.md").decode()
        for credit in ("bikallem/compress", "bikallem/blit", "Protobuf-LICENSE.txt", "Ternaris"):
            require(credit in credits, f"missing attribution: {credit}")

        adapted = set()
        origins = {name: {} for name in UPSTREAM}
        for manifest, prefix in [("runtime-sources", ""), ("zstd-source", "internal/zstd/")]:
            for row in json.loads(z.read(f"third_party/{manifest}.json")):
                path = prefix + row["file"]
                require(path not in adapted, f"duplicate source entry: {path}")
                adapted.add(path)
                require(row["upstream"] in origins, f"unknown source: {path}")
                group = origins[row["upstream"]]
                require(row["upstream_file"] not in group, f"duplicate upstream path: {path}")
                group[row["upstream_file"]] = row["upstream_sha256"]
                source, version = row["upstream"].split("@")
                header = z.read(path).decode().splitlines()[:2]
                require(header[0].startswith(f"// Derived from {source} {version}, Apache-2.0.")
                        and "third_party/README.md" in " ".join(header), f"missing source notice: {path}")
                require(row["license"] == "Apache-2.0" and row["changes"] and row["upstream_file"]
                        and re.fullmatch("[0-9a-f]{64}", row["upstream_sha256"]), f"incomplete origin: {path}")
        runtime = {p for p in names if p.startswith("internal/") and p.endswith(".mbt")
                   and not p.endswith(("_test.mbt", "_wbtest.mbt"))}
        require(adapted == runtime, f"runtime source inventory differs: {sorted(adapted ^ runtime)}")

        upstream = check_sources(upstream_dir, origins)
        fixtures = set()
        for base in ("examples/", "tests/fixtures/v0.17.1/"):
            for row in json.loads(z.read(base + "manifest.json"))["files"]:
                path = base + row["path"]
                require(path not in fixtures, f"duplicate fixture: {path}")
                fixtures.add(path)
                data = z.read(path)
                require(len(data) == row["bytes"] and sha256(data).hexdigest() == row["sha256"],
                        f"fixture differs from declared size or digest: {path}")
        for path, expected in SCHEMAS.items():
            chunks = re.findall(r'"([0-9a-fA-F]{1280,})"', z.read(path).decode())
            require([sha256(bytes.fromhex(c)).hexdigest() for c in chunks] == expected,
                    f"review the provenance of changed embedded schema: {path}")

        recordings = json.loads(z.read("examples/validation/public-corpus.json"))["files"]
        excluded = {item["sha256"] for record in recordings for item in (record, record.get("origin")) if item}
        for name in names:
            data = z.read(name)
            require(sha256(data).hexdigest() not in excluded, f"public corpus redistributed: {name}")
            if b"\0" in data or PurePosixPath(name).suffix in {".mcap", ".bag", ".bin", ".midx", ".midx2"}:
                require(name in fixtures, f"unlisted binary member: {name}")
        return {"archive_sha256": sha256(archive.read_bytes()).hexdigest(), "members": len(names),
                "notices": sorted(NOTICES), "adapted_sources": len(adapted), "fixtures": len(fixtures),
                "embedded_schema_files": sorted(SCHEMAS), "excluded_recording_hashes": len(excluded),
                "upstream_archives_reverified": bool(upstream), "upstream": upstream, "result": "passed"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, nargs="?")
    parser.add_argument("--upstream-dir", type=Path, help="directory with the two pinned registry ZIPs")
    args = parser.parse_args()
    manifest = (ROOT / "moon.mod").read_text(encoding="utf-8")
    module, version = [re.search(rf'^{key}\s*=\s*"([^"]+)"', manifest, re.M)[1] for key in ("name", "version")]
    default = ROOT / "_build/publish" / f"{module.replace('/', '-')}-{version}.zip"
    path = ROOT / "_interop/distribution/report.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)
    result = json.dumps(check(args.archive or default, args.upstream_dir), indent=2)
    path.write_text(result + "\n", encoding="utf-8")
    print(result)
