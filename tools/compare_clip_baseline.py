"""Compare the committed clip paths to the November baseline using one byte-identical input.

Run from a clone with both commits and Python >=3.12, mcap 1.3.0, and a
MoonBit toolchain supporting the older baseline's async dependency.
"""
from pathlib import Path
import hashlib, io, json, os, platform, re, struct, subprocess
import sys, tarfile, tempfile, zlib
from importlib.metadata import version

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "_interop/clip-baseline"
sys.path.insert(0, str(ROOT / "_interop_deps"))
from mcap.writer import Writer, CompressionType, IndexType
from mcap.reader import make_reader
from mcap.stream_reader import StreamReader
from mcap.opcode import Opcode

BASE = "486a764a691304e03cd2653f3739d069f89d78d3"
S = 17 * 1024 * 1024
NAME = "calibration.bin"
MEDIA = "application/octet-stream"
MOON = os.environ.get("MOON", "moon")
NODE = os.environ.get("NODE", "node")

def sha(data):
    return hashlib.sha256(data).hexdigest()

def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)

def archive(rev, dest):
    commit = git("rev-parse", "--verify", rev+"^{commit}").decode().strip()
    data = git("archive", "--format=tar", commit)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
        tar.extractall(dest, filter="data")
    return commit

def inputs(base):
    return sorted(p for p in base.rglob("*") if p.is_file() and
                  (p.name in {"moon.mod", "moon.pkg"} or p.suffix == ".mbt")
                  and not any(n in {".git", "_build", ".mooncakes", "_interop", "_interop_deps"} for n in p.relative_to(base).parts))

def build(dest, commit):
    paths = [p for p in inputs(dest) if not p.name.endswith(("_test.mbt", "_wbtest.mbt"))]
    paths.sort(key=lambda p: p.relative_to(dest).as_posix())
    manifest = "".join(sha(p.read_bytes())+"  "+p.relative_to(dest).as_posix()+"\n" for p in paths)
    mod = (dest / "moon.mod").read_text(encoding="utf-8")
    pkg = re.search(r'^name = "([^"]+)"', mod, re.M)[1] + "@" + re.search(r'^version = "([^"]+)"', mod, re.M)[1]
    deps = re.search(r'"(moonbitlang/async@[^"]+)"', mod)[1]
    subprocess.run([MOON, "build", "--target", "js", "--deny-warn", "cmd/mcap", "cmd/incident"],
                   cwd=dest, check=True, timeout=300)
    return {"git_commit":commit, "module":pkg, "dependency":deps,
            "source_file_count":len(paths), "source_manifest_sha256":sha(manifest.encode())}

def fixture(path, payload):
    with path.open("wb") as f:
        w = Writer(f, use_chunking=False, compression=CompressionType.NONE, index_types=IndexType.NONE,
                   use_summary_offsets=False, use_statistics=False, repeat_channels=False,
                   repeat_schemas=False, enable_data_crcs=True, enable_crcs=True)
        w.start(library="independent Python MCAP clip fixture")
        events = w.register_channel("/events", "raw", 0)
        other = w.register_channel("/other", "raw", 0)
        w.add_message(events, 10, b"before", 9, 1)
        w.add_attachment(11, 12, NAME, MEDIA, payload)
        w.add_metadata("run", {"id": "17MiB"})
        w.add_message(events, 20, b"keep", 19, 2)
        w.add_message(other, 20, b"wrong topic", 21, 3)
        w.add_message(events, 30, b"after", 29, 4)
        w.finish()

def validate(path, payload, delta=None):
    data = path.read_bytes()
    view = memoryview(data)
    source = delta is None
    shift = delta or 0
    for _ in StreamReader(io.BytesIO(data), validate_crcs=True).records:
        pass
    reader = make_reader(io.BytesIO(data), validate_crcs=True)
    summary = reader.get_summary()
    if source:
        assert summary is None
    else:
        assert summary.statistics.message_count == 1 and summary.statistics.attachment_count == 1
    messages = [(c.topic, m.log_time, m.publish_time, m.sequence, m.data)
                for _, c, m in reader.iter_messages(log_time_order=False)]
    expected = [("/events",20+shift,19+shift,2,b"keep")]
    if source:
        expected = [("/events",10,9,1,b"before"), *expected, ("/other",20,21,3,b"wrong topic"), ("/events",30,29,4,b"after")]
    assert messages == expected
    assert ("run", {"id":"17MiB"}) in [(m.name, m.metadata) for m in reader.iter_metadata()]
    item, = reader.iter_attachments()
    assert item.data == payload
    fields = (NAME, MEDIA, 11+shift, 12+shift)
    assert (item.name, item.media_type, item.create_time, item.log_time) == fields
    offset = 8
    attachment = None
    while offset < len(data)-8:
        op, size = struct.unpack_from("<BQ", data, offset)
        end = offset+9+size
        assert end <= len(data)-8
        if op == Opcode.ATTACHMENT:
            assert attachment is None
            crc, = struct.unpack_from("<I",data,end-4)
            assert crc == zlib.crc32(view[offset+9:end-4]) and crc
            attachment = {"offset":offset, "length":9+size, "crc32":f"{crc:08x}"}
        if op == Opcode.DATA_END:
            assert size == 4
            crc, = struct.unpack_from("<I", data, offset+9)
            assert crc == zlib.crc32(view[:offset]) and crc
            data_crc = f"{crc:08x}"
            break
        offset = end
    assert attachment
    start, _, footer_crc = struct.unpack_from("<QQI", data, len(data)-28)
    if source:
        assert start == 0
    else:
        index, = summary.attachment_indexes
        assert (index.name,index.media_type,index.create_time,index.log_time) == fields
        assert index.data_size == len(payload) and index.offset == attachment["offset"] and index.length == attachment["length"]
        assert start == end and footer_crc and footer_crc == zlib.crc32(view[start:-12])
    return {"file_sha256":sha(data), "file_bytes":len(data), "messages":len(messages),
            "selected_log_time":20+shift, "selected_publish_time":19+shift,
            "attachment_sha256":sha(item.data), "payload_equal":True, "attachment_bytes":len(item.data),
            "attachment_create_time":item.create_time, "attachment_log_time":item.log_time,
            "attachment_record":attachment, "attachment_index":"absent" if source else "matched",
            "data_crc32":data_crc,"summary_crc32":None if source else f"{footer_crc:08x}"}

def run(dest, case, work, source, original, payload, old):
    cli = "mcap"
    args = [case, "input.mcap", "--topic", "/events", "--start", "20", "--end", "20", "--output", "out.mcap"]
    if case == "stream-transform":
        args.extend(["--temp-dir", "scratch", "--align-start", "1000", "--attachment-name", NAME])
    if case == "incident":
        cli = "incident"
        args = ["clip", "input.mcap", "config.json", "out.mcap"]
    output = work/"out.mcap"
    assert not output.exists() and sha(source.read_bytes()) == original
    contents = set(work.iterdir())
    entry = dest/"_build/js/debug/build/cmd"/cli/(cli+".js")
    p = subprocess.run([NODE,str(entry),*args], cwd=work, capture_output=True, text=True, encoding="utf-8", timeout=180)
    assert sha(source.read_bytes()) == original
    assert not any((work/"scratch").iterdir())
    row = {"entry":cli,"args":args,"input_sha256":original,"exit":p.returncode,"source_unchanged":True}
    if old:
        assert p.returncode == 2 and "record length exceeds configured limit" in p.stderr, (case,p.returncode,p.stderr[:400])
        assert not output.exists()
        row.update({"error":"record length exceeds configured limit","output_exists":False})
    else:
        assert p.returncode == 0, (case,p.returncode,p.stderr[:400])
        json.loads(p.stdout)
        row["verified_output"] = validate(output,payload,980 if case=="stream-transform" else 0)
        output.unlink()
    assert contents == set(work.iterdir())
    print(case, "baseline rejected" if old else "candidate independently verified", flush=True)
    return row

def main():
    if not __debug__:
        raise SystemExit("Keep Python assertions enabled")
    OUT.mkdir(parents=True,exist_ok=True)
    report=OUT/"report.json"
    report.unlink(missing_ok=True)
    with tempfile.TemporaryDirectory(dir=OUT) as raw:
        d=Path(raw)
        old=d/"baseline"; new=d/"candidate"; work=d/"work"
        for path in (old,new,work,work/"scratch"): path.mkdir()
        oldinfo=build(old, archive(BASE,old))
        newinfo=build(new,archive("HEAD",new))
        payload=hashlib.shake_256(b"MoonMCAP independent large clip").digest(S)
        source=work/"input.mcap"; fixture(source,payload)
        valid=validate(source,payload); original=valid["file_sha256"]
        config={"start":"20","end":"20","topics":["/events"],"stream":True,"copy_auxiliary":True}
        (work/"config.json").write_text(json.dumps(config), encoding="utf-8")
        for dest,info,is_old in [(old,oldinfo,True),(new,newinfo,False)]:
            info["checks"]=[run(dest,case,work,source,original,payload,is_old) for case in ("slice","stream-transform","incident")]
        compiler=subprocess.check_output([MOON,"version","--all"],text=True,encoding="utf8").splitlines()
        result={"target":"js", "python":platform.python_version(), "mcap":version("mcap"),
                "node":subprocess.check_output([NODE,"--version"],text=True).strip(),
                "moon":compiler[0].split()[1], "moonc":compiler[1].split()[1],
                "build":"moon build --target js --deny-warn cmd/mcap cmd/incident",
                "source_manifest_definition":"SHA-256 of sorted UTF-8 lines <file_sha256>  <relative_posix_path> LF over moon.mod, moon.pkg and non-test .mbt sources",
                "input":valid,"incident_config":config, "baseline":oldinfo, "candidate":newinfo,
                "same_input_verified": True,"result":"passed"}
        report.write_bytes((json.dumps(result,indent=2)+"\n").encode())
        print("comparison passed",original)

if __name__=="__main__":
    main()
