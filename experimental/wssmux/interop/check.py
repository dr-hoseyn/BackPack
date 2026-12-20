"""Build disposable Go and Rust peers, then run loopback compatibility checks."""
import argparse
import json
import sys
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
REPO = ROOT.parents[1]
DATA = ROOT / "interop/testdata"
EXT = ".exe" if os.name == "nt" else ""


def run(cmd, cwd=ROOT, timeout=180, **opts):
    return subprocess.run(cmd, check=True, cwd=cwd, timeout=timeout, **opts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bench-dir", type=Path,
                        help="also export Linux benchmark executables to a new directory")
    args = parser.parse_args()
    if args.bench_dir:
        if not sys.platform.startswith("linux") or args.bench_dir.exists():
            parser.error("--bench-dir requires Linux and a new directory")
        if args.bench_dir.resolve().is_relative_to(REPO):
            parser.error("keep local binaries outside the repository")
    if not (ROOT / "interop/pki/valid.pem").is_file():
        run(["go", "run", DATA / "keygen/main.go"])
    with tempfile.TemporaryDirectory(prefix="wssmux-") as tmp:
        folder = Path(tmp)
        go = ["go", "build", "-trimpath", "-mod=readonly", "-buildvcs=false"]
        env = dict(os.environ, GOWORK="off", CGO_ENABLED="0")
        # Use the repository's internal network and transport packages without
        # ever installing the test binary as a command in the source tree.
        dest = REPO / "cmd/wssmux_s7_fixture/main.go"
        mapping = {str(dest): str(DATA / "oracle7.go")}
        if os.name == "nt":
            stub = REPO / "internal/utils/network/zz_stage7_windows.go"
            mapping[str(stub)] = str(DATA / "listener_windows.go")
        if dest.parent.exists() or any(Path(p).exists() for p in mapping):
            raise RuntimeError("Go overlay would replace a source file")
        overlay = folder / "overlay.json"
        overlay.write_text(json.dumps({"Replace": mapping}), encoding="utf-8")
        run(go + [f"-overlay={overlay}", "-o", folder / ("go7" + EXT),
                  "./cmd/wssmux_s7_fixture"], REPO, 360, env=env)
        run(go + ["-o", folder / ("drive" + EXT), DATA / "drive7.go"], env=env)
        result = run(["cargo", "build", "--release", "--locked", "-p", "wssmux",
                      "--message-format=json-render-diagnostics"],
                     timeout=450, stdout=subprocess.PIPE, text=True)
        executable, = [v["executable"] for v in map(json.loads, result.stdout.splitlines())
                       if v.get("executable") and v["target"]["name"] == "wssmux"]
        shutil.copy2(executable, folder / ("w7" + EXT))
        shutil.copytree(ROOT / "interop/pki", folder / "pki")
        env = {k: v for k, v in os.environ.items() if not k.startswith(("BP_", "W7_", "SMUX_"))}
        for mode in ("check", "faults"):
            result = run([folder / ("drive" + EXT), mode], folder, env=env,
                         stdout=subprocess.PIPE, text=True)
            print(result.stdout, end="")
            lines = result.stdout.splitlines()
            if lines[-1:] != ["PASS " + mode]:
                raise RuntimeError("Incomplete " + mode)
            if mode == "check" and sum(line.startswith("CHECKED ") for line in lines) != 26:
                raise RuntimeError("Incomplete interoperability matrix")

        if args.bench_dir:
            run(go + ["-o", folder / "bench", "./interop/testdata/bench"], env=dict(
                env, GOWORK="off", CGO_ENABLED="0"))
            args.bench_dir.mkdir(mode=0o700)
            for binary in ("bench", "w7", "go7"):
                shutil.copy2(folder / binary, args.bench_dir / binary)


if __name__ == "__main__":
    main()
