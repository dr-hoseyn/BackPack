"""Opt-in WSSMux diagnostic overlay. The ordinary Go build never calls this tool."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
STREAM = "third_party/smux/"
HANDLERS = "internal/utils/handlers/"
PATCH = "6348f9d6102130269e3c0be2ff537638a6a21f5db1259f4e8e13bfe74288ec75"
INPUTS = {
    STREAM + "stream.go": "d3eddef4c7939a107cbbd71af49efbf22a3de1820db42fdde833311fd0e48457",
    HANDLERS + "mux_relay_tcp.go": "68938e86644ba2cb0bda0054e9de0e15f0a825b3c813ef1e3eaf166692f1289b",
    HANDLERS + "tcp_handler.go": "3fc5f8954f53a0a3e0491e9ac8a197d3c2f402baf079d8c24bcd71df2b03080d",
}
NEW = (STREAM + "events.go", STREAM + "events_linux.go", STREAM + "events_windows.go",
       HANDLERS + "wssmux_diagnostic.go")
TESTS = {
    STREAM + "wssmux_observer_test.go": "observer_test.go.in",
    HANDLERS + "wssmux_owner_test.go": "owner_test.go.in",
    HANDLERS + "wssmux_diagnostic_test.go": "operator_test.go.in",
}


def check(data, expected, name):
    if hashlib.sha256(data).hexdigest() != expected:
        raise SystemExit(f"Unverified {name}. Recheck compatibility before rebuilding.")


def overlay(folder, tests=False):
    """Materialize the verified inputs in a fresh directory, never in the checkout."""
    folder = folder.resolve()
    if folder.is_relative_to(ROOT) or any(folder.iterdir()):
        raise SystemExit("Use an empty directory outside the checkout.")
    patch = (HERE / "validated.diff").read_bytes()
    check(patch, PATCH, "V2.2 patch")
    names = [*INPUTS, *NEW]
    if tests:
        names.extend(TESTS)
    for name in names:
        src = ROOT / name
        if name in INPUTS:
            data = src.read_bytes().replace(b"\r\n", b"\n")
            check(data, INPUTS[name], name)
            dst = folder / name
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.write_bytes(data)
        elif src.exists() or src.is_symlink():
            raise SystemExit(f"Refusing to shadow {src}")
    # Disable repository discovery above the scratch directory. Never use an index.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_CEILING_DIRECTORIES"] = str(folder.parent)
    subprocess.run(["git", "-c", "core.autocrlf=false", "apply", "--whitespace=error", "-"],
                   input=patch, cwd=folder, env=env, check=True)
    if tests:
        for name, template in TESTS.items():
            (folder / name).write_bytes((HERE / template).read_bytes())
    mapping = {}
    for name in names:
        target = folder / name
        if not target.is_file():
            raise SystemExit(f"Missing overlay file {name}")
        mapping[str(ROOT / name)] = str(target)
    manifest = folder / "overlay.json"
    manifest.write_text(json.dumps({"Replace": mapping}, indent=2), encoding="utf-8")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "api", "overlay", "test"))
    parser.add_argument("--out", type=Path, help="new executable, API archive or overlay directory")
    parser.add_argument("--race", action="store_true", help="native test builds only")
    args = parser.parse_args()
    if args.race and args.action != "test":
        parser.error("--race requires test")
    if args.action == "test":
        if args.out:
            parser.error("test uses temporary files")
    else:
        if not args.out or args.out.exists() or args.out.is_symlink():
            parser.error("specify an unused --out path")
        dest = args.out.resolve()
        if dest.is_relative_to(ROOT):
            parser.error("keep outputs outside the checkout")
        if args.action == "overlay":
            dest.mkdir()
            print(overlay(dest))
            return
    with tempfile.TemporaryDirectory(prefix="wssmux-v22-") as tmp:
        option = "-overlay=" + str(overlay(Path(tmp), tests=args.action == "test"))
        if args.action == "api":
            subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-buildmode=archive",
                            option, "-o", dest, "./internal/utils/handlers"], cwd=ROOT, check=True)
            return
        if args.action == "build":
            subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false",
                            option, "-o", dest, "."], cwd=ROOT, check=True)
            return
        for path, pattern in ((STREAM, "^TestObserver"), (HANDLERS, "^TestOperational")):
            subprocess.run(["go", "test", "-mod=readonly", "-count=1", "-parallel=1",
                            "-timeout=45s", "-v", option, *(["-race"] if args.race else []),
                            "-run", pattern, "."], cwd=ROOT / path, check=True)


if __name__ == "__main__":
    main()
