#!/usr/bin/env python3
"""Read-only, isolated storage/codec microbenchmarks with source provenance."""
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import platform
import re
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def run(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def source_digest():
    paths = run("git", "ls-files", "--cached", "--others", "--exclude-standard").splitlines()
    digest = hashlib.sha256()
    for name in sorted(set(paths)):
        path = ROOT / name
        if not path.is_file() or not (name.endswith(".go") or name in ("go.mod", "go.sum")):
            continue
        digest.update(name.encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / ".local/read-benchmark.json")
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument("--benchtime", default="300ms")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("count must be positive")
    command = ["go", "test", "./internal/storage", "./indexus", "-run", "^$", "-bench",
               "BenchmarkInventoryPayloadProjection|BenchmarkStoredZoneKeyDecode|BenchmarkEncodeSets",
               "-benchmem", f"-count={args.count}", f"-benchtime={args.benchtime}"]
    metadata = {
        "at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "scope": "Isolated local storage and codec CPU microbenchmarks; no HTTP, WAN or scene/FPS claim. Temporary benchmark databases do not touch running node data.",
        "revision": run("git", "rev-parse", "HEAD"),
        "modified": bool(run("git", "status", "--porcelain")),
        "goSourceSHA256": source_digest(),
        "go": run("go", "version"),
        "platform": platform.platform(),
        "command": command,
    }
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    rows = []
    for line in result.stdout.splitlines():
        match = re.match(r"(Benchmark\S+)\s+(\d+)\s+(.*)", line)
        if match:
            fields = match[3].split()
            rows.append({"name": match[1], "iterations": int(match[2]),
                         "metrics": {fields[i + 1]: float(fields[i]) for i in range(0, len(fields) - 1, 2)}})
    metadata.update(exitCode=result.returncode, measurements=rows, stdout=result.stdout, stderr=result.stderr)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(metadata, indent=2) + "\n")
    print(result.stdout, end="")
    if result.stderr:
        print(result.stderr, end="")
    print(f"Report: {args.output}")
    raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
