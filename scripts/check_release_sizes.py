#!/usr/bin/env python3
"""Compare unpacked release artifact sizes, without extracting any archives."""

from __future__ import annotations

import argparse
import gzip
import json
import os
import re
import sys
import tarfile
import zipfile
from collections.abc import Iterable
from pathlib import Path


WARN_PERCENT = 5
FAIL_PERCENT = 15
PLATFORMS = {
    "linux-x86_64": r"(?:manylinux[0-9_]*|linux)_x86_64",
    "linux-aarch64": r"(?:manylinux[0-9_]*|linux)_aarch64",
    "macos-x86_64": r"macosx_[0-9_]+_x86_64",
    "macos-aarch64": r"macosx_[0-9_]+_arm64",
    "windows-x86_64": r"win_amd64",
}


def wheel_key(filename: str) -> str:
    """Keep ABI and platform, ignoring package version and OS deployment target."""
    match = re.fullmatch(r"polyglot_sql-[^-]+-([\w.]+-[\w.]+)-([\w.]+)\.whl", filename)
    if match:
        abi, tags = match.groups()
        for platform, pattern in PLATFORMS.items():
            if all(re.fullmatch(pattern, tag) for tag in tags.split(".")):
                return f"wheel/{platform}/{abi}"
    raise ValueError(f"Unrecognized wheel: {filename}")


def unique_sizes(
    pairs: Iterable[tuple[str, int]], *, allow_empty: bool = False
) -> dict[str, int]:
    sizes = {}
    for key, size in pairs:
        if key in sizes:
            raise ValueError(f"Duplicate size entry: {key}")
        if type(size) is not int or size < 0 or (not size and not allow_empty):
            raise ValueError(f"Invalid byte count for {key}: {size!r}")
        sizes[key] = size
    return sizes


def archive_sizes(path: Path) -> dict[str, int]:
    if path.suffix in (".whl", ".zip"):
        with zipfile.ZipFile(path) as archive:
            bad = archive.testzip()
            if bad is not None:
                raise ValueError(f"Corrupt member in {path}: {bad}")
            files = ((e.filename, e.file_size) for e in archive.infolist() if not e.is_dir())
            return unique_sizes(files, allow_empty=True)
    with gzip.open(path) as stream:
        with tarfile.open(fileobj=stream, mode="r|") as archive:
            files = ((m.name, m.size) for m in archive if m.isfile())
            sizes = unique_sizes(files, allow_empty=True)
        # Consume any padding and verify the gzip checksum, even after tar EOF.
        while stream.read(65536):
            pass
        return sizes


def wasm_size(path: Path) -> int:
    with path.open("rb") as module:
        if module.read(8) != b"\0asm\1\0\0\0" or not module.read(1):
            raise ValueError(f"Invalid WebAssembly module: {path}")
    return path.stat().st_size


def measure(assets: Path, wasm: Path, wheels: Path | None) -> dict[str, int]:
    sdk = wasm / "polyglot_sql.wasm"
    if not sdk.exists():
        sdk = wasm / "polyglot_sql_wasm_bg.wasm"
    sizes = {"wasm": wasm_size(sdk), "wasi": wasm_size(assets / "polyglot_sql_wasi.wasm")}
    if wheels is None:
        return sizes

    for platform in PLATFORMS:
        stem = f"polyglot-sql-ffi-{platform}"
        if platform.startswith("windows"):
            archive = assets / f"{stem}.zip"
            static, shared = "polyglot_sql_ffi.lib", "polyglot_sql_ffi.dll"
        else:
            archive = assets / f"{stem}.tar.gz"
            static = "libpolyglot_sql_ffi.a"
            shared = "libpolyglot_sql_ffi." + ("so" if platform.startswith("linux") else "dylib")
        entries = archive_sizes(archive)
        for kind, name in (("static", static), ("shared", shared)):
            member = f"{stem}/{name}"
            if not entries.get(member):
                raise ValueError(f"Missing {member} in {archive}")
            sizes[f"ffi/{platform}/{kind}"] = entries[member]

    for path in sorted(wheels.glob("*.whl")):
        key = wheel_key(path.name)
        if key in sizes:
            raise ValueError(f"Duplicate wheel for {key}")
        entries = archive_sizes(path)
        if not any(
            n and name.startswith("polyglot_sql/_polyglot_sql") and name.endswith((".so", ".pyd"))
            for name, n in entries.items()
        ):
            raise ValueError(f"Missing native Python extension in {path}")
        sizes[key] = sum(entries.values())
    for platform in PLATFORMS:
        if not any(key.startswith(f"wheel/{platform}/") for key in sizes):
            raise ValueError(f"Missing wheel for {platform}")
    return sizes


def compare(sizes: dict[str, int], baseline: dict[str, int]) -> bool:
    rows = [
        "## Release sizes",
        f"Uncompressed bytes. Warn at +{WARN_PERCENT}%, fail at +{FAIL_PERCENT}%.",
        "",
        "| Artifact | Previous bytes | Bytes | Change | Result |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    passed = True
    for key, size in sorted(sizes.items()):
        previous = baseline.get(key)
        if previous is None and key.startswith("wheel/"):
            # --find-interpreter can add ABIs as runner images change.
            platform = key.rsplit("/", 1)[0] + "/"
            previous = max((n for k, n in baseline.items() if k.startswith(platform)), default=None)
            if previous:
                print(f"::warning::{key} is new. Using the largest previous wheel for this platform.")
        if previous is None:
            raise ValueError(f"Missing release size baseline for {key}")
        delta = f"{size / previous - 1:+.1%}"
        level = "ok"
        if size * 100 >= previous * (100 + FAIL_PERCENT):
            level = "error"
            passed = False
        elif size * 100 >= previous * (100 + WARN_PERCENT):
            level = "warning"
        if level != "ok":
            print(f"::{level}::{key} grew {delta} ({previous} to {size} bytes)")
        rows.append(f"| `{key}` | {previous:,} | {size:,} | {delta} | {level} |")
    report = "\n".join(rows)
    print(report)
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as out:
            print(report, file=out)
    return passed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assets", required=True, type=Path, help="FFI archives and WASI module")
    parser.add_argument("--wasm", required=True, type=Path, help="SDK dist or wasm directory")
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--wheels", type=Path, help="Directory containing all Python wheels")
    scope.add_argument("--main", action="store_true", help="Only check the SDK and WASI modules")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--baseline", type=Path, help="Previous release byte counts")
    source.add_argument("--record", action="store_true", help="Record a baseline without comparing")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)

    try:
        sizes = measure(args.assets, args.wasm, args.wheels)
        if args.baseline:
            if args.output.resolve() == args.baseline.resolve():
                raise ValueError("Choose a different output file to preserve the baseline")
            baseline = json.loads(args.baseline.read_text(), object_pairs_hook=unique_sizes)
            if not isinstance(baseline, dict):
                raise ValueError("Expected a mapping of artifact names to byte counts")
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(sizes, indent=2, sort_keys=True) + "\n")
        return 0 if args.record or compare(sizes, baseline) else 1
    except (OSError, EOFError, ValueError, tarfile.TarError, zipfile.BadZipFile) as exc:
        print(f"::error::Release size check failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
