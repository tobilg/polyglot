#!/usr/bin/env python3
"""Measure a clean Linux build of the downstream wrapper from issue #605."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import tempfile
import time
import tomllib


ROOT = Path(__file__).resolve().parents[1]
PROBE = ROOT / "benchmarks/downstream-wrapper"
JOBS = 2
# Percentage increases over the median of recent successful main builds.
LIMITS = {
    "static_bytes": (5, 15),
    "shared_bytes": (5, 15),
    "seconds": (20, 50),
    "peak_rss_kib": (15, 30),
}


def build_context():
    return {
        "rustc": subprocess.check_output(["rustc", "-vV"], text=True).strip(),
        "runner": os.environ.get("ImageOS", "local"),
        "jobs": JOBS,
        "probe": hashlib.sha256(
            (PROBE / "Cargo.toml").read_bytes() + (PROBE / "src/lib.rs").read_bytes()
        ).hexdigest(),
    }


def locked_packages(lock):
    return {
        (pkg["name"], pkg["version"], pkg.get("source"))
        for pkg in tomllib.loads(lock.read_text())["package"]
    }


def measure(source, output, label):
    # Keep the relative path dependency valid in both checkouts. Seed the
    # probe's private lock from the workspace without editing the original.
    with tempfile.TemporaryDirectory(dir=source) as directory:
        work = Path(directory)
        probe = work / "probe"
        probe.mkdir()
        shutil.copy(PROBE / "Cargo.toml", probe)
        shutil.copytree(PROBE / "src", probe / "src")
        shutil.copy(source / "Cargo.lock", probe)
        manifest = ["--manifest-path", str(probe / "Cargo.toml")]
        # Fetch ahead of the timer. Run from ROOT to use the same Rust toolchain.
        subprocess.run(["cargo", "fetch", *manifest], check=True, cwd=ROOT)
        new = locked_packages(probe / "Cargo.lock") - locked_packages(source / "Cargo.lock")
        if new != {("polyglot-build-probe", "0.0.0", None)}:
            raise ValueError(f"Unexpected dependencies outside Cargo.lock: {new}")

        target = work / "target"
        rss = work / "rss"
        command = [
            "/usr/bin/time", "-f", "%M", "-o", str(rss),
            "cargo", "build", "--release", "--frozen", "--timings", "-j", str(JOBS),
            "--target-dir", str(target), *manifest,
        ]
        print(f"Measuring {label} from {source}", flush=True)
        start = time.monotonic()
        subprocess.run(command, cwd=ROOT, check=True, env={**os.environ, "CARGO_INCREMENTAL": "0"})
        seconds = time.monotonic() - start
        shutil.copy(target / "cargo-timings/cargo-timing.html", output / f"{label}.html")
        lib = target / "release/libpolyglot_build_probe"
        return {
            "static_bytes": lib.with_suffix(".a").stat().st_size,
            "shared_bytes": lib.with_suffix(".so").stat().st_size,
            "seconds": round(seconds, 3),
            "peak_rss_kib": int(rss.read_text()),
        }


def validate(metrics):
    for key in LIMITS:
        value = metrics[key]
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"Invalid build metric {key}={value!r}")


def history_samples(directory, context):
    samples = []
    current_sha = os.environ.get("GITHUB_SHA")
    for path in sorted(directory.rglob("*.json"), reverse=True):
        data = json.loads(path.read_text())
        # A release tag can point to a commit already measured on main.
        # Comparing that commit to itself only measures runner variability.
        if current_sha and data.get("sha") == current_sha:
            continue
        if data.get("context") == context:
            validate(data["metrics"])
            samples.append(data["metrics"])
            if len(samples) == 5:
                break
    return samples


def severity(name, value, baseline):
    warn, fail = LIMITS[name]
    if value * 100 >= baseline * (100 + fail):
        return "error"
    if value * 100 >= baseline * (100 + warn):
        return "warning"
    return "ok"


def benchmark(history, reference, output):
    output.mkdir(parents=True, exist_ok=True)
    context = build_context()
    samples = history_samples(history, context)
    if samples:
        origin = f"median of {len(samples)} comparable main builds"
        baseline = {k: statistics.median(s[k] for s in samples) for k in LIMITS}
    else:
        if reference is None:
            raise ValueError("No matching build history. Provide a reference checkout with --reference.")
        origin = "clean reference build on this runner"
        baseline = measure(reference, output, "reference")
        validate(baseline)

    summary = [
        "## Downstream build budgets",
        f"Baseline from {origin}. See the uploaded Cargo timing reports for details.",
        "",
        "| Run | Metric | Baseline | Actual | Change | Warn / fail | Result |",
        "| --- | --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for attempt in ("candidate", "retry"):
        metrics = measure(ROOT, output, attempt)
        validate(metrics)
        errors = set()
        for name, (warn, fail) in LIMITS.items():
            value, base = metrics[name], baseline[name]
            change = (value / base - 1) * 100
            level = severity(name, value, base)
            if level == "error":
                errors.add(name)
            summary.append(
                f"| {attempt} | {name} | {base:,} | {value:,} | {change:+.1f}% "
                f"| +{warn}% / +{fail}% | {level} |"
            )
        if attempt == "candidate" and errors == {"seconds"}:
            print("::warning::Build exceeded the time budget. Retrying once in a fresh directory.")
            continue
        break

    report = "\n".join(summary) + "\n"
    print(report)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as summary_file:
            summary_file.write(report)
    for name in LIMITS:
        level = severity(name, metrics[name], baseline[name])
        if level != "ok":
            print(f"::{level}::Downstream build {name} is {metrics[name]} vs {baseline[name]} baseline.")
    if errors:
        return 1
    sample = {"context": context, "metrics": metrics, "sha": os.environ.get("GITHUB_SHA")}
    (output / "metrics.json").write_text(json.dumps(sample, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", type=Path, required=True, help="Main builds named by run number")
    parser.add_argument("--reference", type=Path, help="Fallback checkout for a cold start")
    parser.add_argument("--output", type=Path, default=Path("target/build-budget"))
    args = parser.parse_args()
    raise SystemExit(benchmark(args.history, args.reference, args.output))
