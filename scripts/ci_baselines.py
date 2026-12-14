#!/usr/bin/env python3
"""Read build measurements and release size manifests using GitHub CLI."""

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess


BENCHMARKS = Path(__file__).resolve().parents[1] / "benchmarks"


def api(path):
    repo = os.environ["GITHUB_REPOSITORY"]
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/{path}"]))


def history(directory):
    # Only trust successful main pushes from this workflow. PRs and failed
    # candidates must never set the budget for a future build.
    runs = api("actions/workflows/ci.yml/runs?branch=main&event=push&status=success&per_page=10")
    successful = {run["id"] for run in runs["workflow_runs"]}
    name = "build-budget-metrics"
    recent = api(f"actions/artifacts?name={name}&per_page=100")
    directory.mkdir(parents=True, exist_ok=True)
    for artifact in recent["artifacts"]:
        run_id = (artifact.get("workflow_run") or {}).get("id")
        if run_id in successful and artifact["name"] == name and not artifact["expired"]:
            destination = directory / f"{run_id:020d}"
            subprocess.run(
                ["gh", "run", "download", str(run_id), "--name", name,
                 "--dir", str(destination), "--repo", os.environ["GITHUB_REPOSITORY"]],
                check=True,
            )
            successful.remove(run_id)


def version(tag):
    match = re.fullmatch(r"v([0-9]+\.[0-9]+\.[0-9]+)(?:[-+][\w.+-]+)?", tag)
    if not match:
        raise ValueError(f"Expected a version tag, got {tag!r}")
    return tuple(map(int, match[1].split(".")))


def previous_release(releases, ref):
    # A tag rerun must never use its own assets, even if a publisher already ran.
    current = version(ref.removeprefix("refs/tags/")) if ref.startswith("refs/tags/") else None
    candidates = []
    for release in releases:
        if release["draft"] or release["prerelease"]:
            continue
        tag = release["tag_name"]
        if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
            continue
        if current is None or version(tag) < current:
            candidates.append(tag)
    if not candidates:
        raise ValueError("No previous stable release found")
    return max(candidates, key=version)


def release(destination):
    tag = previous_release(api("releases?per_page=100"), os.environ["GITHUB_REF"])
    destination.parent.mkdir(parents=True, exist_ok=True)
    # The initial release predates manifests. A checked-in file also allows a
    # deliberate, reviewed budget change scoped to exactly one predecessor.
    approved = BENCHMARKS / f"release-sizes-{tag}.json"
    if approved.is_file():
        print(f"Using reviewed release sizes from {approved}")
        shutil.copyfile(approved, destination)
    else:
        print(f"Loading release-sizes.json from {tag}")
        subprocess.run(
            ["gh", "release", "download", tag, "--pattern", "release-sizes.json",
             "--output", str(destination), "--repo", os.environ["GITHUB_REPOSITORY"]],
            check=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("history", "release"))
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.kind == "history":
        history(args.destination)
    else:
        release(args.destination)
