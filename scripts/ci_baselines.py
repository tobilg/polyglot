#!/usr/bin/env python3
"""Resolve release tags for the build benchmark and download release size manifests."""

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


def version(tag):
    match = re.fullmatch(r"v([0-9]+\.[0-9]+\.[0-9]+)(?:[-+][\w.+-]+)?", tag)
    if not match:
        raise ValueError(f"Expected a version tag, got {tag!r}")
    return tuple(map(int, match[1].split(".")))


def previous_tag(tags, ref):
    # Tag reruns must exclude both the version under test and any later tags.
    current = version(ref.removeprefix("refs/tags/")) if ref.startswith("refs/tags/") else None
    candidates = []
    for tag in tags:
        if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
            continue
        if current is None or version(tag) < current:
            candidates.append(tag)
    if not candidates:
        raise ValueError("No previous stable release found")
    return max(candidates, key=version)


def previous_release(releases, ref):
    tags = (r["tag_name"] for r in releases if not r["draft"] and not r["prerelease"])
    return previous_tag(tags, ref)


def reference(destination):
    # The candidate checkout is shallow. Resolve annotated tags to their
    # peeled commit IDs and pin the checkout to the exact commit we selected.
    listing = subprocess.check_output(
        ["git", "ls-remote", "--tags", "origin", "refs/tags/v*"], text=True
    )
    refs = {}
    for line in listing.splitlines():
        sha, name = line.split()
        refs[name.removeprefix("refs/tags/")] = sha
    commits = {
        tag: refs.get(tag + "^{}", sha)
        for tag, sha in refs.items() if not tag.endswith("^{}")
    }
    candidate = os.environ["GITHUB_SHA"]
    tags = (tag for tag, sha in commits.items() if sha != candidate)
    tag = previous_tag(tags, os.environ["GITHUB_REF"])
    print(f"Using downstream build reference {tag} ({commits[tag]})")
    with destination.open("a") as output:
        print(f"tag={tag}", file=output)
        print(f"sha={commits[tag]}", file=output)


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
    parser.add_argument("kind", choices=("reference", "release"))
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.kind == "reference":
        reference(args.destination)
    else:
        release(args.destination)
