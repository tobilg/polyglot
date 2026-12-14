# Build and release checks

The [CI workflow](../.github/workflows/ci.yml) runs the downstream benchmark
on pushes to `main` and version tags. Once the builds pass, `main-ready` or
`release-ready` runs the [final checks](../.github/workflows/final-checks.yml).
All publishers depend on `release-ready`. PRs run the script tests through
`make check-consistency` without benchmarking a release build.

| Increase from baseline | Warn at | Fail at |
| --- | ---: | ---: |
| Static or shared library bytes | 5% | 15% |
| Build wall time | 20% | 50% |
| Peak resident memory | 15% | 30% |
| Individual release artifact bytes | 5% | 15% |

## Downstream build

The [benchmark workflow](../.github/workflows/build-performance.yml) also runs
nightly and on manual dispatch. The [wrapper](downstream-wrapper/Cargo.toml)
reproduces the features and release settings from
[#605](https://github.com/tobilg/polyglot/issues/605). The benchmark uses
Ubuntu 24.04, two Cargo jobs, a fresh target directory, and the repository's
Rust toolchain. It fetches locked dependencies before starting the timer.
The summary reports wall time, peak RSS in KiB, and the resulting static and
shared library sizes. Download the `build-timings` artifact for Cargo's reports.

The baseline is the median of up to five compatible measurements from the
last ten successful main pushes. The runner OS, compiler, job count and
wrapper must match. With no match, CI builds the pinned 0.14.7 revision on the
same runner first. This also covers a toolchain change or expired history.
A timing failure alone triggers one clean retry. Size or memory failures
block immediately. Only successful main pushes contribute to future baselines.

To reproduce on Linux with Python 3.12 and GNU time, set `REFERENCE` to a
clean checkout of the reference revision and run from the project root.

```sh
python3 scripts/benchmark_build.py --history target/build-history \
  --reference "$REFERENCE" --output target/build-budget
```

## Final checks

- The derive tests enforce a non-generic mutable AST visitor. The core
  implementation and generated code must agree on the callback signature.
  The original derive remains available for older 0.14.x consumers.
- Main compares the SDK's WASM and the WASI module. Release tags also check
  the static and shared libraries inside each of the five native archives
  and the total unpacked bytes of each Python wheel. A new ABI is compared
  with the largest previous wheel on that platform and emits a warning.

CI reads `release-sizes.json` from the preceding stable GitHub release. The
first baseline, [v0.14.6](release-sizes-v0.14.6.json), was measured from the
[GitHub assets](https://github.com/tobilg/polyglot/releases/tag/v0.14.6),
[npm SDK](https://www.npmjs.com/package/@polyglot-sql/sdk/v/0.14.6), and
[PyPI wheels](https://pypi.org/project/polyglot-sql/0.14.6/#files).
Each successful release publishes its own manifest. A missing baseline or
required artifact fails the check.

To investigate, download the run's `release-assets`, SDK `dist` and merged
`python-wheels-*` artifacts into the directories below.

```sh
python3 scripts/check_release_sizes.py --assets target/assets --wasm target/sdk \
  --wheels target/wheels --baseline target/previous-sizes.json \
  --output target/release-sizes.json
```

For a release that predates the manifest, measure its verified artifacts with
`--record` in place of `--baseline FILE`. For intentional growth, start from
the previous manifest and change only the reviewed byte counts. Commit the
result as `benchmarks/release-sizes-vX.Y.Z.json`, where `vX.Y.Z` is the
**previous** release. Explain the change in the PR. The override applies only
while that release is the comparison baseline.
