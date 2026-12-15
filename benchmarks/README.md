# Build and release checks

The [CI workflow](../.github/workflows/ci.yml) runs `build-performance` on
pushes to `main` and version tags (`v*`). Once the benchmark and builds pass,
`main-ready` checks artifact sizes on `main` and `release-ready` checks them
on tags. All publishers depend on `release-ready`. PRs run the script tests
through `make check-consistency` without benchmarking a release build.

| Increase from baseline | Warn at | Fail at |
| --- | ---: | ---: |
| Static or shared library bytes | 5% | 15% |
| Build wall time | 20% | 50% |
| Peak resident memory | 15% | 30% |
| Individual release artifact bytes | 5% | 15% |

## Downstream build

The [downstream wrapper](downstream-wrapper/Cargo.toml)
reproduces the features and release settings from
[#605](https://github.com/tobilg/polyglot/issues/605). The benchmark uses
Ubuntu 24.04, two Cargo jobs, a fresh target directory, and the repository's
Rust toolchain. It fetches locked dependencies before starting the timer.
The summary reports wall time, peak RSS in KiB, and the resulting static and
shared library sizes. Download the `build-timings` artifact for Cargo's reports.

On `main`, CI selects the highest stable `vX.Y.Z` tag by version number.
Version-tag builds select the highest stable version below the tag under
test, including on reruns. CI skips tags pointing to the candidate commit
and fails if no eligible tag exists.

CI builds the selected release and then the candidate on the same runner,
using the same wrapper and a fresh target directory for each. All four
metrics use the release build as their baseline. If only build time reaches
the failure threshold, CI retries the candidate once in a fresh directory.
The job summary and `build-budget-metrics` artifact identify the release tag.

To reproduce on Linux with Python 3.12 and GNU time, set `TAG` to the release
tag and `REFERENCE` to its clean checkout, then run from the project root.

```sh
python3 scripts/benchmark_build.py --reference "$REFERENCE" \
  --reference-tag "$TAG" --output target/build-budget
```

## Artifact size gate

Main compares the SDK's WASM and the WASI module. Release tags also check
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
