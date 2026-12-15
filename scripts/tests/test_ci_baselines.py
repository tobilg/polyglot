import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from scripts import ci_baselines as ci


class BaselineTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        env = patch.dict(os.environ, GITHUB_REPOSITORY="owner/repo", GITHUB_REF="refs/heads/main")
        env.start()
        self.addCleanup(env.stop)

    def test_select_previous_stable_release_even_on_a_tag_rerun(self):
        releases = [
            {"tag_name": tag, "prerelease": False, "draft": False}
            for tag in ("v0.14.9", "v0.14.11", "v0.14.10", "packages/go/v0.14.12")
        ]
        releases.append({"tag_name": "v0.14.12", "prerelease": True, "draft": False})
        releases.append({"tag_name": "v0.14.13", "prerelease": False, "draft": True})
        self.assertEqual(ci.previous_release(releases, "refs/heads/main"), "v0.14.11")
        self.assertEqual(ci.previous_release(releases, "refs/tags/v0.14.11"), "v0.14.10")
        self.assertEqual(ci.previous_release(releases, "refs/tags/v0.14.11-rc.1"), "v0.14.10")
        with self.assertRaises(ValueError):
            ci.previous_release(releases, "refs/tags/v0.14.8")

    def test_reviewed_baseline_is_specific_to_the_previous_release(self):
        dest = self.root / "previous.json"
        previous = {"tag_name": "v0.14.6", "draft": False, "prerelease": False}
        with patch.object(ci, "api", return_value=[previous]), patch.object(ci.subprocess, "run") as run:
            ci.release(dest)
            self.assertEqual(dest.read_bytes(), (ci.BENCHMARKS / "release-sizes-v0.14.6.json").read_bytes())
            run.assert_not_called()
            previous["tag_name"] = "v0.14.7"
            run.side_effect = subprocess.CalledProcessError(1, "gh")
            with self.assertRaises(subprocess.CalledProcessError):
                ci.release(dest)
            self.assertIn("v0.14.7", run.call_args.args[0])
            self.assertTrue(run.call_args.kwargs["check"])

    def resolve(self, refs, ref="refs/heads/main", candidate="candidate"):
        output = self.root / "output"
        listing = "".join(f"{sha}\trefs/tags/{tag}\n" for tag, sha in refs.items())
        with (
            patch.dict(os.environ, GITHUB_REF=ref, GITHUB_SHA=candidate),
            patch.object(ci.subprocess, "check_output", return_value=listing),
        ):
            ci.reference(output)
        return dict(line.split("=") for line in output.read_text().splitlines())

    def test_main_uses_latest_stable_tag_and_peels_annotated_tags(self):
        refs = {
            "v1.2.9": "old",
            "v1.2.10": "tag-object",
            "v1.2.10^{}": "commit",
            "v1.2.11-rc.1": "rc",
            "packages/go/v2.0.0": "module",
        }
        self.assertEqual(self.resolve(refs), {"tag": "v1.2.10", "sha": "commit"})

    def test_main_skips_tags_pointing_to_candidate(self):
        refs = {"v1.2.8": "old", "v1.2.9": "candidate",
                "v1.2.10": "tag-object", "v1.2.10^{}": "candidate"}
        self.assertEqual(self.resolve(refs), {"tag": "v1.2.8", "sha": "old"})

    def test_tag_rerun_excludes_current_and_later_versions(self):
        refs = {"v1.2.9": "old", "v1.2.10": "candidate", "v1.2.11": "latest"}
        self.assertEqual(self.resolve(refs, "refs/tags/v1.2.10"), {"tag": "v1.2.9", "sha": "old"})

    def test_no_distinct_stable_reference_fails(self):
        with self.assertRaisesRegex(ValueError, "No previous stable release"):
            self.resolve({"v1.0.0": "candidate", "v2.0.0-beta": "rc"})


class FinalGateTests(unittest.TestCase):
    def test_publication_requires_all_builds_budgets_and_size_gate(self):
        workflow = (ci.BENCHMARKS.parent / ".github/workflows/ci.yml").read_text()
        jobs = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        benchmark = jobs["build-performance"]
        self.assertIn("if: github.event_name == 'push'", benchmark)
        self.assertIn('ci_baselines.py reference "$GITHUB_OUTPUT"', benchmark)
        self.assertIn("ref: ${{ steps.reference.outputs.sha }}", benchmark)
        self.assertIn('--reference-tag "${{ steps.reference.outputs.tag }}"', benchmark)
        self.assertIn("python3 scripts/benchmark_build.py --reference target/build-reference", benchmark)
        self.assertNotIn("--history", benchmark)
        self.assertNotIn("continue-on-error", benchmark)
        for name in ("publish-pypi", "publish-crate", "publish-npm", "publish-ffi-assets", "tag-go-module"):
            self.assertRegex(jobs[name], r"(?m)^    needs: release-ready$")
        self.assertIn("if: github.ref == 'refs/heads/main'", jobs["main-ready"])
        self.assertIn("if: startsWith(github.ref, 'refs/tags/v')", jobs["release-ready"])
        for name in ("main-ready", "release-ready"):
            self.assertIn("build-performance", jobs[name])
            self.assertNotIn("always()", jobs[name])
            self.assertNotIn("continue-on-error", jobs[name])
        for build in ("sdk-build", "go-sdk", "go-sdk-release-artifact",
                      "verify-python-distributions", "prepare-release-assets"):
            self.assertIn(build, jobs["release-ready"])
        self.assertIn("dist/release-sizes.json", jobs["publish-ffi-assets"])
        self.assertIn("steps: &check-artifact-sizes", jobs["main-ready"])
        self.assertIn("steps: *check-artifact-sizes", jobs["release-ready"])
        self.assertIn("python3 scripts/check_release_sizes.py", jobs["main-ready"])
        self.assertNotIn("--record", jobs["main-ready"])
