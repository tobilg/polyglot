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

    def test_history_excludes_failed_unrelated_and_expired_runs(self):
        def fake_api(path):
            if path.startswith("actions/workflows/ci.yml/runs?"):
                self.assertIn("branch=main&event=push&status=success", path)
                return {"workflow_runs": [{"id": i} for i in [3, 5, 6]]}
            return {"artifacts": [
                {"workflow_run": {"id": i}, "expired": i == 5,
                 "name": "build-budget-metrics" if i != 3 else "other"}
                for i in [2, 3, 5, 6]
            ]}

        with patch.object(ci, "api", side_effect=fake_api), patch.object(ci.subprocess, "run") as run:
            ci.history(self.root)
        run.assert_called_once()
        self.assertEqual(run.call_args.args[0][:4], ["gh", "run", "download", "6"])
        self.assertTrue(run.call_args.kwargs["check"])


class FinalGateTests(unittest.TestCase):
    def test_publication_requires_all_builds_budgets_and_size_gate(self):
        workflow = (ci.BENCHMARKS.parent / ".github/workflows/ci.yml").read_text()
        jobs = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        benchmark = jobs["build-performance"]
        self.assertIn("if: github.event_name == 'push'", benchmark)
        self.assertIn("python3 scripts/benchmark_build.py", benchmark)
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
