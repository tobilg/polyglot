import contextlib
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import benchmark_build as bench


class BuildBudgetTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.output = self.root / "output"
        self.history = self.root / "history"
        self.history.mkdir()
        self.baseline = dict.fromkeys(bench.LIMITS, 100)
        self.context = {"rustc": "pinned"}

    def test_inclusive_warning_and_failure_thresholds(self):
        for key, (warn, fail) in bench.LIMITS.items():
            with self.subTest(key=key):
                self.assertEqual(bench.severity(key, 99 + warn, 100), "ok")
                self.assertEqual(bench.severity(key, 100 + warn, 100), "warning")
                self.assertEqual(bench.severity(key, 100 + fail, 100), "error")

    def run_budget(self, *measurements):
        with (
            patch.object(bench, "measure", side_effect=measurements) as measure,
            patch.object(bench, "build_context", return_value=self.context),
            patch.dict(os.environ, GITHUB_STEP_SUMMARY=str(self.root / "summary")),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            status = bench.benchmark(self.history, self.root, self.output)
        return status, [call.args[2] for call in measure.call_args_list]

    def test_latest_five_compatible_samples_and_median(self):
        for i, size in enumerate([20, 20, 20, 80, 90, 100, 110, 150, 500]):
            data = {
                "context": self.context if i != 8 else {"rustc": "old"},
                "metrics": dict(self.baseline, static_bytes=size),
            }
            (self.history / f"{i}.json").write_text(json.dumps(data))
        self.assertEqual(self.run_budget(self.baseline), (0, ["candidate"]))
        self.assertIn("static_bytes | 100 | 100", (self.root / "summary").read_text())

    @patch.dict(os.environ, GITHUB_SHA="current")
    def test_tag_with_only_its_own_main_build_uses_local_reference(self):
        data = {"context": self.context, "sha": "current", "metrics": self.baseline}
        (self.history / "main.json").write_text(json.dumps(data))
        reference = dict(self.baseline, seconds=155)
        candidate = dict(self.baseline, seconds=153)
        self.assertEqual(self.run_budget(reference, candidate), (0, ["reference", "candidate"]))
        self.assertIn("seconds | 155 | 153", (self.root / "summary").read_text())

    @patch.dict(os.environ, GITHUB_SHA="current")
    def test_same_commit_cannot_raise_the_budget_for_a_tag(self):
        slow = dict(self.baseline, seconds=150)
        for sha, metrics in [("prior", self.baseline), ("current", slow)]:
            data = {"context": self.context, "sha": sha, "metrics": metrics}
            (self.history / f"{sha}.json").write_text(json.dumps(data))
        self.assertEqual(self.run_budget(slow, slow), (1, ["candidate", "retry"]))
        self.assertFalse((self.output / "metrics.json").exists())

    def test_cold_start_fails_on_size_or_memory_regressions(self):
        for key in ("static_bytes", "shared_bytes", "peak_rss_kib"):
            with self.subTest(key=key):
                current = {**self.baseline, key: 140}
                self.assertEqual(self.run_budget(self.baseline, current), (1, ["reference", "candidate"]))
                self.assertFalse((self.output / "metrics.json").exists())

    def test_retry_timing_outlier_and_record_successful_sample(self):
        slow = dict(self.baseline, seconds=151)
        self.assertEqual(
            self.run_budget(self.baseline, slow, self.baseline),
            (0, ["reference", "candidate", "retry"]),
        )
        sample = json.loads((self.output / "metrics.json").read_text())
        self.assertEqual(sample["metrics"], self.baseline)
        self.assertEqual(sample["context"], self.context)

    def test_retry_still_over_budget(self):
        slow = dict(self.baseline, seconds=150)
        self.assertEqual(
            self.run_budget(self.baseline, slow, slow),
            (1, ["reference", "candidate", "retry"]),
        )
        self.assertFalse((self.output / "metrics.json").exists())

    def test_reject_invalid_measurements(self):
        for value in (0, -1, True, float("nan"), float("inf")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                bench.validate(dict(self.baseline, seconds=value))

    def test_downstream_build_is_locked_and_measures_both_files(self):
        lock = self.root / "Cargo.lock"
        contents = '[[package]]\nname="polyglot-sql"\nversion="0.14.7"\n'
        lock.write_text(contents)
        self.output.mkdir()

        def fake_cargo(command, **kwargs):
            manifest = Path(command[command.index("--manifest-path") + 1])
            self.assertTrue(kwargs["check"])
            if command[:2] == ["cargo", "fetch"]:
                manifest.with_name("Cargo.lock").write_text(
                    contents + '[[package]]\nname="polyglot-build-probe"\nversion="0.0.0"\n'
                )
                return
            self.assertIn("--frozen", command)
            self.assertIn("--timings", command)
            self.assertEqual(command[command.index("-j") + 1], "2")
            Path(command[command.index("-o") + 1]).write_text("123\n")
            target = Path(command[command.index("--target-dir") + 1])
            self.assertFalse(target.exists())
            (target / "cargo-timings").mkdir(parents=True)
            (target / "cargo-timings/cargo-timing.html").write_text("report")
            (target / "release").mkdir()
            (target / "release/libpolyglot_build_probe.a").write_bytes(b"123")
            (target / "release/libpolyglot_build_probe.so").write_bytes(b"12")

        with (
            patch.object(bench.subprocess, "run", side_effect=fake_cargo),
            patch.object(bench.time, "monotonic", side_effect=[2, 15]),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            metrics = bench.measure(self.root, self.output, "candidate")
        self.assertEqual(
            metrics, {"seconds": 13, "peak_rss_kib": 123, "static_bytes": 3, "shared_bytes": 2}
        )
        self.assertEqual((self.output / "candidate.html").read_text(), "report")
        self.assertEqual(lock.read_text(), contents)
