import contextlib
import io
import json
import os
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from scripts import check_release_sizes as sizes


class ReleaseSizeTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.output = self.root / "sizes.json"
        self.baseline = self.root / "baseline.json"
        self.summary = self.root / "summary.md"
        self.wasm = self.root / "polyglot_sql.wasm"
        self.wasm.write_bytes(b"\0asm\1\0\0\0\0\1\0")
        (self.root / "polyglot_sql_wasi.wasm").write_bytes(self.wasm.read_bytes())

    def check(self, *args):
        flags = ["--assets", str(self.root), "--wasm", str(self.root), "--output", str(self.output)]
        if "--record" not in args:
            flags.extend(["--baseline", str(self.baseline)])
        self.log = io.StringIO()
        with patch.dict(os.environ, GITHUB_STEP_SUMMARY=str(self.summary)), \
                contextlib.redirect_stdout(self.log), contextlib.redirect_stderr(self.log):
            return sizes.main([*flags, *args])

    def artifacts(self):
        targets = {
            "linux-x86_64": "manylinux_2_17_x86_64.manylinux2014_x86_64",
            "linux-aarch64": "manylinux2014_aarch64",
            "macos-x86_64": "macosx_10_13_x86_64",
            "macos-aarch64": "macosx_11_0_arm64",
            "windows-x86_64": "win_amd64",
        }
        for platform, tag in targets.items():
            stem = f"polyglot-sql-ffi-{platform}"
            if tag == "win_amd64":
                with zipfile.ZipFile(self.root / f"{stem}.zip", "w", zipfile.ZIP_DEFLATED) as z:
                    z.writestr(f"{stem}/polyglot_sql_ffi.dll", b"x" * 1234)
                    z.writestr(f"{stem}/polyglot_sql_ffi.lib", b"x" * 5000)
            else:
                shared = "so" if platform.startswith("linux") else "dylib"
                with tarfile.open(self.root / f"{stem}.tar.gz", "w:gz") as tar:
                    for ext, size in (("a", 5000), (shared, 1234)):
                        entry = tarfile.TarInfo(f"{stem}/libpolyglot_sql_ffi.{ext}")
                        entry.size = size
                        tar.addfile(entry, io.BytesIO(b"x" * size))
            wheel = self.root / f"polyglot_sql-1.0-cp311-cp311-{tag}.whl"
            with zipfile.ZipFile(wheel, "w", zipfile.ZIP_DEFLATED) as z:
                suffix = "pyd" if tag == "win_amd64" else "so"
                z.writestr(f"polyglot_sql/_polyglot_sql.{suffix}", b"x" * 750)
                z.writestr("polyglot_sql/__init__.py", b"pass")
                z.writestr("polyglot_sql/py.typed", b"")

    def test_release_measures_raw_members_and_ignores_package_version(self):
        self.artifacts()
        flags = ["--wheels", str(self.root)]
        self.assertEqual(self.check(*flags, "--record"), 0)
        actual = json.loads(self.output.read_text())
        self.assertEqual(len(actual), 17)
        for platform in sizes.PLATFORMS:
            self.assertEqual(actual[f"ffi/{platform}/static"], 5000)
            self.assertEqual(actual[f"ffi/{platform}/shared"], 1234)
            self.assertEqual(actual[f"wheel/{platform}/cp311-cp311"], 754)
        self.output.rename(self.baseline)
        old = next(self.root.glob("*manylinux_2_17_x86_64*.whl"))
        old.rename(self.root / "polyglot_sql-1.1-cp311-cp311-manylinux2014_x86_64.whl")
        self.assertEqual(self.check(*flags), 0)
        self.assertNotIn("::warning::", self.log.getvalue())
        self.assertIn("ffi/windows-x86_64/static", self.summary.read_text())
        actual["ffi/linux-aarch64/shared"] = 1000
        self.baseline.write_text(json.dumps(actual))
        self.assertEqual(self.check(*flags), 1)
        self.assertIn("::error::ffi/linux-aarch64/shared", self.log.getvalue())

    def test_main_needs_only_wasm_and_wasi_and_warns_or_fails_at_threshold(self):
        self.wasm.rename(self.root / "polyglot_sql_wasm_bg.wasm")
        self.baseline.write_text('{"wasm": 11, "wasi": 100}')
        wasi = self.root / "polyglot_sql_wasi.wasm"
        for size, code, annotation in ((104, 0, None), (105, 0, "warning"), (115, 1, "error")):
            with self.subTest(size=size):
                wasi.write_bytes(wasi.read_bytes()[:8] + bytes(size - 8))
                self.assertEqual(self.check("--main"), code)
                self.assertEqual("::warning::" in self.log.getvalue(), annotation == "warning")
                self.assertEqual("::error::" in self.log.getvalue(), annotation == "error")

    def test_missing_or_invalid_baseline_cannot_pass(self):
        for baseline in ('{}', '{"wasm": 11}', '{"wasm": 11, "wasi": 0}',
                         '{"wasm": 11, "wasm": 11, "wasi": 11}', 'not JSON'):
            self.baseline.write_text(baseline)
            self.assertEqual(self.check("--main"), 1)

    def test_missing_and_corrupt_artifacts_fail(self):
        self.artifacts()
        flags = ["--wheels", str(self.root), "--record"]
        wheel = next(self.root.glob("*win_amd64.whl"))
        dup = self.root / wheel.name.replace("1.0", "1.1")
        dup.write_bytes(wheel.read_bytes())
        self.assertEqual(self.check(*flags), 1)
        self.assertIn("Duplicate wheel", self.log.getvalue())
        dup.unlink()
        wheel.unlink()
        self.assertEqual(self.check(*flags), 1)
        self.assertIn("Missing wheel", self.log.getvalue())
        archive = next(self.root.glob("*.tar.gz"))
        archive.write_bytes(archive.read_bytes()[:-4])
        self.assertEqual(self.check(*flags), 1)
        self.assertNotIn("Missing wheel", self.log.getvalue())
        self.wasm.write_bytes(b"invalid")
        self.assertEqual(self.check("--main", "--record"), 1)

    def test_new_abi_still_compares_to_same_platform(self):
        self.artifacts()
        flags = ["--wheels", str(self.root)]
        self.assertEqual(self.check(*flags, "--record"), 0)
        actual = json.loads(self.output.read_text())
        del actual["wheel/macos-aarch64/cp311-cp311"]
        actual["wheel/macos-aarch64/cp310-cp310"] = 600
        self.baseline.write_text(json.dumps(actual))
        self.assertEqual(self.check(*flags), 1)
        self.assertIn("::warning::wheel/macos-aarch64", self.log.getvalue())
        self.assertIn("::error::wheel/macos-aarch64", self.log.getvalue())


if __name__ == "__main__":
    unittest.main()
