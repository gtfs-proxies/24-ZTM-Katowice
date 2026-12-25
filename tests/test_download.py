import datetime as dt
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import zipfile


ROOT = Path(__file__).resolve().parents[1]


class DownloadTests(unittest.TestCase):
    """Run the scripts with fake curl and wget commands."""

    def setUp(self):
        for tool in ("jq", "unzip"):
            if not shutil.which(tool):
                self.skipTest(f"{tool} is required")
        temporary = tempfile.TemporaryDirectory(dir="/tmp", prefix="ztm-test-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.original = self.root / "original"
        self.env = dict(os.environ, FEED_NAME=self.root.name,
                        PATH=f"{self.root}:{os.environ['PATH']}")
        self.today = dt.date.today().strftime("%Y.%m.%d")
        with zipfile.ZipFile(self.root / "fixture.zip", "w") as archive:
            archive.writestr("agency.txt", "agency_id\nfixture\n")

    def executable(self, name, body):
        path = self.root / name
        path.write_text("#!/bin/bash\n" + body, encoding="utf-8")
        path.chmod(0o755)

    def run_script(self, name):
        return subprocess.run(["bash", ROOT / name], cwd=self.root, env=self.env,
                              capture_output=True, text=True)

    def list_archives(self, *names):
        urls = " ".join(f"https://example.com/{name}" for name in names)
        self.executable("get-release-url.sh", f"printf '%s\\n' {urls}\n")

    def calls(self):
        path = self.root / "calls"
        return path.read_text().splitlines() if path.exists() else []

    def metadata(self, names):
        graph = [{"dcat:accessURL": {"@id": f"https://example.com/{name}"}} for name in names]
        (self.root / "metadata").write_text(json.dumps({"@graph": [{"@id": "dataset"}, *graph]}))
        self.executable("curl", "cat metadata\n")

    def test_lists_the_newest_30_archives(self):
        names = [f"schedule_ztm_2026.12.{day:02}_{number}_0005.zip"
                 for day in (23, 24, 25) for number in range(12001, 12014)]
        self.metadata(["specification.pdf", *names])
        result = self.run_script("get-release-url.sh")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.splitlines(),
                         [f"https://example.com/{name}" for name in reversed(names[-30:])])

    def test_missing_or_broken_metadata_is_an_error(self):
        for body in ("exit 28\n", "echo '{\"@graph\":[]}'\n", "echo '{truncated'\n"):
            with self.subTest(curl=body):
                self.executable("curl", body)
                result = self.run_script("get-release-url.sh")
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")

    def test_does_not_fall_back_to_the_cache_without_a_list(self):
        self.original.mkdir()
        shutil.copy(self.root / "fixture.zip", self.original / f"schedule_ztm_{self.today}_01.zip")
        self.executable("get-release-url.sh", "exit 1\n")
        self.assertNotEqual(self.run_script("download.sh").returncode, 0)

    def test_only_old_archives_is_an_error(self):
        self.list_archives("schedule_ztm_2000.01.01_01.zip")
        self.executable("wget", "echo called >> calls\n")
        result = self.run_script("download.sh")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not publishing from the cache alone", result.stderr)
        self.assertEqual(self.calls(), [])

    def test_failed_or_broken_download_stops_the_script(self):
        first, second = (f"schedule_ztm_{self.today}_0{number}.zip" for number in (2, 1))
        self.list_archives(first, second)
        for body in ("exit 4\n", 'printf truncated > "${@: -2:1}"\n'):
            with self.subTest(wget=body):
                (self.root / "calls").unlink(missing_ok=True)
                self.executable("wget", 'echo "${@: -1}" >> calls\n' + body)
                self.assertNotEqual(self.run_script("download.sh").returncode, 0)
                self.assertEqual(self.calls(), [f"https://example.com/{first}"])
                self.assertEqual(list(self.original.iterdir()), [])
                self.assertEqual(list(self.root.glob("download.*")), [])

    def test_downloads_once_and_replaces_a_broken_cached_archive(self):
        name = f"schedule_ztm_{self.today}_01.zip"
        self.original.mkdir()
        (self.original / name).write_text("truncated")
        self.list_archives(name)
        self.executable("wget", 'echo called >> calls\ncp fixture.zip "${@: -2:1}"\n')
        for _ in range(2):
            result = self.run_script("download.sh")
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls(), ["called"])
        self.assertEqual((self.original / name).read_bytes(),
                         (self.root / "fixture.zip").read_bytes())


if __name__ == "__main__":
    unittest.main()
