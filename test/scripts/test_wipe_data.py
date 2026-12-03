"""Run with python -m unittest discover -s test/scripts (PyYAML required)."""
import fcntl
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import wipe_data


class WipeDataTest(unittest.TestCase):
    def test_mongo_selection(self):
        for flags, expected in [(["--summary_table"], {"acc_usage_hour_table", "acc_usage_day_table", "acc_usage_month_table"}),
                                (["-j", "-q"], {"job_table", "qos_table"}),
                                ([], {"acct_table", "qos_table", "job_table", "user_table", "wckey_table", "license_resource_table", "acc_usage_hour_table", "acc_usage_day_table", "acc_usage_month_table"})]:
            with self.subTest(flags=flags), patch.object(sys, "argv", ["wipe_data.py", "mongo", *flags]):
                self.assertCountEqual(wipe_data.selected_collections(wipe_data.parse_arguments()), expected)

    def test_configured_directory(self):
        config = {"CraneBaseDir": "/local", "Keepalived": {"CraneSharedBaseDir": "/shared"}}
        self.assertEqual(wipe_data.embedded_directory(config, {}), Path("/shared/cranectld/embedded.db.rocksdb"))
        self.assertEqual(wipe_data.embedded_directory(config, {"CraneCtldDbPath": "/absolute/jobs"}), Path("/absolute/jobs.rocksdb"))
        with self.assertRaises(ValueError):
            wipe_data.embedded_directory({"Keepalived": {}}, {})

    def test_offline_directory_cleanup(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root, "jobs.rocksdb")
            directory.mkdir()
            neighbor = Path(root, "jobs.other")
            neighbor.touch()
            with self.assertRaises(ValueError):
                wipe_data.wipe_embedded(directory, False)
            (directory / "CURRENT").write_text("MANIFEST-000001\n")
            lock = directory / "LOCK"
            lock.touch()
            with lock.open("r+") as held:
                fcntl.lockf(held, fcntl.LOCK_EX)
                probe = "import sys; from pathlib import Path; import wipe_data; wipe_data.wipe_embedded(Path(sys.argv[1]), False)"
                result = subprocess.run([sys.executable, "-c", probe, str(directory)], cwd=Path(wipe_data.__file__).parent, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertTrue((directory / "CURRENT").exists())
            wipe_data.wipe_embedded(directory, False)
            wipe_data.wipe_embedded(directory, True)
            self.assertFalse(directory.exists())
            self.assertTrue(neighbor.exists())
