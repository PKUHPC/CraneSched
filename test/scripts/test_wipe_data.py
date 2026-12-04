"""Run with python -m unittest discover -s test/scripts (PyYAML required)."""

import fcntl
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import wipe_data


class WipeDataTest(unittest.TestCase):
    def test_mongo_selection(self):
        for flags, expected in [
            (
                ["--summary_table"],
                {
                    "acc_usage_hour_table",
                    "acc_usage_day_table",
                    "acc_usage_month_table",
                },
            ),
            (["-j", "-q"], {"job_table", "qos_table"}),
            (
                [],
                {
                    "acct_table",
                    "qos_table",
                    "job_table",
                    "user_table",
                    "wckey_table",
                    "license_resource_table",
                    "acc_usage_hour_table",
                    "acc_usage_day_table",
                    "acc_usage_month_table",
                },
            ),
        ]:
            with self.subTest(flags=flags), patch.object(
                sys, "argv", ["wipe_data.py", "mongo", *flags]
            ):
                self.assertCountEqual(
                    wipe_data.selected_collections(wipe_data.parse_arguments()),
                    expected,
                )

    def test_configured_directory(self):
        config = {
            "CraneBaseDir": "/local",
            "Keepalived": {"CraneSharedBaseDir": "/shared"},
        }
        self.assertEqual(
            wipe_data.embedded_directory(config, {}),
            Path("/shared/cranectld/embedded.db.rocksdb"),
        )
        self.assertEqual(
            wipe_data.embedded_directory(config, {"CraneCtldDbPath": "/absolute/jobs"}),
            Path("/absolute/jobs.rocksdb"),
        )
        with self.assertRaises(ValueError):
            wipe_data.embedded_directory({"Keepalived": {}}, {})

    def test_offline_directory_cleanup(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root, "jobs.rocksdb")
            directory.mkdir()
            neighbor = Path(root, "jobs.other")
            neighbor.touch()
            (directory / "not-a-database").touch()
            with self.assertRaises(ValueError):
                wipe_data.wipe_embedded(directory, False)
            self.assertTrue((directory / "not-a-database").exists())
            (directory / "CURRENT").write_text("MANIFEST-000001\n")
            lock = directory / "LOCK"
            lock.touch()
            with lock.open("r+") as held:
                fcntl.lockf(held, fcntl.LOCK_EX)
                probe = """
import errno
import sys
from pathlib import Path
import wipe_data

try:
    wipe_data.wipe_embedded(Path(sys.argv[1]), False)
except OSError as error:
    if error.errno not in (errno.EAGAIN, errno.EACCES):
        raise
else:
    sys.exit("wipe succeeded while another process held LOCK")
"""
                result = subprocess.run(
                    [sys.executable, "-c", probe, str(directory)],
                    cwd=Path(wipe_data.__file__).parent,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertTrue((directory / "CURRENT").exists())
            wipe_data.wipe_embedded(directory, False)
            wipe_data.wipe_embedded(directory, True)
            self.assertFalse(directory.exists())
            self.assertTrue(neighbor.exists())

    def test_mongo_wipes_only_the_configured_database_and_replica_set(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "crane.yaml")
            db = Path(root, "database.yaml")
            config.write_text(f"DbConfigPath: {db}\nCraneBaseDir: {root}\n")
            mongo = MagicMock()
            with patch.dict(sys.modules, {"pymongo": mongo}), patch.object(
                sys,
                "argv",
                [
                    "wipe_data.py",
                    "all",
                    "--keep-id",
                    "--summary_table",
                    "-C",
                    str(config),
                ],
            ), patch.object(wipe_data, "wipe_embedded") as local:
                db.write_text(
                    "DbName: no\nDbReplSetName: my-set\nDbUser: ''\nDbPassword: ''\n"
                )
                wipe_data.main()
                local.assert_called_once_with(
                    Path(root, "cranectld/embedded.db.rocksdb"), True
                )
                mongo.MongoClient.assert_called_once_with(
                    host="localhost",
                    port=27017,
                    username=None,
                    password=None,
                    replicaSet="my-set",
                    authSource="admin",
                )
                client = mongo.MongoClient.return_value.__enter__.return_value
                client.__getitem__.assert_called_once_with("no")
                self.assertEqual(
                    [c.args[0] for c in client["no"].__getitem__.call_args_list],
                    [
                        "acc_usage_hour_table",
                        "acc_usage_day_table",
                        "acc_usage_month_table",
                    ],
                )
                for settings in (
                    "{}",
                    "DbName: ''\nDbReplSetName: prod",
                    "DbReplSetName: []",
                    "DbReplSetName: prod\nDbName: first\nDbName: second",
                ):
                    with self.subTest(settings=settings):
                        db.write_text(settings)
                        mongo.reset_mock()
                        local.reset_mock()
                        with self.assertRaises(ValueError):
                            wipe_data.main()
                        mongo.MongoClient.assert_not_called()
                        local.assert_not_called()

    def test_mongo_explicit_database_config_is_the_only_file_read(self):
        with tempfile.TemporaryDirectory() as root:
            database = Path(root, "database.yaml")
            database.write_text("DbName: reports\nDbReplSetName: reporting-set\n")
            mongo = MagicMock()
            with patch.dict(sys.modules, {"pymongo": mongo}), patch.object(
                sys, "argv", ["wipe_data.py", "mongo", "-D", str(database), "-j"]
            ), patch.object(wipe_data, "load_yaml", wraps=wipe_data.load_yaml) as read:
                wipe_data.main()
                read.assert_called_once_with(str(database))
                client = mongo.MongoClient.return_value.__enter__.return_value
                client.__getitem__.assert_called_once_with("reports")
                client["reports"]["job_table"].delete_many.assert_called_once_with({})

    def test_interrupted_reset_is_retryable(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root, "jobs.rocksdb")
            directory.mkdir()
            (directory / "CURRENT").write_text("MANIFEST-1\n")
            lock = directory / "LOCK"
            lock.touch()
            (directory / "000001.sst").touch()
            sibling = Path(root, "jobs.backup")
            sibling.touch()
            unlink = Path.unlink

            def interrupt(path, *args, **kwargs):
                if path == lock:
                    raise OSError("injected interruption")
                return unlink(path, *args, **kwargs)

            with patch.object(Path, "unlink", interrupt), self.assertRaises(OSError):
                wipe_data.wipe_embedded(directory, False)
            self.assertEqual(list(directory.iterdir()), [lock])
            wipe_data.wipe_embedded(directory, False)
            self.assertFalse(directory.exists())
            self.assertTrue(sibling.exists())

    def test_ambiguous_relative_base_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "absolute"):
            wipe_data.embedded_directory({"CraneBaseDir": "relative"}, {})

    def test_indirect_relative_config_requires_explicit_override(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.yaml")
            config.write_text("DbConfigPath: database.yaml\n")
            db = Path(root, "selected.yaml")
            db.write_text(f"CraneCtldDbPath: {root}/jobs\n")
            args = ["wipe_data.py", "embedded", "-C", str(config)]
            with patch.object(sys, "argv", args), patch.object(
                wipe_data, "wipe_embedded"
            ) as wipe:
                with self.assertRaisesRegex(ValueError, "DbConfigPath"):
                    wipe_data.main()
                wipe.assert_not_called()
                args.extend(["-D", str(db)])
                wipe_data.main()
                wipe.assert_called_once_with(Path(root, "jobs.rocksdb"), False)

    def test_explicit_null_database_config_is_rejected_before_target_access(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.yaml")
            for value in ("", "null"):
                with self.subTest(value=value), patch.object(
                    sys, "argv", ["wipe_data.py", "all", "-C", str(config)]
                ), patch.object(
                    wipe_data, "load_yaml", wraps=wipe_data.load_yaml
                ) as read:
                    config.write_text(f"DbConfigPath: {value}\n")
                    with self.assertRaisesRegex(ValueError, "DbConfigPath"):
                        wipe_data.main()
                    read.assert_called_once_with(str(config))

    def test_all_summary_only_requires_keep_id_before_any_deletes(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.yaml")
            db = Path(root, "database.yaml")
            config.write_text(f"CraneBaseDir: {root}\nDbConfigPath: {db}\n")
            db.write_text("DbReplSetName: test-set\n")
            mongo = MagicMock()
            with patch.dict(sys.modules, {"pymongo": mongo}), patch.object(
                sys, "argv", ["wipe_data.py", "all", "-s", "-C", str(config)]
            ), patch.object(wipe_data, "wipe_embedded") as local:
                with self.assertRaisesRegex(ValueError, "--keep-id"):
                    wipe_data.main()
                mongo.MongoClient.assert_not_called()
                local.assert_not_called()

    def test_all_defers_local_reset_until_every_selected_delete_succeeds(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.yaml")
            db = Path(root, "database.yaml")
            config.write_text(f"CraneBaseDir: {root}\nDbConfigPath: {db}\n")
            db.write_text("DbReplSetName: test-set\nCraneCtldDbPath: jobs\n")
            directory = Path(root, "jobs.rocksdb")
            directory.mkdir()
            (directory / "CURRENT").write_text("MANIFEST-000001\n")
            (directory / "LOCK").touch()
            data = directory / "000001.sst"
            data.write_bytes(b"fixture")
            mongo = MagicMock()
            client = mongo.MongoClient.return_value.__enter__.return_value
            tables = {name: MagicMock() for name in ("qos_table", "job_table")}
            client["crane_db"].__getitem__.side_effect = tables.__getitem__
            with patch.dict(sys.modules, {"pymongo": mongo}), patch.object(
                sys, "argv", ["wipe_data.py", "all", "-j", "-q", "-C", str(config)]
            ):
                for name, table in tables.items():
                    with self.subTest(failed_collection=name):
                        table.delete_many.side_effect = PermissionError(name)
                        with self.assertRaises(PermissionError):
                            wipe_data.main()
                        self.assertEqual(data.read_bytes(), b"fixture")
                        table.delete_many.side_effect = None
                for table in tables.values():
                    table.reset_mock()
                with patch.object(
                    wipe_data, "wipe_embedded", side_effect=OSError("I/O")
                ):
                    with self.assertRaisesRegex(
                        RuntimeError, "MongoDB cleanup completed.*I/O"
                    ):
                        wipe_data.main()
                for table in tables.values():
                    table.delete_many.assert_called_once_with({})
                wipe_data.main()
                self.assertFalse(directory.exists())

    def test_duplicate_shared_directory_rejected(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root, "config.yaml")
            config.write_text(
                "Keepalived:\n  CraneSharedBaseDir: /first\n  CraneSharedBaseDir: /second\n"
            )
            with self.assertRaisesRegex(ValueError, "Duplicate.*CraneSharedBaseDir"):
                wipe_data.load_yaml(config)
