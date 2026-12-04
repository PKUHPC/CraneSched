#!/usr/bin/env python3

import argparse
import fcntl
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path

import yaml

logger = logging.getLogger(__name__)

MONGO_TARGETS = {
    "acct_table": ("acct_table",),
    "qos_table": ("qos_table",),
    "job_table": ("job_table",),
    "user_table": ("user_table",),
    "wckey_table": ("wckey_table",),
    "resource_table": ("license_resource_table",),
    "summary_table": (
        "acc_usage_hour_table",
        "acc_usage_day_table",
        "acc_usage_month_table",
    ),
}


def selected_collections(args):
    selected = [flag for flag in MONGO_TARGETS if getattr(args, flag)]
    return [
        name for flag in (selected or MONGO_TARGETS) for name in MONGO_TARGETS[flag]
    ]


class ConfigLoader(yaml.SafeLoader):
    """Read scalar settings as yaml-cpp strings, preserving ordinary YAML nulls."""

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key, _ in node.value:
            if not isinstance(key, yaml.ScalarNode):
                raise ValueError(
                    f"Expected a scalar configuration key at {key.start_mark}"
                )
            if key.value in seen:
                raise ValueError(
                    f"Duplicate configuration key {key.value!r} at {key.start_mark}"
                )
            seen.add(key.value)
        return super().construct_mapping(node, deep=deep)


ConfigLoader.yaml_implicit_resolvers = {
    char: [(tag, pattern) for tag, pattern in rules if tag.endswith(":null")]
    for char, rules in yaml.SafeLoader.yaml_implicit_resolvers.items()
}


def load_yaml(path):
    with open(path, encoding="utf-8") as stream:
        config = yaml.load(stream, Loader=ConfigLoader)
    if not isinstance(config, dict):
        raise ValueError(f"Expected a YAML mapping in {path}")
    return config


def setting(config, key, default=None):
    value = config.get(key)
    if value is None:
        return default
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a nonempty scalar")
    return value


def embedded_directory(config, database):
    if setting(database, "CraneEmbeddedDbBackend", "RocksDB") != "RocksDB":
        raise ValueError("Unsupported CraneEmbeddedDbBackend; expected RocksDB")
    base = setting(config, "CraneBaseDir", "/var/crane/")
    if "Keepalived" in config:
        ha = config["Keepalived"]
        if not isinstance(ha, dict) or not setting(ha, "CraneSharedBaseDir"):
            raise ValueError("Keepalived.CraneSharedBaseDir is required")
        base = ha["CraneSharedBaseDir"]
    prefix = setting(database, "CraneCtldDbPath", "cranectld/embedded.db")
    if prefix.split("/")[-1] in ("", ".", ".."):
        raise ValueError("CraneCtldDbPath must name a database prefix")
    directory = Path(base) / (prefix + ".rocksdb")
    if not directory.is_absolute():
        raise ValueError("Offline cleanup requires an absolute database location")
    return directory


def check_embedded(directory, keep_id):
    if directory.is_symlink():
        raise ValueError(f"Refusing a symlinked database directory: {directory}")
    try:
        directory.stat()
    except FileNotFoundError:
        return False
    current = directory / "CURRENT"
    lock = directory / "LOCK"
    if current.is_symlink() or not current.is_file():
        # A reset may have stopped during its final three removals. Only an
        # empty directory or the original lock alone can remain at this point.
        if keep_id or any(entry != lock for entry in directory.iterdir()):
            raise ValueError(f"Missing RocksDB CURRENT file in {directory}")
    if lock.is_symlink() or (lock.exists() and not lock.is_file()):
        raise ValueError(f"Invalid RocksDB LOCK file in {directory}")
    if current.exists() and not lock.is_file():
        raise ValueError(f"Missing RocksDB LOCK file in {directory}")
    return True


def wipe_embedded(directory, keep_id):
    if not check_embedded(directory, keep_id):
        logger.info("Embedded database already absent: %s", directory)
        return
    current = directory / "CURRENT"
    lock = directory / "LOCK"
    if keep_id:
        subprocess.run(["cranectld", "--wipe-keeping-ids", str(directory)], check=True)
    else:
        if not lock.exists() and not current.exists():
            directory.rmdir()
            return
        fd = os.open(lock, os.O_RDWR | os.O_NOFOLLOW)
        try:
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            # Keep the identity and writer lock until all data has been removed.
            for entry in directory.iterdir():
                if entry == current or entry == lock:
                    continue
                if not entry.is_symlink() and entry.is_dir():
                    shutil.rmtree(entry)
                else:
                    entry.unlink()
            current.unlink(missing_ok=True)
            lock.unlink()
            directory.rmdir()
        finally:
            os.close(fd)
    logger.info("Cleared embedded database at %s", directory)


def parse_arguments():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="CraneSched Cleanup Script")
    parser.add_argument(
        "mode",
        choices=["mongo", "embedded", "all"],
        help="Mode of operation: 'mongo' (MongoDB only), 'embedded' (embedded DB only), 'all' (both MongoDB and embedded DB).",
    )
    parser.add_argument(
        "--keep-id",
        action="store_true",
        help="Keep the next global job, job database and step database IDs.",
    )
    parser.add_argument(
        "-C",
        "--config",
        default="/etc/crane/config.yaml",
        help="Path to the crane config. Default: /etc/crane/config.yaml",
    )
    parser.add_argument(
        "-D",
        "--db-config",
        default=None,
        help="Path to the DB config. In mongo mode, this file alone is sufficient.",
    )
    parser.add_argument(
        "-a",
        "--acct_table",
        action="store_true",
        help="Include acct_table in MongoDB wipe.",
    )
    parser.add_argument(
        "-q",
        "--qos_table",
        action="store_true",
        help="Include qos_table in MongoDB wipe.",
    )
    parser.add_argument(
        "-j",
        "--job_table",
        action="store_true",
        help="Include job_table in MongoDB wipe.",
    )
    parser.add_argument(
        "-u",
        "--user_table",
        action="store_true",
        help="Include user_table in MongoDB wipe.",
    )
    parser.add_argument(
        "-w",
        "--wckey_table",
        action="store_true",
        help="Include wckey_table in MongoDB wipe.",
    )
    parser.add_argument(
        "-r",
        "--resource_table",
        action="store_true",
        help="Include resource_table in MongoDB wipe.",
    )
    parser.add_argument(
        "-s",
        "--summary_table",
        action="store_true",
        help="Clear the hourly, daily and monthly usage collections.",
    )
    return parser.parse_args()


def main():
    args = parse_arguments()
    db_config = args.db_config
    config = load_yaml(args.config) if db_config is None or args.mode != "mongo" else {}
    if db_config is None:
        db_config = config.get("DbConfigPath", "/etc/crane/database.yaml")
        if not isinstance(db_config, str) or not Path(db_config).is_absolute():
            raise ValueError(
                "DbConfigPath must be an absolute path; specify the database config with -D"
            )
    database = load_yaml(db_config)
    directory = embedded_directory(config, database) if args.mode != "mongo" else None
    if args.mode == "embedded":
        wipe_embedded(directory, args.keep_id)
        return

    collections = selected_collections(args)
    if (
        args.mode == "all"
        and not args.keep_id
        and collections == list(MONGO_TARGETS["summary_table"])
    ):
        raise ValueError(
            "all --summary_table retains job history and requires --keep-id"
        )

    from pymongo import MongoClient

    replica_set = setting(database, "DbReplSetName")
    if replica_set is None:
        raise ValueError("DbReplSetName is required for MongoDB cleanup")
    db_name = setting(database, "DbName", "crane_db")
    user = database.get("DbUser")
    password = database.get("DbPassword") if user else None
    if any(
        value is not None and not isinstance(value, str) for value in (user, password)
    ):
        raise ValueError("MongoDB credentials must be scalars")
    with MongoClient(
        host=setting(database, "DbHost", "localhost"),
        port=int(setting(database, "DbPort", "27017")),
        username=user or None,
        password=password,
        replicaSet=replica_set,
        authSource="admin",
    ) as client:
        db = client[db_name]
        client.admin.command("ping")
        if args.mode == "all" and check_embedded(directory, args.keep_id):
            if args.keep_id and shutil.which("cranectld") is None:
                raise FileNotFoundError("cranectld is required for --keep-id")
            lock = directory / "LOCK"
            if lock.exists():
                with lock.open("r+") as writer:
                    fcntl.lockf(writer, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for collection in collections:
            logger.info("Clearing %s.%s", db.name, collection)
            result = db[collection].delete_many({})
            logger.info(
                "Cleared %s.%s (%d documents)",
                db.name,
                collection,
                result.deleted_count,
            )

    if args.mode == "all":
        try:
            wipe_embedded(directory, args.keep_id)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            raise RuntimeError(
                f"MongoDB cleanup completed; embedded cleanup failed at {directory}: "
                f"{error}. Keep cranectld offline and retry with the same arguments."
            ) from error


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    try:
        main()
    except Exception as error:
        logger.error("%s", error)
        sys.exit(1)
