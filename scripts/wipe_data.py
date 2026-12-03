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
    "summary_table": ("acc_usage_hour_table", "acc_usage_day_table", "acc_usage_month_table"),
}


def selected_collections(args):
    selected = [flag for flag in MONGO_TARGETS if getattr(args, flag)]
    return [name for flag in (selected or MONGO_TARGETS) for name in MONGO_TARGETS[flag]]


def load_yaml(path):
    with open(path, encoding="utf-8") as stream:
        config = yaml.safe_load(stream)
    if not isinstance(config, dict):
        raise ValueError(f"Expected a YAML mapping in {path}")
    return config


def embedded_directory(config, database):
    backend = database.get("CraneEmbeddedDbBackend")
    if backend is not None and backend != "RocksDB":
        raise ValueError("Unsupported CraneEmbeddedDbBackend; expected RocksDB")
    base = config.get("CraneBaseDir", "/var/crane/")
    if "Keepalived" in config:
        ha = config["Keepalived"]
        if not isinstance(ha, dict) or not ha.get("CraneSharedBaseDir"):
            raise ValueError("Keepalived.CraneSharedBaseDir is required")
        base = ha["CraneSharedBaseDir"]
    prefix = database.get("CraneCtldDbPath")
    if prefix is None:
        prefix = "cranectld/embedded.db"
    if not isinstance(prefix, str) or not prefix.strip() or not Path(prefix).name or Path(prefix).name == "..":
        raise ValueError("CraneCtldDbPath must name a database prefix")
    return Path(base) / (prefix + ".rocksdb")


def wipe_embedded(directory, keep_id):
    if directory.is_symlink():
        raise ValueError(f"Refusing a symlinked database directory: {directory}")
    try:
        directory.stat()
    except FileNotFoundError:
        logger.info("Embedded database already absent: %s", directory)
        return
    current = directory / "CURRENT"
    if current.is_symlink() or not current.is_file():
        raise ValueError(f"Missing RocksDB CURRENT file in {directory}")
    if keep_id:
        subprocess.run(["cranectld", "--wipe-keeping-ids", str(directory)], check=True)
    else:
        # RocksDB uses a POSIX record lock on LOCK for the lifetime of the writer.
        fd = os.open(directory / "LOCK", os.O_RDWR | os.O_NOFOLLOW)
        try:
            fcntl.lockf(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            shutil.rmtree(directory)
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
    parser.add_argument("--keep-id",
                        action="store_true",
                        help="Keep the next global job, job database and step database IDs.")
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
        help="Path to the DB config. Default is the value in crane config.",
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
        "-s", "--summary_table",
        action="store_true",
        help="Clear the hourly, daily and monthly usage collections.",
    )
    return parser.parse_args()


def main():
    args = parse_arguments()
    config = load_yaml(args.config)
    database = load_yaml(args.db_config or config.get("DbConfigPath", "/etc/crane/database.yaml"))
    directory = embedded_directory(config, database) if args.mode != "mongo" else None
    if args.mode == "embedded":
        wipe_embedded(directory, args.keep_id)
        return

    from pymongo import MongoClient

    with MongoClient(host=database.get("DbHost") or "localhost",
                     port=int(database.get("DbPort") or 27017),
                     username=database.get("DbUser") or None,
                     password=database.get("DbPassword") or None,
                     authSource="admin") as client:
        client.admin.command("ping")
        db = client[database.get("DbName") or "crane_db"]
        if args.mode == "all":
            wipe_embedded(directory, args.keep_id)
        for name in selected_collections(args):
            logger.info("Clearing %s.%s", db.name, name)
            result = db[name].delete_many({})
            logger.info("Cleared %s.%s (%d documents)", db.name, name, result.deleted_count)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    try:
        main()
    except Exception as error:
        logger.error("%s", error)
        sys.exit(1)
