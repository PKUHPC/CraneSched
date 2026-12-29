#!/usr/bin/env python3

"""
CraneSched MongoDB Migration Tool

A general-purpose database migration script for CraneSched. Each migration
is a self-contained function that can be run independently or as part of
a full migration.

Usage:
    # List all available migrations
    python3 migrate_db.py list -C /etc/crane/config.yaml

    # Run all pending migrations (dry run)
    python3 migrate_db.py run -C /etc/crane/config.yaml --dry-run

    # Run all pending migrations
    python3 migrate_db.py run -C /etc/crane/config.yaml

    # Run a specific migration by name
    python3 migrate_db.py run -C /etc/crane/config.yaml -n add_has_job_info
"""

import argparse
import json
import logging
import sys
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple

from bson.int64 import Int64
import pymongo
import yaml

logger = logging.getLogger()
# Suppress overly verbose logs from pymongo
logging.getLogger("pymongo").setLevel(logging.INFO)

JOB_COLLECTION = "job_table"


# ======================== Migration Registry ========================


@dataclass
class Migration:
    """Represents a single database migration."""

    name: str
    description: str
    func: Callable[[pymongo.database.Database, bool], None]


# Global migration registry, ordered by registration.
_migrations: List[Migration] = []


def register_migration(name: str, description: str):
    """Decorator to register a migration function."""

    def decorator(func: Callable[[pymongo.database.Database, bool], None]):
        _migrations.append(Migration(name=name, description=description, func=func))
        return func

    return decorator


def get_migrations() -> List[Migration]:
    """Return all registered migrations."""
    return list(_migrations)


def get_migration_by_name(name: str) -> Optional[Migration]:
    """Return a migration by name, or None if not found."""
    for m in _migrations:
        if m.name == name:
            return m
    return None


# ======================== Migration Functions ========================


@register_migration(
    name="add_has_job_info",
    description="Add 'has_job_info: true' to legacy task records that have "
    "complete job info but are missing this field.",
)
def migrate_has_job_info(db: pymongo.database.Database, dry_run: bool = False):
    """
    Add 'has_job_info: true' to task records that have complete job information
    but are missing the 'has_job_info' field.

    A record is considered to have complete job information if it contains the
    'account' field, which is always present in records created by InsertJob
    or InsertRecoveredJob.
    """
    collection = db[JOB_COLLECTION]

    query = {
        "has_job_info": {"$exists": False},
        "account": {"$exists": True},
    }

    count = collection.count_documents(query)
    logger.info(
        f"[add_has_job_info] Found {count} task record(s) with complete job "
        f"info but missing 'has_job_info' field."
    )

    if count == 0:
        logger.info("[add_has_job_info] No migration needed.")
        return

    if dry_run:
        logger.info(
            "[add_has_job_info] [Dry run] Would update %d record(s). "
            "No changes made.",
            count,
        )
        return

    result = collection.update_many(query, {"$set": {"has_job_info": True}})
    logger.info(
        f"[add_has_job_info] Successfully updated {result.modified_count} "
        f"record(s) with 'has_job_info: true'."
    )


@register_migration(
    name="add_exclusive",
    description="Add 'exclusive: false' to legacy task records (pre-v1.1.3).",
)
def migrate_exclusive(db: pymongo.database.Database, dry_run: bool = False):
    """Add 'exclusive: false' to task records missing this field."""
    collection = db[JOB_COLLECTION]
    query = {"exclusive": {"$exists": False}}
    count = collection.count_documents(query)
    logger.info(f"[add_exclusive] Found {count} record(s) missing 'exclusive' field.")

    if count == 0:
        logger.info("[add_exclusive] No migration needed.")
        return
    if dry_run:
        logger.info(f"[add_exclusive] [Dry run] Would update {count} record(s).")
        return

    result = collection.update_many(query, {"$set": {"exclusive": False}})
    logger.info(f"[add_exclusive] Updated {result.modified_count} record(s).")


@register_migration(
    name="add_cpus_mem_alloc",
    description="Add 'cpus_alloc'/'mem_alloc' fields (copy from req values).",
)
def migrate_cpus_mem_alloc(db: pymongo.database.Database, dry_run: bool = False):
    """
    Add 'cpus_alloc' and 'mem_alloc' to task records missing these fields.
    Values are copied from cpus_req and mem_req respectively.
    """
    collection = db[JOB_COLLECTION]
    query = {
        "$or": [
            {"cpus_alloc": {"$exists": False}},
            {"mem_alloc": {"$exists": False}},
        ]
    }
    count = collection.count_documents(query)
    logger.info(f"[add_cpus_mem_alloc] Found {count} record(s) missing alloc fields.")

    if count == 0:
        logger.info("[add_cpus_mem_alloc] No migration needed.")
        return
    if dry_run:
        logger.info(f"[add_cpus_mem_alloc] [Dry run] Would update {count} record(s).")
        return

    # Use aggregation pipeline to copy cpus_req -> cpus_alloc, mem_req -> mem_alloc
    pipeline = [
        {
            "$set": {
                "cpus_alloc": {"$ifNull": ["$cpus_alloc", "$cpus_req"]},
                "mem_alloc": {"$ifNull": ["$mem_alloc", "$mem_req"]},
            }
        }
    ]
    result = collection.update_many(query, pipeline)
    logger.info(f"[add_cpus_mem_alloc] Updated {result.modified_count} record(s).")


_MAX_INT64 = (1 << 63) - 1


def _parse_json_no_duplicate_keys(pairs: List[Tuple[str, Any]]) -> Dict[str, Any]:
    obj: Dict[str, Any] = {}
    for k, v in pairs:
        if k in obj:
            raise ValueError(f"duplicate JSON key '{k}'")
        obj[k] = v
    return obj


def _parse_non_negative_int(value: Any, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field_name} must be an integer")
    if value < 0 or value > _MAX_INT64:
        raise ValueError(f"{field_name} out of range: {value}")
    return value


def parse_legacy_device_map_json(raw: str) -> Dict[str, Dict[str, Any]]:
    """Convert a legacy JSON-encoded device_map string into the current BSON layout."""
    trimmed = raw.strip()
    if not trimmed:
        return {}
    if not (trimmed.startswith("{") and trimmed.endswith("}")):
        raise ValueError("device_map JSON must be an object")

    parsed = json.loads(trimmed, object_pairs_hook=_parse_json_no_duplicate_keys)
    if not isinstance(parsed, dict):
        raise ValueError("device_map JSON must decode to an object")

    result: Dict[str, Dict[str, Any]] = {}
    for device_name, device_val in parsed.items():
        if not isinstance(device_name, str) or not device_name:
            raise ValueError("device_map contains an empty device name")
        if not isinstance(device_val, dict):
            raise ValueError(f"device_map['{device_name}'] must be an object")

        keys = set(device_val.keys())
        allowed_legacy = {"untyped_req_count", "type_map"}
        allowed_modern = {"total", "type_count_map"}
        unknown = keys - (allowed_legacy | allowed_modern)
        if unknown:
            raise ValueError(
                f"device_map['{device_name}'] has unexpected fields: {sorted(unknown)}"
            )
        has_legacy = bool(keys & allowed_legacy)
        has_modern = bool(keys & allowed_modern)
        if has_legacy and has_modern:
            raise ValueError(
                f"device_map['{device_name}'] mixes legacy and modern fields"
            )
        if not has_legacy and not has_modern:
            raise ValueError(f"device_map['{device_name}'] is an empty object")

        if has_legacy:
            untyped = 0
            if "untyped_req_count" in device_val:
                untyped = _parse_non_negative_int(
                    device_val["untyped_req_count"], "untyped_req_count"
                )
            type_count_map: Dict[str, Int64] = {}
            typed_sum = 0
            if "type_map" in device_val:
                raw_type_map = device_val["type_map"]
                if not isinstance(raw_type_map, dict):
                    raise ValueError(
                        f"device_map['{device_name}'].type_map must be an object"
                    )
                for type_name, count_val in raw_type_map.items():
                    if not isinstance(type_name, str) or not type_name:
                        raise ValueError(
                            f"device_map['{device_name}'].type_map has empty type name"
                        )
                    count = _parse_non_negative_int(count_val, "type_map value")
                    if typed_sum > _MAX_INT64 - count:
                        raise ValueError(
                            f"device_map['{device_name}'] type_map sum overflow"
                        )
                    typed_sum += count
                    type_count_map[type_name] = Int64(count)
            if untyped > _MAX_INT64 - typed_sum:
                raise ValueError(f"device_map['{device_name}'] total count overflow")
            result[device_name] = {
                "total": Int64(untyped + typed_sum),
                "type_count_map": type_count_map,
            }
        else:
            if "total" not in device_val:
                raise ValueError(
                    f"device_map['{device_name}'] missing required field 'total'"
                )
            total = _parse_non_negative_int(device_val["total"], "total")
            type_count_map = {}
            typed_sum = 0
            if "type_count_map" in device_val:
                raw_type_map = device_val["type_count_map"]
                if not isinstance(raw_type_map, dict):
                    raise ValueError(
                        f"device_map['{device_name}'].type_count_map must be an object"
                    )
                for type_name, count_val in raw_type_map.items():
                    if not isinstance(type_name, str) or not type_name:
                        raise ValueError(
                            f"device_map['{device_name}'].type_count_map has empty type name"
                        )
                    count = _parse_non_negative_int(
                        count_val, "type_count_map value"
                    )
                    if typed_sum > _MAX_INT64 - count:
                        raise ValueError(
                            f"device_map['{device_name}'] type_count_map sum overflow"
                        )
                    typed_sum += count
                    type_count_map[type_name] = Int64(count)
            if typed_sum > total:
                raise ValueError(
                    f"device_map['{device_name}'] sum(type_count_map)={typed_sum} exceeds total={total}"
                )
            result[device_name] = {
                "total": Int64(total),
                "type_count_map": type_count_map,
            }

    return result


def _expand_bracket_token(item: str, max_hosts: Optional[int] = None) -> List[str]:
    """Expand a single host token supporting multiple [...] groups via Cartesian product."""
    results = [""]
    pos = 0
    length = len(item)
    while pos < length:
        lb = item.find("[", pos)
        if lb == -1:
            suffix = item[pos:]
            if "]" in suffix:
                raise ValueError(f"unmatched ']' in hostlist token '{item}'")
            if suffix:
                results = [r + suffix for r in results]
            break

        prefix = item[pos:lb]
        if "]" in prefix:
            raise ValueError(f"unmatched ']' in hostlist token '{item}'")
        rb = item.find("]", lb + 1)
        if rb == -1:
            raise ValueError(f"unclosed '[' in hostlist token '{item}'")
        body = item[lb + 1 : rb]
        if "[" in body:
            raise ValueError(f"nested '[' in hostlist token '{item}'")

        unit_values: List[str] = []
        for part in body.split(","):
            part = part.strip()
            if not part:
                raise ValueError(f"empty range segment in '{item}'")
            if "-" in part:
                bounds = part.split("-")
                if len(bounds) != 2 or not bounds[0].isdigit() or not bounds[1].isdigit():
                    raise ValueError(f"invalid range '{part}' in '{item}'")
                start_s, end_s = bounds
                start_n, end_n = int(start_s), int(end_s)
                if start_n > end_n:
                    raise ValueError(f"descending range '{part}' in '{item}'")
                span = end_n - start_n + 1
                if max_hosts is not None and (
                    len(unit_values) + span > max_hosts
                    or len(results) * (len(unit_values) + span) > max_hosts
                ):
                    raise ValueError(
                        f"expanded host count exceeds limit {max_hosts} in '{item}'"
                    )
                width = len(start_s) if start_s.startswith("0") else 0
                for n in range(start_n, end_n + 1):
                    num_str = str(n).zfill(width) if width else str(n)
                    unit_values.append(num_str)
            else:
                if not part.isdigit():
                    raise ValueError(f"non-numeric bracket item '{part}' in '{item}'")
                if max_hosts is not None and (
                    len(unit_values) + 1 > max_hosts
                    or len(results) * (len(unit_values) + 1) > max_hosts
                ):
                    raise ValueError(
                        f"expanded host count exceeds limit {max_hosts} in '{item}'"
                    )
                unit_values.append(part)

        results = [f"{left}{prefix}{right}" for left in results for right in unit_values]
        pos = rb + 1

    return results


def expand_hostlist(host_str: str, max_hosts: Optional[int] = None) -> List[str]:
    """Expand a Slurm/Crane compressed hostlist expression, preserving leading zeros."""
    compact = host_str.replace(" ", "")
    if not compact:
        return []

    tokens: List[str] = []
    current: List[str] = []
    in_brackets = False
    for ch in compact:
        if ch == "[":
            if in_brackets:
                raise ValueError("nested '[' in hostlist")
            in_brackets = True
            current.append(ch)
        elif ch == "]":
            if not in_brackets:
                raise ValueError("unmatched ']' in hostlist")
            in_brackets = False
            current.append(ch)
        elif ch == "," and not in_brackets:
            token = "".join(current).strip()
            if token:
                tokens.append(token)
            current = []
        else:
            current.append(ch)
    if in_brackets:
        raise ValueError("unclosed '[' in hostlist")
    token = "".join(current).strip()
    if token:
        tokens.append(token)

    hosts: List[str] = []
    for item in tokens:
        remaining = None if max_hosts is None else max_hosts - len(hosts)
        if remaining is not None and remaining <= 0:
            raise ValueError(f"expanded host count exceeds limit {max_hosts}")
        if "[" not in item and "]" not in item:
            hosts.append(item)
            continue
        hosts.extend(_expand_bracket_token(item, max_hosts=remaining))
    return hosts


def infer_nodename_list(nodelist: str, nodes_alloc: int) -> List[str]:
    """Expand nodelist and verify unique host count matches nodes_alloc."""
    if isinstance(nodes_alloc, bool) or not isinstance(nodes_alloc, int) or nodes_alloc <= 0:
        raise ValueError(f"nodes_alloc must be positive, got {nodes_alloc}")
    trimmed = nodelist.strip()
    if not trimmed:
        raise ValueError("nodelist is empty")
    hosts = expand_hostlist(trimmed, max_hosts=nodes_alloc)
    if len(hosts) != nodes_alloc:
        raise ValueError(
            f"expanded host count {len(hosts)} does not match nodes_alloc {nodes_alloc}"
        )
    seen = set()
    for h in hosts:
        if not h or h in seen:
            raise ValueError(f"invalid or duplicate expanded host '{h}'")
        seen.add(h)
    return hosts


@register_migration(
    name="add_device_map",
    description="Backfill missing 'device_map: {}' and convert legacy JSON-string device_map to BSON object.",
)
def migrate_device_map(db: pymongo.database.Database, dry_run: bool = False):
    """Backfill missing device_map and convert legacy JSON-string device_map entries."""
    collection = db[JOB_COLLECTION]

    missing_query = {"$or": [{"device_map": {"$exists": False}}, {"device_map": None}]}
    missing_count = collection.count_documents(missing_query)
    logger.info(
        f"[add_device_map] Found {missing_count} record(s) with missing/null 'device_map'."
    )
    if missing_count > 0:
        if dry_run:
            logger.info(
                f"[add_device_map] [Dry run] Would backfill {missing_count} record(s) with {{}}."
            )
        else:
            result = collection.update_many(missing_query, {"$set": {"device_map": {}}})
            logger.info(
                f"[add_device_map] Backfilled {result.modified_count} record(s) with {{}}."
            )

    legacy_query = {"device_map": {"$type": "string"}}
    legacy_count = collection.count_documents(legacy_query)
    logger.info(
        f"[add_device_map] Found {legacy_count} record(s) with legacy string 'device_map'."
    )
    if legacy_count == 0:
        return

    migrated = 0
    skipped = 0
    batch_size = 1000
    last_id = None
    while True:
        batch_filter: Dict[str, Any] = dict(legacy_query)
        if last_id is not None:
            batch_filter["_id"] = {"$gt": last_id}
        docs = list(
            collection.find(
                batch_filter, {"_id": 1, "job_id": 1, "device_map": 1}
            )
            .sort("_id", pymongo.ASCENDING)
            .limit(batch_size)
        )
        if not docs:
            break

        batch_ops: List[pymongo.UpdateOne] = []
        for doc in docs:
            last_id = doc["_id"]
            raw_str = doc.get("device_map")
            if not isinstance(raw_str, str):
                continue
            try:
                converted = parse_legacy_device_map_json(raw_str)
            except Exception as exc:
                skipped += 1
                if skipped <= 20:
                    logger.warning(
                        "[add_device_map] Skipping invalid string device_map for "
                        "_id=%s job_id=%s: %s",
                        doc.get("_id"),
                        doc.get("job_id"),
                        exc,
                    )
                continue

            if dry_run:
                migrated += 1
                continue

            batch_ops.append(
                pymongo.UpdateOne(
                    {"_id": doc["_id"], "device_map": raw_str},
                    {"$set": {"device_map": converted}},
                )
            )

        if batch_ops:
            res = collection.bulk_write(batch_ops, ordered=False)
            migrated += res.modified_count
        if len(docs) < batch_size:
            break

    if dry_run:
        logger.info(
            f"[add_device_map] [Dry run] Would convert {migrated} string record(s), "
            f"skip {skipped} invalid record(s)."
        )
    else:
        logger.info(
            f"[add_device_map] Converted {migrated} string record(s), "
            f"skipped {skipped} invalid record(s)."
        )


@register_migration(
    name="add_wckey_fields",
    description="Add 'wckey'/'using_default_wckey' fields to legacy records.",
)
def migrate_wckey_fields(db: pymongo.database.Database, dry_run: bool = False):
    """Add 'wckey: ""' and 'using_default_wckey: false' to records missing them."""
    collection = db[JOB_COLLECTION]
    query = {
        "$or": [
            {"wckey": {"$exists": False}},
            {"using_default_wckey": {"$exists": False}},
        ]
    }
    count = collection.count_documents(query)
    logger.info(f"[add_wckey_fields] Found {count} record(s) missing wckey fields.")

    if count == 0:
        logger.info("[add_wckey_fields] No migration needed.")
        return
    if dry_run:
        logger.info(f"[add_wckey_fields] [Dry run] Would update {count} record(s).")
        return

    pipeline = [
        {
            "$set": {
                "wckey": {"$ifNull": ["$wckey", ""]},
                "using_default_wckey": {"$ifNull": ["$using_default_wckey", False]},
            }
        }
    ]
    result = collection.update_many(query, pipeline)
    logger.info(f"[add_wckey_fields] Updated {result.modified_count} record(s).")


@register_migration(
    name="add_licenses_alloc",
    description="Add 'licenses_alloc: {}' to legacy task records (pre-v1.1.3).",
)
def migrate_licenses_alloc(db: pymongo.database.Database, dry_run: bool = False):
    """Add 'licenses_alloc: {}' to task records missing this field."""
    collection = db[JOB_COLLECTION]
    query = {"licenses_alloc": {"$exists": False}}
    count = collection.count_documents(query)
    logger.info(f"[add_licenses_alloc] Found {count} record(s) missing 'licenses_alloc'.")

    if count == 0:
        logger.info("[add_licenses_alloc] No migration needed.")
        return
    if dry_run:
        logger.info(f"[add_licenses_alloc] [Dry run] Would update {count} record(s).")
        return

    result = collection.update_many(query, {"$set": {"licenses_alloc": {}}})
    logger.info(f"[add_licenses_alloc] Updated {result.modified_count} record(s).")


@register_migration(
    name="add_nodename_list",
    description="Backfill missing/empty 'nodename_list' from 'nodelist' for allocated jobs.",
)
def migrate_nodename_list(db: pymongo.database.Database, dry_run: bool = False):
    """Backfill missing/null/empty nodename_list from nodelist when nodes_alloc > 0."""
    collection = db[JOB_COLLECTION]

    empty_nodename_or = [
        {"nodename_list": {"$exists": False}},
        {"nodename_list": None},
        {"nodename_list": {"$size": 0}},
    ]
    backfill_query = {
        "nodes_alloc": {"$gt": 0},
        "nodelist": {"$type": "string", "$ne": ""},
        "$or": empty_nodename_or,
    }
    backfill_count = collection.count_documents(backfill_query)
    logger.info(
        f"[add_nodename_list] Found {backfill_count} allocated record(s) needing "
        "'nodename_list' backfill from 'nodelist'."
    )

    backfilled = 0
    backfilled_missing_or_null = 0
    skipped = 0
    batch_size = 1000
    last_id = None
    if backfill_count > 0:
        while True:
            batch_filter: Dict[str, Any] = dict(backfill_query)
            if last_id is not None:
                batch_filter["_id"] = {"$gt": last_id}
            docs = list(
                collection.find(
                    batch_filter,
                    {
                        "_id": 1,
                        "job_id": 1,
                        "nodes_alloc": 1,
                        "nodelist": 1,
                        "nodename_list": 1,
                    },
                )
                .sort("_id", pymongo.ASCENDING)
                .limit(batch_size)
            )
            if not docs:
                break

            batch_ops: List[pymongo.UpdateOne] = []
            for doc in docs:
                last_id = doc["_id"]
                nodelist = doc.get("nodelist")
                nodes_alloc = doc.get("nodes_alloc")
                if not isinstance(nodelist, str):
                    continue
                try:
                    hosts = infer_nodename_list(nodelist, nodes_alloc)
                except Exception as exc:
                    skipped += 1
                    if skipped <= 20:
                        logger.warning(
                            "[add_nodename_list] Skipping backfill for _id=%s job_id=%s "
                            "(nodelist=%r, nodes_alloc=%r): %s",
                            doc.get("_id"),
                            doc.get("job_id"),
                            nodelist,
                            nodes_alloc,
                            exc,
                        )
                    continue

                if dry_run:
                    backfilled += 1
                    if doc.get("nodename_list") is None:
                        backfilled_missing_or_null += 1
                    continue

                batch_ops.append(
                    pymongo.UpdateOne(
                        {
                            "_id": doc["_id"],
                            "nodes_alloc": nodes_alloc,
                            "nodelist": nodelist,
                            "$or": empty_nodename_or,
                        },
                        {"$set": {"nodename_list": hosts}},
                    )
                )

            if batch_ops:
                res = collection.bulk_write(batch_ops, ordered=False)
                backfilled += res.modified_count
            if len(docs) < batch_size:
                break

        if dry_run:
            logger.info(
                f"[add_nodename_list] [Dry run] Would backfill {backfilled} record(s), "
                f"skip {skipped} record(s)."
            )
        else:
            logger.info(
                f"[add_nodename_list] Backfilled {backfilled} record(s), "
                f"skipped {skipped} record(s)."
            )

    missing_query = {"$or": [{"nodename_list": {"$exists": False}}, {"nodename_list": None}]}
    missing_count = collection.count_documents(missing_query)
    if dry_run:
        remaining_missing = max(0, missing_count - backfilled_missing_or_null)
        if remaining_missing > 0:
            logger.info(
                f"[add_nodename_list] [Dry run] Would initialize {remaining_missing} "
                "remaining missing/null record(s) to []."
            )
    elif missing_count > 0:
        result = collection.update_many(missing_query, {"$set": {"nodename_list": []}})
        logger.info(
            f"[add_nodename_list] Initialized {result.modified_count} remaining "
            "missing/null record(s) to []."
        )


@register_migration(
    name="add_cluster",
    description="Add 'cluster: \"\"' to legacy task records (pre-v1.1.3).",
)
def migrate_cluster(db: pymongo.database.Database, dry_run: bool = False):
    """Add 'cluster: ""' to task records missing this field."""
    collection = db[JOB_COLLECTION]
    query = {"cluster": {"$exists": False}}
    count = collection.count_documents(query)
    logger.info(f"[add_cluster] Found {count} record(s) missing 'cluster' field.")

    if count == 0:
        logger.info("[add_cluster] No migration needed.")
        return
    if dry_run:
        logger.info(f"[add_cluster] [Dry run] Would update {count} record(s).")
        return

    result = collection.update_many(query, {"$set": {"cluster": ""}})
    logger.info(f"[add_cluster] Updated {result.modified_count} record(s).")


# ======================== Config & Connection ========================


def _read_config(path):
    """Read configuration from a YAML file."""
    try:
        with open(path, "r") as file:
            config = yaml.safe_load(file)
        return config
    except FileNotFoundError as e:
        logger.error(f"Error: Configuration file {path} not found.")
        raise e
    except yaml.YAMLError as e:
        logger.error(f"Error: Failed to parse YAML file {path}: {e}")
        raise e


def load_config(crane_path: str, db_path: str = None):
    """Load and validate configurations."""
    global_config = _read_config(crane_path)

    real_db_path = db_path if db_path else global_config.get("DbConfigPath")
    if not real_db_path:
        raise ValueError("Missing key in config (DbConfigPath).")

    db_config = _read_config(real_db_path)

    username = db_config.get("DbUser")
    password = db_config.get("DbPassword")
    host = db_config.get("DbHost")
    port = db_config.get("DbPort")
    dbname = db_config.get("DbName")

    if not all([username, password, host, port, dbname]):
        raise ValueError("Missing keys in DB config parameters.")

    return username, password, host, port, dbname


def connect_to_mongo(username, password, host, port, dbname):
    """Establish a connection to MongoDB."""
    try:
        client = pymongo.MongoClient(
            host=host,
            port=int(port),
            username=username,
            password=password,
            authSource="admin",
        )
        return client[dbname]
    except Exception as e:
        logger.error(f"Error: Failed to connect to MongoDB: {e}")
        raise e


# ======================== CLI ========================


def parse_arguments():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="CraneSched MongoDB Migration Tool"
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
        help="Path to the DB config. Default is the value in crane config.",
    )

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    # 'list' sub-command
    subparsers.add_parser("list", help="List all available migrations.")

    # 'run' sub-command
    run_parser = subparsers.add_parser("run", help="Run migrations.")
    run_parser.add_argument(
        "-n",
        "--name",
        default=None,
        help="Run only the migration with this name. If omitted, all migrations are run.",
    )
    run_parser.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Only show what would be changed without making modifications.",
    )

    return parser.parse_args()


def cmd_list():
    """Handle the 'list' command."""
    migrations = get_migrations()
    if not migrations:
        print("No migrations registered.")
        return
    print(f"{'Name':<30} Description")
    print(f"{'-' * 30} {'-' * 11}")
    for m in migrations:
        print(f"{m.name:<30} {m.description}")


def cmd_run(db, name=None, dry_run=False):
    """Handle the 'run' command."""
    if name:
        migration = get_migration_by_name(name)
        if migration is None:
            logger.error(f"Migration '{name}' not found.")
            logger.info(
                "Available migrations: "
                + ", ".join(m.name for m in get_migrations())
            )
            sys.exit(1)
        to_run = [migration]
    else:
        to_run = get_migrations()

    if not to_run:
        logger.info("No migrations to run.")
        return

    for migration in to_run:
        logger.info(f"Running migration: {migration.name} ...")
        migration.func(db, dry_run=dry_run)

    logger.info("All migrations completed.")


# ======================== Main ========================


def _main():
    args = parse_arguments()

    global logger
    logger = logging.getLogger(__name__)
    logging.basicConfig(
        level=logging.DEBUG,
        format="[%(levelname)s] [%(filename)s:%(lineno)d] %(message)s",
    )

    if args.command == "list":
        cmd_list()
        return

    if args.command == "run":
        username, password, host, port, dbname = load_config(
            args.config, args.db_config
        )
        logger.debug(f"MongoDB Config: {host}, {port}, {dbname}")

        db = connect_to_mongo(username, password, host, port, dbname)
        cmd_run(db, name=args.name, dry_run=args.dry_run)
        return

    # No sub-command provided
    logger.error("No command specified. Use 'list' or 'run'.")
    sys.exit(1)


if __name__ == "__main__":
    try:
        _main()
    except Exception as e:
        logger.error(f"Error: {e}")
        sys.exit(1)
