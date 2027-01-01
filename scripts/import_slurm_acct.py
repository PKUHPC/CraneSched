#!/usr/bin/env python3
"""
Slurm -> CraneSched (cacctmgr) Accounting Bulk Import Tool.

Imports existing Slurm QoS definitions, account hierarchies, user memberships,
and account/user partition associations (tested for 35,000+ Slurm associations)
into CraneSched via ``cacctmgr`` using only the Python standard library.

Typical workflow on the source Slurm cluster:
    sacctmgr -P show qos format=Name,Description,Priority,Flags,\\
        MaxJobsPU,MaxJobsPA,MaxSubmitPU,MaxSubmitPA,MaxWall,GrpWall,\\
        MaxTRESPU,MaxTRESPA,GrpTRES,GrpJobs,GrpSubmit,Preempt,PreemptMode \\
        > slurm_qos.psv
    sacctmgr -P list account format=Account,Description,Organization \\
        > slurm_accounts.psv
    sacctmgr -P list user format=User,DefaultAccount,AdminLevel \\
        > slurm_users.psv
    sacctmgr -P list assoc format=Cluster,Account,User,Partition,ParentName,\\
        GrpTRES,MaxJobs,MaxSubmit,MaxWall,MaxTRESPerJob,QOS,DefQOS \\
        > slurm_assoc.psv

Or export a Slurm flat-file dump (combined with ``slurm_qos.psv``):
    sacctmgr dump <cluster> file=slurm_cluster.cfg

Then preview and execute on the CraneSched control/login node:
    python3 import_slurm_acct.py \\
        --qos-file slurm_qos.psv \\
        --account-file slurm_accounts.psv \\
        --user-file slurm_users.psv \\
        --assoc-file slurm_assoc.psv \\
        --default-partitions CPU --default-qos normal \\
        --dry-run --plan-out import_plan.sh

    python3 import_slurm_acct.py \\
        --qos-file slurm_qos.psv \\
        --account-file slurm_accounts.psv \\
        --user-file slurm_users.psv \\
        --assoc-file slurm_assoc.psv \\
        --default-partitions CPU --default-qos normal \\
        --workers 8 --report import_report.json
"""

from __future__ import annotations

import argparse
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import json
import logging
import math
from pathlib import Path
import re
import shlex
import subprocess
import sys
import threading
from typing import Any, Iterable, Optional

logger = logging.getLogger(__name__)

DEFAULT_MAX_ENTITY_NAME_LENGTH = 255
# Matches CraneCtld kJobMinTimeLimitSec (src/CraneCtld/CtldPublicDefs.h).
MIN_JOB_TIME_LIMIT_SEC = 11
_VALID_ENTITY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_]*$")
_MEM_RE = re.compile(r"^([0-9]+(?:\.[0-9]+)?)([KkMmGgTtPpBb]?)$")
_ALREADY_EXISTS_CODES = {
    "ERR_ACCOUNT_ALREADY_EXISTS",
    "ERR_USER_ALREADY_EXISTS",
    "ERR_DB_QOS_ALREADY_EXISTS",
}
_IDEMPOTENT_MODIFY_CODES = {
    "ERR_DUPLICATE_DEFAULT_QOS",
}
_ADMIN_LEVEL_MAP = {
    "": "none",
    "none": "none",
    "operator": "operator",
    "admin": "admin",
    "administrator": "admin",
}


# ======================== Data Models ========================


@dataclass
class ResourceLimits:
    max_jobs: Optional[int] = None
    max_submit_jobs: Optional[int] = None
    max_tres: Optional[str] = None
    max_tres_per_job: Optional[str] = None
    max_wall_sec: Optional[int] = None
    max_wall_per_job_sec: Optional[int] = None

    def is_empty(self) -> bool:
        return (
            self.max_jobs is None
            and self.max_submit_jobs is None
            and self.max_tres is None
            and self.max_tres_per_job is None
            and self.max_wall_sec is None
            and self.max_wall_per_job_sec is None
        )

    def merge_from(self, other: ResourceLimits) -> None:
        if other.max_jobs is not None:
            self.max_jobs = other.max_jobs
        if other.max_submit_jobs is not None:
            self.max_submit_jobs = other.max_submit_jobs
        if other.max_tres is not None:
            self.max_tres = other.max_tres
        if other.max_tres_per_job is not None:
            self.max_tres_per_job = other.max_tres_per_job
        if other.max_wall_sec is not None:
            self.max_wall_sec = other.max_wall_sec
        if other.max_wall_per_job_sec is not None:
            self.max_wall_per_job_sec = other.max_wall_per_job_sec

    def to_set_args(self) -> list[str]:
        args: list[str] = []
        if self.max_jobs is not None:
            args.append(f"MaxJobs={self.max_jobs}")
        if self.max_submit_jobs is not None:
            args.append(f"MaxSubmitJobs={self.max_submit_jobs}")
        if self.max_tres is not None:
            args.append(f"MaxTres={self.max_tres}")
        if self.max_tres_per_job is not None:
            args.append(f"MaxTresPerJob={self.max_tres_per_job}")
        if self.max_wall_sec is not None:
            args.append(f"MaxWall={self.max_wall_sec}")
        if self.max_wall_per_job_sec is not None:
            args.append(f"MaxWallPerJob={self.max_wall_per_job_sec}")
        return args


@dataclass
class QosSpec:
    name: str
    description: str = ""
    priority: Optional[int] = None
    flags: Optional[str] = None
    max_jobs_per_user: Optional[int] = None
    max_jobs_per_account: Optional[int] = None
    max_submit_jobs_per_user: Optional[int] = None
    max_submit_jobs_per_account: Optional[int] = None
    max_tres_per_user: Optional[str] = None
    max_tres_per_account: Optional[str] = None
    max_tres: Optional[str] = None
    max_jobs: Optional[int] = None
    max_submit_jobs: Optional[int] = None
    max_wall_sec: Optional[int] = None
    max_time_limit_per_job_sec: Optional[int] = None
    preempt: list[str] = field(default_factory=list)
    preempt_mode: Optional[str] = None


@dataclass
class AccountSpec:
    name: str
    parent: str = ""
    description: str = ""
    partitions: set[str] = field(default_factory=set)
    qos_list: set[str] = field(default_factory=set)
    default_qos: str = ""
    default_limits: Optional[ResourceLimits] = None
    partition_limits: dict[str, ResourceLimits] = field(default_factory=dict)


@dataclass
class UserAccountSpec:
    user: str
    account: str
    admin_level: str = "none"
    partitions: set[str] = field(default_factory=set)
    qos_list: set[str] = field(default_factory=set)
    default_qos: str = ""
    default_limits: Optional[ResourceLimits] = None
    partition_limits: dict[str, ResourceLimits] = field(default_factory=dict)


@dataclass
class ImportModel:
    qos: dict[str, QosSpec] = field(default_factory=dict)
    accounts: dict[str, AccountSpec] = field(default_factory=dict)
    user_accounts: dict[tuple[str, str], UserAccountSpec] = field(default_factory=dict)
    user_default_account: dict[str, str] = field(default_factory=dict)
    user_admin_level: dict[str, str] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)
    raw_assoc_rows: int = 0


@dataclass
class PlannedOp:
    phase: str
    kind: str  # "add" or "modify"
    entity: str  # "qos", "account", "user"
    target: str
    args: list[str]
    group_key: str = ""  # Operations with same group_key run sequentially


@dataclass
class ExistingState:
    qos: set[str] = field(default_factory=set)
    accounts: set[str] = field(default_factory=set)
    users: set[str] = field(default_factory=set)
    user_accounts: set[tuple[str, str]] = field(default_factory=set)


@dataclass
class ExecutionResult:
    created: int = 0
    updated: int = 0
    skipped: int = 0
    failed: int = 0
    failures: list[dict[str, Any]] = field(default_factory=list)


# ======================== Converters & Validators ========================


def validate_entity_name(
    name: str, max_len: int = DEFAULT_MAX_ENTITY_NAME_LENGTH
) -> Optional[str]:
    """Return an error reason if name violates CraneSched entity rules, else None."""
    if not name:
        return "empty name"
    if name == "ALL":
        return 'reserved name "ALL"'
    if len(name) > max_len:
        return f"length {len(name)} exceeds max {max_len}"
    if not _VALID_ENTITY_RE.match(name):
        return (
            "must start with ASCII letter/digit and contain only "
            "ASCII letters, digits, or underscores"
        )
    return None


def _is_unset(value: str) -> bool:
    v = value.strip()
    return v == "" or v.upper() in {"UNLIMITED", "INFINITE", "NONE", "N/A", "-1"}


def parse_non_negative_int(
    value: str, field_name: str, warnings: list[str]
) -> Optional[int]:
    if _is_unset(value):
        return None
    raw = value.strip()
    try:
        num = int(raw)
    except ValueError:
        warnings.append(f"Ignoring non-integer {field_name}={value!r}")
        return None
    if num < 0:
        warnings.append(f"Ignoring negative {field_name}={value!r}")
        return None
    return num


def parse_slurm_duration_to_seconds(
    value: str, *, bare_unit: str = "minutes", warnings: Optional[list[str]] = None
) -> Optional[int]:
    """Convert Slurm duration (D-HH:MM:SS, D-HH:MM, HH:MM:SS, MM:SS, or bare int) to seconds."""
    if _is_unset(value):
        return None
    raw = value.strip()
    try:
        has_days = "-" in raw
        days = 0
        rest = raw
        if has_days:
            day_str, rest = raw.split("-", 1)
            days = int(day_str)
            if days < 0:
                raise ValueError("negative days")
        parts = rest.split(":")
        if len(parts) == 1:
            bare = int(parts[0])
            if bare < 0:
                raise ValueError("negative duration")
            if has_days:
                return days * 86400 + bare * 3600
            return bare * 60 if bare_unit == "minutes" else bare
        if len(parts) == 2:
            if has_days:
                hours, mins = int(parts[0]), int(parts[1])
                secs = 0
            else:
                hours = 0
                mins, secs = int(parts[0]), int(parts[1])
        elif len(parts) == 3:
            hours, mins, secs = int(parts[0]), int(parts[1]), int(parts[2])
        else:
            raise ValueError("too many colon segments")
        if hours < 0 or mins < 0 or secs < 0:
            raise ValueError("negative component")
        return days * 86400 + hours * 3600 + mins * 60 + secs
    except ValueError:
        if warnings is not None:
            warnings.append(f"Ignoring unparseable Slurm duration {value!r}")
        return None


def _normalize_mem_value(raw: str) -> Optional[str]:
    m = _MEM_RE.match(raw.strip())
    if not m:
        return None
    num_str, unit = m.group(1), m.group(2)
    # CraneCtld's util::ParseMemStringAsByte accepts [KkMmGgB] (no T/P).
    if unit in ("T", "t", "P", "p"):
        scale = 1024.0 if unit in ("T", "t") else 1024.0 * 1024.0
        gb = float(num_str) * scale
        if not math.isfinite(gb):
            return None
        if gb.is_integer():
            return f"{int(gb)}G"
        return f"{gb:.3f}".rstrip("0").rstrip(".") + "G"
    if unit == "":
        return f"{num_str}M"
    return f"{num_str}{unit.upper()}"


def convert_slurm_tres(value: str, warnings: list[str]) -> Optional[str]:
    """Convert Slurm TRES (cpu=10,mem=20G,gres/gpu:a100=2) to CraneSched format."""
    if _is_unset(value):
        return None
    converted: list[str] = []
    for raw_item in value.split(","):
        item = raw_item.strip()
        if not item:
            continue
        if "=" not in item:
            warnings.append(f"Ignoring malformed TRES item {item!r} in {value!r}")
            continue
        key, val = item.split("=", 1)
        key = key.strip()
        val = val.strip()
        if _is_unset(val):
            continue
        key_lower = key.lower()
        if key_lower == "cpu":
            try:
                num = float(val)
                if not math.isfinite(num) or num < 0:
                    raise ValueError
            except ValueError:
                warnings.append(f"Ignoring invalid TRES cpu value {item!r}")
                continue
            val_fmt = str(int(num)) if num.is_integer() else str(num)
            converted.append(f"cpu:{val_fmt}")
        elif key_lower == "mem":
            norm_mem = _normalize_mem_value(val)
            if norm_mem is None:
                warnings.append(f"Ignoring invalid TRES mem value {item!r}")
                continue
            converted.append(f"mem:{norm_mem}")
        elif key_lower.startswith("gres/") and len(key) > 5:
            try:
                num = int(val)
                if num < 0:
                    raise ValueError
            except ValueError:
                warnings.append(f"Ignoring invalid TRES gres count {item!r}")
                continue
            converted.append(f"gres/{key[5:]}:{num}")
        else:
            warnings.append(f"Skipping unsupported Slurm TRES key {key!r} ({item!r})")
    return ",".join(converted) if converted else None


def map_admin_level(raw: str, warnings: list[str]) -> str:
    norm = raw.strip().lower()
    if norm in _ADMIN_LEVEL_MAP:
        return _ADMIN_LEVEL_MAP[norm]
    warnings.append(f"Unknown Slurm AdminLevel {raw!r}; defaulting to 'none'")
    return "none"


def map_qos_flags(raw: str, warnings: list[str]) -> Optional[str]:
    if _is_unset(raw):
        return None
    flags = {f.strip().lower() for f in raw.split(",") if f.strip()}
    supported = []
    for fl in sorted(flags):
        if fl == "denyonlimit":
            supported.append("DenyOnLimit")
        else:
            warnings.append(f"Skipping unsupported Slurm QoS flag {fl!r}")
    return supported[0] if supported else None


def map_preempt_mode(raw: str, warnings: list[str]) -> Optional[str]:
    if _is_unset(raw):
        return None
    modes = [m.strip().upper() for m in raw.split(",") if m.strip()]
    if "CANCEL" in modes:
        return "CANCEL"
    if "OFF" in modes or "CLUSTER" in modes:
        return "OFF"
    warnings.append(
        f"Unsupported Slurm PreemptMode {raw!r} (CraneSched supports OFF/CANCEL); "
        "defaulting to OFF"
    )
    return "OFF"


def parse_qos_list_field(
    raw: str, warnings: Optional[list[str]] = None
) -> list[str]:
    """Parse Slurm QOS list, honoring '+' grants and skipping '-' revocations."""
    if _is_unset(raw):
        return []
    out: list[str] = []
    revoked_names: set[str] = set()
    for raw_item in raw.split(","):
        item = raw_item.strip()
        if not item:
            continue
        if item.startswith("-"):
            revoked = item[1:].strip()
            if revoked and revoked.lower() != "none":
                revoked_names.add(revoked)
                if warnings is not None:
                    warnings.append(
                        f"Skipping Slurm QoS revocation modifier {item!r} "
                        "(not granted in CraneSched)"
                    )
            continue
        cleaned = item[1:].strip() if item.startswith("+") else item
        if cleaned and cleaned.lower() != "none":
            out.append(cleaned)
    if revoked_names:
        out = [q for q in out if q not in revoked_names]
    return out


def format_description_arg(
    desc: str, *, for_modify: bool = False, warnings: Optional[list[str]] = None
) -> str:
    """Format Description=\"...\" safely for cacctmgr's CAcctMgrLexer.

    cacctmgr's parser preserves Key="Value" verbatim when wrapped in double
    quotes, while its lexer matches String as ``"[^"]*"`` (no escaped quotes)
    and ModifyAccount splits values on ','.
    """
    cleaned = re.sub(r"[\r\n\t]+", " ", desc).strip()
    if '"' in cleaned:
        cleaned = cleaned.replace('"', "'")
    if for_modify and "," in cleaned:
        if warnings is not None:
            warnings.append(
                f"Replaced commas in description {desc!r} for cacctmgr modify"
            )
        cleaned = cleaned.replace(",", ";")
    return f'Description="{cleaned}"'


# ======================== Input Parsers ========================


def parse_psv_file(path: Path) -> list[dict[str, str]]:
    """Parse pipe-delimited sacctmgr -P / --parsable2 file into lowercase-keyed dicts."""
    lines = path.read_text(encoding="utf-8").splitlines()
    rows: list[dict[str, str]] = []
    headers: Optional[list[str]] = None
    for raw_line in lines:
        line = raw_line.strip("\r\n")
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if line.endswith("|"):
            line = line[:-1]
        cols = line.split("|")
        if headers is None:
            headers = [c.strip().lower() for c in cols]
            continue
        if len(cols) < len(headers):
            cols.extend([""] * (len(headers) - len(cols)))
        rows.append({headers[i]: cols[i].strip() for i in range(len(headers))})
    return rows


def _is_colon_typed_tres(current_field: str) -> bool:
    """Return True if ':' separates a typed TRES name like gres/gpu:a100=2."""
    if "=" not in current_field:
        return False
    key, val = current_field.split("=", 1)
    if "tres" not in key.strip().lower():
        return False
    last_item = val.rsplit(",", 1)[-1].strip()
    return "/" in last_item and "=" not in last_item and ":" not in last_item


def _split_dump_fields(line: str) -> list[str]:
    """Split a Slurm sacctmgr dump line by ':' outside single quotes and typed TRES."""
    parts: list[str] = []
    buf: list[str] = []
    in_quote = False
    for ch in line:
        if ch == "'":
            in_quote = not in_quote
            buf.append(ch)
        elif ch == ":" and not in_quote:
            current = "".join(buf)
            if _is_colon_typed_tres(current):
                buf.append(ch)
            else:
                parts.append(current.strip())
                buf = []
        else:
            buf.append(ch)
    if buf:
        parts.append("".join(buf).strip())
    return parts


def _unquote(val: str) -> str:
    v = val.strip()
    if len(v) >= 2 and v[0] == "'" and v[-1] == "'":
        return v[1:-1]
    return v


def _parse_kv_pairs(parts: Iterable[str]) -> dict[str, str]:
    kv: dict[str, str] = {}
    for p in parts:
        if "=" not in p:
            continue
        k, v = p.split("=", 1)
        kv[k.strip().lower()] = _unquote(v)
    return kv


def _map_partition(
    part: str,
    partition_map: dict[str, str],
    allowed_partitions: Optional[set[str]],
    warnings: list[str],
) -> Optional[str]:
    p = part.strip()
    if not p:
        return None
    mapped = partition_map.get(p, p)
    if allowed_partitions is not None and mapped not in allowed_partitions:
        warnings.append(f"Skipping partition {mapped!r} (not in --allowed-partitions)")
        return None
    return mapped


def _extract_limits_from_kv(kv: dict[str, str], warnings: list[str]) -> ResourceLimits:
    limits = ResourceLimits()
    limits.max_jobs = parse_non_negative_int(
        kv.get("maxjobs", ""), "MaxJobs", warnings
    )
    limits.max_submit_jobs = parse_non_negative_int(
        kv.get("maxsubmit") or kv.get("maxsubmitjobs", ""), "MaxSubmit", warnings
    )
    limits.max_tres = convert_slurm_tres(kv.get("grptres", ""), warnings)
    limits.max_tres_per_job = convert_slurm_tres(
        kv.get("maxtres") or kv.get("maxtresperjob", ""), warnings
    )
    limits.max_wall_sec = parse_slurm_duration_to_seconds(
        kv.get("grpwall", ""), bare_unit="minutes", warnings=warnings
    )
    limits.max_wall_per_job_sec = parse_slurm_duration_to_seconds(
        kv.get("maxwall") or kv.get("maxwalldurationperjob", ""),
        bare_unit="minutes",
        warnings=warnings,
    )
    return limits


def _normalize_single_qos(raw: str) -> str:
    val = raw.strip()
    return "" if _is_unset(val) else val


def _record_limits(
    target: AccountSpec | UserAccountSpec,
    mapped_part: Optional[str],
    limits: ResourceLimits,
) -> None:
    if limits.is_empty():
        return
    if mapped_part:
        target.partition_limits.setdefault(mapped_part, ResourceLimits()).merge_from(
            limits
        )
    else:
        if target.default_limits is None:
            target.default_limits = ResourceLimits()
        target.default_limits.merge_from(limits)


def _apply_assoc_entry(
    model: ImportModel,
    *,
    acct_name: str,
    user_name: str,
    parent_name: str,
    kv: dict[str, str],
    partition_map: dict[str, str],
    allowed_partitions: Optional[set[str]],
    root_account_name: str,
    keep_root_account: bool,
) -> None:
    if not acct_name or (not keep_root_account and acct_name == root_account_name):
        return
    if not keep_root_account and parent_name == root_account_name:
        parent_name = ""

    acct = model.accounts.setdefault(acct_name, AccountSpec(name=acct_name))
    if parent_name and not acct.parent:
        acct.parent = parent_name
    if not user_name and kv.get("description"):
        acct.description = kv["description"]

    mapped_part = _map_partition(
        kv.get("partition", ""), partition_map, allowed_partitions, model.warnings
    )
    qos_list = parse_qos_list_field(kv.get("qos", ""), warnings=model.warnings)
    def_qos = _normalize_single_qos(kv.get("defqos") or kv.get("defaultqos", ""))
    limits = _extract_limits_from_kv(kv, model.warnings)

    if not user_name:
        if mapped_part:
            acct.partitions.add(mapped_part)
        _record_limits(acct, mapped_part, limits)
        acct.qos_list.update(qos_list)
        if def_qos:
            acct.default_qos = def_qos
            acct.qos_list.add(def_qos)
        return

    ua = model.user_accounts.setdefault(
        (user_name, acct_name),
        UserAccountSpec(user=user_name, account=acct_name),
    )
    if mapped_part:
        ua.partitions.add(mapped_part)
        acct.partitions.add(mapped_part)
    _record_limits(ua, mapped_part, limits)

    # Preserve inherited account QoS when Slurm sets DefQOS without an explicit
    # QOS override: only narrow ua.qos_list when qos_list is non-empty.
    if qos_list:
        ua.qos_list.update(qos_list)
    if def_qos:
        ua.default_qos = def_qos
        if ua.qos_list:
            ua.qos_list.add(def_qos)
        acct.qos_list.add(def_qos)
    acct.qos_list.update(ua.qos_list)


def load_qos_file(path: Path, model: ImportModel) -> None:
    for row in parse_psv_file(path):
        name = row.get("name", "").strip()
        if not name:
            continue
        spec = model.qos.get(name) or QosSpec(name=name)
        desc = row.get("description", "").strip()
        if desc:
            spec.description = desc
        prio = parse_non_negative_int(
            row.get("priority", ""), "Priority", model.warnings
        )
        if prio is not None:
            spec.priority = prio
        flags = map_qos_flags(row.get("flags", ""), model.warnings)
        if flags is not None:
            spec.flags = flags

        for src_keys, attr in [
            (("maxjobspu", "maxjobsperuser"), "max_jobs_per_user"),
            (("maxjobspa", "maxjobsperaccount"), "max_jobs_per_account"),
            (("maxsubmitpu", "maxsubmitjobsperuser"), "max_submit_jobs_per_user"),
            (("maxsubmitpa", "maxsubmitjobsperaccount"), "max_submit_jobs_per_account"),
            (("grpjobs", "maxjobs"), "max_jobs"),
            (("grpsubmit", "grpsubmitjobs", "maxsubmitjobs"), "max_submit_jobs"),
        ]:
            for k in src_keys:
                if k in row and row[k]:
                    val = parse_non_negative_int(row[k], k, model.warnings)
                    if val is not None:
                        setattr(spec, attr, val)
                    break

        for src_keys, attr in [
            (("maxtrespu", "maxtresperuser"), "max_tres_per_user"),
            (("maxtrespa", "maxtresperaccount"), "max_tres_per_account"),
            (("grptres",), "max_tres"),
        ]:
            for k in src_keys:
                if k in row and row[k]:
                    tres = convert_slurm_tres(row[k], model.warnings)
                    if tres is not None:
                        setattr(spec, attr, tres)
                    break

        max_wall_job = parse_slurm_duration_to_seconds(
            row.get("maxwall") or row.get("maxwalldurationperjob", ""),
            bare_unit="minutes",
            warnings=model.warnings,
        )
        if max_wall_job is not None:
            if max_wall_job < MIN_JOB_TIME_LIMIT_SEC:
                model.warnings.append(
                    f"Skipping QoS {name!r} MaxWall={max_wall_job}s "
                    f"(below CraneSched minimum {MIN_JOB_TIME_LIMIT_SEC}s)"
                )
            else:
                spec.max_time_limit_per_job_sec = max_wall_job
        grp_wall = parse_slurm_duration_to_seconds(
            row.get("grpwall", ""), bare_unit="minutes", warnings=model.warnings
        )
        if grp_wall is not None:
            spec.max_wall_sec = grp_wall

        preempt_list = parse_qos_list_field(
            row.get("preempt", ""), warnings=model.warnings
        )
        if preempt_list:
            spec.preempt = [p for p in preempt_list if p != name]
        pm = map_preempt_mode(row.get("preemptmode", ""), model.warnings)
        if pm is not None:
            spec.preempt_mode = pm

        model.qos[name] = spec


def load_account_file(
    path: Path,
    model: ImportModel,
    *,
    root_account_name: str,
    keep_root_account: bool,
) -> None:
    for row in parse_psv_file(path):
        name = (row.get("account") or row.get("name", "")).strip()
        if not name or (not keep_root_account and name == root_account_name):
            continue
        acct = model.accounts.setdefault(name, AccountSpec(name=name))
        desc = row.get("description", "").strip()
        if desc:
            acct.description = desc


def load_user_file(
    path: Path,
    model: ImportModel,
    *,
    root_account_name: str,
    keep_root_account: bool,
) -> None:
    for row in parse_psv_file(path):
        user = (row.get("user") or row.get("name", "")).strip()
        if not user:
            continue
        def_acct = (row.get("defaultaccount") or row.get("defacct", "")).strip()
        if def_acct and (keep_root_account or def_acct != root_account_name):
            model.user_default_account[user] = def_acct
        lvl_raw = (row.get("adminlevel") or row.get("admin", "")).strip()
        if lvl_raw:
            model.user_admin_level[user] = map_admin_level(lvl_raw, model.warnings)


def load_assoc_file(
    path: Path,
    model: ImportModel,
    *,
    cluster_filter: Optional[str],
    partition_map: dict[str, str],
    allowed_partitions: Optional[set[str]],
    root_account_name: str,
    keep_root_account: bool,
) -> None:
    for row in parse_psv_file(path):
        model.raw_assoc_rows += 1
        cluster = row.get("cluster", "").strip()
        if cluster_filter and cluster and cluster != cluster_filter:
            continue
        _apply_assoc_entry(
            model,
            acct_name=row.get("account", "").strip(),
            user_name=row.get("user", "").strip(),
            parent_name=(row.get("parentname") or row.get("parent", "")).strip(),
            kv=row,
            partition_map=partition_map,
            allowed_partitions=allowed_partitions,
            root_account_name=root_account_name,
            keep_root_account=keep_root_account,
        )


def load_dump_file(
    path: Path,
    model: ImportModel,
    *,
    partition_map: dict[str, str],
    allowed_partitions: Optional[set[str]],
    root_account_name: str,
    keep_root_account: bool,
) -> None:
    """Parse a Slurm ``sacctmgr dump <cluster>`` flat file."""
    current_parent = ""
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        parts = _split_dump_fields(line)
        if not parts:
            continue
        head = parts[0]
        kv = _parse_kv_pairs(parts[1:])

        if head.startswith("Parent - "):
            current_parent = _unquote(head[len("Parent - ") :])
        elif head.startswith("Cluster - "):
            continue
        elif head.startswith("Account - "):
            _apply_assoc_entry(
                model,
                acct_name=_unquote(head[len("Account - ") :]),
                user_name="",
                parent_name=current_parent,
                kv=kv,
                partition_map=partition_map,
                allowed_partitions=allowed_partitions,
                root_account_name=root_account_name,
                keep_root_account=keep_root_account,
            )
        elif head.startswith("User - "):
            model.raw_assoc_rows += 1
            user = _unquote(head[len("User - ") :])
            if not user:
                continue
            if kv.get("defaultaccount"):
                da = kv["defaultaccount"]
                if keep_root_account or da != root_account_name:
                    model.user_default_account[user] = da
            if kv.get("adminlevel"):
                model.user_admin_level[user] = map_admin_level(
                    kv["adminlevel"], model.warnings
                )
            _apply_assoc_entry(
                model,
                acct_name=current_parent,
                user_name=user,
                parent_name="",
                kv=kv,
                partition_map=partition_map,
                allowed_partitions=allowed_partitions,
                root_account_name=root_account_name,
                keep_root_account=keep_root_account,
            )


# ======================== Normalization & Planning ========================


def _collect_referenced_qos(
    model: ImportModel, default_qos: Optional[str] = None
) -> set[str]:
    names = set(model.qos)
    if default_qos:
        names.add(default_qos)
    for acct in model.accounts.values():
        names.update(acct.qos_list)
        if acct.default_qos:
            names.add(acct.default_qos)
    for ua in model.user_accounts.values():
        names.update(ua.qos_list)
        if ua.default_qos:
            names.add(ua.default_qos)
    return names


def validate_model_names(
    model: ImportModel,
    *,
    max_name_length: int,
    skip_invalid: bool,
    default_qos: Optional[str] = None,
) -> list[str]:
    """Validate all QoS, account, and user names. Drops invalid items if skip_invalid."""
    errors: list[str] = []

    invalid_qos = set()
    for name in sorted(_collect_referenced_qos(model, default_qos)):
        err = validate_entity_name(name, max_name_length)
        if err:
            errors.append(f"QoS {name!r}: {err}")
            invalid_qos.add(name)

    invalid_accounts = set()
    for name in sorted(model.accounts):
        err = validate_entity_name(name, max_name_length)
        if err:
            errors.append(f"Account {name!r}: {err}")
            invalid_accounts.add(name)

    invalid_users = set()
    for name in sorted({u for u, _ in model.user_accounts}):
        err = validate_entity_name(name, max_name_length)
        if err:
            errors.append(f"User {name!r}: {err}")
            invalid_users.add(name)

    if errors and skip_invalid:
        for q in invalid_qos:
            model.qos.pop(q, None)
        for a in invalid_accounts:
            model.accounts.pop(a, None)
        for acct in model.accounts.values():
            if acct.parent in invalid_accounts:
                acct.parent = ""
            acct.qos_list -= invalid_qos
            if acct.default_qos in invalid_qos:
                acct.default_qos = ""
        for key in list(model.user_accounts):
            u, a = key
            if u in invalid_users or a in invalid_accounts:
                model.user_accounts.pop(key, None)
            else:
                ua = model.user_accounts[key]
                ua.qos_list -= invalid_qos
                if ua.default_qos in invalid_qos:
                    ua.default_qos = ""
        for q_spec in model.qos.values():
            q_spec.preempt = [p for p in q_spec.preempt if p not in invalid_qos]
        model.warnings.extend(f"Skipped invalid {e}" for e in errors)
        return []

    return errors


def sort_accounts_by_depth(accounts: dict[str, AccountSpec]) -> list[list[AccountSpec]]:
    """Group accounts into topological depth levels (parents strictly before children)."""
    children: dict[str, list[str]] = defaultdict(list)
    indegree: dict[str, int] = {}
    for name, acct in accounts.items():
        if acct.parent and acct.parent in accounts:
            children[acct.parent].append(name)
            indegree[name] = 1
        else:
            indegree[name] = 0

    levels: list[list[AccountSpec]] = []
    ready = deque(sorted(name for name, deg in indegree.items() if deg == 0))
    visited = 0
    while ready:
        level_names = list(ready)
        ready.clear()
        levels.append([accounts[n] for n in level_names])
        visited += len(level_names)
        next_ready: list[str] = []
        for n in level_names:
            for child in children.get(n, ()):
                indegree[child] -= 1
                if indegree[child] == 0:
                    next_ready.append(child)
        for n in sorted(next_ready):
            ready.append(n)

    if visited != len(accounts):
        stuck = sorted(n for n, deg in indegree.items() if deg > 0)
        raise ValueError(f"Cycle detected in account hierarchy: {stuck}")
    return levels


def normalize_model(
    model: ImportModel,
    *,
    default_partitions: list[str],
    default_qos: Optional[str],
) -> list[list[AccountSpec]]:
    """Fill defaults, propagate child partitions/QoS upward, and return account levels."""
    for (user, acct_name), ua in model.user_accounts.items():
        if acct_name not in model.accounts:
            model.accounts[acct_name] = AccountSpec(name=acct_name)
        ua.admin_level = model.user_admin_level.get(user, ua.admin_level)

    for acct in model.accounts.values():
        if acct.parent and acct.parent not in model.accounts:
            model.warnings.append(
                f"Account {acct.name!r} references unknown parent {acct.parent!r}; "
                "promoting to top-level account"
            )
            acct.parent = ""

    for acct in model.accounts.values():
        if not acct.partitions and default_partitions:
            acct.partitions.update(default_partitions)
        if not acct.qos_list and default_qos:
            acct.qos_list.add(default_qos)
        if not acct.default_qos:
            if default_qos and default_qos in acct.qos_list:
                acct.default_qos = default_qos
            elif acct.qos_list:
                acct.default_qos = sorted(acct.qos_list)[0]
        if acct.default_qos:
            acct.qos_list.add(acct.default_qos)

    levels = sort_accounts_by_depth(model.accounts)

    for level in reversed(levels):
        for acct in level:
            if acct.parent and acct.parent in model.accounts:
                parent = model.accounts[acct.parent]
                parent.partitions.update(acct.partitions)
                parent.qos_list.update(acct.qos_list)
                if not parent.default_qos and acct.default_qos:
                    parent.default_qos = acct.default_qos

    for q_name in sorted(_collect_referenced_qos(model)):
        if q_name not in model.qos:
            model.warnings.append(
                f"QoS {q_name!r} referenced by accounts/users but absent from --qos-file; "
                "creating with default attributes"
            )
            model.qos[q_name] = QosSpec(name=q_name)

    return levels


def _expand_partition_limits(
    default_limits: Optional[ResourceLimits],
    partition_limits: dict[str, ResourceLimits],
    effective_partitions: Iterable[str],
) -> dict[str, ResourceLimits]:
    merged: dict[str, ResourceLimits] = {}
    if default_limits is not None and not default_limits.is_empty():
        for p in sorted(effective_partitions):
            lim = ResourceLimits()
            lim.merge_from(default_limits)
            merged[p] = lim
    for p, lim in partition_limits.items():
        if not lim.is_empty():
            merged.setdefault(p, ResourceLimits()).merge_from(lim)
    return merged


def _plan_qos_ops(
    model: ImportModel,
    existing: ExistingState,
    *,
    skip_existing: bool,
    update_existing: bool,
) -> list[PlannedOp]:
    add_ops: list[PlannedOp] = []
    preempt_ops: list[PlannedOp] = []
    for q_name in sorted(model.qos):
        q = model.qos[q_name]
        exists = q_name in existing.qos
        if exists and skip_existing and not update_existing:
            continue
        common_args: list[str] = []
        if q.description:
            common_args.append(
                format_description_arg(
                    q.description, for_modify=exists, warnings=model.warnings
                )
            )
        for field_name, val in [
            ("Priority", q.priority),
            ("MaxJobsPerUser", q.max_jobs_per_user),
            ("MaxJobsPerAccount", q.max_jobs_per_account),
            ("MaxSubmitJobsPerUser", q.max_submit_jobs_per_user),
            ("MaxSubmitJobsPerAccount", q.max_submit_jobs_per_account),
            ("MaxTresPerUser", q.max_tres_per_user),
            ("MaxTresPerAccount", q.max_tres_per_account),
            ("MaxTres", q.max_tres),
            ("MaxJobs", q.max_jobs),
            ("MaxSubmitJobs", q.max_submit_jobs),
            ("MaxWall", q.max_wall_sec),
            ("MaxTimeLimitPerJob", q.max_time_limit_per_job_sec),
            ("Flags", q.flags),
        ]:
            if val is not None:
                common_args.append(f"{field_name}={val}")

        if not exists:
            add_ops.append(
                PlannedOp(
                    phase="1_qos_add",
                    kind="add",
                    entity="qos",
                    target=q_name,
                    args=["add", "qos", q_name, *common_args, "--json"],
                )
            )
        elif update_existing and common_args:
            add_ops.append(
                PlannedOp(
                    phase="1_qos_add",
                    kind="modify",
                    entity="qos",
                    target=q_name,
                    args=[
                        "modify",
                        "qos",
                        "where",
                        f"Name={q_name}",
                        "set",
                        *common_args,
                        "--json",
                    ],
                )
            )

        known_qos = set(model.qos) | existing.qos
        preempt_targets: list[str] = []
        for p in q.preempt:
            if p == q_name:
                continue
            if p in known_qos:
                preempt_targets.append(p)
            else:
                model.warnings.append(
                    f"Skipping unknown Preempt target {p!r} on QoS {q_name!r} "
                    "(not in --qos-file or existing CraneSched QoS)"
                )
        set_args: list[str] = []
        if preempt_targets:
            set_args.append(f"Preempt={','.join(preempt_targets)}")
        if q.preempt_mode is not None:
            set_args.append(f"PreemptMode={q.preempt_mode}")
        if set_args:
            preempt_ops.append(
                PlannedOp(
                    phase="2_qos_preempt",
                    kind="modify",
                    entity="qos",
                    target=q_name,
                    args=[
                        "modify",
                        "qos",
                        "where",
                        f"Name={q_name}",
                        "set",
                        *set_args,
                        "--json",
                    ],
                )
            )
    return add_ops + preempt_ops


def _plan_account_ops(
    model: ImportModel,
    account_levels: list[list[AccountSpec]],
    existing: ExistingState,
    *,
    skip_existing: bool,
    update_existing: bool,
) -> list[PlannedOp]:
    ops: list[PlannedOp] = []
    for depth, level in enumerate(account_levels):
        phase_name = f"3_account_add_L{depth}"
        for acct in level:
            exists = acct.name in existing.accounts
            if not exists:
                add_args = ["add", "account", acct.name]
                if acct.parent:
                    add_args.append(f"Parent={acct.parent}")
                if acct.description:
                    add_args.append(
                        format_description_arg(acct.description, warnings=model.warnings)
                    )
                if acct.partitions:
                    add_args.append(f"Partition={','.join(sorted(acct.partitions))}")
                if acct.qos_list:
                    add_args.append(f"QosList={','.join(sorted(acct.qos_list))}")
                if acct.default_qos:
                    add_args.append(f"DefaultQos={acct.default_qos}")
                add_args.append("--json")
                ops.append(
                    PlannedOp(
                        phase=phase_name,
                        kind="add",
                        entity="account",
                        target=acct.name,
                        args=add_args,
                    )
                )
            elif update_existing:
                base_set: list[str] = []
                if acct.description:
                    base_set.append(
                        format_description_arg(
                            acct.description, for_modify=True, warnings=model.warnings
                        )
                    )
                if acct.partitions:
                    base_set.append(
                        f"AllowedPartition={','.join(sorted(acct.partitions))}"
                    )
                if acct.qos_list:
                    base_set.append(f"AllowedQos={','.join(sorted(acct.qos_list))}")
                if base_set:
                    ops.append(
                        PlannedOp(
                            phase=phase_name,
                            kind="modify",
                            entity="account",
                            target=acct.name,
                            args=[
                                "modify",
                                "account",
                                "where",
                                f"Name={acct.name}",
                                "set",
                                *base_set,
                                "--force",
                                "--json",
                            ],
                            group_key=f"acct:{acct.name}",
                        )
                    )
                if acct.default_qos:
                    ops.append(
                        PlannedOp(
                            phase=phase_name,
                            kind="modify",
                            entity="account",
                            target=f"{acct.name}:DefaultQos",
                            args=[
                                "modify",
                                "account",
                                "where",
                                f"Name={acct.name}",
                                "set",
                                f"DefaultQos={acct.default_qos}",
                                "--json",
                            ],
                            group_key=f"acct:{acct.name}",
                        )
                    )

    for acct_name in sorted(model.accounts):
        acct = model.accounts[acct_name]
        exists = acct_name in existing.accounts
        if exists and skip_existing and not update_existing:
            continue
        merged = _expand_partition_limits(
            acct.default_limits, acct.partition_limits, acct.partitions
        )
        for p in sorted(merged):
            set_args = merged[p].to_set_args()
            if set_args:
                ops.append(
                    PlannedOp(
                        phase="4_account_limits",
                        kind="modify",
                        entity="account",
                        target=f"{acct_name}@{p}",
                        args=[
                            "modify",
                            "account",
                            "where",
                            f"Name={acct_name}",
                            f"Partition={p}",
                            "set",
                            *set_args,
                            "--json",
                        ],
                        group_key=f"acct:{acct_name}",
                    )
                )
    return ops


def _ordered_qos_list(qos_list: set[str], default_qos: str) -> list[str]:
    """Return deterministic QoS list with default_qos first when present."""
    ordered = sorted(qos_list)
    if default_qos and default_qos in qos_list:
        return [default_qos] + [q for q in ordered if q != default_qos]
    return ordered


def _plan_user_ops(
    model: ImportModel,
    existing: ExistingState,
    *,
    skip_existing: bool,
    update_existing: bool,
) -> list[PlannedOp]:
    user_add_ops: list[PlannedOp] = []
    user_modify_ops: list[PlannedOp] = []
    users_by_name: dict[str, list[UserAccountSpec]] = defaultdict(list)
    for ua in model.user_accounts.values():
        users_by_name[ua.user].append(ua)

    for user_name in sorted(users_by_name):
        def_acct = model.user_default_account.get(user_name, "")
        bindings = sorted(
            users_by_name[user_name],
            key=lambda ua: (0 if ua.account == def_acct else 1, ua.account),
        )
        for ua in bindings:
            acct = model.accounts[ua.account]
            eff_parts = sorted(ua.partitions or acct.partitions)
            exists = (user_name, ua.account) in existing.user_accounts
            if not exists:
                add_args = [
                    "add",
                    "user",
                    user_name,
                    f"Account={ua.account}",
                    f"Level={ua.admin_level}",
                ]
                if eff_parts:
                    add_args.append(f"Partition={','.join(eff_parts)}")
                add_args.append("--json")
                user_add_ops.append(
                    PlannedOp(
                        phase="5_user_add",
                        kind="add",
                        entity="user",
                        target=f"{user_name}@{ua.account}",
                        args=add_args,
                        group_key=f"user:{user_name}",
                    )
                )
            elif update_existing and eff_parts:
                user_add_ops.append(
                    PlannedOp(
                        phase="5_user_add",
                        kind="modify",
                        entity="user",
                        target=f"{user_name}@{ua.account}",
                        args=[
                            "modify",
                            "user",
                            "where",
                            f"Name={user_name}",
                            f"Account={ua.account}",
                            "set",
                            f"AllowedPartition={','.join(eff_parts)}",
                            "--force",
                            "--json",
                        ],
                        group_key=f"user:{user_name}",
                    )
                )

            if exists and skip_existing and not update_existing:
                continue
            # Pass --force on AllowedQos so narrowing away the inherited account
            # default_qos succeeds. Placing ua.default_qos first lets cranectld's
            # CheckSetUserAllowedQosNoLock_ adopt it directly when the previous
            # default is removed.
            allowed_qos_changed = bool(ua.qos_list and ua.qos_list != acct.qos_list)
            if allowed_qos_changed:
                ordered_qos = _ordered_qos_list(ua.qos_list, ua.default_qos)
                user_modify_ops.append(
                    PlannedOp(
                        phase="6_user_modify",
                        kind="modify",
                        entity="user",
                        target=f"{user_name}@{ua.account}:AllowedQos",
                        args=[
                            "modify",
                            "user",
                            "where",
                            f"Name={user_name}",
                            f"Account={ua.account}",
                            "set",
                            f"AllowedQos={','.join(ordered_qos)}",
                            "--force",
                            "--json",
                        ],
                        group_key=f"user:{user_name}",
                    )
                )
            # Emit DefaultQos per partition (Partition=<p>) so cranectld cleanly
            # distinguishes ERR_DUPLICATE_DEFAULT_QOS (idempotent) from
            # ERR_QOS_MISSING (real error), avoiding partitionless
            # ERR_SET_DEFAULT_QOS ambiguity.
            set_by_allowed_qos = (
                skip_existing
                and not exists
                and allowed_qos_changed
                and acct.default_qos not in ua.qos_list
                and ua.default_qos in ua.qos_list
            )
            need_user_default_qos = bool(
                ua.default_qos
                and (
                    update_existing
                    or (ua.default_qos != acct.default_qos and not set_by_allowed_qos)
                )
            )
            if need_user_default_qos:
                if eff_parts:
                    for p in eff_parts:
                        user_modify_ops.append(
                            PlannedOp(
                                phase="6_user_modify",
                                kind="modify",
                                entity="user",
                                target=f"{user_name}@{ua.account}@{p}:DefaultQos",
                                args=[
                                    "modify",
                                    "user",
                                    "where",
                                    f"Name={user_name}",
                                    f"Account={ua.account}",
                                    f"Partition={p}",
                                    "set",
                                    f"DefaultQos={ua.default_qos}",
                                    "--json",
                                ],
                                group_key=f"user:{user_name}",
                            )
                        )
                else:
                    user_modify_ops.append(
                        PlannedOp(
                            phase="6_user_modify",
                            kind="modify",
                            entity="user",
                            target=f"{user_name}@{ua.account}:DefaultQos",
                            args=[
                                "modify",
                                "user",
                                "where",
                                f"Name={user_name}",
                                f"Account={ua.account}",
                                "set",
                                f"DefaultQos={ua.default_qos}",
                                "--json",
                            ],
                            group_key=f"user:{user_name}",
                        )
                    )

            merged = _expand_partition_limits(
                ua.default_limits, ua.partition_limits, eff_parts
            )
            for p in sorted(merged):
                set_args = merged[p].to_set_args()
                if set_args:
                    user_modify_ops.append(
                        PlannedOp(
                            phase="6_user_modify",
                            kind="modify",
                            entity="user",
                            target=f"{user_name}@{ua.account}@{p}",
                            args=[
                                "modify",
                                "user",
                                "where",
                                f"Name={user_name}",
                                f"Account={ua.account}",
                                f"Partition={p}",
                                "set",
                                *set_args,
                                "--json",
                            ],
                            group_key=f"user:{user_name}",
                        )
                    )

        if update_existing and (user_name in existing.users or not skip_existing):
            lvl = model.user_admin_level.get(user_name)
            if lvl:
                user_modify_ops.append(
                    PlannedOp(
                        phase="6_user_modify",
                        kind="modify",
                        entity="user",
                        target=f"{user_name}:AdminLevel",
                        args=[
                            "modify",
                            "user",
                            "where",
                            f"Name={user_name}",
                            "set",
                            f"AdminLevel={lvl}",
                            "--json",
                        ],
                        group_key=f"user:{user_name}",
                    )
                )
            if def_acct and (user_name, def_acct) in model.user_accounts:
                user_modify_ops.append(
                    PlannedOp(
                        phase="6_user_modify",
                        kind="modify",
                        entity="user",
                        target=f"{user_name}:DefaultAccount",
                        args=[
                            "modify",
                            "user",
                            "where",
                            f"Name={user_name}",
                            "set",
                            f"DefaultAccount={def_acct}",
                            "--json",
                        ],
                        group_key=f"user:{user_name}",
                    )
                )

    return user_add_ops + user_modify_ops


def build_plan(
    model: ImportModel,
    account_levels: list[list[AccountSpec]],
    existing: ExistingState,
    *,
    skip_existing: bool,
    update_existing: bool,
) -> list[PlannedOp]:
    """Build ordered list of cacctmgr operations."""
    ops: list[PlannedOp] = []
    ops.extend(
        _plan_qos_ops(
            model,
            existing,
            skip_existing=skip_existing,
            update_existing=update_existing,
        )
    )
    ops.extend(
        _plan_account_ops(
            model,
            account_levels,
            existing,
            skip_existing=skip_existing,
            update_existing=update_existing,
        )
    )
    ops.extend(
        _plan_user_ops(
            model,
            existing,
            skip_existing=skip_existing,
            update_existing=update_existing,
        )
    )
    return ops


# ======================== cacctmgr Execution ========================


def _parse_cacctmgr_json(stdout: str) -> Optional[dict[str, Any]]:
    text = stdout.strip()
    if not text:
        return None
    try:
        obj = json.loads(text)
        return obj if isinstance(obj, dict) else None
    except json.JSONDecodeError:
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end > start:
            try:
                obj = json.loads(text[start : end + 1])
                return obj if isinstance(obj, dict) else None
            except json.JSONDecodeError:
                return None
        return None


def _extract_error_info(
    payload: Optional[dict[str, Any]], stdout: str, stderr: str
) -> tuple[list[str], str]:
    codes: list[str] = []
    details: list[str] = []
    if payload:
        top_code = str(payload.get("code") or "").strip()
        if top_code:
            codes.append(top_code)
        top_desc = str(payload.get("description") or "").strip()
        if top_desc:
            details.append(top_desc)
        for item in payload.get("rich_error_list") or []:
            if not isinstance(item, dict):
                continue
            c = str(item.get("code") or "").strip()
            d = str(item.get("description") or "").strip()
            if c:
                codes.append(c)
            if c and d:
                details.append(f"{c}: {d}")
            elif c or d:
                details.append(c or d)
    if not details:
        fallback = (stderr or stdout).strip()
        if fallback:
            details.append(fallback)
        elif codes:
            details.append(",".join(codes))
    return codes, "; ".join(details)


class CacctmgrRunner:
    def __init__(
        self,
        binary: str = "cacctmgr",
        config_path: Optional[str] = None,
        timeout_sec: int = 30,
    ) -> None:
        self.binary = binary
        self.config_path = config_path
        self.timeout_sec = timeout_sec

    def build_cmd(self, args: list[str]) -> list[str]:
        cmd = [self.binary]
        if self.config_path:
            cmd.extend(["--config", self.config_path])
        cmd.extend(args)
        return cmd

    def run(self, args: list[str]) -> tuple[int, str, str, Optional[dict[str, Any]]]:
        cmd = self.build_cmd(args)
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.timeout_sec,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            return -1, "", f"command timed out after {exc.timeout}s", None
        except OSError as exc:
            return -1, "", f"failed to execute {self.binary!r}: {exc}", None
        payload = _parse_cacctmgr_json(proc.stdout)
        return proc.returncode, proc.stdout, proc.stderr, payload

    def fetch_existing_state(self) -> ExistingState:
        state = ExistingState()
        for entity, list_key in [
            ("qos", "qos_list"),
            ("account", "account_list"),
            ("user", "user_list"),
        ]:
            rc, stdout, stderr, payload = self.run(["show", entity, "--json"])
            if rc != 0 or payload is None or not payload.get("ok", False):
                _, detail = _extract_error_info(payload, stdout, stderr)
                raise RuntimeError(
                    f"Failed to query existing {entity} (rc={rc}): {detail}"
                )
            for item in payload.get(list_key) or []:
                name = str(item.get("name", "")).strip()
                if not name:
                    continue
                if entity == "qos":
                    state.qos.add(name)
                elif entity == "account":
                    state.accounts.add(name)
                elif entity == "user":
                    state.users.add(name)
                    # cacctmgr show user appends '*' to the user's default account.
                    acct = str(item.get("account", "")).strip().rstrip("*")
                    if acct:
                        state.user_accounts.add((name, acct))
        return state


def _run_single_op(
    runner: CacctmgrRunner, op: PlannedOp, *, skip_existing: bool
) -> tuple[str, Optional[dict[str, Any]]]:
    rc, stdout, stderr, payload = runner.run(op.args)
    if rc == 0 and (payload is None or payload.get("ok", True)):
        return ("created" if op.kind == "add" else "updated"), None

    codes, detail = _extract_error_info(payload, stdout, stderr)
    code_set = set(codes)
    if op.kind == "add" and skip_existing and (code_set & _ALREADY_EXISTS_CODES):
        return "skipped", None
    if op.kind == "modify" and codes and code_set.issubset(_IDEMPOTENT_MODIFY_CODES):
        return "skipped", None

    return "failed", {
        "phase": op.phase,
        "entity": op.entity,
        "target": op.target,
        "cmd": runner.build_cmd(op.args),
        "returncode": rc,
        "code": ",".join(codes),
        "error": detail,
    }


def execute_plan(
    ops: list[PlannedOp],
    runner: CacctmgrRunner,
    *,
    workers: int,
    skip_existing: bool,
    stop_on_error: bool = False,
) -> ExecutionResult:
    """Execute planned operations phase-by-phase with per-group serialization."""
    result = ExecutionResult()
    if not ops:
        return result

    phases: list[tuple[str, list[PlannedOp]]] = []
    for op in ops:
        if not phases or phases[-1][0] != op.phase:
            phases.append((op.phase, [op]))
        else:
            phases[-1][1].append(op)

    max_workers = max(1, workers)
    abort_event = threading.Event()
    for phase_name, phase_ops in phases:
        if stop_on_error and abort_event.is_set():
            break
        logger.info("Running phase %s (%d operations)...", phase_name, len(phase_ops))
        queues: list[list[PlannedOp]] = []
        by_group: dict[str, list[PlannedOp]] = {}
        for idx, op in enumerate(phase_ops):
            key = op.group_key or f"__solo_{idx}"
            if key not in by_group:
                q: list[PlannedOp] = []
                by_group[key] = q
                queues.append(q)
            by_group[key].append(op)

        def run_queue(
            q_ops: list[PlannedOp],
        ) -> list[tuple[str, Optional[dict[str, Any]]]]:
            outcomes: list[tuple[str, Optional[dict[str, Any]]]] = []
            for item in q_ops:
                if stop_on_error and abort_event.is_set():
                    break
                status, failure = _run_single_op(
                    runner, item, skip_existing=skip_existing
                )
                outcomes.append((status, failure))
                if failure is not None and stop_on_error:
                    abort_event.set()
                    break
            return outcomes

        if max_workers == 1 or len(queues) <= 1:
            for q in queues:
                for status, failure in run_queue(q):
                    _record_outcome(result, status, failure)
                    if failure is not None and stop_on_error:
                        return result
        else:
            with ThreadPoolExecutor(max_workers=max_workers) as pool:
                futures = [pool.submit(run_queue, q) for q in queues]
                for fut in as_completed(futures):
                    for status, failure in fut.result():
                        _record_outcome(result, status, failure)
            if stop_on_error and result.failed > 0:
                return result

    return result


def _record_outcome(
    result: ExecutionResult, status: str, failure: Optional[dict[str, Any]]
) -> None:
    if status == "created":
        result.created += 1
    elif status == "updated":
        result.updated += 1
    elif status == "skipped":
        result.skipped += 1
    else:
        result.failed += 1
        if failure is not None:
            result.failures.append(failure)


# ======================== CLI Entry Point ========================


def parse_partition_map(raw: str) -> dict[str, str]:
    mapping: dict[str, str] = {}
    if not raw.strip():
        return mapping
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(
                f"Invalid --partition-map entry {item!r}; expected old=new"
            )
        src, dst = item.split("=", 1)
        src, dst = src.strip(), dst.strip()
        if not src or not dst:
            raise ValueError(
                f"Invalid --partition-map entry {item!r}; expected old=new"
            )
        mapping[src] = dst
    return mapping


def parse_args(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Bulk import Slurm QoS, accounts, users, and partition associations into CraneSched via cacctmgr."
    )
    parser.add_argument("--qos-file", type=Path, help="Slurm sacctmgr -P show qos file")
    parser.add_argument(
        "--account-file", type=Path, help="Slurm sacctmgr -P list account file"
    )
    parser.add_argument(
        "--user-file", type=Path, help="Slurm sacctmgr -P list user file"
    )
    parser.add_argument(
        "--assoc-file", type=Path, help="Slurm sacctmgr -P list assoc file"
    )
    parser.add_argument(
        "--dump-file", type=Path, help="Slurm sacctmgr dump <cluster> flat file"
    )
    parser.add_argument(
        "--cluster", help="Filter --assoc-file rows to a single Slurm cluster name"
    )
    parser.add_argument(
        "--partition-map",
        default="",
        help="Comma-separated Slurm-to-CraneSched partition renames (e.g. compute=CPU,gpu=GPU)",
    )
    parser.add_argument(
        "--allowed-partitions",
        default="",
        help="Comma-separated CraneSched partition whitelist (drops unmapped/unknown partitions)",
    )
    parser.add_argument(
        "--default-partitions",
        default="",
        help="Comma-separated fallback partitions for accounts without explicit partition rows",
    )
    parser.add_argument(
        "--default-qos",
        default=None,
        help="Fallback default QoS for accounts without an explicit DefaultQOS",
    )
    parser.add_argument(
        "--root-account-name",
        default="root",
        help="Slurm synthetic root account name to skip/promote children from (default: root)",
    )
    parser.add_argument(
        "--keep-root-account",
        action="store_true",
        help="Import the Slurm root account instead of promoting its children to top-level",
    )
    parser.add_argument(
        "--max-name-length",
        type=int,
        default=DEFAULT_MAX_ENTITY_NAME_LENGTH,
        help=f"Maximum allowed entity name length (default: {DEFAULT_MAX_ENTITY_NAME_LENGTH})",
    )
    parser.add_argument(
        "--skip-invalid",
        action="store_true",
        help="Skip entities with invalid names instead of failing preflight validation",
    )
    parser.add_argument(
        "--cacctmgr",
        default="cacctmgr",
        help="Path to cacctmgr binary (default: cacctmgr)",
    )
    parser.add_argument(
        "-C",
        "--config",
        default=None,
        help="Optional CraneSched config.yaml path for cacctmgr",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Parallel worker threads per phase (operations for the same user remain serialized; default: 8)",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=30,
        help="Per-command timeout in seconds (default: 30)",
    )
    parser.add_argument(
        "--no-skip-existing",
        action="store_true",
        help="Do not pre-query existing entities to skip already-present adds",
    )
    parser.add_argument(
        "--update-existing",
        action="store_true",
        help="Emit modify commands to update attributes of already-existing entities",
    )
    parser.add_argument(
        "--stop-on-error",
        action="store_true",
        help="Abort immediately on the first failed cacctmgr command",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate inputs and build the plan without executing cacctmgr",
    )
    parser.add_argument(
        "--plan-out",
        type=Path,
        default=None,
        help="Write shell-escaped cacctmgr commands in the execution plan to a file",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="Write structured JSON summary and failures to a file",
    )
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="Enable debug logging"
    )
    args = parser.parse_args(argv)
    if not any(
        [args.qos_file, args.account_file, args.user_file, args.assoc_file, args.dump_file]
    ):
        parser.error(
            "At least one input file (--qos-file, --account-file, --user-file, "
            "--assoc-file, or --dump-file) is required."
        )
    return args


def main(argv: Optional[list[str]] = None) -> int:
    args = parse_args(argv)
    if args.verbose:
        logger.setLevel(logging.DEBUG)

    try:
        partition_map = parse_partition_map(args.partition_map)
    except ValueError as exc:
        logger.error("%s", exc)
        return 2

    allowed_partitions = (
        {p.strip() for p in args.allowed_partitions.split(",") if p.strip()}
        if args.allowed_partitions.strip()
        else None
    )
    default_partitions = [
        p.strip() for p in args.default_partitions.split(",") if p.strip()
    ]

    model = ImportModel()
    if args.qos_file:
        load_qos_file(args.qos_file, model)
    if args.account_file:
        load_account_file(
            args.account_file,
            model,
            root_account_name=args.root_account_name,
            keep_root_account=args.keep_root_account,
        )
    if args.user_file:
        load_user_file(
            args.user_file,
            model,
            root_account_name=args.root_account_name,
            keep_root_account=args.keep_root_account,
        )
    if args.dump_file:
        load_dump_file(
            args.dump_file,
            model,
            partition_map=partition_map,
            allowed_partitions=allowed_partitions,
            root_account_name=args.root_account_name,
            keep_root_account=args.keep_root_account,
        )
    if args.assoc_file:
        load_assoc_file(
            args.assoc_file,
            model,
            cluster_filter=args.cluster,
            partition_map=partition_map,
            allowed_partitions=allowed_partitions,
            root_account_name=args.root_account_name,
            keep_root_account=args.keep_root_account,
        )

    validation_errors = validate_model_names(
        model,
        max_name_length=args.max_name_length,
        skip_invalid=args.skip_invalid,
        default_qos=args.default_qos,
    )
    if validation_errors:
        logger.error(
            "Preflight validation failed for %d entity name(s) "
            "(pass --skip-invalid to skip them):",
            len(validation_errors),
        )
        for err in validation_errors[:50]:
            logger.error("  %s", err)
        if len(validation_errors) > 50:
            logger.error("  ... and %d more", len(validation_errors) - 50)
        return 2

    effective_default_qos = (
        None
        if (
            args.default_qos
            and args.skip_invalid
            and validate_entity_name(args.default_qos, args.max_name_length) is not None
        )
        else args.default_qos
    )

    try:
        account_levels = normalize_model(
            model,
            default_partitions=default_partitions,
            default_qos=effective_default_qos,
        )
    except ValueError as exc:
        logger.error("%s", exc)
        return 2

    runner = CacctmgrRunner(
        binary=args.cacctmgr, config_path=args.config, timeout_sec=args.timeout
    )
    skip_existing = not args.no_skip_existing
    existing = ExistingState()
    if not args.dry_run and skip_existing:
        try:
            existing = runner.fetch_existing_state()
        except Exception as exc:
            logger.error("Failed to query existing CraneSched state: %s", exc)
            return 1

    ops = build_plan(
        model,
        account_levels,
        existing,
        skip_existing=skip_existing,
        update_existing=args.update_existing,
    )

    logger.info(
        "Parsed %d QoS, %d accounts (%d depth levels), %d user-account bindings "
        "(compacted from %d raw Slurm association rows) -> %d planned cacctmgr operations.",
        len(model.qos),
        len(model.accounts),
        len(account_levels),
        len(model.user_accounts),
        model.raw_assoc_rows,
        len(ops),
    )
    if model.warnings:
        logger.warning(
            "Encountered %d normalization warning(s) (showing up to 20):",
            len(model.warnings),
        )
        for w in model.warnings[:20]:
            logger.warning("  %s", w)

    if args.plan_out:
        lines = ["#!/usr/bin/env bash", "set -euo pipefail", ""]
        for op in ops:
            lines.append(shlex.join(runner.build_cmd(op.args)))
        args.plan_out.write_text("\n".join(lines) + "\n", encoding="utf-8")
        logger.info("Wrote %d planned commands to %s", len(ops), args.plan_out)

    exec_result = ExecutionResult()
    if args.dry_run:
        logger.info("[Dry run] No changes applied.")
    else:
        exec_result = execute_plan(
            ops,
            runner,
            workers=args.workers,
            skip_existing=skip_existing,
            stop_on_error=args.stop_on_error,
        )
        logger.info(
            "Import complete: created=%d updated=%d skipped=%d failed=%d",
            exec_result.created,
            exec_result.updated,
            exec_result.skipped,
            exec_result.failed,
        )
        for fail in exec_result.failures[:20]:
            logger.error(
                "FAILED [%s %s %s]: rc=%s code=%s error=%s",
                fail["phase"],
                fail["entity"],
                fail["target"],
                fail["returncode"],
                fail["code"],
                fail["error"],
            )

    if args.report:
        report_payload = {
            "dry_run": args.dry_run,
            "summary": {
                "qos_count": len(model.qos),
                "account_count": len(model.accounts),
                "user_account_count": len(model.user_accounts),
                "raw_assoc_rows": model.raw_assoc_rows,
                "planned_ops": len(ops),
                "created": exec_result.created,
                "updated": exec_result.updated,
                "skipped": exec_result.skipped,
                "failed": exec_result.failed,
                "warning_count": len(model.warnings),
            },
            "warnings": model.warnings,
            "failures": exec_result.failures,
        }
        args.report.write_text(
            json.dumps(report_payload, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        logger.info("Wrote report to %s", args.report)

    return 1 if exec_result.failed > 0 else 0


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    sys.exit(main())
