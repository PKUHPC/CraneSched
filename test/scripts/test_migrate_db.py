"""Run with python -m unittest discover -s test/scripts."""

import sys
import types
import unittest
from pathlib import Path

try:
    import bson.int64  # noqa: F401
    import pymongo  # noqa: F401
    import yaml  # noqa: F401
except ImportError:
    bson_mod = types.ModuleType("bson")
    int64_mod = types.ModuleType("bson.int64")
    int64_mod.Int64 = int
    sys.modules.setdefault("bson", bson_mod)
    sys.modules.setdefault("bson.int64", int64_mod)

    class _FakeUpdateOne:
        def __init__(self, filt, update):
            self.filter = filt
            self.update = update

    pymongo_mod = types.ModuleType("pymongo")
    pymongo_mod.database = types.SimpleNamespace(Database=object)
    pymongo_mod.UpdateOne = _FakeUpdateOne
    pymongo_mod.ASCENDING = 1
    sys.modules.setdefault("pymongo", pymongo_mod)
    sys.modules.setdefault("yaml", types.ModuleType("yaml"))

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import migrate_db


class _FakeCursor:
    def __init__(self, docs):
        self._docs = list(docs)

    def sort(self, field, direction):
        self._docs.sort(key=lambda d: d[field], reverse=(direction < 0))
        return self

    def limit(self, n):
        self._docs = self._docs[:n]
        return self

    def __iter__(self):
        return iter(self._docs)


class _FakeCollection:
    def __init__(self, docs):
        self.docs = [dict(d) for d in docs]
        self.bulk_calls = 0

    def _matches(self, doc, query):
        for key, cond in query.items():
            if key == "$or":
                if not any(self._matches(doc, sub) for sub in cond):
                    return False
                continue
            if isinstance(cond, dict):
                for op, val in cond.items():
                    if op == "$exists":
                        if (key in doc) != val:
                            return False
                    elif op == "$type":
                        if val == "string" and not isinstance(doc.get(key), str):
                            return False
                    elif op == "$gt":
                        if key not in doc or not (
                            isinstance(doc[key], (int, float))
                            and not isinstance(doc[key], bool)
                            and doc[key] > val
                        ):
                            return False
                    elif op == "$ne":
                        if doc.get(key) == val:
                            return False
                    elif op == "$size":
                        if not isinstance(doc.get(key), list) or len(doc[key]) != val:
                            return False
                    else:
                        raise NotImplementedError(op)
            else:
                if doc.get(key) != cond:
                    return False
        return True

    def count_documents(self, query):
        return sum(1 for d in self.docs if self._matches(d, query))

    def find(self, query, projection=None):
        matched = [dict(d) for d in self.docs if self._matches(d, query)]
        return _FakeCursor(matched)

    def update_many(self, query, update):
        modified = 0
        for d in self.docs:
            if self._matches(d, query):
                for k, v in update.get("$set", {}).items():
                    d[k] = v
                modified += 1
        return types.SimpleNamespace(modified_count=modified)

    def bulk_write(self, ops, ordered=False):
        self.bulk_calls += 1
        modified = 0
        for op in ops:
            filt = getattr(op, "filter", None) or getattr(op, "_filter")
            upd = getattr(op, "update", None) or getattr(op, "_doc")
            for d in self.docs:
                if self._matches(d, filt):
                    for k, v in upd.get("$set", {}).items():
                        d[k] = v
                    modified += 1
                    break
        return types.SimpleNamespace(modified_count=modified)


class MigrateDbTest(unittest.TestCase):
    def test_parse_legacy_device_map_valid(self):
        self.assertEqual(migrate_db.parse_legacy_device_map_json(""), {})
        self.assertEqual(migrate_db.parse_legacy_device_map_json("  \t "), {})
        self.assertEqual(migrate_db.parse_legacy_device_map_json("{}"), {})

        legacy = '{ "npu" : { "untyped_req_count" : 0, "type_map" : { "910B3" : 1 } } }'
        self.assertEqual(
            migrate_db.parse_legacy_device_map_json(legacy),
            {"npu": {"total": 1, "type_count_map": {"910B3": 1}}},
        )

        multi = '{"gpu":{"untyped_req_count":2,"type_map":{"A100":3,"H100":1}}}'
        self.assertEqual(
            migrate_db.parse_legacy_device_map_json(multi),
            {"gpu": {"total": 6, "type_count_map": {"A100": 3, "H100": 1}}},
        )

        modern = '{"npu":{"total":3,"type_count_map":{"910B3":2}}}'
        self.assertEqual(
            migrate_db.parse_legacy_device_map_json(modern),
            {"npu": {"total": 3, "type_count_map": {"910B3": 2}}},
        )

    def test_parse_legacy_device_map_invalid(self):
        invalid_cases = [
            "not json",
            "[]",
            '{"npu": "bad"}',
            '{"npu": {}}',
            '{"npu": {"untyped_req_count": -1}}',
            '{"npu": {"untyped_req_count": true}}',
            '{"npu": {"untyped_req_count": 1.5}}',
            '{"npu": {"untyped_req_count": 1, "total": 1}}',
            '{"npu": {"total": 1, "type_count_map": {"910B3": 2}}}',
            '{"npu": {"untyped_req_count": 0, "type_map": {"910B3": 1, "910B3": 2}}}',
            '{"npu": {"unknown": 1}}',
        ]
        for raw in invalid_cases:
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    migrate_db.parse_legacy_device_map_json(raw)

    def test_expand_hostlist_and_infer_nodename_list(self):
        self.assertEqual(
            migrate_db.infer_nodename_list("node[07-08]", 2),
            ["node07", "node08"],
        )
        self.assertEqual(
            migrate_db.infer_nodename_list("rack[01-02]-node[01-02]", 4),
            ["rack01-node01", "rack01-node02", "rack02-node01", "rack02-node02"],
        )
        self.assertEqual(
            migrate_db.infer_nodename_list("node[01-02,05]-gpu,gpu09", 4),
            ["node01-gpu", "node02-gpu", "node05-gpu", "gpu09"],
        )
        self.assertEqual(
            migrate_db.infer_nodename_list("nodeb02", 1),
            ["nodeb02"],
        )

    def test_infer_nodename_list_rejects_invalid_and_oversized(self):
        bad_cases = [
            ("node07", 0),
            ("node07", True),
            ("node07", 1.0),
            ("", 1),
            ("node[07-08]", 1),
            ("node07,node07", 2),
            ("node[07-08", 2),
            ("node[0-999999999]", 1),
        ]
        for nl, na in bad_cases:
            with self.subTest(nodelist=nl, nodes_alloc=na):
                with self.assertRaises(ValueError):
                    migrate_db.infer_nodename_list(nl, na)

    def test_migrate_functions_keyset_pagination_and_dry_run(self):
        coll = _FakeCollection(
            [
                {
                    "_id": 1,
                    "job_id": 1,
                    "device_map": '{"npu":{"untyped_req_count":0,"type_map":{"910B3":1}}}',
                    "nodes_alloc": 2,
                    "nodelist": "rack[01-02]",
                    "nodename_list": [],
                },
                {
                    "_id": 2,
                    "job_id": 2,
                    "device_map": '{"npu": "corrupted"}',
                    "nodes_alloc": 0,
                    "nodelist": "",
                },
                {
                    "_id": 3,
                    "job_id": 3,
                    "nodes_alloc": 2,
                    "nodelist": "node[01-03]",
                    "nodename_list": [],
                },
            ]
        )
        db = {migrate_db.JOB_COLLECTION: coll}

        # Dry run must not mutate anything.
        migrate_db.migrate_device_map(db, dry_run=True)
        migrate_db.migrate_nodename_list(db, dry_run=True)
        self.assertEqual(coll.bulk_calls, 0)
        self.assertIsInstance(coll.docs[0]["device_map"], str)
        self.assertEqual(coll.docs[0]["nodename_list"], [])

        # Real run migrates valid records and preserves corrupted/mismatched ones.
        migrate_db.migrate_device_map(db, dry_run=False)
        migrate_db.migrate_nodename_list(db, dry_run=False)
        self.assertEqual(
            coll.docs[0]["device_map"],
            {"npu": {"total": 1, "type_count_map": {"910B3": 1}}},
        )
        self.assertEqual(coll.docs[0]["nodename_list"], ["rack01", "rack02"])
        self.assertEqual(coll.docs[1]["device_map"], '{"npu": "corrupted"}')
        self.assertEqual(coll.docs[1]["nodename_list"], [])
        self.assertEqual(coll.docs[2]["device_map"], {})
        self.assertEqual(coll.docs[2]["nodename_list"], [])


if __name__ == "__main__":
    unittest.main()

