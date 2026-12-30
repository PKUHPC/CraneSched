"""Unit tests for scripts/import_slurm_acct.py.

Run with:
    python3 -m unittest discover -s test/scripts -p 'test_import_slurm_acct.py'
"""

import json
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import import_slurm_acct as imp


class ImportSlurmAcctConverterTest(unittest.TestCase):
    def test_validate_entity_name_allows_38_and_255_chars(self):
        self.assertIsNone(imp.validate_entity_name("xscow_" + "a" * 32))
        self.assertIsNone(imp.validate_entity_name("a" * 255))
        self.assertIsNotNone(imp.validate_entity_name("a" * 256))
        self.assertIsNotNone(imp.validate_entity_name("ALL"))
        self.assertIsNotNone(imp.validate_entity_name("bad-name"))
        self.assertIsNotNone(imp.validate_entity_name("_leading"))
        self.assertIsNotNone(imp.validate_entity_name(""))

    def test_slurm_duration_conversion(self):
        warnings: list[str] = []
        self.assertEqual(
            imp.parse_slurm_duration_to_seconds("2-03:04:05", warnings=warnings),
            2 * 86400 + 3 * 3600 + 4 * 60 + 5,
        )
        self.assertEqual(
            imp.parse_slurm_duration_to_seconds("0-12:00", warnings=warnings),
            12 * 3600,
        )
        self.assertEqual(
            imp.parse_slurm_duration_to_seconds("0-02", warnings=warnings),
            2 * 3600,
        )
        self.assertEqual(
            imp.parse_slurm_duration_to_seconds("10:30:00", warnings=warnings),
            10 * 3600 + 30 * 60,
        )
        self.assertEqual(
            imp.parse_slurm_duration_to_seconds("15:30", warnings=warnings),
            15 * 60 + 30,
        )
        self.assertEqual(
            imp.parse_slurm_duration_to_seconds(
                "120", bare_unit="minutes", warnings=warnings
            ),
            7200,
        )
        self.assertIsNone(
            imp.parse_slurm_duration_to_seconds("UNLIMITED", warnings=warnings)
        )
        self.assertEqual(warnings, [])

    def test_slurm_tres_conversion(self):
        warnings: list[str] = []
        got = imp.convert_slurm_tres(
            "cpu=64,mem=256G,gres/gpu=4,gres/gpu:a100=2,billing=100,node=2",
            warnings,
        )
        self.assertEqual(got, "cpu:64,mem:256G,gres/gpu:4,gres/gpu:a100:2")
        self.assertEqual(len(warnings), 2)

        w2: list[str] = []
        self.assertEqual(imp.convert_slurm_tres("mem=2T", w2), "mem:2048G")
        self.assertEqual(imp.convert_slurm_tres("mem=1.5T", w2), "mem:1536G")
        self.assertEqual(imp.convert_slurm_tres("mem=2P", w2), "mem:2097152G")
        self.assertEqual(w2, [])

        w3: list[str] = []
        self.assertIsNone(imp.convert_slurm_tres("cpu=nan,cpu=inf,cpu=-inf", w3))
        self.assertEqual(len(w3), 3)

    def test_parse_qos_list_field_skips_revocations_with_warning(self):
        warnings: list[str] = []
        self.assertEqual(
            imp.parse_qos_list_field("+high,-restricted", warnings=warnings),
            ["high"],
        )
        self.assertEqual(len(warnings), 1)
        self.assertIn("-restricted", warnings[0])

        w2: list[str] = []
        self.assertEqual(
            imp.parse_qos_list_field("-restricted", warnings=w2),
            [],
        )
        self.assertEqual(len(w2), 1)

        w3: list[str] = []
        self.assertEqual(
            imp.parse_qos_list_field("normal,restricted,-restricted", warnings=w3),
            ["normal"],
        )
        self.assertEqual(len(w3), 1)

    def test_description_formatting_quotes_for_cacctmgr_lexer(self):
        warnings: list[str] = []
        self.assertEqual(
            imp.format_description_arg("计算账户", warnings=warnings),
            'Description="计算账户"',
        )
        self.assertEqual(
            imp.format_description_arg('Lab "A" & B (test=1)', warnings=warnings),
            'Description="Lab \'A\' & B (test=1)"',
        )
        self.assertEqual(
            imp.format_description_arg(
                "Bio, AI", for_modify=True, warnings=warnings
            ),
            'Description="Bio; AI"',
        )
        self.assertEqual(len(warnings), 1)

    def test_admin_level_and_preempt_mapping(self):
        warnings: list[str] = []
        self.assertEqual(imp.map_admin_level("Administrator", warnings), "admin")
        self.assertEqual(imp.map_admin_level("Operator", warnings), "operator")
        self.assertEqual(imp.map_admin_level("None", warnings), "none")
        self.assertEqual(imp.map_preempt_mode("cancel", warnings), "CANCEL")
        self.assertEqual(imp.map_preempt_mode("cluster", warnings), "OFF")
        self.assertEqual(warnings, [])


class ImportSlurmAcctPipelineTest(unittest.TestCase):
    def test_psv_parsing_hierarchy_propagation_and_plan_generation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            qos_file = root / "qos.psv"
            qos_file.write_text(
                "Name|Description|Priority|Flags|MaxJobsPU|MaxJobsPA|MaxSubmitPU|"
                "MaxSubmitPA|MaxWall|GrpWall|MaxTRESPU|MaxTRESPA|GrpTRES|GrpJobs|"
                "GrpSubmit|Preempt|PreemptMode|\n"
                "low|Low prio|100||10|20|50|100|1-00:00:00|1440|cpu=32,mem=64G||"
                "cpu=128|100|500||OFF|\n"
                "high|High prio|1000|DenyOnLimit|50||||2-00:00:00|||cpu=256|"
                "gres/gpu:a100=8|||low|cancel|\n"
                "tiny|Sub-min wall|10||||||00:00:05|||||||||\n",
                encoding="utf-8",
            )
            acct_file = root / "accounts.psv"
            acct_file.write_text(
                "Account|Description|Organization\n"
                "root|root acct|org\n"
                "dept_bio|生物计算|org\n"
                "xscow_12345678901234567890123456789012|Migrated 38-char acct|org\n",
                encoding="utf-8",
            )
            user_file = root / "users.psv"
            user_file.write_text(
                "User|DefaultAccount|AdminLevel\n"
                "alice|xscow_12345678901234567890123456789012|Administrator\n"
                "bob|dept_bio|None\n",
                encoding="utf-8",
            )
            assoc_file = root / "assoc.psv"
            assoc_file.write_text(
                "Cluster|Account|User|Partition|ParentName|GrpTRES|MaxJobs|"
                "MaxSubmit|MaxWall|MaxTRESPerJob|QOS|DefQOS\n"
                "cluster1|root||| | | | | | |low|low\n"
                "cluster1|dept_bio|||root||||||low|low\n"
                "cluster1|xscow_12345678901234567890123456789012||compute|dept_bio|"
                "cpu=64|20|100|12:00:00|cpu=16,mem=32G|low,high|high\n"
                "cluster1|xscow_12345678901234567890123456789012|alice|compute||"
                "|10|20||cpu=8|high|high\n"
                "cluster1|xscow_12345678901234567890123456789012|alice|gpu||"
                "|||||high|high\n"
                "cluster1|dept_bio|alice|compute|||||||low|low\n"
                "cluster1|dept_bio|bob|compute||||||||high\n"
                "other_cluster|ignored_acct|charlie|compute|||||||low|low\n",
                encoding="utf-8",
            )

            model = imp.ImportModel()
            imp.load_qos_file(qos_file, model)
            imp.load_account_file(
                acct_file, model, root_account_name="root", keep_root_account=False
            )
            imp.load_user_file(
                user_file, model, root_account_name="root", keep_root_account=False
            )
            imp.load_assoc_file(
                assoc_file,
                model,
                cluster_filter="cluster1",
                partition_map={"compute": "CPU", "gpu": "GPU"},
                allowed_partitions={"CPU", "GPU"},
                root_account_name="root",
                keep_root_account=False,
            )

            self.assertEqual(
                imp.validate_model_names(model, max_name_length=255, skip_invalid=False),
                [],
            )
            # QoS tiny (<11s MaxWall) is omitted with warning.
            self.assertIsNone(model.qos["tiny"].max_time_limit_per_job_sec)
            # bob set DefQOS=high with empty QOS -> does not narrow ua.qos_list.
            self.assertEqual(model.user_accounts[("bob", "dept_bio")].qos_list, set())
            self.assertEqual(model.user_accounts[("bob", "dept_bio")].default_qos, "high")

            levels = imp.normalize_model(
                model, default_partitions=["CPU"], default_qos="low"
            )
            self.assertNotIn("root", model.accounts)
            self.assertNotIn("ignored_acct", model.accounts)
            self.assertEqual(len(levels), 2)
            self.assertEqual([a.name for a in levels[0]], ["dept_bio"])
            long_acct = "xscow_12345678901234567890123456789012"
            self.assertEqual(len(long_acct), 38)
            self.assertEqual([a.name for a in levels[1]], [long_acct])
            self.assertEqual(model.accounts["dept_bio"].partitions, {"CPU", "GPU"})
            self.assertEqual(model.accounts["dept_bio"].qos_list, {"low", "high"})

            ops = imp.build_plan(
                model,
                levels,
                imp.ExistingState(),
                skip_existing=True,
                update_existing=False,
            )
            phases = [op.phase for op in ops]
            self.assertEqual(phases, sorted(phases))

            # Non-ASCII description is double-quoted for CAcctMgrLexer.
            dept_add = [op for op in ops if op.entity == "account" and op.target == "dept_bio"][0]
            self.assertIn('Description="生物计算"', dept_add.args)

            # Narrowing user AllowedQos passes --force so backend accepts excluding
            # the account's default_qos, and skips redundant DefaultQos when it
            # already matches the account's default_qos.
            alice_qos_mods = [
                op for op in ops if op.target == f"alice@{long_acct}:AllowedQos"
            ]
            self.assertEqual(len(alice_qos_mods), 1)
            self.assertIn("--force", alice_qos_mods[0].args)
            alice_defqos_mods = [
                op
                for op in ops
                if op.target.startswith(f"alice@{long_acct}")
                and op.target.endswith(":DefaultQos")
            ]
            self.assertEqual(alice_defqos_mods, [])

            # bob overrides DefaultQos on dept_bio -> emitted per partition.
            bob_defqos_mods = [
                op for op in ops if op.target == "bob@dept_bio@CPU:DefaultQos"
            ]
            self.assertEqual(len(bob_defqos_mods), 1)
            self.assertIn("Partition=CPU", bob_defqos_mods[0].args)
            self.assertIn("DefaultQos=high", bob_defqos_mods[0].args)

            # alice's default account (38-char) is added before dept_bio with compacted partitions.
            alice_adds = [
                op
                for op in ops
                if op.phase == "5_user_add" and op.group_key == "user:alice"
            ]
            self.assertEqual(len(alice_adds), 2)
            self.assertEqual(alice_adds[0].target, f"alice@{long_acct}")
            self.assertIn("Level=admin", alice_adds[0].args)
            self.assertIn("Partition=CPU,GPU", alice_adds[0].args)
            self.assertEqual(alice_adds[1].target, "alice@dept_bio")

            acct_lim_ops = [op for op in ops if op.phase == "4_account_limits"]
            self.assertEqual(len(acct_lim_ops), 1)
            self.assertIn("MaxTres=cpu:64", acct_lim_ops[0].args)
            self.assertIn("MaxTresPerJob=cpu:16,mem:32G", acct_lim_ops[0].args)
            self.assertIn("MaxWallPerJob=43200", acct_lim_ops[0].args)

    def test_dump_file_parsing_with_quoted_colons_typed_gres_and_maxwall(self):
        with tempfile.TemporaryDirectory() as tmp:
            dump = Path(tmp) / "cluster.cfg"
            dump.write_text(
                "Cluster - 'cluster1':Fairshare=1:QOS='normal'\n"
                "Parent - 'root'\n"
                "Account - 'acct_main':Description='Lab: Bio & AI':Organization='Org':"
                "GrpTRES=cpu=64,gres/gpu:a100=2,gres/gpu:v100=4:"
                "MaxTRESPerJob=gres/gpu:a100=2:MaxWallDurationPerJob=720:"
                "QOS='normal,high':DefaultQOS='none'\n"
                "Parent - 'acct_main'\n"
                "User - 'u1':DefaultAccount='acct_main':AdminLevel='Operator':"
                "Partition='CPU':MaxJobs=5:MaxWallDurationPerJob=120\n"
                "User - 'u1':DefaultAccount='acct_main':Partition='GPU':MaxJobs=2:"
                "GrpTRES=gres/gpu:a100=1,mem=2T\n",
                encoding="utf-8",
            )
            model = imp.ImportModel()
            imp.load_dump_file(
                dump,
                model,
                partition_map={},
                allowed_partitions=None,
                root_account_name="root",
                keep_root_account=False,
            )
            self.assertEqual(model.accounts["acct_main"].default_qos, "")
            self.assertEqual(
                model.accounts["acct_main"].default_limits.max_tres,
                "cpu:64,gres/gpu:a100:2,gres/gpu:v100:4",
            )
            self.assertEqual(
                model.accounts["acct_main"].default_limits.max_tres_per_job,
                "gres/gpu:a100:2",
            )
            self.assertEqual(
                model.accounts["acct_main"].default_limits.max_wall_per_job_sec,
                720 * 60,
            )
            levels = imp.normalize_model(
                model, default_partitions=[], default_qos="normal"
            )
            self.assertEqual(model.accounts["acct_main"].description, "Lab: Bio & AI")
            self.assertEqual(model.accounts["acct_main"].default_qos, "normal")
            self.assertEqual(
                model.user_accounts[("u1", "acct_main")].partitions, {"CPU", "GPU"}
            )
            self.assertEqual(
                model.user_accounts[("u1", "acct_main")].admin_level, "operator"
            )
            self.assertEqual(
                model.user_accounts[("u1", "acct_main")]
                .partition_limits["CPU"]
                .max_wall_per_job_sec,
                120 * 60,
            )
            self.assertEqual(
                model.user_accounts[("u1", "acct_main")].partition_limits["GPU"].max_jobs,
                2,
            )
            self.assertEqual(
                model.user_accounts[("u1", "acct_main")].partition_limits["GPU"].max_tres,
                "gres/gpu:a100:1,mem:2048G",
            )
            self.assertEqual(len(levels), 1)

    def test_user_allowed_qos_ordering_per_partition_default_qos_and_update_flags(self):
        model = imp.ImportModel()
        model.qos["low"] = imp.QosSpec(name="low")
        model.qos["mid"] = imp.QosSpec(name="mid")
        model.qos["high"] = imp.QosSpec(
            name="high", preempt=["low", "preexisting_qos", "missing_qos"]
        )
        model.accounts["acct_a"] = imp.AccountSpec(
            name="acct_a",
            partitions={"CPU", "GPU"},
            qos_list={"low", "mid", "high"},
            default_qos="low",
        )
        # User narrows away acct_a's default_qos ("low") and chooses "mid" as DefaultQos.
        model.user_accounts[("u_narrow", "acct_a")] = imp.UserAccountSpec(
            user="u_narrow",
            account="acct_a",
            partitions={"CPU", "GPU"},
            qos_list={"high", "mid"},
            default_qos="mid",
        )
        # User keeps acct_a's default_qos in AllowedQos but overrides DefaultQos to "mid".
        model.user_accounts[("u_keep", "acct_a")] = imp.UserAccountSpec(
            user="u_keep",
            account="acct_a",
            partitions={"CPU", "GPU"},
            qos_list={"low", "mid"},
            default_qos="mid",
        )
        model.user_default_account["u_narrow"] = "acct_a"
        model.user_admin_level["u_narrow"] = "operator"

        levels = imp.sort_accounts_by_depth(model.accounts)
        existing = imp.ExistingState(qos={"preexisting_qos"})
        ops = imp.build_plan(
            model,
            levels,
            existing,
            skip_existing=True,
            update_existing=False,
        )

        # Preempt keeps targets present in model.qos or existing.qos and warns on missing_qos.
        preempt_ops = [op for op in ops if op.phase == "2_qos_preempt"]
        self.assertEqual(len(preempt_ops), 1)
        self.assertIn("Preempt=low,preexisting_qos", preempt_ops[0].args)
        self.assertTrue(any("missing_qos" in w for w in model.warnings))

        # u_narrow puts default_qos ("mid") first in AllowedQos and skips redundant DefaultQos.
        narrow_allowed = [
            op for op in ops if op.target == "u_narrow@acct_a:AllowedQos"
        ]
        self.assertEqual(len(narrow_allowed), 1)
        self.assertIn("AllowedQos=mid,high", narrow_allowed[0].args)
        narrow_def = [
            op for op in ops if op.target.startswith("u_narrow@acct_a") and op.target.endswith(":DefaultQos")
        ]
        self.assertEqual(narrow_def, [])

        # u_keep retains "low" in AllowedQos so per-partition DefaultQos=mid is emitted.
        keep_def = [
            op for op in ops if op.target.startswith("u_keep@acct_a") and op.target.endswith(":DefaultQos")
        ]
        self.assertEqual(
            [op.target for op in keep_def],
            ["u_keep@acct_a@CPU:DefaultQos", "u_keep@acct_a@GPU:DefaultQos"],
        )
        self.assertIn("Partition=CPU", keep_def[0].args)
        self.assertIn("Partition=GPU", keep_def[1].args)

        # Combining --no-skip-existing (skip_existing=False) with --update-existing still emits
        # AdminLevel, DefaultAccount, and per-partition DefaultQos updates.
        ops_no_skip_update = imp.build_plan(
            model,
            levels,
            imp.ExistingState(),
            skip_existing=False,
            update_existing=True,
        )
        targets = {op.target for op in ops_no_skip_update}
        self.assertIn("u_narrow:AdminLevel", targets)
        self.assertIn("u_narrow:DefaultAccount", targets)
        self.assertIn("u_narrow@acct_a@CPU:DefaultQos", targets)
        self.assertIn("u_narrow@acct_a@GPU:DefaultQos", targets)

    def test_preflight_rejects_and_skip_invalid_filters(self):
        model = imp.ImportModel()
        model.accounts["good_acct"] = imp.AccountSpec(
            name="good_acct", qos_list={"good_qos", "bad-qos"}, default_qos="bad-qos"
        )
        model.accounts["bad-acct"] = imp.AccountSpec(name="bad-acct")
        model.user_accounts[("u1", "good_acct")] = imp.UserAccountSpec(
            user="u1", account="good_acct"
        )
        model.user_accounts[("bad-user", "good_acct")] = imp.UserAccountSpec(
            user="bad-user", account="good_acct"
        )

        errs = imp.validate_model_names(model, max_name_length=255, skip_invalid=False)
        self.assertEqual(len(errs), 3)

        errs2 = imp.validate_model_names(model, max_name_length=255, skip_invalid=True)
        self.assertEqual(errs2, [])
        self.assertIn("good_acct", model.accounts)
        self.assertNotIn("bad-acct", model.accounts)
        self.assertEqual(model.accounts["good_acct"].qos_list, {"good_qos"})
        self.assertEqual(list(model.user_accounts.keys()), [("u1", "good_acct")])

    def test_existing_state_errors_and_idempotent_modify_codes(self):
        def failing_show(cmd, **kwargs):
            return subprocess.CompletedProcess(
                cmd,
                0,
                json.dumps(
                    {
                        "ok": False,
                        "rich_error_list": [
                            {"code": "ERR_USER_ACCESS_DENIED", "description": "denied"}
                        ],
                    }
                ),
                "",
            )

        runner = imp.CacctmgrRunner(binary="cacctmgr")
        with patch("subprocess.run", side_effect=failing_show):
            with self.assertRaisesRegex(RuntimeError, "ERR_USER_ACCESS_DENIED"):
                runner.fetch_existing_state()

        def fake_run(cmd, **kwargs):
            if cmd[1:3] == ["show", "qos"]:
                out = json.dumps({"ok": True, "qos_list": [{"name": "normal"}]})
            elif cmd[1:3] == ["show", "account"]:
                out = json.dumps({"ok": True, "account_list": [{"name": "acct1"}]})
            elif cmd[1:3] == ["show", "user"]:
                out = json.dumps(
                    {"ok": True, "user_list": [{"name": "alice", "account": "acct1*"}]}
                )
            elif cmd[1:3] == ["add", "account"] and cmd[3] == "acct2":
                return subprocess.CompletedProcess(
                    cmd,
                    1,
                    json.dumps({"ok": False, "code": "ERR_ACCOUNT_ALREADY_EXISTS"}),
                    "",
                )
            elif cmd[1:3] == ["modify", "user"]:
                code = (
                    "ERR_DUPLICATE_DEFAULT_QOS"
                    if any(a.startswith("Partition=") for a in cmd)
                    else "ERR_SET_DEFAULT_QOS"
                )
                return subprocess.CompletedProcess(
                    cmd,
                    1,
                    json.dumps(
                        {
                            "ok": False,
                            "rich_error_list": [
                                {"code": code, "description": "same"}
                            ],
                        }
                    ),
                    "",
                )
            else:
                out = json.dumps({"ok": True, "code": "SUCCESS"})
            return subprocess.CompletedProcess(cmd, 0, out, "")

        with patch("subprocess.run", side_effect=fake_run):
            existing = runner.fetch_existing_state()
            self.assertEqual(existing.qos, {"normal"})
            self.assertEqual(existing.accounts, {"acct1"})
            self.assertEqual(existing.users, {"alice"})
            self.assertEqual(existing.user_accounts, {("alice", "acct1")})

            ops = [
                imp.PlannedOp(
                    phase="3_account_add_L0",
                    kind="add",
                    entity="account",
                    target="acct2",
                    args=["add", "account", "acct2", "--json"],
                ),
                imp.PlannedOp(
                    phase="6_user_modify",
                    kind="modify",
                    entity="user",
                    target="alice@acct1@CPU:DefaultQos",
                    args=[
                        "modify",
                        "user",
                        "where",
                        "Name=alice",
                        "Account=acct1",
                        "Partition=CPU",
                        "set",
                        "DefaultQos=normal",
                        "--json",
                    ],
                ),
                imp.PlannedOp(
                    phase="6_user_modify",
                    kind="modify",
                    entity="user",
                    target="alice@acct1:DefaultQos",
                    args=[
                        "modify",
                        "user",
                        "where",
                        "Name=alice",
                        "Account=acct1",
                        "set",
                        "DefaultQos=normal",
                        "--json",
                    ],
                ),
            ]
            res = imp.execute_plan(ops, runner, workers=2, skip_existing=True)
            self.assertEqual(res.skipped, 2)
            self.assertEqual(res.failed, 1)
            self.assertEqual(res.failures[0]["code"], "ERR_SET_DEFAULT_QOS")

    def test_timeout_and_oserror_recorded_without_aborting_batch(self):
        def flaky_run(cmd, **kwargs):
            if cmd[3] == "slow_acct":
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=5)
            if cmd[3] == "missing_bin":
                raise FileNotFoundError("cacctmgr not found")
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps({"ok": True, "code": "SUCCESS"}), ""
            )

        ops = [
            imp.PlannedOp("3_account_add_L0", "add", "account", "slow_acct", ["add", "account", "slow_acct", "--json"]),
            imp.PlannedOp("3_account_add_L0", "add", "account", "missing_bin", ["add", "account", "missing_bin", "--json"]),
            imp.PlannedOp("3_account_add_L0", "add", "account", "ok_acct", ["add", "account", "ok_acct", "--json"]),
        ]
        runner = imp.CacctmgrRunner(binary="cacctmgr", timeout_sec=5)
        with patch("subprocess.run", side_effect=flaky_run):
            res = imp.execute_plan(ops, runner, workers=2, skip_existing=True)
        self.assertEqual(res.created, 1)
        self.assertEqual(res.failed, 2)
        errors = {f["target"]: f["error"] for f in res.failures}
        self.assertIn("timed out", errors["slow_acct"])
        self.assertIn("failed to execute", errors["missing_bin"])

    def test_parallel_execution_serializes_same_user_operations(self):
        active_by_user: dict[str, int] = {}
        order_by_user: dict[str, list[str]] = {}
        lock = threading.Lock()
        overlap_detected = False
        first_wave_ready = threading.Barrier(2)

        def fake_run(cmd, **kwargs):
            nonlocal overlap_detected
            user = cmd[3]
            acct = cmd[4]
            with lock:
                active_by_user[user] = active_by_user.get(user, 0) + 1
                if active_by_user[user] > 1:
                    overlap_detected = True
                order_by_user.setdefault(user, []).append(acct)
            if acct == "Account=a0":
                # Deterministic barrier proves u0 and u1 execute concurrently
                # while their own a0->a1->a2 ops remain serialized.
                first_wave_ready.wait(timeout=5)
            with lock:
                active_by_user[user] -= 1
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps({"ok": True, "code": "SUCCESS"}), ""
            )

        ops = [
            imp.PlannedOp(
                phase="5_user_add",
                kind="add",
                entity="user",
                target=f"u{u}@a{a}",
                args=["add", "user", f"u{u}", f"Account=a{a}", "--json"],
                group_key=f"user:u{u}",
            )
            for u in range(2)
            for a in range(4)
        ]
        runner = imp.CacctmgrRunner(binary="cacctmgr")
        with patch("subprocess.run", side_effect=fake_run):
            res = imp.execute_plan(ops, runner, workers=2, skip_existing=True)
        self.assertFalse(overlap_detected)
        self.assertEqual(res.created, 8)
        self.assertEqual(res.failed, 0)
        self.assertEqual(order_by_user["u0"], ["Account=a0", "Account=a1", "Account=a2", "Account=a3"])
        self.assertEqual(order_by_user["u1"], ["Account=a0", "Account=a1", "Account=a2", "Account=a3"])

    def test_35k_association_rows_compact_into_per_user_account_adds(self):
        with tempfile.TemporaryDirectory() as tmp:
            assoc = Path(tmp) / "assoc_35k.psv"
            parts = ["cpu1", "cpu2", "cpu3", "cpu4", "gpu1", "gpu2", "fat"]
            lines = ["Cluster|Account|User|Partition|ParentName|QOS|DefQOS"]
            for a in range(100):
                lines.append(
                    f"cluster1|xscow_acct_{a:03d}_" + "x" * 22 + "|||root|normal|normal"
                )
            for u in range(5000):
                acct = f"xscow_acct_{u % 100:03d}_" + "x" * 22
                for p in parts:
                    lines.append(f"cluster1|{acct}|user_{u:05d}|{p}||normal|normal")
            assoc.write_text("\n".join(lines) + "\n", encoding="utf-8")

            model = imp.ImportModel()
            imp.load_assoc_file(
                assoc,
                model,
                cluster_filter="cluster1",
                partition_map={},
                allowed_partitions=None,
                root_account_name="root",
                keep_root_account=False,
            )
            self.assertEqual(
                imp.validate_model_names(model, max_name_length=255, skip_invalid=False),
                [],
            )
            levels = imp.normalize_model(
                model, default_partitions=[], default_qos="normal"
            )
            ops = imp.build_plan(
                model,
                levels,
                imp.ExistingState(),
                skip_existing=True,
                update_existing=False,
            )
            self.assertEqual(model.raw_assoc_rows, 35100)
            self.assertEqual(len(model.accounts), 100)
            self.assertEqual(len(model.user_accounts), 5000)
            self.assertEqual(len(ops), 5101)

    def test_cli_dry_run_writes_plan_and_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            assoc = root / "assoc.psv"
            assoc.write_text(
                "Cluster|Account|User|Partition|ParentName|QOS|DefQOS\n"
                "cluster1|acct_a|||root|normal|normal\n"
                "cluster1|acct_a|alice|CPU||normal|normal\n",
                encoding="utf-8",
            )
            plan_out = root / "plan.sh"
            report_out = root / "report.json"
            rc = imp.main(
                [
                    "--assoc-file",
                    str(assoc),
                    "--dry-run",
                    "--plan-out",
                    str(plan_out),
                    "--report",
                    str(report_out),
                ]
            )
            self.assertEqual(rc, 0)
            plan_text = plan_out.read_text(encoding="utf-8")
            self.assertIn("cacctmgr add qos normal --json", plan_text)
            self.assertIn("cacctmgr add account acct_a", plan_text)
            self.assertIn("cacctmgr add user alice Account=acct_a", plan_text)
            report = json.loads(report_out.read_text(encoding="utf-8"))
            self.assertTrue(report["dry_run"])
            self.assertEqual(report["summary"]["planned_ops"], 3)


if __name__ == "__main__":
    unittest.main()
