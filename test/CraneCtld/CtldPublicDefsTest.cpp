/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <list>
#include <optional>
#include <sstream>
#include <vector>

#include "CtldPublicDefs.h"
#include "Database/EmbeddedDbClient.h"
#include "crane/PrologEpilogExecutor.h"
#include "crane/StateReason.h"

namespace {

class ControllerHookTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_hooks_ = g_config.JobLifecycleHook;
    original_slurm_ = g_config.EnableSlurmCompatibleEnv;
    original_cluster_ = g_config.CraneClusterName;
    g_config.EnableSlurmCompatibleEnv = false;
    g_config.CraneClusterName = "test-cluster";
    g_config.JobLifecycleHook = {.CranectldPrologs = {"/site/prolog"},
                                 .CranectldEpilogs = {"/site/epilog"},
                                 .PrologTimeout = 5,
                                 .EpilogTimeout = 7,
                                 .PrologEpilogTimeout = 0,
                                 .MaxOutputSize = 8192};

    crane::grpc::JobToCtld request;
    request.set_uid(getuid());
    request.add_gids(getgid());
    request.set_name("job name with spaces");
    request.set_account("research");
    request.set_partition_name("cpu");
    request.set_qos("normal");
    request.set_cwd("/jobs/work dir");
    request.set_node_num_min(4);
    request.set_node_num_max(8);
    for (const auto* key :
         {"BASH_ENV", "LD_PRELOAD", "PATH", "HOME", "USER", "PRIVATE_JOB_VALUE",
          "CRANE_JOB_ID", "CRANE_JOB_UID", "CRANE_JOB_USER", "SLURM_JOB_ID",
          "SLURM_JOB_USER", "CRANE_UNRECOGNIZED"})
      (*request.mutable_env())[key] = "submitted-value";
    job_.SetFieldsByJobToCtld(request);
    job_.SetJobId(42);
    job_.SetCranedIds({"node-b", "node-a"});
  }

  void TearDown() override {
    g_config.JobLifecycleHook = std::move(original_hooks_);
    g_config.EnableSlurmCompatibleEnv = original_slurm_;
    g_config.CraneClusterName = std::move(original_cluster_);
  }

  Ctld::JobInCtld job_;

 private:
  decltype(g_config.JobLifecycleHook) original_hooks_;
  bool original_slurm_{};
  std::string original_cluster_;
};

TEST_F(ControllerHookTest, BuildsTrustedMetadataAndOptionalSlurmAliases) {
  const auto submitted = job_.env;
  for (bool slurm : {false, true}) {
    g_config.EnableSlurmCompatibleEnv = slurm;
    for (bool epilog : {false, true}) {
      const auto args = job_.GetControllerHookArgs(epilog);
      const auto& env = args.envs;
      EXPECT_EQ(args.run_uid, geteuid());
      EXPECT_EQ(args.run_gid, getegid());
      EXPECT_EQ(env.at("CRANE_JOB_ID"), "42");
      EXPECT_EQ(env.at("CRANE_JOB_UID"), std::to_string(job_.uid));
      EXPECT_EQ(env.at("CRANE_JOB_GID"), std::to_string(job_.gid));
      EXPECT_EQ(env.at("CRANE_JOB_NAME"), "job name with spaces");
      EXPECT_EQ(env.at("CRANE_JOB_NUM_NODES"), "2");
      EXPECT_EQ(env.at("CRANE_JOB_NODELIST"), "node-b;node-a");
      EXPECT_EQ(env.at("CRANE_JOB_WORK_DIR"), "/jobs/work dir");
      for (const auto& [key, value] : submitted)
        EXPECT_TRUE(!env.contains(key) || env.at(key) != value) << key;
      if (slurm) {
        EXPECT_EQ(env.at("SLURM_JOB_ID"), "42");
        EXPECT_EQ(env.at("SLURM_JOB_GID"), std::to_string(job_.gid));
        EXPECT_EQ(env.at("SLURM_JOB_NODELIST"), "node-b,node-a");
      } else {
        for (const auto& [key, value] : env)
          EXPECT_FALSE(key.starts_with("SLURM_")) << key;
      }
    }
  }
  EXPECT_EQ(job_.env, submitted);
}

TEST_F(ControllerHookTest, EmitsArrayIdentityOnlyForMaterializedChildren) {
  g_config.EnableSlurmCompatibleEnv = true;
  job_.MutableJobToCtld()->mutable_array_spec()->set_end(9);
  EXPECT_FALSE(
      job_.GetControllerHookArgs(false).envs.contains("CRANE_ARRAY_JOB_ID"));
  job_.SetArrayTaskIdentity(40, 0);
  const auto env = job_.GetControllerHookArgs(false).envs;
  EXPECT_EQ(env.at("CRANE_ARRAY_JOB_ID"), "40");
  EXPECT_EQ(env.at("SLURM_ARRAY_JOB_ID"), "40");
  EXPECT_EQ(env.at("CRANE_ARRAY_TASK_ID"), "0");
  EXPECT_EQ(env.at("SLURM_ARRAY_TASK_ID"), "0");
}

TEST_F(ControllerHookTest, ExecutesHooksWithServiceIdentityAndIsolatedEnv) {
  // Use installed executables rather than a script in a potentially noexec
  // /tmp.
  g_config.JobLifecycleHook.CranectldPrologs = {"/usr/bin/id", "/usr/bin/env"};
  g_config.JobLifecycleHook.CranectldEpilogs = {"/usr/bin/id", "/usr/bin/env"};
  job_.uid = geteuid() == 0 ? 1234 : 0;
  job_.gid = getegid() == 0 ? 1234 : 0;

  constexpr auto kSentinel = "CRANE_TEST_CONTROLLER_ENV_SENTINEL";
  const char* previous = getenv(kSentinel);
  const std::optional<std::string> previous_value =
      previous ? std::optional<std::string>(previous) : std::nullopt;
  struct RestoreEnvironment {
    const char* key;
    const std::optional<std::string>& value;
    ~RestoreEnvironment() {
      if (value)
        setenv(key, value->c_str(), 1);
      else
        unsetenv(key);
    }
  } restore{kSentinel, previous_value};
  ASSERT_EQ(setenv(kSentinel, "controller-private-value", 1), 0);

  util::os::PrologEpilogExecutor executor;
  for (bool epilog : {false, true}) {
    std::promise<util::os::PrologEpilogResult> promise;
    auto result = promise.get_future();
    executor.Submit(job_.GetControllerHookArgs(epilog),
                    [&promise](util::os::PrologEpilogResult value) {
                      promise.set_value(std::move(value));
                    });
    const auto ready = result.wait_for(std::chrono::seconds(10));
    if (ready != std::future_status::ready) executor.Shutdown();
    ASSERT_EQ(ready, std::future_status::ready);
    const auto actual = result.get();
    ASSERT_TRUE(actual.ok) << actual.output;
    std::istringstream identity(
        actual.output.substr(0, actual.output.find('\n')));
    std::string uid_field, gid_field;
    identity >> uid_field >> gid_field;
    EXPECT_EQ(uid_field.substr(0, uid_field.find('(')),
              "uid=" + std::to_string(geteuid()));
    EXPECT_EQ(gid_field.substr(0, gid_field.find('(')),
              "gid=" + std::to_string(getegid()));
    EXPECT_NE(actual.output.find("CRANE_JOB_ID=42\n"), std::string::npos);
    EXPECT_NE(
        actual.output.find("CRANE_JOB_UID=" + std::to_string(job_.uid) + "\n"),
        std::string::npos);
    EXPECT_EQ(actual.output.find("submitted-value"), std::string::npos);
    EXPECT_EQ(actual.output.find(kSentinel), std::string::npos);
    EXPECT_EQ(actual.output.find("controller-private-value"),
              std::string::npos);
  }
}

}  // namespace

TEST(AllocationLifecycle, CommonStepCleanupDoesNotEndAllocation) {
  Ctld::JobInCtld job;
  auto primary = std::make_unique<Ctld::CommonStepInCtld>();
  primary->SetStatus(crane::grpc::Running);
  primary->SetRunningNodes({"n1", "n2"});
  job.SetPrimaryStep(std::move(primary));
  auto common = std::make_unique<Ctld::CommonStepInCtld>();
  common->type = crane::grpc::Interactive;
  common->SetStepId(2);
  common->SetStatus(crane::grpc::Completing);
  common->SetRunningNodes({"n1"});
  job.AddStep(std::move(common));
  EXPECT_FALSE(job.AllocationCleanupNodes().has_value());
}

TEST(AllocationLifecycle, PrimaryCleanupIncludesDaemonThenTracksEachNode) {
  Ctld::JobInCtld job;
  auto primary = std::make_unique<Ctld::CommonStepInCtld>();
  primary->SetStatus(crane::grpc::Completing);
  primary->SetRunningNodes({"n1"});
  job.SetPrimaryStep(std::move(primary));
  auto daemon = std::make_unique<Ctld::DaemonStepInCtld>();
  daemon->SetStatus(crane::grpc::Running);
  daemon->SetRunningNodes({"n1", "n2"});
  job.SetDaemonStep(std::move(daemon));
  ASSERT_TRUE(job.AllocationCleanupNodes().has_value());
  EXPECT_EQ(*job.AllocationCleanupNodes(),
            (std::unordered_set<CranedId>{"n1", "n2"}));

  job.PrimaryStep()->SetStatus(crane::grpc::Completed);
  job.SetPrimaryStepStatus(crane::grpc::Completed);
  job.DaemonStep()->SetStatus(crane::grpc::Completing);
  job.DaemonStep()->StepOnNodeFinish("n1");
  EXPECT_EQ(*job.AllocationCleanupNodes(),
            (std::unordered_set<CranedId>{"n2"}));
  job.DaemonStep()->StepOnNodeFinish("n2");
  ASSERT_TRUE(job.AllocationCleanupNodes().has_value());
  EXPECT_TRUE(job.AllocationCleanupNodes()->empty());
}

TEST(AllocationLifecycle, EarlyDaemonFailureEndsAllocationWithoutPrimary) {
  Ctld::JobInCtld job;
  auto daemon = std::make_unique<Ctld::DaemonStepInCtld>();
  daemon->SetStatus(crane::grpc::Completing);
  daemon->SetRunningNodes({"n1"});
  job.SetDaemonStep(std::move(daemon));
  ASSERT_TRUE(job.AllocationCleanupNodes().has_value());
  EXPECT_EQ(*job.AllocationCleanupNodes(),
            (std::unordered_set<CranedId>{"n1"}));
}

TEST(CtldPublicDefs, ResolvesCranedIdAliases) {
  auto original_aliases = std::move(g_config.CranedIdByAlias);
  g_config.CranedIdByAlias = {
      {"crnd1", "crnd1"},
      {"host01.pku.edu.cn", "crnd1"},
  };

  EXPECT_EQ(Ctld::ResolveCranedIdAlias("crnd1"), "crnd1");
  EXPECT_EQ(Ctld::ResolveCranedIdAlias("host01.pku.edu.cn"), "crnd1");
  EXPECT_EQ(Ctld::ResolveCranedIdAlias("host01"), "host01");
  EXPECT_EQ(Ctld::ResolveCranedIdAlias("node999"), "node999");

  g_config.CranedIdByAlias = std::move(original_aliases);
}

TEST(CtldPublicDefs, CanonicalizesCranedIdListsInInputOrder) {
  auto original_aliases = std::move(g_config.CranedIdByAlias);
  g_config.CranedIdByAlias = {
      {"host01.pku.edu.cn", "crnd1"},
      {"host02.pku.edu.cn", "crnd2"},
  };

  std::list<CranedId> craned_ids{"host02.pku.edu.cn", "crnd1",
                                 "host01.pku.edu.cn", "crnd2"};
  Ctld::CanonicalizeCranedIdList(&craned_ids);

  EXPECT_EQ(std::vector<CranedId>(craned_ids.begin(), craned_ids.end()),
            (std::vector<CranedId>{"crnd2", "crnd1"}));

  g_config.CranedIdByAlias = std::move(original_aliases);
}

TEST(CtldPublicDefs, HoldSourceSurvivesRecovery) {
  for (bool by_admin : {false, true}) {
    crane::grpc::JobToCtld request;
    request.set_hold(false);
    Ctld::JobInCtld job;
    job.SetFieldsByJobToCtld(request);
    job.SetStatus(crane::grpc::Pending);
    job.SetHeld(true, by_admin);

    crane::grpc::RuntimeAttrOfJob saved;
    ASSERT_TRUE(saved.ParseFromString(job.RuntimeAttr().SerializeAsString()));
    Ctld::JobInCtld recovered;
    recovered.SetFieldsByJobToCtld(request);
    recovered.SetFieldsByRuntimeAttrOfJob(saved);
    EXPECT_TRUE(recovered.Held());
    EXPECT_EQ(recovered.HoldReason(),
              by_admin ? "JobHeldAdmin" : "JobHeldUser");
    recovered.pending_reason = "BeginTime";
    crane::grpc::JobInfo info;
    recovered.SetFieldsOfJobInfo(&info);
    EXPECT_EQ(info.pending_reason(), recovered.HoldReason());
    recovered.SetHeld(false);
    recovered.SetFieldsOfJobInfo(&info);
    EXPECT_EQ(info.pending_reason(), "BeginTime");
  }

  crane::grpc::JobToCtld request;
  request.set_hold(true);
  crane::grpc::RuntimeAttrOfJob saved;
  saved.set_status(crane::grpc::Pending);
  saved.set_held(true);
  Ctld::JobInCtld recovered;
  recovered.SetFieldsByJobToCtld(request);
  recovered.SetFieldsByRuntimeAttrOfJob(saved);
  EXPECT_TRUE(recovered.Held());
  EXPECT_EQ(recovered.HoldReason(), "JobHeldUser");

  request.set_reservation("course");
  for (const auto& [held, by_admin] :
       {std::pair{false, false}, {true, false}, {true, true}}) {
    Ctld::JobInCtld reserved;
    reserved.SetFieldsByJobToCtld(request);
    reserved.SetStatus(crane::grpc::Pending);
    reserved.SetHeld(held, by_admin);
    reserved.SetReservationCreationOrder(7);
    reserved.HoldForDeletedReservation();
    EXPECT_TRUE(reserved.reservation.empty());
    EXPECT_TRUE(reserved.JobToCtld().reservation().empty());
    EXPECT_EQ(reserved.ReservationCreationOrder(), 0);
    ASSERT_TRUE(
        saved.ParseFromString(reserved.RuntimeAttr().SerializeAsString()));
    recovered.SetFieldsByJobToCtld(request);
    recovered.SetFieldsByRuntimeAttrOfJob(saved);
    EXPECT_TRUE(recovered.Held());
    EXPECT_EQ(recovered.RuntimeAttr().held_by_admin(), by_admin);
    EXPECT_EQ(recovered.HoldReason(), "ReservationDeleted");
    EXPECT_EQ(recovered.pending_reason, "ReservationDeleted");
    EXPECT_TRUE(recovered.reservation.empty());
    EXPECT_TRUE(recovered.JobToCtld().reservation().empty());
    EXPECT_EQ(recovered.ReservationCreationOrder(), 0);

    recovered.SetHeld(false, by_admin);
    EXPECT_TRUE(recovered.HoldReason().empty());
    EXPECT_TRUE(recovered.pending_reason.empty());
    EXPECT_FALSE(recovered.RuntimeAttr().held_by_admin());
    ASSERT_TRUE(
        saved.ParseFromString(recovered.RuntimeAttr().SerializeAsString()));
    recovered.SetFieldsByJobToCtld(request);
    recovered.SetFieldsByRuntimeAttrOfJob(saved);
    EXPECT_FALSE(recovered.Held());
    EXPECT_TRUE(recovered.reservation.empty());
    EXPECT_TRUE(recovered.JobToCtld().reservation().empty());
  }
}

TEST(CtldPublicDefs, JobRecoveryRetainsNormalizedGresRequest) {
  crane::grpc::JobToCtld request;
  request.set_type(crane::grpc::Batch);
  request.set_ntasks(3);
  request.set_node_num_min(1);
  request.set_node_num_max(4);
  auto& gpu =
      (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
  gpu.set_total(3);
  (*gpu.mutable_specified())["a100"] = 2;

  Ctld::JobInCtld job;
  job.SetFieldsByJobToCtld(request);
  job.SetStatus(crane::grpc::Pending);
  // Scheduling resolves an elastic request to two nodes. Recovery must keep
  // this normalized request even before rebuilding the scheduling view.
  job.SetReqTotalResView(job.req_node_res_view * 2 +
                         job.req_task_res_view * job.ntasks);
  crane::grpc::JobInEmbeddedDb record;
  *record.mutable_job_to_ctld() = job.JobToCtld();
  *record.mutable_runtime_attr() = job.RuntimeAttr();

  Ctld::JobInCtld recovered;
  recovered.SetFieldsByJobToCtld(record.job_to_ctld());
  recovered.SetFieldsByRuntimeAttrOfJob(record.runtime_attr());
  EXPECT_EQ(recovered.ntasks, 3);
  ASSERT_TRUE(recovered.RuntimeAttr().has_requested_gres());
  const auto& total =
      recovered.RuntimeAttr().requested_gres().name_gres_map().at("gpu");
  EXPECT_EQ(total.total(), 6);
  EXPECT_EQ(total.specified().at("a100"), 4);
  EXPECT_TRUE(recovered.req_total_res_view.GetGresMap().empty());
}

TEST(CtldPublicDefs, StepRecoveryRetainsRequestAndKnownEmptyGres) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  crane::grpc::StepInEmbeddedDb record;
  auto* request = record.mutable_step_to_ctld();
  request->set_type(crane::grpc::Interactive);
  request->set_ntasks(2);
  request->set_node_num(2);
  auto& gpu =
      (*request->mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
  gpu.set_total(3);
  (*gpu.mutable_specified())["a100"] = 2;
  Ctld::CommonStepInCtld original;
  original.SetFieldsByStepToCtld(*request);
  original.SetReqTotalResView(original.req_node_res_view * original.node_num +
                              original.req_task_res_view * original.ntasks);
  *record.mutable_runtime_attr() = original.RuntimeAttr();

  Ctld::CommonStepInCtld step;
  step.RecoverFromDb(job, record);
  EXPECT_EQ(step.ntasks, 2);
  ASSERT_TRUE(step.RuntimeAttr().has_requested_gres());
  const auto& total =
      step.RuntimeAttr().requested_gres().name_gres_map().at("gpu");
  EXPECT_EQ(total.total(), 6);
  EXPECT_EQ(total.specified().at("a100"), 4);

  request->clear_gres_per_node();
  original.SetReqTotalResView({});
  *record.mutable_runtime_attr() = original.RuntimeAttr();
  step.RecoverFromDb(job, record);
  EXPECT_EQ(step.ntasks, 2);
  ASSERT_TRUE(step.RuntimeAttr().has_requested_gres());
  EXPECT_TRUE(step.RuntimeAttr().requested_gres().name_gres_map().empty());
}

TEST(CtldPublicDefs, JobInfoDisplayOrderIsDeterministic) {
  auto make_job = [](job_id_t job_id, crane::grpc::JobStatus status,
                     uint32_t priority) {
    crane::grpc::JobInfo job;
    job.set_job_id(job_id);
    job.set_status(status);
    job.set_priority(priority);
    return job;
  };

  std::vector<crane::grpc::JobInfo> jobs{
      make_job(1, crane::grpc::Running, 100),
      make_job(2, crane::grpc::Pending, 1),
      make_job(3, crane::grpc::Pending, 5),
      make_job(4, crane::grpc::Pending, 5),
  };
  const auto unsorted_jobs = jobs;

  std::sort(jobs.begin(), jobs.end(), Ctld::JobInfoDisplayOrder{});

  ASSERT_EQ(jobs.size(), 4);
  EXPECT_EQ(jobs[0].job_id(), 4);
  EXPECT_EQ(jobs[1].job_id(), 3);
  EXPECT_EQ(jobs[2].job_id(), 2);
  EXPECT_EQ(jobs[3].job_id(), 1);

  std::priority_queue<crane::grpc::JobInfo, std::vector<crane::grpc::JobInfo>,
                      Ctld::JobInfoDisplayOrder>
      top_jobs;
  for (const auto& job : unsorted_jobs) {
    if (top_jobs.size() < 2) {
      top_jobs.push(job);
    } else if (Ctld::JobInfoDisplayOrder{}(job, top_jobs.top())) {
      top_jobs.pop();
      top_jobs.push(job);
    }
  }

  ASSERT_EQ(top_jobs.size(), 2);
  EXPECT_EQ(top_jobs.top().job_id(), 3);
  top_jobs.pop();
  EXPECT_EQ(top_jobs.top().job_id(), 4);
}

namespace {

google::protobuf::Timestamp TimestampAt(int64_t seconds) {
  google::protobuf::Timestamp timestamp;
  timestamp.set_seconds(seconds);
  return timestamp;
}

void ExpectStepFreeRequested(const Ctld::StepStatusChangeContext& context,
                             const CranedId& craned_id, job_id_t job_id,
                             step_id_t step_id) {
  auto craned_it = context.craned_step_free_map.find(craned_id);
  ASSERT_NE(craned_it, context.craned_step_free_map.end());

  auto job_it = craned_it->second.find(job_id);
  ASSERT_NE(job_it, craned_it->second.end());
  EXPECT_TRUE(job_it->second.contains(step_id));
}

void ExpectStepExecRequested(const Ctld::StepStatusChangeContext& context,
                             const CranedId& craned_id, job_id_t job_id,
                             step_id_t step_id) {
  auto craned_it = context.craned_step_exec_map.find(craned_id);
  ASSERT_NE(craned_it, context.craned_step_exec_map.end());

  auto job_it = craned_it->second.find(job_id);
  ASSERT_NE(job_it, craned_it->second.end());
  EXPECT_TRUE(job_it->second.contains(step_id));
}

void ExpectStepCancelRequested(const Ctld::StepStatusChangeContext& context,
                               const CranedId& craned_id, job_id_t job_id,
                               step_id_t step_id) {
  auto craned_it = context.craned_cancel_steps.find(craned_id);
  ASSERT_NE(craned_it, context.craned_cancel_steps.end());

  auto job_it = craned_it->second.find(job_id);
  ASSERT_NE(job_it, craned_it->second.end());
  EXPECT_TRUE(job_it->second.contains(step_id));
}

std::unique_ptr<Ctld::DaemonStepInCtld> MakeDaemonStep(
    Ctld::JobInCtld* job, const std::vector<CranedId>& craned_ids) {
  auto daemon_step = std::make_unique<Ctld::DaemonStepInCtld>();
  auto craned_set =
      std::unordered_set<CranedId>{craned_ids.begin(), craned_ids.end()};

  daemon_step->job = job;
  daemon_step->type = crane::grpc::JobType::Batch;
  daemon_step->job_id = job->JobId();
  daemon_step->SetStepType(crane::grpc::StepType::DAEMON);
  daemon_step->SetStepId(kDaemonStepId);
  daemon_step->SetStepDbId(kDaemonStepId);
  daemon_step->SetCranedIds(craned_ids);
  daemon_step->SetExecutionNodes(craned_set);
  daemon_step->SetConfiguringNodes(craned_set);
  daemon_step->SetRunningNodes(craned_set);
  daemon_step->SetStatus(crane::grpc::JobStatus::Configuring);
  daemon_step->SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
  daemon_step->SetPendingFinalExitCode(0U);

  return daemon_step;
}

std::unique_ptr<Ctld::CommonStepInCtld> MakePrimaryStep(
    Ctld::JobInCtld* job, const std::vector<CranedId>& craned_ids) {
  auto primary_step = std::make_unique<Ctld::CommonStepInCtld>();
  auto craned_set =
      std::unordered_set<CranedId>{craned_ids.begin(), craned_ids.end()};

  primary_step->job = job;
  primary_step->type = crane::grpc::JobType::Batch;
  primary_step->job_id = job->JobId();
  primary_step->SetStepType(crane::grpc::StepType::PRIMARY);
  primary_step->SetStepId(Ctld::kPrimaryStepId);
  primary_step->SetStepDbId(Ctld::kPrimaryStepId);
  primary_step->SetExecutionNodes(craned_set);
  primary_step->SetConfiguringNodes(craned_set);
  primary_step->SetRunningNodes(craned_set);
  primary_step->SetStatus(crane::grpc::JobStatus::Configuring);
  primary_step->SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
  primary_step->SetPendingFinalExitCode(0U);

  return primary_step;
}

void SetupJobAllocation(Ctld::JobInCtld& job,
                        const std::vector<CranedId>& craned_ids) {
  job.SetCranedIds(std::vector<CranedId>{craned_ids});
  job.executing_craned_ids = {craned_ids.begin(), craned_ids.end()};
  ResourceV3 alloc_res;
  for (const auto& node : craned_ids) {
    crane::grpc::ResourceInNodeV3 proto_res;
    proto_res.set_cpu_count(1.0);
    proto_res.set_memory_bytes(1024ULL * 1024 * 1024);
    alloc_res.AddResourceInNode(node, ResourceInNodeV3{proto_res});
  }
  job.SetAllocatedRes(std::move(alloc_res));
}

}  // namespace

class StepToDSerializationTest : public ::testing::TestWithParam<bool> {};

TEST_P(StepToDSerializationTest, ForwardsExternalLauncherFlag) {
  Ctld::JobInCtld job{};
  job.SetJobId(100);
  SetupJobAllocation(job, {"node-a"});

  crane::grpc::StepToCtld submission;
  submission.set_job_id(job.JobId());
  submission.set_type(crane::grpc::JobType::Interactive);
  submission.set_node_num(1);
  submission.set_ntasks(1);
  submission.set_ntasks_per_node(1);
  if (GetParam()) submission.set_external_launcher(true);

  Ctld::CommonStepInCtld step{};
  step.job = &job;
  step.SetFieldsByStepToCtld(submission);
  step.SetStepId(1);
  step.SetCranedIds(job.CranedIds());
  step.SetAllocatedRes(job.AllocatedRes());
  step.craned_task_map["node-a"].insert(0);
  step.task_res_map[0] = job.AllocatedRes().At("node-a");

  EXPECT_EQ(step.external_launcher, GetParam());
  const auto step_to_d = step.GetStepToD("node-a");
  crane::grpc::StepToD received;
  ASSERT_TRUE(received.ParseFromString(step_to_d.SerializeAsString()));
  EXPECT_EQ(received.external_launcher(), GetParam());
}

TEST_P(StepToDSerializationTest, RecoversExternalLauncherFlag) {
  Ctld::JobInCtld job{};
  job.SetJobId(100);
  SetupJobAllocation(job, {"node-a"});

  crane::grpc::StepToCtld submission;
  submission.set_job_id(job.JobId());
  submission.set_type(crane::grpc::JobType::Interactive);
  submission.set_node_num(1);
  submission.set_ntasks(1);
  submission.set_ntasks_per_node(1);
  submission.set_external_launcher(GetParam());

  Ctld::CommonStepInCtld original{};
  original.SetFieldsByStepToCtld(submission);
  original.SetStepId(1);
  original.SetStepType(crane::grpc::StepType::COMMON);
  original.SetStatus(crane::grpc::JobStatus::Running);
  original.SetCranedIds(job.CranedIds());
  original.SetAllocatedRes(job.AllocatedRes());

  crane::grpc::StepInEmbeddedDb snapshot;
  *snapshot.mutable_step_to_ctld() = original.StepToCtld();
  *snapshot.mutable_runtime_attr() = original.RuntimeAttr();
  crane::grpc::StepInEmbeddedDb stored;
  ASSERT_TRUE(stored.ParseFromString(snapshot.SerializeAsString()));

  auto recovered = std::make_unique<Ctld::CommonStepInCtld>();
  recovered->RecoverFromDb(job, stored);
  EXPECT_EQ(recovered->external_launcher, GetParam());
  EXPECT_EQ(recovered->GetStepToD("node-a").external_launcher(), GetParam());
}

INSTANTIATE_TEST_SUITE_P(LauncherFlag, StepToDSerializationTest,
                         ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool>& info) {
                           return info.param ? "ExternalLauncher"
                                             : "RegularStep";
                         });

TEST(CtldTerminalDependencyTest,
     ZeroExitOomReleasesOnlyFailureAndAnyDependents) {
  const auto end = absl::FromUnixSeconds(100);
  for (auto type : {crane::grpc::AFTER_OK, crane::grpc::AFTER_NOT_OK,
                    crane::grpc::AFTER_ANY}) {
    Ctld::DependenciesInJob dependent;
    dependent.deps.emplace(42, std::pair{type, 0U});
    dependent.update(42, Ctld::TerminalDependencyEventTime(
                             type, crane::grpc::OutOfMemory, 0, end));
    EXPECT_EQ(dependent.is_met(end), type != crane::grpc::AFTER_OK);
    EXPECT_EQ(dependent.is_failed(), type == crane::grpc::AFTER_OK);
  }
}

TEST(CtldTerminalDependencyTest, SuccessRequiresCompletedStatusAndZeroExit) {
  const auto end = absl::FromUnixSeconds(100);
  const std::vector<std::tuple<crane::grpc::JobStatus, uint32_t, bool>> cases{
      {crane::grpc::Completed, 0, true},
      {crane::grpc::Completed, 1, false},
      {crane::grpc::Failed, 1, false},
      {crane::grpc::Failed, 0, false},
      {crane::grpc::Cancelled, 0, false},
      {crane::grpc::ExceedTimeLimit, 0, false},
      {crane::grpc::Deadline, 0, false},
      {crane::grpc::OutOfMemory, 137, false}};
  for (const auto& [status, code, success] : cases) {
    SCOPED_TRACE(crane::grpc::JobStatus_Name(status));
    EXPECT_EQ(Ctld::TerminalDependencyEventTime(crane::grpc::AFTER_OK, status,
                                                code, end),
              success ? end : absl::InfiniteFuture());
    EXPECT_EQ(Ctld::TerminalDependencyEventTime(crane::grpc::AFTER_NOT_OK,
                                                status, code, end),
              success ? absl::InfiniteFuture() : end);
    EXPECT_EQ(Ctld::TerminalDependencyEventTime(crane::grpc::AFTER_ANY, status,
                                                code, end),
              end);
  }
}

TEST(CtldAccountingTimeTest, TerminalReportIsClampedToStart) {
  const absl::Time start =
      absl::FromUnixSeconds(1'700'000'000) + absl::Milliseconds(900);

  Ctld::JobInCtld job;
  job.SetStartTime(start);
  job.SetEndTime(start - absl::Seconds(1));
  EXPECT_EQ(job.StartTime(), absl::FromUnixSeconds(1'700'000'000));
  EXPECT_EQ(job.EndTime(), job.StartTime());
  EXPECT_EQ(job.RuntimeAttr().start_time().nanos(), 0);
  EXPECT_EQ(job.RuntimeAttr().end_time().nanos(), 0);
}

TEST(CtldAccountingTimeTest, PendingCancellationAllowsZeroElapsedTime) {
  const absl::Time cancel_time =
      absl::FromUnixSeconds(1'700'000'000) + absl::Milliseconds(900);

  Ctld::JobInCtld job;
  job.SetStatus(crane::grpc::JobStatus::Cancelled);
  job.SetStartTime(cancel_time);
  job.SetEndTime(cancel_time);
  EXPECT_EQ(job.EndTime(), job.StartTime());

  Ctld::CommonStepInCtld step;
  step.SetStatus(crane::grpc::JobStatus::Cancelled);
  step.SetStartTime(cancel_time);
  step.SetEndTime(cancel_time);
  EXPECT_EQ(step.EndTime(), step.StartTime());
}

TEST(CtldDaemonStepTest, SerializesScheduledTaskNodeList) {
  Ctld::JobInCtld job;
  job.SetJobId(1);
  job.type = crane::grpc::Batch;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};
  SetupJobAllocation(job, craned_ids);
  job.SetTaskNodeList({{"node-a", 2}, {"node-b", 1}});

  Ctld::DaemonStepInCtld daemon_step;
  daemon_step.InitFromJob(job);
  const auto step_to_d = daemon_step.GetStepToD("node-a");

  EXPECT_EQ(std::vector<uint32_t>(step_to_d.task_node_list().begin(),
                                  step_to_d.task_node_list().end()),
            (std::vector<uint32_t>{0, 0, 1}));
}

TEST(CtldStepStateMachineTest,
     DaemonConfigureFailureCleansAndReturnsFailureAfterTerminalReports) {
  constexpr job_id_t kJobId = 42;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                    "node-a", TimestampAt(100), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_TRUE(context.craned_step_free_map.empty());

  result = daemon_step->StepStatusChange(crane::grpc::JobStatus::Failed, 7U,
                                         "configure failed", "node-b",
                                         TimestampAt(101), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_EQ(daemon_step->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(daemon_step->PendingFinalExitCode(), 7U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);

  result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                    "node-a", TimestampAt(102), &context);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(result->second, 7U);
  EXPECT_EQ(job.DaemonStep(), nullptr);
  EXPECT_TRUE(context.step_raw_ptrs.contains(daemon_step));
}

TEST(CtldStepStateMachineTest,
     DaemonCancelRequestedDuringConfiguringCleansAndReturnsCancelled) {
  constexpr job_id_t kJobId = 43;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetCancelRequested(true);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                    "node-a", TimestampAt(110), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_TRUE(context.craned_step_free_map.empty());

  result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                    "node-b", TimestampAt(111), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_EQ(daemon_step->PendingFinalStatus(),
            crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(daemon_step->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);

  result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                    "node-a", TimestampAt(112), &context);
  EXPECT_FALSE(result.has_value());

  result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                    "node-b", TimestampAt(113), &context);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(result->second, ExitCode::EC_TERMINATED);
  EXPECT_EQ(job.DaemonStep(), nullptr);
}

TEST(CtldStepStateMachineTest,
     DaemonTerminalBeforeCleanupIntentRemovesFinishedNode) {
  constexpr job_id_t kJobId = 45;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  auto daemon_step = MakeDaemonStep(&job, craned_ids);
  daemon_step->SetConfiguringNodes({});
  daemon_step->SetStatus(crane::grpc::JobStatus::Running);
  job.SetDaemonStep(std::move(daemon_step));

  auto* step = job.DaemonStep();
  Ctld::StepStatusChangeContext context;

  auto result =
      step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                             "node-a", TimestampAt(120), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_TRUE(step->RunningNodes().contains("node-a"));

  result = step->StepStatusChange(crane::grpc::JobStatus::Failed, 7U,
                                  "daemon failed", "node-a", TimestampAt(121),
                                  &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_FALSE(step->RunningNodes().contains("node-a"));
  EXPECT_TRUE(step->RunningNodes().contains("node-b"));

  result = step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                  "node-b", TimestampAt(122), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);

  result = step->StepStatusChange(crane::grpc::JobStatus::Failed, 0U, "",
                                  "node-b", TimestampAt(123), &context);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(result->second, 7U);
  EXPECT_EQ(job.DaemonStep(), nullptr);
}

TEST(CtldStepStateMachineTest,
     PrimaryStepCompletingWaitsForAllNodesAndThenReleasesStep) {
  constexpr job_id_t kJobId = 44;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  Ctld::StepStatusChangeContext context;
  auto* primary_step = job.PrimaryStep();

  auto result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                     "node-a", TimestampAt(200), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_TRUE(context.craned_step_exec_map.empty());

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                     "node-b", TimestampAt(201), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_EQ(job.Status(), crane::grpc::JobStatus::Running);
  ExpectStepExecRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepExecRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);
  EXPECT_TRUE(context.rn_step_raw_ptrs.contains(primary_step));
  EXPECT_TRUE(context.rn_job_raw_ptrs.contains(&job));

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-a", TimestampAt(202), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_FALSE(context.craned_step_free_map.contains("node-a"));

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-b", TimestampAt(203), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                     "node-a", TimestampAt(204), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(job.PrimaryStep(), nullptr);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                     "node-b", TimestampAt(205), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Completed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 0U);
  EXPECT_TRUE(context.step_raw_ptrs.contains(primary_step));
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest,
     PrimaryConfigureFailureCancelsReadyNodesAndFinishesAsFailed) {
  constexpr job_id_t kJobId = 45;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  Ctld::StepStatusChangeContext context;
  auto* primary_step = job.PrimaryStep();

  auto result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                     "node-a", TimestampAt(300), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Configuring);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed, 9U,
                                          "configure failed", "node-b",
                                          TimestampAt(301), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_EQ(primary_step->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(primary_step->PendingFinalExitCode(), 9U);
  ExpectStepCancelRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  EXPECT_TRUE(context.craned_step_free_map.empty());

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-a", TimestampAt(302), &context);
  EXPECT_FALSE(result.has_value());
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                     "node-a", TimestampAt(303), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 9U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest,
     PrimaryCancelDuringConfiguringPreservesCancelledFinalStatus) {
  constexpr job_id_t kJobId = 451;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetCancelRequested(true);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  Ctld::StepStatusChangeContext context;
  auto* primary_step = job.PrimaryStep();

  auto result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                     "node-a", TimestampAt(310), &context);
  EXPECT_FALSE(result.has_value());

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                     "node-b", TimestampAt(311), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->PendingFinalStatus(),
            crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(primary_step->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  EXPECT_TRUE(context.craned_step_exec_map.empty());
  ExpectStepCancelRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepCancelRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Completing,
                                          0U, "offline terminate ack", "node-a",
                                          TimestampAt(312), &context);
  EXPECT_FALSE(result.has_value());
  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Completing,
                                          0U, "offline terminate ack", "node-b",
                                          TimestampAt(313), &context);
  EXPECT_FALSE(result.has_value());

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                          "offline cleanup ack", "node-a",
                                          TimestampAt(314), &context);
  EXPECT_FALSE(result.has_value());
  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                          "offline cleanup ack", "node-b",
                                          TimestampAt(315), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(job.PrimaryStepExitCode(), ExitCode::EC_TERMINATED);
}

TEST(CtldStepStateMachineTest,
     PrimaryTerminalFailurePreservesFailureExitCodeAfterCleanup) {
  constexpr job_id_t kJobId = 46;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  Ctld::StepStatusChangeContext context;
  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::JobStatus::Running);

  auto result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-a", TimestampAt(400), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-b", TimestampAt(401), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                     "node-a", TimestampAt(402), &context);
  EXPECT_FALSE(result.has_value());

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed, 137U,
                                          "process failed", "node-b",
                                          TimestampAt(403), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 137U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest,
     PrimaryRunningTerminalFirstRequestsCleanupBeforeRelease) {
  constexpr job_id_t kJobId = 47;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed,
                                               42U, "terminal first", "node-a",
                                               TimestampAt(410), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_NE(job.PrimaryStep(), nullptr);
  EXPECT_EQ(primary_step->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(primary_step->PendingFinalExitCode(), 42U);
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed, 42U,
                                          "cleanup done", "node-a",
                                          TimestampAt(411), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 42U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest,
     PrimaryRunningRejectsNonCompletingNonTerminalStatus) {
  constexpr job_id_t kJobId = 55;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                     "node-a", TimestampAt(412), &context);

  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_FALSE(primary_step->PendingFinalStatus().has_value());
  EXPECT_TRUE(context.craned_step_free_map.empty());
  EXPECT_TRUE(context.rn_step_raw_ptrs.empty());
  EXPECT_NE(job.PrimaryStep(), nullptr);
}

TEST(CtldStepStateMachineTest,
     PrimaryRunningTerminalFirstWaitsForOtherNodesBeforeCleanup) {
  constexpr job_id_t kJobId = 48;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed,
                                               7U, "terminal first", "node-a",
                                               TimestampAt(420), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(context.craned_step_free_map.empty());
  EXPECT_NE(job.PrimaryStep(), nullptr);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-b", TimestampAt(421), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                     "node-b", TimestampAt(422), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 7U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest,
     PrimaryAllNodesCompletingThenTerminalReleasesAfterCleanupIntent) {
  constexpr job_id_t kJobId = 49;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto result = primary_step->StepStatusChange(
      crane::grpc::JobStatus::Completing, 1U, "synthetic", "node-a",
      TimestampAt(430), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_NE(job.PrimaryStep(), nullptr);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Completing,
                                          2U, "synthetic", "node-b",
                                          TimestampAt(431), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, Ctld::kPrimaryStepId);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed, 1U,
                                          "cleanup done", "node-a",
                                          TimestampAt(432), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_NE(job.PrimaryStep(), nullptr);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed, 2U,
                                          "cleanup done", "node-b",
                                          TimestampAt(433), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 1U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest,
     PendingExecuteRpcFailureSurvivesTerminationStatus) {
  constexpr job_id_t kJobId = 60;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::Running);
  ASSERT_TRUE(primary_step->SetPendingFinalResultIfUnset(crane::grpc::Failed,
                                                         ExitCode::EC_RPC_ERR));

  Ctld::StepStatusChangeContext context;
  auto result = primary_step->StepStatusChange(
      crane::grpc::Completing, ExitCode::EC_RPC_ERR, "execute rpc failed",
      "node-a", TimestampAt(450), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);

  result = primary_step->StepStatusChange(crane::grpc::Cancelled,
                                          ExitCode::EC_TERMINATED, "terminated",
                                          "node-a", TimestampAt(451), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), ExitCode::EC_RPC_ERR);
}

TEST(CtldStepStateMachineTest,
     PrimaryConfiguringSyntheticCompletingDoesNotStartExecution) {
  constexpr job_id_t kJobId = 50;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::JobType::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  Ctld::StepStatusChangeContext context;
  auto result = primary_step->StepStatusChange(
      crane::grpc::JobStatus::Completing, 3U, "synthetic", "node-a",
      TimestampAt(440), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_TRUE(context.craned_step_exec_map.empty());
  ExpectStepFreeRequested(context, "node-a", kJobId, Ctld::kPrimaryStepId);

  result = primary_step->StepStatusChange(crane::grpc::JobStatus::Failed, 3U,
                                          "cleanup done", "node-a",
                                          TimestampAt(441), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 3U);
}

// --- ShouldRequeue tests ---

TEST(StepExitStatusTest, RetainsHighestProcessStatusAcrossRecovery) {
  Ctld::JobInCtld job;
  crane::grpc::JobToCtld request;
  request.add_gids(0);
  job.SetFieldsByJobToCtld(request);
  EXPECT_EQ(job.RuntimeAttr().max_step_wait_status(), 0U);
  EXPECT_TRUE(job.RecordStepExitStatus(crane::grpc::Failed, 256 + 15));
  EXPECT_TRUE(job.RecordStepExitStatus(crane::grpc::Failed, 7));
  EXPECT_FALSE(job.RecordStepExitStatus(crane::grpc::Failed, 2));
  Ctld::JobInCtld recovered;
  recovered.SetFieldsByRuntimeAttrOfJob(job.RuntimeAttr());
  EXPECT_EQ(recovered.RuntimeAttr().max_step_wait_status(), 7U << 8);
  EXPECT_TRUE(recovered.RecordStepExitStatus(crane::grpc::Failed,
                                             ExitCode::EC_RPC_ERR));
  EXPECT_FALSE(recovered.RuntimeAttr().has_max_step_wait_status());
  EXPECT_FALSE(recovered.RecordStepExitStatus(crane::grpc::Completed, 0));
}

TEST(JobInfoTest, RequeueKeepsLicenseAlternativesAndClearsGrants) {
  crane::grpc::JobToCtld submission;
  submission.add_gids(0);
  submission.set_is_licenses_or(true);
  auto* first = submission.add_licenses_count();
  first->set_key("z");
  first->set_count(2);
  auto* second = submission.add_licenses_count();
  second->set_key("a");
  second->set_count(1);
  Ctld::JobInCtld job{};
  job.SetFieldsByJobToCtld(submission);

  job.SetActualLicenses({{"a", 1}});
  crane::grpc::JobInfo running;
  job.SetFieldsOfJobInfo(&running);
  ASSERT_EQ(running.licenses_count_size(), 1);
  EXPECT_EQ(running.licenses_count().at("a"), 1U);
  job.ResetForRequeue();
  crane::grpc::JobInfo pending;
  job.SetFieldsOfJobInfo(&pending);
  const auto& request = pending.requested_licenses();
  ASSERT_EQ(request.entries_size(), 2);
  EXPECT_TRUE(request.any_of());
  EXPECT_EQ(request.entries(0).key(), "z");
  EXPECT_EQ(request.entries(0).count(), 2U);
  EXPECT_EQ(request.entries(1).key(), "a");
  EXPECT_EQ(request.entries(1).count(), 1U);
  EXPECT_TRUE(pending.licenses_count().empty());
  EXPECT_TRUE(job.licenses_count.empty());
}

TEST(JobInfoTest, MemoryPerCpuReflectsEffectiveTaskRequest) {
  constexpr uint64_t gib = 1ULL << 30;
  Ctld::JobInCtld job{};
  crane::grpc::JobToCtld request;
  request.add_gids(0);
  request.set_cpus_per_task(2);
  request.set_mem_per_cpu(8 * gib);
  job.SetFieldsByJobToCtld(request);
  job.SetMemoryPerCpu(request.mem_per_cpu(), 4 * gib);
  crane::grpc::JobInfo info;
  job.SetFieldsOfJobInfo(&info);
  ASSERT_TRUE(info.has_memory_per_cpu());
  EXPECT_EQ(info.memory_per_cpu(), 4 * gib);
  EXPECT_EQ(job.req_task_res_view.GetMemoryBytes(), 8 * gib);
  EXPECT_EQ(job.JobToCtld().mem_per_cpu(), 8 * gib);
}

TEST(StepExitStatusTest, SyntheticFailureHasNoProcessExitStatus) {
  Ctld::JobInCtld job;
  crane::grpc::JobToCtld request;
  request.add_gids(0);
  job.SetFieldsByJobToCtld(request);
  EXPECT_FALSE(job.RecordStepExitStatus(crane::grpc::Completed, 0));
  ASSERT_TRUE(job.RuntimeAttr().has_max_step_wait_status());
  EXPECT_EQ(job.RuntimeAttr().max_step_wait_status(), 0U);
  EXPECT_TRUE(job.RecordStepExitStatus(crane::grpc::Failed, 0));
  EXPECT_FALSE(job.RuntimeAttr().has_max_step_wait_status());
}

TEST(ShouldRequeueTest, EligibilityUsesClusterDefaultAndSubmissionFlags) {
  const bool old_default = g_config.CtldConf.JobRequeue;
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  for (bool policy : {false, true}) {
    g_config.CtldConf.JobRequeue = policy;
    for (bool enabled : {false, true}) {
      job.requeue_if_failed = enabled;
      for (bool disabled : {false, true}) {
        job.MutableJobToCtld()->set_no_requeue(disabled);
        EXPECT_EQ(job.RequeueEligible(), !disabled && (enabled || policy));
      }
    }
  }
  g_config.CtldConf.JobRequeue = old_default;
}

TEST(ShouldRequeueTest, InteractiveJobNeverRequeues) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Interactive;
  job.SetRequeueRequested(true);
  EXPECT_FALSE(job.ShouldRequeue());
}

TEST(ShouldRequeueTest, BatchRequeueRequestedAlwaysRequeues) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetRequeueRequested(true);
  job.SetStatus(crane::grpc::Completed);
  EXPECT_TRUE(job.ShouldRequeue());
}

TEST(ShouldRequeueTest, NoRequeueFlagPreventsRequeue) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.MutableJobToCtld()->set_no_requeue(true);
  job.SetExitCode(ExitCode::EC_CRANED_DOWN);
  EXPECT_FALSE(job.ShouldRequeue());
}

TEST(ShouldRequeueTest, SystemFailureRequeuesWithoutRequeueFlag) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.requeue_if_failed = false;
  job.SetExitCode(ExitCode::EC_CRANED_DOWN);
  EXPECT_TRUE(job.ShouldRequeue());

  job.SetExitCode(ExitCode::EC_RPC_ERR);
  EXPECT_TRUE(job.ShouldRequeue());
}

TEST(ShouldRequeueTest, RequeueIfFailedOnlyForNonSuccessNonCancel) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.requeue_if_failed = true;

  job.SetStatus(crane::grpc::Failed);
  job.SetExitCode(1U);
  EXPECT_TRUE(job.ShouldRequeue());

  job.SetStatus(crane::grpc::Completed);
  EXPECT_FALSE(job.ShouldRequeue());

  job.SetStatus(crane::grpc::Cancelled);
  EXPECT_FALSE(job.ShouldRequeue());
}

TEST(ShouldRequeueTest, NoRequeueByDefault) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.requeue_if_failed = false;
  job.SetStatus(crane::grpc::Failed);
  job.SetExitCode(1U);
  EXPECT_FALSE(job.ShouldRequeue());
}

// --- ResetForRequeue tests ---

TEST(ResetForRequeueTest, IncrementsCountAndResetsState) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(100);
  job.SetStatus(crane::grpc::Failed);
  job.SetExitCode(1U);
  job.SetRequeueRequested(true);
  job.SetCancelRequested(true);

  auto daemon = MakeDaemonStep(&job, {"node-a"});
  job.SetDaemonStep(std::move(daemon));
  auto primary = MakePrimaryStep(&job, {"node-a"});
  job.SetPrimaryStep(std::move(primary));

  EXPECT_EQ(job.RequeueCount(), 0);

  job.ResetForRequeue();

  EXPECT_EQ(job.RequeueCount(), 1);
  EXPECT_EQ(job.Status(), crane::grpc::Pending);
  EXPECT_EQ(job.ExitCode(), 0U);
  EXPECT_FALSE(job.RequeueRequested());
  EXPECT_FALSE(job.CancelRequested());
  EXPECT_EQ(job.DaemonStep(), nullptr);
  EXPECT_EQ(job.PrimaryStep(), nullptr);

  job.ResetForRequeue();
  EXPECT_EQ(job.RequeueCount(), 2);
}

// --- Daemon AllNodesCompleting tests ---

TEST(CtldStepStateMachineTest, DaemonAllNodesCompletingTriggersCleanup) {
  constexpr job_id_t kJobId = 50;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                    "node-a", TimestampAt(500), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(context.craned_step_free_map.empty());

  result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                    "node-b", TimestampAt(501), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest, DaemonPartialCompletingDoesNotTriggerCleanup) {
  constexpr job_id_t kJobId = 51;
  const std::vector<CranedId> craned_ids{"node-a", "node-b", "node-c"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                    "node-a", TimestampAt(510), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(context.craned_step_free_map.empty());

  result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                    "node-b", TimestampAt(511), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(context.craned_step_free_map.empty());
}

TEST(CtldStepStateMachineTest, DaemonIgnoresCompletingFromNonExecutionNode) {
  constexpr job_id_t kJobId = 56;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                    "node-foreign", TimestampAt(512), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(context.craned_step_free_map.empty());
  EXPECT_TRUE(context.rn_step_raw_ptrs.empty());

  daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                "node-a", TimestampAt(513), &context);
  daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                "node-b", TimestampAt(514), &context);
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);
}

TEST(CtldStepStateMachineTest, CommonIgnoresStatusFromNonExecutionNode) {
  constexpr job_id_t kJobId = 57;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));
  job.PrimaryStep()->SetConfiguringNodes({});
  job.PrimaryStep()->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto* primary_step = job.PrimaryStep();
  auto result = primary_step->StepStatusChange(
      crane::grpc::JobStatus::Failed, 99U, "foreign status", "node-foreign",
      TimestampAt(515), &context);

  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_FALSE(primary_step->PendingFinalStatus().has_value());
  EXPECT_EQ(primary_step->RunningNodes(),
            std::unordered_set<CranedId>{"node-a"});
  EXPECT_TRUE(context.craned_step_free_map.empty());
  EXPECT_TRUE(context.rn_step_raw_ptrs.empty());
}

TEST(CtldStepStateMachineTest,
     DaemonRunningRejectsNonCompletingNonTerminalStatus) {
  constexpr job_id_t kJobId = 55;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();
  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                    "node-a", TimestampAt(511), &context);

  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_FALSE(daemon_step->PendingFinalStatus().has_value());
  EXPECT_TRUE(context.craned_step_free_map.empty());
  EXPECT_TRUE(context.rn_step_raw_ptrs.empty());
}

TEST(CtldStepStateMachineTest,
     DaemonRunningTerminalFirstRequestsCleanupBeforeRelease) {
  constexpr job_id_t kJobId = 54;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Failed);
  job.SetPrimaryStepExitCode(ExitCode::EC_CRANED_DOWN);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_CRANED_DOWN,
      "terminal first", "node-a", TimestampAt(512), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_FALSE(daemon_step->RunningNodes().contains("node-a"));
  EXPECT_NE(job.DaemonStep(), nullptr);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);

  result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_CRANED_DOWN, "cleanup done",
      "node-a", TimestampAt(513), &context);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(result->second, ExitCode::EC_CRANED_DOWN);
  EXPECT_EQ(job.DaemonStep(), nullptr);
}

TEST(CtldStepStateMachineTest, RetainsDaemonCheckpointUntilLastPeerFinishes) {
  for (bool daemon_archived : {false, true}) {
    SCOPED_TRACE(::testing::Message()
                 << "first Mongo step insert succeeded=" << daemon_archived);
    Ctld::JobInCtld job{};
    job.type = crane::grpc::Batch;
    job.SetJobId(54);
    job.SetStatus(crane::grpc::Running);
    job.SetPrimaryStepStatus(crane::grpc::Failed);
    job.SetPrimaryStepExitCode(7);
    job.SetDaemonStep(MakeDaemonStep(&job, {"node-a"}));
    auto* daemon = job.DaemonStep();
    daemon->SetStepDbId(21);
    daemon->SetStatus(crane::grpc::Completing);
    auto peer = std::make_unique<Ctld::CommonStepInCtld>();
    peer->type = crane::grpc::Interactive;
    peer->job_id = job.JobId();
    peer->SetStepType(crane::grpc::COMMON);
    peer->SetStepId(2);
    peer->SetStepDbId(22);
    peer->SetExecutionNodes({"node-a"});
    peer->SetRunningNodes({"node-a"});
    peer->SetPendingFinalStatus(crane::grpc::Invalid);
    peer->SetStatus(crane::grpc::Completing);
    job.AddStep(std::move(peer));

    {
      Ctld::StepStatusChangeContext batch;
      EXPECT_FALSE(daemon->StepStatusChange(
          crane::grpc::Completed, 0, "", "node-a", TimestampAt(100), &batch));
      ASSERT_TRUE(batch.step_raw_ptrs.contains(daemon));
      EXPECT_TRUE(batch.FinishStepArchive(daemon_archived, true).empty());
    }
    Ctld::StepStatusChangeContext last_batch;
    const auto result = job.GetStep(2)->StepStatusChange(
        crane::grpc::Completed, 0, "", "node-a", TimestampAt(101), &last_batch);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->first, crane::grpc::Failed);
    EXPECT_EQ(result->second, 7U);
    last_batch.job_raw_ptrs.insert(&job);
    ASSERT_FALSE(last_batch.step_raw_ptrs.contains(daemon));
    EXPECT_TRUE(last_batch.FinishStepArchive(true, false).empty());
    auto ids = last_batch.FinishStepArchive(true, true);
    std::ranges::sort(ids);
    if (daemon_archived)
      EXPECT_EQ(ids, (std::vector<Ctld::step_db_id_t>{21, 22}));
    else
      EXPECT_EQ(ids, (std::vector<Ctld::step_db_id_t>{22}));
  }
}

// --- Primary finished but daemon still pending ---

TEST(CtldStepStateMachineTest,
     PrimaryFinishedDoesNotFinishJobWhenDaemonStillRunning) {
  constexpr job_id_t kJobId = 52;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStep(MakePrimaryStep(&job, craned_ids));

  auto* primary_step = job.PrimaryStep();
  primary_step->SetConfiguringNodes({});
  primary_step->SetStatus(crane::grpc::JobStatus::Running);

  Ctld::StepStatusChangeContext context;

  auto result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                     "node-a", TimestampAt(520), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);

  result =
      primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                     "node-a", TimestampAt(521), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Completed);
  EXPECT_EQ(job.PrimaryStepExitCode(), 0U);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_TRUE(context.rn_step_raw_ptrs.contains(job.DaemonStep()));

  EXPECT_NE(job.DaemonStep(), nullptr);
}

TEST(CtldStepStateMachineTest,
     DaemonCleanupRequestFromPrimaryFinishIsIdempotent) {
  constexpr job_id_t kJobId = 53;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Failed);
  job.SetPrimaryStepExitCode(ExitCode::EC_CRANED_DOWN);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetConfiguringNodes({});
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);

  auto* daemon_step = job.DaemonStep();

  Ctld::StepStatusChangeContext first_context;
  daemon_step->RequestCleanupFromPrimaryFinish(&first_context);
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(first_context, "node-a", kJobId, kDaemonStepId);
  EXPECT_TRUE(first_context.rn_step_raw_ptrs.contains(daemon_step));

  Ctld::StepStatusChangeContext second_context;
  daemon_step->RequestCleanupFromPrimaryFinish(&second_context);
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_TRUE(second_context.craned_step_free_map.empty());
  EXPECT_TRUE(second_context.rn_step_raw_ptrs.empty());

  Ctld::StepStatusChangeContext terminal_context;
  auto result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Completed, 0U, "", "node-a", TimestampAt(530),
      &terminal_context);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(result->second, ExitCode::EC_CRANED_DOWN);
  EXPECT_EQ(job.DaemonStep(), nullptr);
}

// --- Tests requiring EmbeddedDbClient (daemon Configuring→Running path) ---

class StepLifecycleTest : public ::testing::Test {
 protected:
  void SetUp() override {
    tmp_dir_ = std::filesystem::temp_directory_path() /
               ("crane_test_" + std::to_string(::getpid()));
    std::filesystem::create_directories(tmp_dir_);
    g_config.CraneEmbeddedDbBackend = "Unqlite";
    g_embedded_db_client = Ctld::MakeEmbeddedDbClient("Unqlite");
    ASSERT_TRUE(g_embedded_db_client->Init(tmp_dir_.string()));
  }
  void TearDown() override {
    g_config.JobLifecycleHook.CranectldPrologs.clear();
    g_embedded_db_client.reset();
    std::filesystem::remove_all(tmp_dir_);
  }
  std::filesystem::path tmp_dir_;
};

TEST_F(StepLifecycleTest, DaemonNormalConfigureToRunningCreatesPrimaryStep) {
  constexpr job_id_t kJobId = 60;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({job.DaemonStep()}));

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();

  auto result =
      daemon_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                    "node-a", TimestampAt(600), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_NE(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStep()->StepType(), crane::grpc::StepType::PRIMARY);
  EXPECT_FALSE(context.craned_step_alloc_map.empty());
}

TEST_F(StepLifecycleTest, DaemonAcceptsInternalCtldPrologStatus) {
  constexpr job_id_t kJobId = 62;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetCtldPrologPending(true);
  g_config.JobLifecycleHook.CranectldPrologs = {"echo"};
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({job.DaemonStep()}));

  Ctld::StepStatusChangeContext context;
  auto* daemon_step = job.DaemonStep();
  daemon_step->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                "node-a", TimestampAt(610), &context);
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Configuring);

  auto result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Running, 0U, "", kCtldPrologInternalNodeIndex,
      TimestampAt(611), &context);
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_NE(job.PrimaryStep(), nullptr);
}

TEST_F(StepLifecycleTest, ZeroExitOomSurvivesPrimaryAndDaemonCompletion) {
  constexpr job_id_t kJobId = 63;
  const std::vector<CranedId> craned_ids{"node-a"};
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({job.DaemonStep()}));

  Ctld::StepStatusChangeContext ctx;
  auto* daemon = job.DaemonStep();
  daemon->StepStatusChange(crane::grpc::Running, 0, "", "node-a",
                           TimestampAt(700), &ctx);
  auto* primary = job.PrimaryStep();
  ASSERT_NE(primary, nullptr);
  primary->StepStatusChange(crane::grpc::Starting, 0, "", "node-a",
                            TimestampAt(701), &ctx);
  primary->StepStatusChange(crane::grpc::Completing, 0, "OOM notification",
                            "node-a", TimestampAt(702), &ctx);
  primary->StepStatusChange(crane::grpc::OutOfMemory, 0, "OOM notification",
                            "node-a", TimestampAt(703), &ctx);
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::OutOfMemory);
  EXPECT_EQ(job.PrimaryStepExitCode(), 0);
  ASSERT_EQ(daemon->Status(), crane::grpc::Completing);

  auto result = daemon->StepStatusChange(crane::grpc::Completed, 0, "",
                                         "node-a", TimestampAt(704), &ctx);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::OutOfMemory);
  EXPECT_EQ(result->second, 0);
  EXPECT_EQ(job.DaemonStep(), nullptr);
}

TEST_F(StepLifecycleTest, FullJobLifecycleDaemonAndPrimary) {
  constexpr job_id_t kJobId = 61;
  const std::vector<CranedId> craned_ids{"node-a"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({job.DaemonStep()}));

  // Phase 1: Daemon Configuring → Running (creates primary step)
  {
    Ctld::StepStatusChangeContext ctx;
    auto result = job.DaemonStep()->StepStatusChange(
        crane::grpc::JobStatus::Running, 0U, "", "node-a", TimestampAt(700),
        &ctx);
    ASSERT_FALSE(result.has_value());
    ASSERT_NE(job.PrimaryStep(), nullptr);
  }

  auto* daemon_step = job.DaemonStep();
  auto* primary_step = job.PrimaryStep();

  // Phase 2: Primary Configuring → Running
  {
    Ctld::StepStatusChangeContext ctx;
    auto result =
        primary_step->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                       "node-a", TimestampAt(701), &ctx);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Running);
    ExpectStepExecRequested(ctx, "node-a", kJobId, Ctld::kPrimaryStepId);
  }

  // Phase 3: Primary Completing → Terminal
  {
    Ctld::StepStatusChangeContext ctx;
    auto result =
        primary_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                       "", "node-a", TimestampAt(702), &ctx);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(primary_step->Status(), crane::grpc::JobStatus::Completing);

    result =
        primary_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                       "", "node-a", TimestampAt(703), &ctx);
    EXPECT_FALSE(result.has_value());
    EXPECT_EQ(job.PrimaryStep(), nullptr);
    EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Completed);
    ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);
    EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  }

  // Phase 4: Daemon Terminal → Job finished
  {
    Ctld::StepStatusChangeContext ctx;
    auto result =
        daemon_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-a", TimestampAt(705), &ctx);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->first, crane::grpc::JobStatus::Completed);
    EXPECT_EQ(result->second, 0U);
    EXPECT_EQ(job.DaemonStep(), nullptr);
    EXPECT_TRUE(job.StateReason().empty());
  }
}

TEST_F(StepLifecycleTest,
       PrimaryStartupFailureReasonPropagatesAndSurvivesDaemon) {
  constexpr job_id_t kJobId = 64;
  const std::vector<CranedId> craned_ids{"node-a"};
  const std::string startup_reason =
      "Failed to change working directory '/missing/dir': No such file or "
      "directory";

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Configuring);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({job.DaemonStep()}));

  Ctld::StepStatusChangeContext ctx;
  auto* daemon = job.DaemonStep();
  ASSERT_FALSE(daemon
                   ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                      "node-a", TimestampAt(800), &ctx)
                   .has_value());
  auto* primary = job.PrimaryStep();
  ASSERT_NE(primary, nullptr);
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                      "node-a", TimestampAt(801), &ctx)
                   .has_value());
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                      ExitCode::EC_SPAWN_FAILED, startup_reason,
                                      "node-a", TimestampAt(802), &ctx)
                   .has_value());
  // Even while Completing, live JobInfo / StepInfo already exposes the reason.
  crane::grpc::JobInfo live_info;
  job.SetFieldsOfJobInfo(&live_info);
  EXPECT_EQ(live_info.state_reason(), startup_reason);
  crane::grpc::StepInfo live_step_info;
  primary->SetFieldsOfStepInfo(&live_step_info);
  EXPECT_EQ(live_step_info.state_reason(), startup_reason);

  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Failed,
                                      ExitCode::EC_SPAWN_FAILED, startup_reason,
                                      "node-a", TimestampAt(803), &ctx)
                   .has_value());
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.PrimaryStepExitCode(), ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(job.PrimaryStepStateReason(), startup_reason);

  auto result = daemon->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                         "", "node-a", TimestampAt(804), &ctx);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(result->first, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(result->second, ExitCode::EC_SPAWN_FAILED);
  job.SetStatus(result->first);
  job.SetExitCode(result->second);
  EXPECT_EQ(job.StateReason(), startup_reason);

  crane::grpc::JobInfo final_info;
  job.SetFieldsOfJobInfo(&final_info);
  EXPECT_EQ(final_info.status(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(final_info.exit_code(), ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(final_info.state_reason(), startup_reason);
  crane::grpc::StepInfo final_step_info;
  primary->SetFieldsOfStepInfo(&final_step_info);
  EXPECT_EQ(final_step_info.state_reason(), startup_reason);

  // Requeue resets state_reason and primary_step_state_reason.
  job.ResetForRequeue();
  EXPECT_TRUE(job.StateReason().empty());
  EXPECT_TRUE(job.PrimaryStepStateReason().empty());
}

TEST_F(StepLifecycleTest, MultiNodeFailureReasonsAggregateDeterministically) {
  constexpr job_id_t kJobId = 65;
  const std::vector<CranedId> craned_ids{"crnd1", "crnd2"};

  // Case 1: two nodes report distinct reasons in reverse order.
  {
    Ctld::JobInCtld job;
    job.type = crane::grpc::Interactive;
    job.SetJobId(kJobId);
    job.SetStatus(crane::grpc::JobStatus::Running);
    job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
    job.time_limit = absl::Hours(1);
    SetupJobAllocation(job, craned_ids);
    job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
    job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
    auto primary = MakePrimaryStep(&job, craned_ids);
    auto* primary_ptr = primary.get();
    job.SetPrimaryStep(std::move(primary));

    Ctld::StepStatusChangeContext ctx;
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                  "crnd1", TimestampAt(900), &ctx);
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                  "crnd2", TimestampAt(900), &ctx);
    primary_ptr->StepStatusChange(
        crane::grpc::JobStatus::Completing, ExitCode::EC_SPAWN_FAILED,
        "Failed to open output file '/tmp/missing2/out': No such file", "crnd2",
        TimestampAt(901), &ctx);
    primary_ptr->StepStatusChange(
        crane::grpc::JobStatus::Completing, ExitCode::EC_SPAWN_FAILED,
        "Failed to change working directory '/missing1': No such file", "crnd1",
        TimestampAt(901), &ctx);
    primary_ptr->StepStatusChange(
        crane::grpc::JobStatus::Failed, ExitCode::EC_SPAWN_FAILED,
        "Failed to open output file '/tmp/missing2/out': No such file", "crnd2",
        TimestampAt(902), &ctx);
    primary_ptr->StepStatusChange(
        crane::grpc::JobStatus::Failed, ExitCode::EC_SPAWN_FAILED,
        "Failed to change working directory '/missing1': No such file", "crnd1",
        TimestampAt(902), &ctx);

    EXPECT_EQ(
        job.PrimaryStepStateReason(),
        "crnd1: Failed to change working directory '/missing1': No such file; "
        "crnd2: Failed to open output file '/tmp/missing2/out': No such file");
  }

  // Case 2: two nodes report the exact same reason -> grouped hostlist.
  {
    Ctld::JobInCtld job;
    job.type = crane::grpc::Container;
    job.SetJobId(kJobId + 1);
    job.SetStatus(crane::grpc::JobStatus::Running);
    job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
    job.time_limit = absl::Hours(1);
    SetupJobAllocation(job, craned_ids);
    job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
    job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
    auto primary = MakePrimaryStep(&job, craned_ids);
    auto* primary_ptr = primary.get();
    job.SetPrimaryStep(std::move(primary));

    Ctld::StepStatusChangeContext ctx;
    const std::string same_reason =
        "Failed to pull container image 'missing:v1': image or tag not found";
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                  "crnd1", TimestampAt(910), &ctx);
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                  "crnd2", TimestampAt(910), &ctx);
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Completing,
                                  ExitCode::EC_FILE_NOT_FOUND, same_reason,
                                  "crnd2", TimestampAt(911), &ctx);
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Completing,
                                  ExitCode::EC_FILE_NOT_FOUND, same_reason,
                                  "crnd1", TimestampAt(911), &ctx);
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Failed,
                                  ExitCode::EC_FILE_NOT_FOUND, same_reason,
                                  "crnd2", TimestampAt(912), &ctx);
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Failed,
                                  ExitCode::EC_FILE_NOT_FOUND, same_reason,
                                  "crnd1", TimestampAt(912), &ctx);

    EXPECT_EQ(job.PrimaryStepStateReason(), "crnd[1-2]: " + same_reason);
  }
}

TEST_F(StepLifecycleTest, RecoveryPreservesStateReasonAndHandlesLegacyRecords) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(67);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, {"node-a"});

  // New embedded DB records with state_reason recover cleanly.
  crane::grpc::StepInEmbeddedDb primary_rec;
  primary_rec.mutable_runtime_attr()->set_step_type(crane::grpc::PRIMARY);
  primary_rec.mutable_runtime_attr()->set_status(
      crane::grpc::JobStatus::Failed);
  primary_rec.mutable_runtime_attr()->set_exit_code(ExitCode::EC_SPAWN_FAILED);
  primary_rec.mutable_runtime_attr()->set_state_reason(
      "Failed to open output file '/bad/out': No such file or directory");
  primary_rec.mutable_runtime_attr()->mutable_end_time()->set_seconds(1000);

  crane::grpc::StepInEmbeddedDb daemon_rec;
  daemon_rec.mutable_runtime_attr()->set_step_type(crane::grpc::DAEMON);
  daemon_rec.mutable_runtime_attr()->set_status(
      crane::grpc::JobStatus::Completed);
  daemon_rec.mutable_runtime_attr()->set_exit_code(0);
  daemon_rec.mutable_runtime_attr()->mutable_end_time()->set_seconds(1001);

  EXPECT_TRUE(job.RecoverTerminalStepOutcomes({primary_rec, daemon_rec}));
  EXPECT_EQ(job.Status(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(job.ExitCode(), ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(job.StateReason(),
            "Failed to open output file '/bad/out': No such file or directory");

  // Legacy records without state_reason fields recover with empty reason.
  Ctld::JobInCtld legacy_job;
  legacy_job.type = crane::grpc::Batch;
  legacy_job.SetJobId(68);
  legacy_job.SetStatus(crane::grpc::JobStatus::Running);
  legacy_job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  legacy_job.time_limit = absl::Hours(1);
  SetupJobAllocation(legacy_job, {"node-a"});

  crane::grpc::StepInEmbeddedDb legacy_primary;
  legacy_primary.mutable_runtime_attr()->set_step_type(crane::grpc::PRIMARY);
  legacy_primary.mutable_runtime_attr()->set_status(
      crane::grpc::JobStatus::Failed);
  legacy_primary.mutable_runtime_attr()->set_exit_code(
      ExitCode::EC_SPAWN_FAILED);
  legacy_primary.mutable_runtime_attr()->mutable_end_time()->set_seconds(1000);

  EXPECT_TRUE(
      legacy_job.RecoverTerminalStepOutcomes({legacy_primary, daemon_rec}));
  EXPECT_EQ(legacy_job.Status(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(legacy_job.ExitCode(), ExitCode::EC_SPAWN_FAILED);
  EXPECT_TRUE(legacy_job.StateReason().empty());
}

TEST_F(StepLifecycleTest, MultiNodeLargeScaleLazyAggregationAndRecovery) {
  constexpr job_id_t kJobId = 69;
  constexpr size_t kNodeCount = 256;
  std::vector<CranedId> craned_ids;
  craned_ids.reserve(kNodeCount);
  for (size_t i = 1; i <= kNodeCount; ++i) {
    craned_ids.push_back(fmt::format("node{:03d}", i));
  }

  Ctld::JobInCtld job;
  job.type = crane::grpc::Interactive;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  auto primary = MakePrimaryStep(&job, craned_ids);
  auto* primary_ptr = primary.get();
  job.SetPrimaryStep(std::move(primary));

  Ctld::StepStatusChangeContext ctx;
  for (const auto& node : craned_ids) {
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                  node, TimestampAt(1100), &ctx);
  }
  // Report Completing in reverse order with 3 distinct reasons + duplicates.
  for (size_t i = kNodeCount; i >= 1; --i) {
    const std::string& node = craned_ids[i - 1];
    std::string reason =
        (i % 3 == 0)
            ? "Failed to pull container image 'example/a:v1': image or tag not "
              "found"
        : (i % 3 == 1)
            ? "Failed to change working directory '/missing/path': No "
              "such file"
            : "Failed to open output file '/missing/out': Permission "
              "denied";
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Completing,
                                  ExitCode::EC_SPAWN_FAILED, reason, node,
                                  TimestampAt(1101), &ctx);
  }

  // Simulate recovery from an intermediate Completing snapshot where
  // pending_final_reason was deferred while pending_final_node_reasons holds
  // all per-node entries.
  crane::grpc::StepInEmbeddedDb mid_snapshot;
  *mid_snapshot.mutable_step_to_ctld() = primary_ptr->StepToCtld();
  *mid_snapshot.mutable_runtime_attr() = primary_ptr->RuntimeAttr();
  EXPECT_TRUE(mid_snapshot.runtime_attr().pending_final_reason().empty());
  EXPECT_EQ(mid_snapshot.runtime_attr().pending_final_node_reasons_size(),
            static_cast<int>(kNodeCount));

  Ctld::CommonStepInCtld recovered_mid;
  recovered_mid.RecoverFromDb(job, mid_snapshot);
  const std::string recovered_reason = recovered_mid.PendingFinalReason();
  EXPECT_FALSE(recovered_reason.empty());
  EXPECT_LE(recovered_reason.size(), util::kMaxStateReasonLength);
  EXPECT_NE(recovered_reason.find("more"), std::string::npos)
      << recovered_reason;

  // Report terminal Failed for all nodes in reverse order; lazy aggregation
  // materializes deterministically on finalization.
  for (size_t i = kNodeCount; i >= 1; --i) {
    const std::string& node = craned_ids[i - 1];
    std::string reason =
        (i % 3 == 0)
            ? "Failed to pull container image 'example/a:v1': image or tag not "
              "found"
        : (i % 3 == 1)
            ? "Failed to change working directory '/missing/path': No "
              "such file"
            : "Failed to open output file '/missing/out': Permission "
              "denied";
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Failed,
                                  ExitCode::EC_SPAWN_FAILED, reason, node,
                                  TimestampAt(1102), &ctx);
  }

  EXPECT_EQ(job.PrimaryStepStateReason(), recovered_reason);
  EXPECT_LE(job.PrimaryStepStateReason().size(), util::kMaxStateReasonLength);
}

TEST_F(StepLifecycleTest,
       MultiRecoveryRebuildsPendingReasonFromSavedNodeTable) {
  constexpr job_id_t kJobId = 70;
  const std::vector<CranedId> craned_ids{"node-a", "node-b", "node-c"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Interactive;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  job.SetDaemonStep(MakeDaemonStep(&job, craned_ids));
  job.DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  auto primary = MakePrimaryStep(&job, craned_ids);
  auto* primary_ptr = primary.get();
  job.SetPrimaryStep(std::move(primary));

  Ctld::StepStatusChangeContext ctx;
  for (const auto& node : craned_ids) {
    primary_ptr->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                  node, TimestampAt(1200), &ctx);
  }

  // Node-a reports Completing first; snapshot #1 has only node-a.
  primary_ptr->StepStatusChange(
      crane::grpc::JobStatus::Completing, ExitCode::EC_SPAWN_FAILED,
      "Failed to change working directory '/missing/a': No such file", "node-a",
      TimestampAt(1201), &ctx);

  crane::grpc::StepInEmbeddedDb snap1;
  *snap1.mutable_step_to_ctld() = primary_ptr->StepToCtld();
  *snap1.mutable_runtime_attr() = primary_ptr->RuntimeAttr();

  // Recovery #1 materializes a non-empty summary for node-a.
  auto recovered1 = std::make_unique<Ctld::CommonStepInCtld>();
  recovered1->RecoverFromDb(job, snap1);
  EXPECT_EQ(recovered1->PendingFinalReason(),
            "node-a: Failed to change working directory '/missing/a': No such "
            "file");
  EXPECT_EQ(recovered1->RuntimeAttr().pending_final_reason(),
            recovered1->PendingFinalReason());

  // After Recovery #1, node-b reports Completing with a second reason.
  // The persisted summary must be invalidated immediately so a subsequent
  // snapshot never carries a stale summary.
  Ctld::StepStatusChangeContext ctx2;
  recovered1->StepStatusChange(
      crane::grpc::JobStatus::Completing, ExitCode::EC_SPAWN_FAILED,
      "Failed to open output file '/missing/b': Permission denied", "node-b",
      TimestampAt(1202), &ctx2);
  EXPECT_TRUE(recovered1->RuntimeAttr().pending_final_reason().empty());
  EXPECT_EQ(recovered1->RuntimeAttr().pending_final_node_reasons_size(), 2);

  // Even if snapshot #2 still carries an older stale pending_final_reason
  // alongside the updated per-node table, Recovery #2 must rebuild from the
  // per-node table rather than reusing the stale summary.
  crane::grpc::StepInEmbeddedDb snap2;
  *snap2.mutable_step_to_ctld() = recovered1->StepToCtld();
  *snap2.mutable_runtime_attr() = recovered1->RuntimeAttr();
  snap2.mutable_runtime_attr()->set_pending_final_reason(
      "node-a: Failed to change working directory '/missing/a': No such file");

  auto recovered2 = std::make_unique<Ctld::CommonStepInCtld>();
  recovered2->RecoverFromDb(job, snap2);
  EXPECT_NE(recovered2->PendingFinalReason().find("node-a"), std::string::npos);
  EXPECT_NE(recovered2->PendingFinalReason().find("node-b"), std::string::npos);

  // Node-c completes Configuring/Running and triggers Completing; then node-c
  // sends a partial terminal Failed report with a third reason before node-a
  // and node-b finish. That partial terminal update must mark the step for
  // persistence.
  Ctld::StepStatusChangeContext ctx3;
  recovered2->StepStatusChange(
      crane::grpc::JobStatus::Completing, ExitCode::EC_FILE_NOT_FOUND,
      "Failed to pull container image 'example/c:v1': image or tag not found",
      "node-c", TimestampAt(1203), &ctx3);
  EXPECT_EQ(recovered2->Status(), crane::grpc::JobStatus::Completing);

  Ctld::StepStatusChangeContext ctx4;
  recovered2->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_FILE_NOT_FOUND,
      "Failed to pull container image 'example/c:v1': image or tag not found",
      "node-c", TimestampAt(1204), &ctx4);
  EXPECT_TRUE(ctx4.rn_step_raw_ptrs.contains(recovered2.get()));

  // Recovery #3 from the partial-terminal snapshot, followed by duplicate
  // terminal reports from node-a and node-b (which match their already-saved
  // node entries and short-circuit), must still finalize with all 3 nodes.
  crane::grpc::StepInEmbeddedDb snap3;
  *snap3.mutable_step_to_ctld() = recovered2->StepToCtld();
  *snap3.mutable_runtime_attr() = recovered2->RuntimeAttr();

  auto recovered3 = std::make_unique<Ctld::CommonStepInCtld>();
  recovered3->RecoverFromDb(job, snap3);
  auto* recovered3_ptr = recovered3.get();
  (void)job.ReleasePrimaryStep();
  job.SetPrimaryStep(std::move(recovered3));

  Ctld::StepStatusChangeContext final_ctx;
  recovered3_ptr->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_SPAWN_FAILED,
      "Failed to change working directory '/missing/a': No such file", "node-a",
      TimestampAt(1205), &final_ctx);
  EXPECT_TRUE(final_ctx.rn_step_raw_ptrs.contains(recovered3_ptr));
  recovered3_ptr->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_SPAWN_FAILED,
      "Failed to open output file '/missing/b': Permission denied", "node-b",
      TimestampAt(1206), &final_ctx);

  const std::string& final_reason = job.PrimaryStepStateReason();
  EXPECT_NE(final_reason.find("node-a"), std::string::npos) << final_reason;
  EXPECT_NE(final_reason.find("node-b"), std::string::npos) << final_reason;
  EXPECT_NE(final_reason.find("node-c"), std::string::npos) << final_reason;

  // Also verify DaemonStepInCtld rebuilds across multiple recoveries and
  // persists partial terminal updates while Completing.
  Ctld::JobInCtld daemon_job;
  daemon_job.type = crane::grpc::Container;
  daemon_job.SetJobId(71);
  daemon_job.SetStatus(crane::grpc::JobStatus::Running);
  daemon_job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  daemon_job.time_limit = absl::Hours(1);
  SetupJobAllocation(daemon_job, {"node-a", "node-b"});
  auto daemon = MakeDaemonStep(&daemon_job, {"node-a", "node-b"});
  auto* daemon_ptr = daemon.get();
  daemon_job.SetDaemonStep(std::move(daemon));

  Ctld::StepStatusChangeContext dctx1;
  daemon_ptr->StepStatusChange(
      crane::grpc::JobStatus::Completing, ExitCode::EC_FILE_NOT_FOUND,
      "Working directory '/missing/pod-a' does not exist", "node-a",
      TimestampAt(1300), &dctx1);

  crane::grpc::StepInEmbeddedDb dsnap1;
  *dsnap1.mutable_step_to_ctld() = daemon_ptr->StepToCtld();
  *dsnap1.mutable_runtime_attr() = daemon_ptr->RuntimeAttr();

  auto drec1 = std::make_unique<Ctld::DaemonStepInCtld>();
  drec1->RecoverFromDb(daemon_job, dsnap1);
  EXPECT_NE(drec1->PendingFinalReason().find("node-a"), std::string::npos);

  Ctld::StepStatusChangeContext dctx2;
  drec1->StepStatusChange(crane::grpc::JobStatus::Completing,
                          ExitCode::EC_FILE_NOT_FOUND,
                          "Working directory '/missing/pod-b' does not exist",
                          "node-b", TimestampAt(1301), &dctx2);
  EXPECT_EQ(drec1->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_TRUE(drec1->RuntimeAttr().pending_final_reason().empty());

  Ctld::StepStatusChangeContext dctx3;
  drec1->StepStatusChange(crane::grpc::JobStatus::Failed,
                          ExitCode::EC_FILE_NOT_FOUND,
                          "Working directory '/missing/pod-a' does not exist",
                          "node-a", TimestampAt(1302), &dctx3);
  EXPECT_TRUE(dctx3.rn_step_raw_ptrs.contains(drec1.get()));

  crane::grpc::StepInEmbeddedDb dsnap2;
  *dsnap2.mutable_step_to_ctld() = drec1->StepToCtld();
  *dsnap2.mutable_runtime_attr() = drec1->RuntimeAttr();
  dsnap2.mutable_runtime_attr()->set_pending_final_reason("stale summary");

  auto drec2 = std::make_unique<Ctld::DaemonStepInCtld>();
  drec2->RecoverFromDb(daemon_job, dsnap2);
  auto* drec2_ptr = drec2.get();
  (void)daemon_job.ReleaseDaemonStep();
  daemon_job.SetDaemonStep(std::move(drec2));

  Ctld::StepStatusChangeContext dctx4;
  auto daemon_done = drec2_ptr->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_FILE_NOT_FOUND,
      "Working directory '/missing/pod-b' does not exist", "node-b",
      TimestampAt(1303), &dctx4);
  ASSERT_TRUE(daemon_done.has_value());
  EXPECT_EQ(daemon_done->first, crane::grpc::JobStatus::Failed);
  EXPECT_NE(daemon_job.StateReason().find("node-a"), std::string::npos)
      << daemon_job.StateReason();
  EXPECT_NE(daemon_job.StateReason().find("node-b"), std::string::npos)
      << daemon_job.StateReason();
}

TEST_F(StepLifecycleTest,
       ConfiguringCtldPrologFailureIsPersistedAndSurvivesRecovery) {
  constexpr job_id_t kJobId = 72;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  auto daemon = MakeDaemonStep(&job, craned_ids);
  daemon->SetCtldPrologPending(true);
  auto* daemon_ptr = daemon.get();
  job.SetDaemonStep(std::move(daemon));

  // CraneCtldProlog fails while compute nodes are still Configuring.
  // Both Completing and Cancelled events use kCtldPrologInternalNodeIndex and
  // must mark the step for EmbeddedDB snapshot persistence even though no
  // compute node reported in this batch.
  Ctld::StepStatusChangeContext ctx1;
  auto res1 = daemon_ptr->StepStatusChange(
      crane::grpc::JobStatus::Completing, ExitCode::EC_PROLOG_ERR,
      "CraneCtldPrologError", kCtldPrologInternalNodeIndex, TimestampAt(1400),
      &ctx1);
  EXPECT_FALSE(res1.has_value());
  EXPECT_EQ(daemon_ptr->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_TRUE(ctx1.rn_step_raw_ptrs.contains(daemon_ptr));

  Ctld::StepStatusChangeContext ctx2;
  auto res2 = daemon_ptr->StepStatusChange(
      crane::grpc::JobStatus::Cancelled, ExitCode::EC_PROLOG_ERR,
      "CraneCtldPrologError", kCtldPrologInternalNodeIndex, TimestampAt(1401),
      &ctx2);
  EXPECT_FALSE(res2.has_value());
  EXPECT_EQ(daemon_ptr->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_TRUE(ctx2.rn_step_raw_ptrs.contains(daemon_ptr));
  EXPECT_EQ(daemon_ptr->RuntimeAttr().pending_final_status(),
            crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(daemon_ptr->RuntimeAttr().pending_final_exit_code(),
            ExitCode::EC_PROLOG_ERR);
  ASSERT_TRUE(daemon_ptr->RuntimeAttr().pending_final_node_reasons().contains(
      std::string{}));
  EXPECT_EQ(daemon_ptr->RuntimeAttr().pending_final_node_reasons().at(""),
            "CraneCtldPrologError");

  // Persist the snapshot, simulate controller restart, and recover.
  crane::grpc::StepInEmbeddedDb snap;
  *snap.mutable_step_to_ctld() = daemon_ptr->StepToCtld();
  *snap.mutable_runtime_attr() = daemon_ptr->RuntimeAttr();

  auto recovered = std::make_unique<Ctld::DaemonStepInCtld>();
  recovered->RecoverFromDb(job, snap);
  auto* recovered_ptr = recovered.get();
  (void)job.ReleaseDaemonStep();
  job.SetDaemonStep(std::move(recovered));

  EXPECT_EQ(recovered_ptr->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_EQ(recovered_ptr->PendingFinalReason(), "CraneCtldPrologError");

  // Once both compute nodes finish configuring, the recovered daemon step must
  // enter cleanup (Completing) instead of starting a primary step, and must
  // finalize as Cancelled/EC_PROLOG_ERR with the persisted prolog reason.
  Ctld::StepStatusChangeContext ctx3;
  recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                  "node-a", TimestampAt(1402), &ctx3);
  EXPECT_EQ(recovered_ptr->Status(), crane::grpc::JobStatus::Configuring);
  recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                  "node-b", TimestampAt(1403), &ctx3);
  EXPECT_EQ(recovered_ptr->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_EQ(job.PrimaryStep(), nullptr);

  Ctld::StepStatusChangeContext ctx4;
  recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                  "node-a", TimestampAt(1404), &ctx4);
  auto done =
      recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-b", TimestampAt(1405), &ctx4);
  ASSERT_TRUE(done.has_value());
  EXPECT_EQ(done->first, crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(done->second, ExitCode::EC_PROLOG_ERR);
  EXPECT_EQ(recovered_ptr->StateReason(), "CraneCtldPrologError");
  EXPECT_EQ(job.StateReason(), "CraneCtldPrologError");
}

TEST_F(StepLifecycleTest,
       ConfiguringCtldPrologFirstEventSnapshotSurvivesRestartBeforeCancelled) {
  auto saved_prologs = g_config.JobLifecycleHook.CranectldPrologs;
  g_config.JobLifecycleHook.CranectldPrologs = {"/bin/true"};
  struct RestorePrologs {
    std::vector<std::string>& dst;
    std::vector<std::string> orig;
    ~RestorePrologs() { dst = std::move(orig); }
  } restore{g_config.JobLifecycleHook.CranectldPrologs,
            std::move(saved_prologs)};

  constexpr job_id_t kJobId = 8810;
  const std::vector<CranedId> craned_ids{"node-a", "node-b"};

  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(kJobId);
  job.SetStatus(crane::grpc::JobStatus::Running);
  job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job.time_limit = absl::Hours(1);
  SetupJobAllocation(job, craned_ids);
  auto daemon = MakeDaemonStep(&job, craned_ids);
  daemon->SetCtldPrologPending(true);
  auto* daemon_ptr = daemon.get();
  job.SetDaemonStep(std::move(daemon));

  // Process ONLY the first Completing event of the paired prolog failure
  // before the companion Cancelled event runs, then immediately persist a
  // snapshot and simulate a controller restart.
  Ctld::StepStatusChangeContext ctx1;
  auto res1 = daemon_ptr->StepStatusChange(
      crane::grpc::JobStatus::Completing, ExitCode::EC_PROLOG_ERR,
      "CraneCtldPrologError", kCtldPrologInternalNodeIndex, TimestampAt(1500),
      &ctx1);
  EXPECT_FALSE(res1.has_value());
  EXPECT_EQ(daemon_ptr->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_TRUE(ctx1.rn_step_raw_ptrs.contains(daemon_ptr));
  EXPECT_EQ(daemon_ptr->RuntimeAttr().pending_final_status(),
            crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(daemon_ptr->RuntimeAttr().pending_final_exit_code(),
            ExitCode::EC_PROLOG_ERR);
  ASSERT_TRUE(daemon_ptr->RuntimeAttr().pending_final_node_reasons().contains(
      std::string{}));
  EXPECT_EQ(daemon_ptr->RuntimeAttr().pending_final_node_reasons().at(""),
            "CraneCtldPrologError");

  crane::grpc::StepInEmbeddedDb first_snap;
  *first_snap.mutable_step_to_ctld() = daemon_ptr->StepToCtld();
  *first_snap.mutable_runtime_attr() = daemon_ptr->RuntimeAttr();

  auto recovered = std::make_unique<Ctld::DaemonStepInCtld>();
  recovered->RecoverFromDb(job, first_snap);
  auto* recovered_ptr = recovered.get();
  (void)job.ReleaseDaemonStep();
  job.SetDaemonStep(std::move(recovered));

  EXPECT_EQ(recovered_ptr->Status(), crane::grpc::JobStatus::Configuring);
  EXPECT_EQ(recovered_ptr->PendingFinalStatus(),
            crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(recovered_ptr->PendingFinalExitCode(), ExitCode::EC_PROLOG_ERR);
  EXPECT_EQ(recovered_ptr->PendingFinalReason(), "CraneCtldPrologError");

  // Once both nodes finish configuring after restart (without the second
  // Cancelled event ever re-arriving), the recovered step must enter cleanup
  // and must NOT transition to Running or start a primary step.
  Ctld::StepStatusChangeContext ctx2;
  recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                  "node-a", TimestampAt(1501), &ctx2);
  EXPECT_EQ(recovered_ptr->Status(), crane::grpc::JobStatus::Configuring);
  recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                  "node-b", TimestampAt(1502), &ctx2);
  EXPECT_EQ(recovered_ptr->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_EQ(job.PrimaryStep(), nullptr);

  Ctld::StepStatusChangeContext ctx3;
  recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                  "node-a", TimestampAt(1503), &ctx3);
  auto done =
      recovered_ptr->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-b", TimestampAt(1504), &ctx3);
  ASSERT_TRUE(done.has_value());
  EXPECT_EQ(done->first, crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(done->second, ExitCode::EC_PROLOG_ERR);
  EXPECT_EQ(recovered_ptr->StateReason(), "CraneCtldPrologError");
  EXPECT_EQ(job.StateReason(), "CraneCtldPrologError");
}
