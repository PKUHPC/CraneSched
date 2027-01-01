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
#include <initializer_list>
#include <list>
#include <optional>
#include <sstream>
#include <vector>

#include "CtldPublicDefs.h"
#include "Database/EmbeddedDbClient.h"
#include "Node/CranedMetaContainer.h"
#include "crane/AccountingTime.h"
#include "crane/PrologEpilogExecutor.h"

namespace {

// GetStepToD() looks up the endpoints of the allocated nodes.
class NodeContainerEnvironment : public ::testing::Environment {
 public:
  void SetUp() override {
    g_meta_container = std::make_unique<Ctld::CranedMetaContainer>();
  }
  void TearDown() override { g_meta_container.reset(); }
};

const auto* const kNodeContainerEnvironment =
    ::testing::AddGlobalTestEnvironment(new NodeContainerEnvironment);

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
          "SLURM_JOB_USER", "SLURM_ACCOUNT", "SLURM_PARTITION",
          "CRANE_UNRECOGNIZED"})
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
        EXPECT_EQ(env.at("SLURM_ACCOUNT"), "research");
        EXPECT_EQ(env.at("SLURM_PARTITION"), "cpu");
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

TEST(CtldPublicDefs, JobTotalRecomputeCanKeepHistoricalRequestedGres) {
  crane::grpc::JobToCtld request;
  request.set_type(crane::grpc::Batch);
  request.set_node_num_min(2);
  request.set_node_num_max(2);
  request.set_ntasks(2);
  auto& gpu =
      (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
  gpu.set_total(1);
  (*gpu.mutable_specified())["a100"] = 1;
  (*gpu.mutable_specified())["unconfigured"] = 0;

  Ctld::JobInCtld job;
  job.SetFieldsByJobToCtld(request);
  job.SetStatus(crane::grpc::Pending);
  job.SetReqTotalResView(job.req_node_res_view * 2 +
                         job.req_task_res_view * job.ntasks);
  const auto historical_requested = job.RuntimeAttr().requested_gres();
  const auto& historical_gpu = historical_requested.name_gres_map().at("gpu");
  EXPECT_EQ(historical_gpu.specified().at("unconfigured"), 0);

  auto& view = job.req_node_res_view.GetGresMap();
  view["gpu"].specified.erase("unconfigured");
  job.SetReqTotalResView(
      job.req_node_res_view * 2 + job.req_task_res_view * job.ntasks, false);
  EXPECT_EQ(FromGrpcGresMap(job.RuntimeAttr().requested_gres()),
            FromGrpcGresMap(historical_requested));
  const auto& total = job.req_total_res_view.GetGresMap().at("gpu");
  EXPECT_EQ(total.total, 2);
  EXPECT_EQ(total.specified,
            (std::unordered_map<std::string, uint64_t>{{"a100", 2}}));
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
    proto_res.set_memory_sw_bytes(1024ULL * 1024 * 1024);
    alloc_res.AddResourceInNode(node, ResourceInNodeV3{proto_res});
  }
  job.SetAllocatedRes(std::move(alloc_res));
}

}  // namespace

TEST(CtldPublicDefs, GpuBlockedHeadHoldsCpuOnlyStepInFifo) {
  constexpr uint64_t kMemoryPerStep = 256ULL * 1024 * 1024;
  const std::vector<CranedId> nodes{"node-a"};
  Ctld::JobInCtld job;
  job.SetJobId(80);
  job.SetStatus(crane::grpc::Running);
  job.SetPrimaryStepStatus(crane::grpc::Invalid);
  SetupJobAllocation(job, nodes);
  auto allocation = job.AllocatedRes();
  auto& node = allocation.At("node-a");
  node.GetCpuSet().cpu_count = cpu_t{4};
  node.GetGres()["gpu"]["a100"].insert("/dev/gpu0");
  job.SetStepResAvail(allocation);
  job.SetAllocatedRes(std::move(allocation));
  job.SetDaemonStep(MakeDaemonStep(&job, nodes));
  job.DaemonStep()->SetStatus(crane::grpc::Running);
  ASSERT_TRUE(job.IsAcceptingNewSteps());

  step_id_t next_step_id = Ctld::kPrimaryStepId + 1;
  auto queue_step = [&](bool needs_gpu) {
    crane::grpc::StepToCtld request;
    request.set_job_id(job.JobId());
    request.set_type(crane::grpc::Interactive);
    request.set_node_num(1);
    request.set_ntasks(1);
    request.set_ntasks_per_node(1);
    request.set_cpus_per_task(1);
    request.set_mem_per_node(kMemoryPerStep);
    auto* gres = request.mutable_gres_per_node();
    if (needs_gpu) (*gres->mutable_name_gres_map())["gpu"].set_total(1);
    auto step = std::make_unique<Ctld::CommonStepInCtld>();
    step->SetFieldsByStepToCtld(request);
    step->SetStepId(next_step_id++);
    step->ntasks_per_node_min = 1;
    auto* ptr = step.get();
    job.AddStep(std::move(step));
    return ptr;
  };

  auto* a = queue_step(true);
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job.SchedulePendingSteps(&scheduled), 1U);
  ASSERT_EQ(scheduled, (std::vector<Ctld::CommonStepInCtld*>{a}));
  EXPECT_EQ(a->AllocatedRes().At("node-a").GetGres(),
            job.AllocatedRes().At("node-a").GetGres());

  // B already has its effective GPU request, as after inheritance. This test
  // exercises FIFO scheduling, not admission-time request inheritance.
  auto* b = queue_step(true);
  auto* c = queue_step(false);  // Explicitly empty GRES: CPU-only.
  const auto available = job.StepResAvail().At("node-a");
  EXPECT_EQ(available.GetCpuSet().cpu_count, cpu_t{3});
  ResourceInNodeV3 feasible;
  auto cpu_only_request = c->req_node_res_view + c->req_task_res_view;
  ASSERT_TRUE(cpu_only_request.GetFeasibleResourceInNode(available, &feasible));

  scheduled.clear();
  EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
  EXPECT_TRUE(scheduled.empty());
  EXPECT_EQ(b->Status(), crane::grpc::Pending);
  EXPECT_EQ(c->Status(), crane::grpc::Pending);
  const auto& still_available = job.StepResAvail().At("node-a");
  EXPECT_EQ(still_available.GetCpuSet().cpu_count,
            available.GetCpuSet().cpu_count);
  EXPECT_EQ(still_available.GetGres(), available.GetGres());
  EXPECT_EQ(still_available.GetMemoryBytes(), available.GetMemoryBytes());
  EXPECT_EQ(still_available.GetMemorySwBytes(), available.GetMemorySwBytes());

  ASSERT_NE(job.EraseStep(a->StepId()), nullptr);
  EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 2U);
  EXPECT_EQ(scheduled, (std::vector<Ctld::CommonStepInCtld*>{b, c}));
  EXPECT_EQ(b->Status(), crane::grpc::Configuring);
  EXPECT_EQ(c->Status(), crane::grpc::Configuring);
  EXPECT_EQ(b->AllocatedRes().At("node-a").GetGres(),
            job.AllocatedRes().At("node-a").GetGres());
  EXPECT_TRUE(c->AllocatedRes().At("node-a").GetGres().IsZero());
  EXPECT_EQ(job.StepResAvail().At("node-a").GetCpuSet().cpu_count, cpu_t{2});
  EXPECT_EQ(
      job.StepResAvail().At("node-a").GetMemoryBytes(),
      job.AllocatedRes().At("node-a").GetMemoryBytes() - 2 * kMemoryPerStep);
  EXPECT_EQ(job.Status(), crane::grpc::Running);
  EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::Running);
}

class MpiFailureStateMachineTest
    : public ::testing::TestWithParam<crane::grpc::JobStatus> {};

TEST_P(MpiFailureStateMachineTest, TerminatesOnlyRemainingPeersOnce) {
  Ctld::JobInCtld job;
  job.SetJobId(70);
  job.SetPrimaryStep(MakePrimaryStep(&job, {"node-a", "node-b", "node-c"}));
  auto common = MakePrimaryStep(&job, {"node-a", "node-b", "node-c"});
  common->SetStepId(2);
  common->SetStepType(crane::grpc::StepType::COMMON);
  common->type = crane::grpc::JobType::Interactive;
  common->SetStatus(crane::grpc::Running);
  common->SetConfiguringNodes({});
  auto* step = common.get();
  job.AddStep(std::move(common));
  Ctld::StepStatusChangeContext context;

  // One node has already stopped; the other still needs a failure broadcast.
  step->StepStatusChange(crane::grpc::Completing, 0, "", "node-c",
                         TimestampAt(100), &context);
  step->StepStatusChange(GetParam(), ExitCode::EC_MPI_ERR, "MPI failure",
                         "node-a", TimestampAt(101), &context);
  ASSERT_TRUE(step->PendingFinalStatus().has_value());
  EXPECT_EQ(*step->PendingFinalStatus(), crane::grpc::Failed);
  EXPECT_EQ(step->PendingFinalExitCode(), ExitCode::EC_MPI_ERR);
  ASSERT_EQ(context.craned_mpi_failure_steps.size(), 1);
  EXPECT_EQ(context.craned_mpi_failure_steps.at("node-b").at(job.JobId()),
            (std::set<step_id_t>{2}));
  EXPECT_TRUE(context.craned_cancel_steps.empty());
  EXPECT_EQ(job.PrimaryStep()->Status(), crane::grpc::Configuring);

  // Duplicate or peer failures must not turn one broadcast into O(nodes^2).
  context.craned_mpi_failure_steps.clear();
  step->StepStatusChange(GetParam(), ExitCode::EC_MPI_ERR, "duplicate",
                         "node-a", TimestampAt(102), &context);
  EXPECT_TRUE(context.craned_mpi_failure_steps.empty());
  step->StepStatusChange(crane::grpc::Completing, ExitCode::EC_MPI_ERR,
                         "peer failure", "node-b", TimestampAt(103), &context);
  EXPECT_TRUE(context.craned_mpi_failure_steps.empty());
  EXPECT_EQ(step->Status(), crane::grpc::Completing);

  // Later cleanup/cancellation reports retain the original MPI failure.
  for (const auto& node : {"node-a", "node-b", "node-c"}) {
    step->StepStatusChange(crane::grpc::Cancelled, ExitCode::EC_TERMINATED,
                           "cleanup", node, TimestampAt(104), &context);
  }
  EXPECT_EQ(job.GetStep(2), nullptr);
  EXPECT_EQ(step->Status(), crane::grpc::Failed);
  EXPECT_EQ(step->ExitCode(), ExitCode::EC_MPI_ERR);
  EXPECT_NE(job.PrimaryStep(), nullptr);
}

INSTANTIATE_TEST_SUITE_P(Reports, MpiFailureStateMachineTest,
                         ::testing::Values(crane::grpc::Completing,
                                           crane::grpc::Failed));

TEST(CtldStepStateMachineTest, MpiFailurePreservesPriorTerminationReason) {
  for (const auto status :
       {crane::grpc::Cancelled, crane::grpc::ExceedTimeLimit}) {
    Ctld::JobInCtld job;
    job.SetJobId(71);
    auto step = MakePrimaryStep(&job, {"node-a", "node-b"});
    step->SetStatus(crane::grpc::Running);
    step->SetPendingFinalResultIfUnset(status, ExitCode::EC_TERMINATED);
    Ctld::StepStatusChangeContext context;
    step->StepStatusChange(crane::grpc::Completing, ExitCode::EC_MPI_ERR,
                           "shutdown", "node-a", TimestampAt(100), &context);
    EXPECT_EQ(step->PendingFinalStatus(), status);
    EXPECT_EQ(step->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
    EXPECT_TRUE(context.craned_mpi_failure_steps.empty());
  }
}

TEST(CtldStepStateMachineTest, IgnoresUnrelatedOrNonExecutionMpiFailure) {
  Ctld::JobInCtld job;
  job.SetJobId(72);
  auto step = MakePrimaryStep(&job, {"node-a", "node-b"});
  step->SetStatus(crane::grpc::Running);
  Ctld::StepStatusChangeContext context;
  step->StepStatusChange(crane::grpc::Completing, ExitCode::EC_MPI_ERR,
                         "foreign node", "other", TimestampAt(100), &context);
  EXPECT_FALSE(step->PendingFinalStatus().has_value());
  EXPECT_TRUE(context.craned_mpi_failure_steps.empty());

  step->StepStatusChange(crane::grpc::Completing, 1, "ordinary exit", "node-a",
                         TimestampAt(101), &context);
  EXPECT_FALSE(step->PendingFinalStatus().has_value());
  EXPECT_TRUE(context.craned_mpi_failure_steps.empty());
}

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

TEST(CtldTerminalDependencyTest,
     SetDependencyClearsPreviousAndNormalizesEmpty) {
  Ctld::JobInCtld job{};
  crane::grpc::Dependencies first;
  auto* c1 = first.add_deps();
  c1->set_job_id(10);
  c1->set_type(crane::grpc::AFTER_OK);
  job.SetDependency(first);
  ASSERT_EQ(job.Dependencies().deps.size(), 1U);
  EXPECT_TRUE(job.Dependencies().deps.contains(10));

  crane::grpc::Dependencies second;
  second.set_is_or(true);
  auto* c2 = second.add_deps();
  c2->set_job_id(20);
  c2->set_type(crane::grpc::AFTER_ANY);
  c2->set_delay_seconds(30);
  job.SetDependency(second);
  ASSERT_EQ(job.Dependencies().deps.size(), 1U);
  EXPECT_FALSE(job.Dependencies().deps.contains(10));
  EXPECT_TRUE(job.Dependencies().deps.contains(20));
  EXPECT_TRUE(job.Dependencies().is_or);

  crane::grpc::Dependencies empty_or;
  empty_or.set_is_or(true);
  job.SetDependency(empty_or);
  EXPECT_TRUE(job.Dependencies().deps.empty());
  EXPECT_FALSE(job.Dependencies().is_or);
  EXPECT_FALSE(job.Dependencies().is_failed());
  EXPECT_TRUE(job.Dependencies().is_met(absl::FromUnixSeconds(100)));

  crane::grpc::JobInfo info;
  job.SetFieldsOfJobInfo(&info);
  EXPECT_FALSE(info.has_dependency_status());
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

TEST(ShouldRequeueTest, ContainerJobNeverRequeues) {
  const bool old_default = g_config.CtldConf.JobRequeue;
  for (bool policy : {false, true}) {
    g_config.CtldConf.JobRequeue = policy;
    Ctld::JobInCtld job;
    job.type = crane::grpc::Container;
    for (bool enabled : {false, true}) {
      job.requeue_if_failed = enabled;
      EXPECT_FALSE(job.RequeueEligible());
    }

    // Explicit requeue request is still rejected for Container jobs.
    job.requeue_if_failed = true;
    job.SetRequeueRequested(true);
    job.SetStatus(crane::grpc::Completed);
    EXPECT_FALSE(job.ShouldRequeue());

    // Unrequested system and Step 0 launch failures also never auto-requeue.
    job.SetRequeueRequested(false);
    job.SetStatus(crane::grpc::Failed);
    job.SetExitCode(ExitCode::EC_CRANED_DOWN);
    EXPECT_FALSE(job.ShouldRequeue());

    job.SetPrimaryStepStatus(crane::grpc::Pending);
    job.SetExitCode(ExitCode::EC_SPAWN_FAILED);
    EXPECT_FALSE(job.ShouldRequeue());
  }
  g_config.CtldConf.JobRequeue = old_default;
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

TEST(ShouldRequeueTest, ExplicitRequeueDoesNotRetryUserFailures) {
  const bool old_default = g_config.CtldConf.JobRequeue;
  for (bool policy : {false, true}) {
    g_config.CtldConf.JobRequeue = policy;
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.requeue_if_failed = true;
    for (auto status : {crane::grpc::Completed, crane::grpc::Failed,
                        crane::grpc::Cancelled, crane::grpc::ExceedTimeLimit,
                        crane::grpc::OutOfMemory, crane::grpc::Deadline}) {
      job.SetStatus(status);
      for (uint32_t exit_code : std::initializer_list<uint32_t>{
               0U, 1U, 137U, 255U, 265U, ExitCode::EC_EXCEED_TIME_LIMIT,
               ExitCode::EC_REACHED_DEADLINE, ExitCode::EC_EXEC_ERR,
               ExitCode::EC_PERMISSION_DENIED}) {
        job.SetExitCode(exit_code);
        EXPECT_FALSE(job.ShouldRequeue());
      }
    }
    job.SetStatus(crane::grpc::Failed);
    for (auto exit_code : {ExitCode::EC_CRANED_DOWN, ExitCode::EC_RPC_ERR}) {
      job.SetExitCode(exit_code);
      EXPECT_TRUE(job.ShouldRequeue());
    }
    job.SetPrimaryStepStatus(crane::grpc::Failed);
    job.SetExitCode(ExitCode::EC_SPAWN_FAILED);
    EXPECT_FALSE(job.ShouldRequeue());
    job.SetPrimaryStepStatus(crane::grpc::Pending);
    for (auto exit_code :
         {ExitCode::EC_SPAWN_FAILED, ExitCode::EC_CGROUP_ERR}) {
      job.SetExitCode(exit_code);
      EXPECT_TRUE(job.ShouldRequeue());
    }
  }
  g_config.CtldConf.JobRequeue = old_default;
}

TEST(ShouldRequeueTest, NoRequeueByDefault) {
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.requeue_if_failed = false;
  job.SetStatus(crane::grpc::Failed);
  job.SetExitCode(1U);
  EXPECT_FALSE(job.ShouldRequeue());
}

TEST(ShouldRequeueTest, DaemonLaunchFailureRequeuesWhenPrimaryNeverFinished) {
  const bool old_default = g_config.CtldConf.JobRequeue;
  g_config.CtldConf.JobRequeue = true;

  for (const auto exit_code :
       {ExitCode::EC_SPAWN_FAILED, ExitCode::EC_CGROUP_ERR}) {
    for (const auto primary_status :
         {crane::grpc::JobStatus::Invalid, crane::grpc::JobStatus::Pending}) {
      Ctld::JobInCtld job;
      job.type = crane::grpc::Batch;
      job.requeue_if_failed = false;
      job.SetPrimaryStepStatus(primary_status);
      job.SetStatus(crane::grpc::Failed);
      job.SetExitCode(exit_code);
      EXPECT_TRUE(job.ShouldRequeue());

      job.MutableJobToCtld()->set_no_requeue(true);
      EXPECT_FALSE(job.ShouldRequeue());
    }
  }

  // Primary step spawn failure (e.g. invalid user working directory) must not
  // trigger automatic requeue even when the cluster default allows requeue.
  {
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.requeue_if_failed = false;
    job.SetPrimaryStepStatus(crane::grpc::Failed);
    job.SetStatus(crane::grpc::Failed);
    job.SetExitCode(ExitCode::EC_SPAWN_FAILED);
    EXPECT_FALSE(job.ShouldRequeue());
  }

  // Invalid container identity (EC_PERMISSION_DENIED), non-drainable config/
  // endpoint failures (EC_EXEC_ERR), and user cancellation must not
  // auto-requeue.
  {
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.requeue_if_failed = false;
    job.SetPrimaryStepStatus(crane::grpc::Invalid);
    job.SetStatus(crane::grpc::Failed);
    job.SetExitCode(ExitCode::EC_PERMISSION_DENIED);
    EXPECT_FALSE(job.ShouldRequeue());

    job.SetExitCode(ExitCode::EC_EXEC_ERR);
    EXPECT_FALSE(job.ShouldRequeue());

    job.SetStatus(crane::grpc::Cancelled);
    job.SetExitCode(ExitCode::EC_SPAWN_FAILED);
    EXPECT_FALSE(job.ShouldRequeue());
  }

  // Respect cluster JobRequeue=false when job did not request --requeue.
  {
    g_config.CtldConf.JobRequeue = false;
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.requeue_if_failed = false;
    job.SetPrimaryStepStatus(crane::grpc::Invalid);
    job.SetStatus(crane::grpc::Failed);
    job.SetExitCode(ExitCode::EC_SPAWN_FAILED);
    EXPECT_FALSE(job.ShouldRequeue());
  }

  g_config.CtldConf.JobRequeue = old_default;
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

  SetupJobAllocation(job, {"node-a"});
  auto requeued_daemon = MakeDaemonStep(&job, {"node-a"});
  requeued_daemon->SetAllocatedRes(job.AllocatedRes());
  EXPECT_EQ(requeued_daemon->GetStepToD("node-a").requeue_count(), 2);

  auto requeued_primary = MakePrimaryStep(&job, {"node-a"});
  requeued_primary->SetCranedIds(job.CranedIds());
  requeued_primary->SetAllocatedRes(job.AllocatedRes());
  EXPECT_EQ(requeued_primary->GetStepToD("node-a").requeue_count(), 2);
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

  auto result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Completing, 0U, "", "node-foreign",
      TimestampAt(512), &context, /*is_synthetic=*/false,
      /*node_launch_fault=*/true, "Stale foreign launch fault");
  EXPECT_FALSE(result.has_value());
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(context.craned_step_free_map.empty());
  EXPECT_TRUE(context.rn_step_raw_ptrs.empty());
  EXPECT_TRUE(context.node_launch_fault_drains.empty());

  result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_SPAWN_FAILED,
      "Stale foreign failure", "node-foreign", TimestampAt(512), &context,
      /*is_synthetic=*/false, /*node_launch_fault=*/true,
      "Stale foreign launch fault");
  EXPECT_FALSE(result.has_value());
  EXPECT_TRUE(context.node_launch_fault_drains.empty());

  daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                "node-a", TimestampAt(513), &context);
  daemon_step->StepStatusChange(crane::grpc::JobStatus::Completing, 0U, "",
                                "node-b", TimestampAt(514), &context);
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(context, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(context, "node-b", kJobId, kDaemonStepId);

  // Finish the step, then verify a late launch-fault report against a finished
  // step is ignored and records no node drain.
  daemon_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                "node-a", TimestampAt(515), &context);
  daemon_step->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                "node-b", TimestampAt(516), &context);
  EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completed);
  EXPECT_TRUE(context.node_launch_fault_drains.empty());

  result = daemon_step->StepStatusChange(
      crane::grpc::JobStatus::Failed, ExitCode::EC_SPAWN_FAILED, "Late failure",
      "node-a", TimestampAt(517), &context, /*is_synthetic=*/false,
      /*node_launch_fault=*/true, "Late launch fault");
  EXPECT_FALSE(result.has_value());
  EXPECT_TRUE(context.node_launch_fault_drains.empty());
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
  struct Case {
    int64_t daemon_end;
    int64_t peer_end;
    bool daemon_archived;
  };
  for (const auto& tc : {Case{100, 102, true}, Case{1090, 1080, false}}) {
    SCOPED_TRACE(::testing::Message() << "daemon_end=" << tc.daemon_end
                                      << " peer_end=" << tc.peer_end
                                      << " first Mongo step insert succeeded="
                                      << tc.daemon_archived);
    Ctld::JobInCtld job{};
    job.type = crane::grpc::Batch;
    job.SetJobId(54);
    job.SetStatus(crane::grpc::Running);
    job.SetPrimaryStepStatus(crane::grpc::Failed);
    job.SetPrimaryStepExitCode(7);
    job.SetDaemonStep(MakeDaemonStep(&job, {"node-a"}));
    auto* daemon = job.DaemonStep();
    daemon->SetStepDbId(21);
    daemon->SetStartTime(absl::FromUnixSeconds(101));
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
      EXPECT_FALSE(
          daemon->StepStatusChange(crane::grpc::Completed, 0, "", "node-a",
                                   TimestampAt(tc.daemon_end), &batch));
      ASSERT_TRUE(batch.step_raw_ptrs.contains(daemon));
      EXPECT_GE(daemon->EndTime(), daemon->StartTime());
      EXPECT_EQ(job.LastStepEndTime(), daemon->EndTime());
      EXPECT_TRUE(batch.FinishStepArchive(tc.daemon_archived, true).empty());
    }
    Ctld::StepStatusChangeContext last_batch;
    const auto result = job.GetStep(2)->StepStatusChange(
        crane::grpc::Completed, 0, "", "node-a", TimestampAt(tc.peer_end),
        &last_batch);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->first, crane::grpc::Failed);
    EXPECT_EQ(result->second, 7U);
    EXPECT_EQ(job.LastStepEndTime(),
              absl::FromUnixSeconds(std::max(tc.daemon_end, tc.peer_end)));
    last_batch.job_raw_ptrs.insert(&job);
    ASSERT_FALSE(last_batch.step_raw_ptrs.contains(daemon));
    EXPECT_TRUE(last_batch.FinishStepArchive(true, false).empty());
    auto ids = last_batch.FinishStepArchive(true, true);
    std::ranges::sort(ids);
    if (tc.daemon_archived)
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
    char dir[] = "/tmp/crane-step-lifecycle-XXXXXX";
    ASSERT_NE(::mkdtemp(dir), nullptr);
    tmp_dir_ = dir;
    g_embedded_db_client = Ctld::MakeEmbeddedDbClient();
    ASSERT_TRUE(
        g_embedded_db_client->Init((tmp_dir_ / "embedded.db").string()));
  }
  void TearDown() override {
    g_config.JobLifecycleHook.CranectldPrologs.clear();
    g_embedded_db_client.reset();
    if (!tmp_dir_.empty()) std::filesystem::remove_all(tmp_dir_);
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

  // A Pending COMMON step on a pure native Batch job also waits until DAEMON
  // finishes Configuring.
  {
    crane::grpc::StepToCtld req;
    req.set_job_id(kJobId);
    req.set_type(crane::grpc::Interactive);
    req.set_node_num(1);
    req.set_ntasks(1);
    req.set_ntasks_per_node(1);
    req.set_cpus_per_task(1);
    req.set_mem_per_node(256ULL * 1024 * 1024);
    auto native_common = std::make_unique<Ctld::CommonStepInCtld>();
    native_common->SetFieldsByStepToCtld(req);
    native_common->SetStepId(Ctld::kPrimaryStepId + 1);
    native_common->ntasks_per_node_min = 1;
    native_common->job = &job;
    job.SetStepResAvail(job.AllocatedRes());
    job.AddStep(std::move(native_common));
    std::vector<Ctld::CommonStepInCtld*> scheduled;
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());
    ASSERT_NE(job.EraseStep(Ctld::kPrimaryStepId + 1), nullptr);
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 1U);
  }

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
    EXPECT_TRUE(ctx.rn_job_raw_ptrs.contains(&job));
    EXPECT_EQ(job.RuntimeAttr().last_step_end_time().seconds(), 703);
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
    EXPECT_EQ(job.RuntimeAttr().last_step_end_time().seconds(), 705);
    EXPECT_EQ(job.DaemonStep(), nullptr);
  }
}

TEST_F(StepLifecycleTest,
       CommonStepsWaitForDaemonRunningAndCleanOnConfigureStop) {
  step_id_t next_step_id = Ctld::kPrimaryStepId + 1;
  auto queue_step = [&](Ctld::JobInCtld& job, crane::grpc::JobType type) {
    crane::grpc::StepToCtld req;
    req.set_job_id(job.JobId());
    req.set_type(type);
    req.set_node_num(1);
    req.set_ntasks(1);
    req.set_ntasks_per_node(1);
    req.set_cpus_per_task(1);
    req.set_mem_per_node(256ULL * 1024 * 1024);
    auto step = std::make_unique<Ctld::CommonStepInCtld>();
    step->SetFieldsByStepToCtld(req);
    step->SetStepId(next_step_id++);
    step->ntasks_per_node_min = 1;
    step->job = &job;
    auto* ptr = step.get();
    job.AddStep(std::move(step));
    return ptr;
  };

  auto init_container_job = [&](Ctld::JobInCtld& job, job_id_t job_id,
                                const std::vector<CranedId>& nodes) {
    crane::grpc::JobToCtld req;
    req.set_type(crane::grpc::JobType::Container);
    req.mutable_batch_meta();
    req.mutable_pod_meta();
    req.set_node_num_min(static_cast<uint32_t>(nodes.size()));
    req.set_node_num_max(static_cast<uint32_t>(nodes.size()));
    req.set_ntasks(static_cast<uint32_t>(nodes.size()));
    req.set_ntasks_per_node(1);
    req.set_cpus_per_task(1);
    req.set_mem_per_node(1024ULL * 1024 * 1024);
    job.SetFieldsByJobToCtld(req);
    job.SetJobId(job_id);
    job.SetStatus(crane::grpc::JobStatus::Configuring);
    job.SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
    job.time_limit = absl::Hours(1);
    SetupJobAllocation(job, nodes);
    job.SetStepResAvail(job.AllocatedRes());
  };

  // 1. Missing DAEMON and Configuring DAEMON hold all COMMON steps (container
  //    and native); once all DAEMON nodes report Running, all release in FIFO.
  {
    const std::vector<CranedId> nodes{"node-a", "node-b"};
    Ctld::JobInCtld job;
    init_container_job(job, 70, nodes);
    auto* common = queue_step(job, crane::grpc::Container);
    auto* native = queue_step(job, crane::grpc::Interactive);

    std::vector<Ctld::CommonStepInCtld*> scheduled;
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());

    job.SetDaemonStep(MakeDaemonStep(&job, nodes));
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());
    EXPECT_EQ(common->Status(), crane::grpc::JobStatus::Pending);
    EXPECT_EQ(native->Status(), crane::grpc::JobStatus::Pending);

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-a", TimestampAt(800), &ctx)
                     .has_value());
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Configuring);
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);

    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-b", TimestampAt(801), &ctx)
                     .has_value());
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Running);
    ASSERT_NE(job.PrimaryStep(), nullptr);

    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 2U);
    EXPECT_EQ(scheduled,
              (std::vector<Ctld::CommonStepInCtld*>{common, native}));
    EXPECT_EQ(common->Status(), crane::grpc::JobStatus::Configuring);
    EXPECT_EQ(native->Status(), crane::grpc::JobStatus::Configuring);
  }

  // 2. Running DAEMON schedules normally; once PRIMARY enters Completing (while
  //    DAEMON is still Running), new admissions are rejected and Pending steps
  //    are held until cancelled.
  {
    const std::vector<CranedId> nodes{"node-a", "node-b"};
    Ctld::JobInCtld job;
    init_container_job(job, 71, nodes);
    job.SetDaemonStep(MakeDaemonStep(&job, nodes));

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-a", TimestampAt(800), &ctx)
                     .has_value());
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-b", TimestampAt(801), &ctx)
                     .has_value());
    ASSERT_NE(job.PrimaryStep(), nullptr);
    EXPECT_TRUE(job.IsAcceptingNewSteps());

    auto* primary = job.PrimaryStep();
    primary->StepStatusChange(crane::grpc::Starting, 0, "", "node-a",
                              TimestampAt(802), &ctx);
    primary->StepStatusChange(crane::grpc::Starting, 0, "", "node-b",
                              TimestampAt(802), &ctx);
    primary->StepStatusChange(crane::grpc::Completing, 0, "", "node-a",
                              TimestampAt(803), &ctx);
    // Normal partial node completion without failure keeps admission open.
    EXPECT_EQ(primary->Status(), crane::grpc::JobStatus::Running);
    EXPECT_TRUE(job.IsAcceptingNewSteps());
    primary->StepStatusChange(crane::grpc::Completing, 0, "", "node-b",
                              TimestampAt(803), &ctx);
    EXPECT_EQ(primary->Status(), crane::grpc::JobStatus::Completing);
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Running);
    EXPECT_FALSE(job.IsAcceptingNewSteps());

    auto* late_during_primary_completing =
        queue_step(job, crane::grpc::Container);
    std::vector<Ctld::CommonStepInCtld*> scheduled;
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());

    primary->StepStatusChange(crane::grpc::Completed, 0, "", "node-a",
                              TimestampAt(804), &ctx);
    primary->StepStatusChange(crane::grpc::Completed, 0, "", "node-b",
                              TimestampAt(804), &ctx);
    EXPECT_EQ(job.GetStep(late_during_primary_completing->StepId()), nullptr);
    EXPECT_EQ(late_during_primary_completing->Status(), crane::grpc::Cancelled);
  }

  // 2a-bis. Recorded terminal failure on PRIMARY (while aggregate status is
  //         still Running) and recorded failure on Configuring DAEMON both
  //         close admission and hold Pending steps without waiting for all
  //         nodes to enter Completing.
  {
    const std::vector<CranedId> nodes{"node-a", "node-b"};
    Ctld::JobInCtld job;
    init_container_job(job, 75, nodes);
    job.SetDaemonStep(MakeDaemonStep(&job, nodes));
    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-a", TimestampAt(804), &ctx)
                     .has_value());
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-b", TimestampAt(804), &ctx)
                     .has_value());
    auto* primary = job.PrimaryStep();
    ASSERT_NE(primary, nullptr);
    primary->StepStatusChange(crane::grpc::Starting, 0, "", "node-a",
                              TimestampAt(805), &ctx);
    primary->StepStatusChange(crane::grpc::Starting, 0, "", "node-b",
                              TimestampAt(805), &ctx);
    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Failed, 1U,
                                        "node-a failed", "node-a",
                                        TimestampAt(806), &ctx)
                     .has_value());
    EXPECT_EQ(primary->Status(), crane::grpc::JobStatus::Running);
    EXPECT_EQ(primary->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_FALSE(job.IsAcceptingNewSteps());

    auto* held_on_primary_fail = queue_step(job, crane::grpc::Container);
    std::vector<Ctld::CommonStepInCtld*> scheduled;
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());
    EXPECT_EQ(held_on_primary_fail->Status(), crane::grpc::Pending);
  }
  {
    const std::vector<CranedId> nodes{"node-a"};
    Ctld::JobInCtld job;
    init_container_job(job, 76, nodes);
    auto daemon = MakeDaemonStep(&job, nodes);
    daemon->SetCtldPrologPending(true);
    job.SetDaemonStep(std::move(daemon));
    EXPECT_TRUE(job.IsAcceptingNewSteps());

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Failed,
                         ExitCode::EC_PROLOG_ERR, "ctld prolog failed",
                         kCtldPrologInternalNodeIndex, TimestampAt(807), &ctx)
                     .has_value());
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Configuring);
    EXPECT_EQ(job.DaemonStep()->PendingFinalStatus(),
              crane::grpc::JobStatus::Failed);
    EXPECT_FALSE(job.IsAcceptingNewSteps());
  }

  // 2b. Dual-node DAEMON where only node-a enters Completing keeps aggregate
  //     DAEMON status Running, yet must reject admission and hold Pending
  //     steps; once node-b also enters Completing, Pending steps cancel
  //     immediately.
  {
    const std::vector<CranedId> nodes{"node-a", "node-b"};
    Ctld::JobInCtld job;
    init_container_job(job, 74, nodes);
    auto daemon = MakeDaemonStep(&job, nodes);
    daemon->SetStatus(crane::grpc::JobStatus::Running);
    job.SetDaemonStep(std::move(daemon));
    auto* peer = queue_step(job, crane::grpc::Container);

    std::vector<Ctld::CommonStepInCtld*> scheduled;
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 1U);
    EXPECT_EQ(scheduled.size(), 1U);

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                        "", "node-a", TimestampAt(805), &ctx)
                     .has_value());
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Running);
    EXPECT_FALSE(job.IsAcceptingNewSteps());

    auto* held_on_partial_daemon_exit = queue_step(job, crane::grpc::Container);
    scheduled.clear();
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());

    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                        "", "node-b", TimestampAt(806), &ctx)
                     .has_value());
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Completing);
    EXPECT_EQ(job.GetStep(held_on_partial_daemon_exit->StepId()), nullptr);
    EXPECT_EQ(held_on_partial_daemon_exit->Status(), crane::grpc::Cancelled);

    // Another late submission arriving before the last active peer exits is
    // cancelled when the last peer finishes.
    ASSERT_EQ(peer->CranedIds().size(), 1U);
    const CranedId peer_node = peer->CranedIds().front();
    job.SetPrimaryStepStatus(crane::grpc::JobStatus::Completed);
    peer->StepStatusChange(crane::grpc::Starting, 0, "", peer_node,
                           TimestampAt(807), &ctx);
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                        "", "node-a", TimestampAt(808), &ctx)
                     .has_value());
    ASSERT_FALSE(job.DaemonStep()
                     ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                        "", "node-b", TimestampAt(808), &ctx)
                     .has_value());
    auto* last = queue_step(job, crane::grpc::Container);
    peer->StepStatusChange(crane::grpc::Completing, 0, "", peer_node,
                           TimestampAt(809), &ctx);
    auto result = peer->StepStatusChange(crane::grpc::Completed, 0, "",
                                         peer_node, TimestampAt(810), &ctx);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->first, crane::grpc::Completed);
    EXPECT_TRUE(ctx.step_raw_ptrs.contains(last));
    EXPECT_EQ(last->Status(), crane::grpc::Cancelled);
    EXPECT_TRUE(job.AllStepsFinished());
  }

  // 3. Configure failure and cancel during Configuring cancel all waiting
  //    Pending COMMON steps and preserve normal DAEMON terminal cleanup.
  for (bool cancel : {false, true}) {
    const std::vector<CranedId> nodes{"node-a"};
    Ctld::JobInCtld job;
    init_container_job(job, cancel ? 73 : 72, nodes);
    job.SetDaemonStep(MakeDaemonStep(&job, nodes));
    auto* pending_step = queue_step(job, crane::grpc::Container);
    auto* native = queue_step(job, crane::grpc::Interactive);
    int cancel_callbacks = 0;
    int complete_callbacks = 0;
    step_id_t cancelled_step_id = 0;
    step_id_t completed_step_id = 0;
    bool sent_completion_ack = false;
    std::string completed_cfored;
    native->ia_meta.emplace();
    native->ia_meta->cfored_name = "login-a";
    native->ia_meta->cb_step_cancel = [&](const auto& args) {
      ++cancel_callbacks;
      cancelled_step_id = args.step_id;
    };
    native->ia_meta->cb_step_completed = [&](const auto& args) {
      ++complete_callbacks;
      completed_step_id = args.step_id;
      sent_completion_ack = args.send_completion_ack;
      completed_cfored = args.cfored_name;
    };
    std::vector<Ctld::CommonStepInCtld*> scheduled;
    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 0U);
    EXPECT_TRUE(scheduled.empty());
    if (cancel) {
      job.SetCancelRequested(true);
      EXPECT_FALSE(job.IsAcceptingNewSteps());
    }

    Ctld::StepStatusChangeContext ctx;
    auto* daemon_step = job.DaemonStep();
    ASSERT_FALSE(
        daemon_step
            ->StepStatusChange(cancel ? crane::grpc::JobStatus::Running
                                      : crane::grpc::JobStatus::Completing,
                               0U, "", "node-a", TimestampAt(810), &ctx)
            .has_value());
    EXPECT_EQ(daemon_step->Status(), crane::grpc::JobStatus::Completing);
    ExpectStepFreeRequested(ctx, "node-a", job.JobId(), kDaemonStepId);
    for (auto* step : {pending_step, native}) {
      EXPECT_EQ(job.GetStep(step->StepId()), nullptr);
      EXPECT_TRUE(ctx.step_raw_ptrs.contains(step));
      EXPECT_EQ(step->Status(), crane::grpc::JobStatus::Cancelled);
    }
    EXPECT_EQ(cancel_callbacks, 1);
    EXPECT_EQ(cancelled_step_id, native->StepId());
    EXPECT_EQ(complete_callbacks, 1);
    EXPECT_EQ(completed_step_id, native->StepId());
    EXPECT_TRUE(sent_completion_ack);
    EXPECT_EQ(completed_cfored, "login-a");

    EXPECT_EQ(job.SchedulePendingSteps(&scheduled), 2U);
    EXPECT_TRUE(scheduled.empty());

    auto final_res =
        daemon_step->StepStatusChange(cancel ? crane::grpc::JobStatus::Completed
                                             : crane::grpc::JobStatus::Failed,
                                      cancel ? 0U : ExitCode::EC_PROLOG_ERR,
                                      cancel ? "" : "Prolog failed status=1:0",
                                      "node-a", TimestampAt(811), &ctx);
    ASSERT_TRUE(final_res.has_value());
    EXPECT_EQ(final_res->first, cancel ? crane::grpc::JobStatus::Cancelled
                                       : crane::grpc::JobStatus::Failed);
    EXPECT_EQ(job.DaemonStep(), nullptr);
  }
}

namespace {

struct CompletingStep {
  Ctld::JobInCtld job{};
  Ctld::StepInCtld* step;

  CompletingStep(crane::grpc::StepType type,
                 const std::vector<CranedId>& nodes) {
    job.type = crane::grpc::Batch;
    job.SetJobId(70);
    job.SetStartTime(absl::FromUnixSeconds(1000));
    job.SetEndTime(absl::FromUnixSeconds(1060));
    job.SetStatus(crane::grpc::Running);
    job.SetDaemonStep(MakeDaemonStep(&job, nodes));
    job.DaemonStep()->SetConfiguringNodes({});
    if (type == crane::grpc::DAEMON) {
      job.SetPrimaryStepStatus(crane::grpc::Completed);
      step = job.DaemonStep();
    } else {
      job.SetPrimaryStepStatus(crane::grpc::Invalid);
      job.DaemonStep()->SetStatus(crane::grpc::Running);
      job.SetPrimaryStep(MakePrimaryStep(&job, nodes));
      step = job.PrimaryStep();
      step->SetConfiguringNodes({});
    }
    step->MutableStepToCtld()->set_job_id(job.JobId());
    step->MutableStepToCtld()->set_type(job.type);
    step->SetStartTime(job.StartTime());
    step->SetEndTime(job.EndTime());
    step->SetStatus(crane::grpc::Completing);
  }

  void RecoverFrom(const CompletingStep& original) {
    crane::grpc::StepInEmbeddedDb snapshot;
    *snapshot.mutable_step_to_ctld() = original.step->StepToCtld();
    *snapshot.mutable_runtime_attr() = original.step->RuntimeAttr();
    crane::grpc::StepInEmbeddedDb stored;
    ASSERT_TRUE(stored.ParseFromString(snapshot.SerializeAsString()));
    step->RecoverFromDb(job, stored);
  }

  auto Report(const CranedId& node, int64_t seconds,
              Ctld::StepStatusChangeContext& ctx, bool synthetic = false,
              crane::grpc::JobStatus status = crane::grpc::Completed) {
    const uint32_t code =
        status == crane::grpc::Failed ? ExitCode::EC_CRANED_DOWN : 0U;
    if (auto* primary = job.PrimaryStep())
      return primary->StepStatusChange(status, code, "", node,
                                       TimestampAt(seconds), &ctx, std::nullopt,
                                       false, synthetic);
    return job.DaemonStep()->StepStatusChange(
        status, code, "", node, TimestampAt(seconds), &ctx, synthetic);
  }

  void ExpectFinish(const CranedId& node, int64_t seconds, int64_t expected,
                    bool synthetic = false) {
    Ctld::StepStatusChangeContext ctx;
    const bool finishes_job = step == job.DaemonStep();
    ASSERT_EQ(Report(node, seconds, ctx, synthetic).has_value(), finishes_job);
    ASSERT_TRUE(ctx.step_raw_ptrs.contains(step));
    EXPECT_EQ(step->EndTime(), absl::FromUnixSeconds(expected));
    EXPECT_EQ(job.LastStepEndTime(), absl::FromUnixSeconds(expected));
  }
};

}  // namespace

TEST(CtldStepStateMachineTest,
     PartialNodeEndTimePersistedAcrossRecoveryForDaemonAndCommonSteps) {
  const std::vector<CranedId> nodes{"node-a", "node-b"};
  for (auto type : {crane::grpc::DAEMON, crane::grpc::PRIMARY}) {
    SCOPED_TRACE(type);
    CompletingStep original(type, nodes);
    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(original.Report("node-a", 1090, ctx));
    EXPECT_TRUE(ctx.rn_step_raw_ptrs.contains(original.step));

    CompletingStep recovered(type, nodes);
    recovered.RecoverFrom(original);
    recovered.ExpectFinish("node-b", 1060, 1090, /*synthetic=*/true);
  }
}

TEST(CtldStepStateMachineTest,
     DuplicateSyntheticCompletionDoesNotInflateConfirmedExitTime) {
  CompletingStep daemon(crane::grpc::DAEMON, {"node-a", "node-b"});
  Ctld::StepStatusChangeContext ctx;
  ASSERT_FALSE(daemon.Report("node-a", 1030, ctx));
  ASSERT_FALSE(daemon.Report("node-a", 1050, ctx, /*synthetic=*/true));
  daemon.ExpectFinish("node-b", 1040, 1040);
}

TEST(CtldStepStateMachineTest,
     RetriedRealExitReplacesEarlierSyntheticCompletionWhileStepIsOpen) {
  struct Case {
    crane::grpc::StepType type;
    bool restart;
    int64_t real_exit;
    int64_t expected;
  };
  for (const auto& tc : {Case{crane::grpc::DAEMON, false, 1090, 1090},
                         Case{crane::grpc::PRIMARY, false, 1030, 1040},
                         Case{crane::grpc::DAEMON, true, 1090, 1090},
                         Case{crane::grpc::DAEMON, true, 1055, 1055},
                         Case{crane::grpc::PRIMARY, true, 1090, 1090},
                         Case{crane::grpc::PRIMARY, true, 1030, 1050}}) {
    SCOPED_TRACE(::testing::Message()
                 << "type=" << tc.type << " restart=" << tc.restart
                 << " real_exit=" << tc.real_exit);
    std::vector<CranedId> nodes{"node-a", "node-b"};
    if (tc.restart) nodes.emplace_back("node-c");
    CompletingStep original(tc.type, nodes);
    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(original.Report("node-a", 1060, ctx, /*synthetic=*/true,
                                 crane::grpc::Failed));
    ASSERT_TRUE(ctx.rn_step_raw_ptrs.contains(original.step));

    std::optional<CompletingStep> recovered;
    if (tc.restart) {
      // Correcting A must leave C's estimate intact across recovery.
      ASSERT_FALSE(original.Report("node-c", 1050, ctx, /*synthetic=*/true));
      recovered.emplace(tc.type, nodes).RecoverFrom(original);
    }
    auto& current = tc.restart ? *recovered : original;
    Ctld::StepStatusChangeContext retry;
    ASSERT_FALSE(current.Report("node-a", tc.real_exit, retry));
    EXPECT_TRUE(retry.rn_step_raw_ptrs.contains(current.step));
    current.ExpectFinish("node-b", 1040, tc.expected);
  }
}

TEST(CtldStepStateMachineTest, PrimaryStepStartHookSnapshot) {
  struct PluginEnabledGuard {
    bool original{g_config.Plugin.Enabled};
    ~PluginEnabledGuard() { g_config.Plugin.Enabled = original; }
  } restore_plugin;
  g_config.Plugin.Enabled = true;

  auto init_job = [](Ctld::JobInCtld& j, job_id_t id,
                     const std::vector<CranedId>& nodes) {
    j.type = crane::grpc::Batch;
    j.SetJobId(id);
    j.SetStatus(crane::grpc::JobStatus::Configuring);
    SetupJobAllocation(j, nodes);
    j.SetPrimaryStep(MakePrimaryStep(&j, nodes));
  };

  // Multi-node Batch executes only on the first allocated node while retaining
  // all allocated nodes in craned_list.
  Ctld::JobInCtld batch_job{};
  batch_job.type = crane::grpc::Batch;
  batch_job.SetJobId(62);
  batch_job.SetStatus(crane::grpc::JobStatus::Configuring);
  SetupJobAllocation(batch_job, {"node-1", "node-2"});
  batch_job.executing_craned_ids = {"node-1"};
  batch_job.SetPrimaryStep(MakePrimaryStep(&batch_job, {"node-1"}));
  batch_job.SetUsername("alice");
  batch_job.name = "begin-mail";
  batch_job.extra_attr = R"({"mail":{"type":"BEGIN"}})";
  batch_job.allocated_craneds_regex = "node-[1-2]";
  batch_job.SetStartTime(absl::FromUnixSeconds(700));
  {
    Ctld::StepStatusChangeContext ctx;
    batch_job.PrimaryStep()->StepStatusChange(crane::grpc::JobStatus::Starting,
                                              0U, "", "node-1",
                                              TimestampAt(701), &ctx);
    ASSERT_EQ(ctx.started_jobs.size(), 1U);
    EXPECT_EQ(ctx.started_jobs[0].job_id(), 62U);
    EXPECT_EQ(ctx.started_jobs[0].status(), crane::grpc::JobStatus::Running);
    EXPECT_EQ(ctx.started_jobs[0].username(), "alice");
    EXPECT_EQ(ctx.started_jobs[0].extra_attr(), R"({"mail":{"type":"BEGIN"}})");
    EXPECT_EQ(ctx.started_jobs[0].craned_list(), "node-[1-2]");
    EXPECT_EQ(ctx.started_jobs[0].start_time().seconds(), 700);
    EXPECT_EQ(ctx.started_jobs[0].requeue_count(), 0);
    ASSERT_EQ(ctx.started_jobs[0].execution_node_size(), 1);
    EXPECT_EQ(ctx.started_jobs[0].execution_node(0), "node-1");
  }

  // Multi-node Interactive job snapshots all execution nodes and requeue_count.
  Ctld::JobInCtld job{};
  init_job(job, 65, {"node-1", "node-2"});
  auto interactive_attr = job.RuntimeAttr();
  interactive_attr.set_requeue_count(2);
  job.SetFieldsByRuntimeAttrOfJob(interactive_attr);
  job.type = crane::grpc::Interactive;
  job.PrimaryStep()->type = crane::grpc::Interactive;
  job.SetUsername("bob");
  job.allocated_craneds_regex = "node-[1-2]";
  job.executing_craned_ids = {"node-1", "node-2"};
  job.SetStartTime(absl::FromUnixSeconds(800));
  {
    Ctld::StepStatusChangeContext ctx;
    job.PrimaryStep()->StepStatusChange(crane::grpc::JobStatus::Starting, 0U,
                                        "", "node-1", TimestampAt(801), &ctx);
    EXPECT_TRUE(ctx.started_jobs.empty());
    job.PrimaryStep()->StepStatusChange(crane::grpc::JobStatus::Starting, 0U,
                                        "", "node-2", TimestampAt(802), &ctx);
    ASSERT_EQ(ctx.started_jobs.size(), 1U);
    EXPECT_EQ(ctx.started_jobs[0].job_id(), 65U);
    EXPECT_EQ(ctx.started_jobs[0].start_time().seconds(), 800);
    EXPECT_EQ(ctx.started_jobs[0].requeue_count(), 2);
    ASSERT_EQ(ctx.started_jobs[0].execution_node_size(), 2);
    EXPECT_EQ(ctx.started_jobs[0].execution_node(0), "node-1");
    EXPECT_EQ(ctx.started_jobs[0].execution_node(1), "node-2");
  }

  // Non-primary step entering Running must not snapshot a job StartHook.
  {
    auto secondary = MakePrimaryStep(&job, {"node-1"});
    secondary->SetStepType(crane::grpc::StepType::COMMON);
    secondary->SetStepId(1);
    secondary->SetStepDbId(1);
    Ctld::StepStatusChangeContext ctx;
    secondary->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                "node-1", TimestampAt(703), &ctx);
    EXPECT_TRUE(ctx.started_jobs.empty());
  }

  // Cancelled job during Configuring or disabled plugin config skips snapshot.
  {
    Ctld::JobInCtld cancelled{};
    init_job(cancelled, 63, {"node-1"});
    cancelled.SetCancelRequested(true);
    Ctld::StepStatusChangeContext ctx;
    cancelled.PrimaryStep()->StepStatusChange(crane::grpc::JobStatus::Starting,
                                              0U, "", "node-1",
                                              TimestampAt(704), &ctx);
    EXPECT_TRUE(ctx.started_jobs.empty());
  }
  {
    g_config.Plugin.Enabled = false;
    Ctld::JobInCtld disabled{};
    init_job(disabled, 64, {"node-1"});
    Ctld::StepStatusChangeContext ctx;
    disabled.PrimaryStep()->StepStatusChange(crane::grpc::JobStatus::Starting,
                                             0U, "", "node-1", TimestampAt(705),
                                             &ctx);
    EXPECT_TRUE(ctx.started_jobs.empty());
  }
}

TEST(CtldStepClockSkewTest,
     StepOnNodeFinishUsesMonotonicElapsedOverSkewedNodeWallClock) {
  for (const int64_t skew_sec : {-80LL, +217LL}) {
    SCOPED_TRACE(skew_sec);
    Ctld::JobInCtld job;
    job.SetJobId(88);
    const absl::Time start = absl::FromUnixSeconds(1700000000);
    job.SetStartTime(start);
    auto step = MakePrimaryStep(&job, {"node-a"});
    step->SetStartTime(start);
    step->SetStatus(crane::grpc::Running);
    step->SetConfiguringNodes({});
    step->SetRunningNodes({"node-a"});
    Ctld::StepStatusChangeContext ctx;

    // Even if node-a's wall clock is skewed -80s or +217s, monotonic_elapsed_ms
    // (20050ms) resolves end_time cleanly in CraneCtld's clock domain.
    const auto skewed_ts = TimestampAt(1700000000 + 20 + skew_sec);
    step->StepStatusChange(crane::grpc::Completing,
                           ExitCode::EC_EXCEED_TIME_LIMIT, "time limit",
                           "node-a", skewed_ts, &ctx,
                           crane::grpc::ExceedTimeLimit, /*mpi_failure=*/false,
                           /*is_synthetic=*/false, /*node_launch_fault=*/false,
                           /*node_drain_reason=*/{},
                           /*monotonic_elapsed_ms=*/20050);
    step->StepStatusChange(crane::grpc::ExceedTimeLimit,
                           ExitCode::EC_EXCEED_TIME_LIMIT, "time limit",
                           "node-a", skewed_ts, &ctx, std::nullopt,
                           /*mpi_failure=*/false, /*is_synthetic=*/false,
                           /*node_launch_fault=*/false,
                           /*node_drain_reason=*/{},
                           /*monotonic_elapsed_ms=*/20050);

    EXPECT_EQ(step->EndTime(), absl::FromUnixSeconds(1700000020));
    EXPECT_EQ(
        util::accounting::ElapsedSeconds(step->StartTime(), step->EndTime()),
        20LL);
  }
}

TEST(CtldStepClockSkewTest,
     StepOnNodeFinishFallbacksMultiNodeMaxAndDaemonStep) {
  const absl::Time start = absl::FromUnixSeconds(1700000000);

  // 1. Missing or negative monotonic_elapsed_ms and synthetic finishes fall
  // back to the controller-domain timestamp passed in by CtldGrpcServer.
  for (const auto& [is_synthetic, mono_ms, expected_end_sec] :
       std::vector<std::tuple<bool, std::optional<int64_t>, int64_t>>{
           {false, std::nullopt, 1700000035},
           {false, -500LL, 1700000035},
           {true, 5000LL, 1700000035},
       }) {
    Ctld::JobInCtld job;
    job.SetJobId(89);
    job.SetStartTime(start);
    auto step = MakePrimaryStep(&job, {"node-a"});
    step->SetStartTime(start);
    step->SetStatus(crane::grpc::Completing);
    step->SetConfiguringNodes({});
    step->SetRunningNodes({"node-a"});
    Ctld::StepStatusChangeContext ctx;

    const auto ctld_ts = TimestampAt(1700000035);
    step->StepStatusChange(crane::grpc::Failed, ExitCode::EC_CRANED_DOWN,
                           "fallback", "node-a", ctld_ts, &ctx, std::nullopt,
                           /*mpi_failure=*/false, is_synthetic,
                           /*node_launch_fault=*/false,
                           /*node_drain_reason=*/{}, mono_ms);
    EXPECT_EQ(step->EndTime(), absl::FromUnixSeconds(expected_end_sec));
  }

  // 2. Multi-node max aggregation picks the maximum monotonic elapsed across
  // nodes regardless of skewed wall-clock timestamps.
  {
    Ctld::JobInCtld job;
    job.SetJobId(90);
    job.SetStartTime(start);
    auto step = MakePrimaryStep(&job, {"node-a", "node-b"});
    step->SetStartTime(start);
    step->SetStatus(crane::grpc::Completing);
    step->SetConfiguringNodes({});
    step->SetRunningNodes({"node-a", "node-b"});
    Ctld::StepStatusChangeContext ctx;

    step->StepStatusChange(crane::grpc::Completed, 0, "", "node-a",
                           TimestampAt(1700000500), &ctx, std::nullopt, false,
                           false, false, {}, /*monotonic_elapsed_ms=*/12000);
    step->StepStatusChange(crane::grpc::Completed, 0, "", "node-b",
                           TimestampAt(1699999900), &ctx, std::nullopt, false,
                           false, false, {}, /*monotonic_elapsed_ms=*/18000);
    EXPECT_EQ(step->EndTime(), absl::FromUnixSeconds(1700000018));
  }

  // 3. DaemonStepInCtld also resolves end_time from monotonic_elapsed_ms.
  {
    CompletingStep daemon(crane::grpc::DAEMON, {"node-a"});
    daemon.job.SetStartTime(start);
    daemon.step->SetStartTime(start);
    Ctld::StepStatusChangeContext ctx;

    daemon.job.DaemonStep()->StepStatusChange(
        crane::grpc::Completed, 0, "", "node-a", TimestampAt(1699999920), &ctx,
        /*is_synthetic=*/false, /*node_launch_fault=*/false,
        /*node_drain_reason=*/{}, /*monotonic_elapsed_ms=*/25000);
    EXPECT_EQ(daemon.step->EndTime(), absl::FromUnixSeconds(1700000025));
  }

  // 4. Live controller timestamp within 2s of exact_start + monotonic_elapsed
  // preserves the controller completion second (no 1s early truncation on
  // sub-second start_time / dispatch RTT), while a 40s-delayed report anchors
  // on exact_start + monotonic_elapsed.
  {
    const absl::Time exact_start =
        absl::FromUnixSeconds(1700000011) + absl::Milliseconds(950);
    {
      Ctld::JobInCtld job;
      job.SetJobId(92);
      job.SetStartTime(exact_start);
      auto step = MakePrimaryStep(&job, {"node-a"});
      step->SetStartTime(exact_start);
      step->SetStatus(crane::grpc::Completing);
      step->SetConfiguringNodes({});
      step->SetRunningNodes({"node-a"});
      Ctld::StepStatusChangeContext ctx;

      google::protobuf::Timestamp live_ctld_ts;
      live_ctld_ts.set_seconds(1700000015);
      live_ctld_ts.set_nanos(50'000'000);
      step->StepStatusChange(crane::grpc::Deadline,
                             ExitCode::EC_REACHED_DEADLINE, "deadline",
                             "node-a", live_ctld_ts, &ctx, std::nullopt, false,
                             false, false, {}, /*monotonic_elapsed_ms=*/3020);
      EXPECT_EQ(step->EndTime(), absl::FromUnixSeconds(1700000015));
    }
    {
      Ctld::JobInCtld job;
      job.SetJobId(93);
      job.SetStartTime(exact_start);
      auto step = MakePrimaryStep(&job, {"node-a"});
      step->SetStartTime(exact_start);
      step->SetStatus(crane::grpc::Completing);
      step->SetConfiguringNodes({});
      step->SetRunningNodes({"node-a"});
      Ctld::StepStatusChangeContext ctx;

      // 40s delayed report must NOT inflate end_time to 1700000055.
      step->StepStatusChange(crane::grpc::Deadline,
                             ExitCode::EC_REACHED_DEADLINE, "deadline",
                             "node-a", TimestampAt(1700000055), &ctx,
                             std::nullopt, false, false, false, {},
                             /*monotonic_elapsed_ms=*/3100);
      EXPECT_EQ(step->EndTime(), absl::FromUnixSeconds(1700000015));
    }
  }
}

TEST(CtldStepClockSkewTest,
     NodeClockSkewTrackerWarnsRateLimitedAndLogsRecovery) {
  using util::accounting::ClockSkewEvent;
  using util::accounting::NodeClockSkewTracker;

  NodeClockSkewTracker tracker(/*warn_threshold_sec=*/5,
                               std::chrono::seconds(300));
  const auto t0 = std::chrono::steady_clock::now();

  // Within threshold (+/- 4s): no warning.
  auto obs = tracker.Observe("cn01", 1004, 1000, /*always_warn=*/true, t0);
  EXPECT_EQ(obs.event, ClockSkewEvent::kNone);
  EXPECT_EQ(obs.skew_sec, 4);

  // Register with +30s skew warns immediately.
  obs = tracker.Observe("cn01", 1030, 1000, /*always_warn=*/true, t0);
  EXPECT_EQ(obs.event, ClockSkewEvent::kWarn);
  EXPECT_EQ(obs.skew_sec, 30);

  // Subsequent ping within warn_interval is rate-limited.
  obs = tracker.Observe("cn01", 1031, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(15));
  EXPECT_EQ(obs.event, ClockSkewEvent::kNone);

  // Ping after warn_interval warns again.
  obs = tracker.Observe("cn01", 920, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(300));
  EXPECT_EQ(obs.event, ClockSkewEvent::kWarn);
  EXPECT_EQ(obs.skew_sec, -80);

  // Re-register while still skewed always warns.
  obs = tracker.Observe("cn01", 920, 1000, /*always_warn=*/true,
                        t0 + std::chrono::seconds(305));
  EXPECT_EQ(obs.event, ClockSkewEvent::kWarn);

  // Hysteresis around threshold boundary (4s) must not flap kResolved/kWarn.
  obs = tracker.Observe("cn01", 1004, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(310));
  EXPECT_EQ(obs.event, ClockSkewEvent::kNone);
  obs = tracker.Observe("cn01", 1005, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(315));
  EXPECT_EQ(obs.event, ClockSkewEvent::kNone);

  // Returning clearly within threshold emits a single recovery notice.
  obs = tracker.Observe("cn01", 1002, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(320));
  EXPECT_EQ(obs.event, ClockSkewEvent::kResolved);
  obs = tracker.Observe("cn01", 1001, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(335));
  EXPECT_EQ(obs.event, ClockSkewEvent::kNone);

  // Extreme wire timestamps must not trigger signed-overflow UB, and returning
  // within threshold after the warn interval resolves and clears the state.
  obs = tracker.Observe("cn02", std::numeric_limits<int64_t>::max(), -10,
                        /*always_warn=*/false, t0);
  EXPECT_EQ(obs.event, ClockSkewEvent::kWarn);
  EXPECT_EQ(obs.skew_sec, std::numeric_limits<int64_t>::max());
  EXPECT_TRUE(tracker.IsSkewed("cn02"));
  obs = tracker.Observe("cn02", 1000, 1000, /*always_warn=*/false,
                        t0 + std::chrono::seconds(301));
  EXPECT_EQ(obs.event, ClockSkewEvent::kResolved);
  EXPECT_FALSE(tracker.IsSkewed("cn02"));

  // Stale cleanup is rate-limited by monotonic time and still enforces the
  // 1-hour retention policy when the cleanup interval elapses.
  NodeClockSkewTracker sweep_tracker(/*warn_threshold_sec=*/5,
                                     std::chrono::seconds(300));
  for (int i = 0; i < 65; ++i) {
    sweep_tracker.Observe("stale-" + std::to_string(i), 1015, 1000,
                          /*always_warn=*/false, t0);
  }
  EXPECT_TRUE(sweep_tracker.IsSkewed("stale-0"));
  // Sweep at +55m (past the 10m cleanup cadence, before 1h expiry): nothing is
  // expired yet and the next sweep is scheduled for +65m.
  sweep_tracker.Observe("active-node", 1015, 1000, /*always_warn=*/false,
                        t0 + std::chrono::minutes(55));
  EXPECT_TRUE(sweep_tracker.IsSkewed("stale-0"));
  // At +61m, stale-0 is past 1h retention, but before the +65m sweep deadline,
  // so Observe skips scanning the table.
  sweep_tracker.Observe("active-node", 1015, 1000, /*always_warn=*/false,
                        t0 + std::chrono::minutes(61));
  EXPECT_TRUE(sweep_tracker.IsSkewed("stale-0"));
  // At +65m, the scheduled sweep runs and prunes all 1h-stale entries.
  sweep_tracker.Observe("active-node", 1015, 1000, /*always_warn=*/false,
                        t0 + std::chrono::minutes(65));
  EXPECT_FALSE(sweep_tracker.IsSkewed("stale-0"));
  EXPECT_TRUE(sweep_tracker.IsSkewed("active-node"));
}

TEST(
    CtldStepClockSkewTest,
    PrimaryStepMonotonicOriginIgnoresDaemonConfiguringDelayAndSurvivesRestart) {
  // Simulate a job whose DaemonStep spent 10s in Configuring (e.g. prolog or
  // container setup) before InitPrimaryStepFromJob created the Primary step.
  Ctld::JobInCtld job;
  job.type = crane::grpc::Batch;
  job.SetJobId(91);
  job.name = "delayed-primary";
  job.time_limit = absl::Seconds(60);
  const absl::Time job_start =
      util::accounting::Normalize(absl::Now() - absl::Seconds(10));
  job.SetStartTime(job_start);
  job.SetEndTime(job_start + absl::Seconds(60));
  SetupJobAllocation(job, {"node-a"});
  job.executing_craned_ids = {"node-a"};
  job.SetStepResAvail(job.AllocatedRes());

  auto primary = std::make_unique<Ctld::CommonStepInCtld>();
  primary->InitPrimaryStepFromJob(job);
  EXPECT_EQ(primary->StartTime(), job_start);
  ASSERT_TRUE(primary->RuntimeAttr().has_dispatch_time());

  // Pin deterministic dispatch origin at job_start + 10s and verify:
  // 1) GetStepToD exports dispatch_origin_time aligned with dispatch_time,
  // 2) pre-dispatch queueing (e.g. 5s before AllocSteps send, followed by 5s
  //    of execution -> monotonic_elapsed_ms = 10000ms) lands on the actual
  //    deadline (dispatch + 10s = job_start + 20s) for both timely delivery
  //    and late terminal report delivery (distinguishing pre-dispatch wait
  //    from late reporting), and
  // 3) a step recovered from EmbeddedDB across cranectld restart produces the
  //    exact same end_time.
  const absl::Time dispatch = job_start + absl::Seconds(10);
  primary->SetMonotonicOriginTime(dispatch);
  const auto primary_to_d = primary->GetStepToD("node-a");
  ASSERT_TRUE(primary_to_d.has_dispatch_origin_time());
  EXPECT_EQ(primary_to_d.dispatch_origin_time().seconds(),
            absl::ToUnixSeconds(dispatch));
  primary->SetStatus(crane::grpc::Completing);
  primary->SetConfiguringNodes({});
  primary->SetRunningNodes({"node-a"});

  crane::grpc::StepInEmbeddedDb persisted;
  *persisted.mutable_step_to_ctld() = primary->StepToCtld();
  *persisted.mutable_runtime_attr() = primary->RuntimeAttr();

  // Timeline: PRIMARY created at T=10s, queued 5s before AllocSteps at T=15s,
  // hits deadline at T=20s after 5s on node (pre_dispatch 5000ms + node 5000ms
  // = 10000ms). Delivery delay 0s (timely) vs 40s (late report at T=60s) must
  // both record end_time = T=20s (never rewinding to T=15s or inflating to
  // T=60s).
  constexpr int64_t kPreDispatchWaitMs = 5000;
  constexpr int64_t kNodeRuntimeMs = 5000;
  constexpr int64_t kReportedMonotonicElapsedMs =
      kPreDispatchWaitMs + kNodeRuntimeMs;
  const absl::Time expected_deadline = dispatch + absl::Seconds(10);

  for (const int64_t delivery_delay_sec : {0LL, 40LL}) {
    SCOPED_TRACE(delivery_delay_sec);
    const auto ctld_ts = TimestampAt(absl::ToUnixSeconds(expected_deadline) +
                                     delivery_delay_sec);

    Ctld::JobInCtld live_job;
    live_job.SetJobId(92);
    live_job.SetStartTime(job_start);
    auto live_step = MakePrimaryStep(&live_job, {"node-a"});
    live_step->SetStartTime(job_start);
    live_step->SetMonotonicOriginTime(dispatch);
    live_step->SetStatus(crane::grpc::Completing);
    live_step->SetConfiguringNodes({});
    live_step->SetRunningNodes({"node-a"});
    Ctld::StepStatusChangeContext live_ctx;
    live_step->StepStatusChange(
        crane::grpc::Deadline, ExitCode::EC_REACHED_DEADLINE, "deadline",
        "node-a", ctld_ts, &live_ctx, std::nullopt, /*mpi_failure=*/false,
        /*is_synthetic=*/false, /*node_launch_fault=*/false,
        /*node_drain_reason=*/{}, kReportedMonotonicElapsedMs);

    Ctld::JobInCtld recovered_job;
    recovered_job.SetJobId(91);
    recovered_job.SetStartTime(job_start);
    auto recovered_step = std::make_unique<Ctld::CommonStepInCtld>();
    recovered_step->RecoverFromDb(recovered_job, persisted);
    Ctld::StepStatusChangeContext rec_ctx;
    recovered_step->StepStatusChange(
        crane::grpc::Deadline, ExitCode::EC_REACHED_DEADLINE, "deadline",
        "node-a", ctld_ts, &rec_ctx, std::nullopt, /*mpi_failure=*/false,
        /*is_synthetic=*/false, /*node_launch_fault=*/false,
        /*node_drain_reason=*/{}, kReportedMonotonicElapsedMs);

    EXPECT_EQ(live_step->EndTime(), expected_deadline);
    EXPECT_EQ(recovered_step->EndTime(), live_step->EndTime());
  }

  // Legacy EmbeddedDB records lacking dispatch_time fall back cleanly to
  // start_time without failing recovery.
  crane::grpc::StepInEmbeddedDb legacy_persisted = persisted;
  legacy_persisted.mutable_runtime_attr()->clear_dispatch_time();
  Ctld::JobInCtld legacy_job;
  legacy_job.SetJobId(93);
  legacy_job.SetStartTime(job_start);
  auto legacy_step = std::make_unique<Ctld::CommonStepInCtld>();
  legacy_step->RecoverFromDb(legacy_job, legacy_persisted);
  Ctld::StepStatusChangeContext legacy_ctx;
  legacy_step->StepStatusChange(
      crane::grpc::Completed, 0U, "", "node-a",
      TimestampAt(absl::ToUnixSeconds(job_start) + 30), &legacy_ctx,
      std::nullopt, /*mpi_failure=*/false, /*is_synthetic=*/false,
      /*node_launch_fault=*/false, /*node_drain_reason=*/{},
      /*monotonic_elapsed_ms=*/30000);
  EXPECT_EQ(legacy_step->EndTime(), job_start + absl::Seconds(30));
}
