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
#include "Node/CranedMetaContainer.h"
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
    proto_res.set_memory_sw_bytes(1024ULL * 1024 * 1024);
    alloc_res.AddResourceInNode(node, ResourceInNodeV3{proto_res});
  }
  job.SetAllocatedRes(std::move(alloc_res));
}

}  // namespace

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
  // trigger automatic requeue unless --requeue was explicitly requested.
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
    // Active peer step is still Configuring: Pending steps cancel immediately,
    // while Daemon defers Completing/FreeSteps until the active peer finishes.
    EXPECT_EQ(job.DaemonStep()->Status(), crane::grpc::JobStatus::Running);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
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

constexpr uint32_t kSigbusExitCode = ExitCode::kTerminationSignalBase + 7;

void InitRunningJob(Ctld::JobInCtld* job, job_id_t job_id,
                    const std::vector<CranedId>& daemon_nodes,
                    const std::vector<CranedId>& primary_nodes,
                    crane::grpc::JobType type = crane::grpc::Batch) {
  job->type = type;
  job->SetJobId(job_id);
  job->SetCranedIds(std::vector<CranedId>(daemon_nodes));
  job->SetStatus(crane::grpc::Running);
  job->SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
  job->SetDaemonStep(MakeDaemonStep(job, daemon_nodes));
  job->DaemonStep()->SetConfiguringNodes({});
  job->DaemonStep()->SetStatus(crane::grpc::JobStatus::Running);
  if (!primary_nodes.empty()) {
    job->SetPrimaryStep(MakePrimaryStep(job, primary_nodes));
    job->PrimaryStep()->type = type;
    job->PrimaryStep()->SetConfiguringNodes({});
    job->PrimaryStep()->SetStatus(crane::grpc::JobStatus::Running);
  }
}

Ctld::CommonStepInCtld* AddCommonStep(
    Ctld::JobInCtld* job, step_id_t step_id, const std::vector<CranedId>& nodes,
    crane::grpc::JobStatus status = crane::grpc::JobStatus::Running) {
  auto step = std::make_unique<Ctld::CommonStepInCtld>();
  step->type = crane::grpc::Interactive;
  step->job_id = job->JobId();
  step->SetStepType(crane::grpc::COMMON);
  step->SetStepId(step_id);
  if (!nodes.empty()) {
    std::unordered_set<CranedId> node_set(nodes.begin(), nodes.end());
    step->SetExecutionNodes(node_set);
    step->SetRunningNodes(node_set);
    step->SetConfiguringNodes({});
  }
  step->SetStatus(status);
  auto* raw = step.get();
  job->AddStep(std::move(step));
  return raw;
}

crane::grpc::StepInEmbeddedDb SnapshotStep(const Ctld::StepInCtld& step) {
  crane::grpc::StepInEmbeddedDb record;
  *record.mutable_step_to_ctld() = step.StepToCtld();
  *record.mutable_runtime_attr() = step.RuntimeAttr();
  record.mutable_step_to_ctld()->set_job_id(step.job_id);
  record.mutable_step_to_ctld()->set_type(step.type);
  return record;
}

crane::grpc::StepInEmbeddedDb MakeDaemonDbRecord(crane::grpc::JobStatus status,
                                                 uint32_t exit_code,
                                                 bool unexpected) {
  crane::grpc::StepInEmbeddedDb record;
  auto* attr = record.mutable_runtime_attr();
  attr->set_step_type(crane::grpc::DAEMON);
  attr->set_status(status);
  attr->set_exit_code(exit_code);
  attr->set_supervisor_unexpected_exit(unexpected);
  attr->mutable_end_time()->set_seconds(1000);
  return record;
}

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

TEST(CtldStepStateMachineTest,
     DaemonUnexpectedSupervisorExitCascadesAndPreservesSigbus) {
  // 1) Multi-node job with running + pending common steps.
  {
    constexpr job_id_t kJobId = 80;
    Ctld::JobInCtld job;
    InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a"});
    auto* daemon = job.DaemonStep();
    auto* primary = job.PrimaryStep();
    auto* step2 = AddCommonStep(&job, 2, {"node-a", "node-b"});
    auto* pending_ptr =
        AddCommonStep(&job, 3, {}, crane::grpc::JobStatus::Pending);

    Ctld::StepStatusChangeContext ctx;
    auto res = daemon->StepStatusChange(
        crane::grpc::JobStatus::Completing, kSigbusExitCode, "SIGBUS", "node-b",
        TimestampAt(900), &ctx, /*is_synthetic=*/false,
        /*node_launch_fault=*/false, /*node_drain_reason=*/{},
        /*supervisor_unexpected_exit=*/true);
    EXPECT_FALSE(res.has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
    EXPECT_EQ(daemon->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(daemon->PendingFinalExitCode(), kSigbusExitCode);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
    EXPECT_EQ(job.GetStep(3), nullptr);
    EXPECT_EQ(pending_ptr->Status(), crane::grpc::JobStatus::Cancelled);
    EXPECT_TRUE(
        ctx.craned_cancel_steps["node-a"][kJobId].contains(kPrimaryStepId));
    EXPECT_TRUE(ctx.craned_cancel_steps["node-a"][kJobId].contains(2));
    EXPECT_TRUE(ctx.craned_cancel_steps["node-b"][kJobId].contains(2));

    for (const auto& node : {"node-a", "node-b"}) {
      EXPECT_FALSE(step2
                       ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                          ExitCode::EC_TERMINATED, "", node,
                                          TimestampAt(901), &ctx)
                       .has_value());
    }
    for (const auto& node : {"node-a", "node-b"}) {
      EXPECT_FALSE(step2
                       ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                          ExitCode::EC_TERMINATED, "", node,
                                          TimestampAt(902), &ctx)
                       .has_value());
    }
    EXPECT_EQ(job.GetStep(2), nullptr);

    EXPECT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(903), &ctx)
                     .has_value());
    EXPECT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(904), &ctx)
                     .has_value());
    EXPECT_EQ(job.PrimaryStep(), nullptr);
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completing);
    ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);
    ExpectStepFreeRequested(ctx, "node-b", kJobId, kDaemonStepId);

    EXPECT_FALSE(daemon
                     ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                        "", "node-a", TimestampAt(905), &ctx)
                     .has_value());
    res = daemon->StepStatusChange(
        crane::grpc::JobStatus::Failed, kSigbusExitCode, "SIGBUS", "node-b",
        TimestampAt(906), &ctx, /*is_synthetic=*/false,
        /*node_launch_fault=*/false, /*node_drain_reason=*/{},
        /*supervisor_unexpected_exit=*/true);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(daemon->ExitCode(), kSigbusExitCode);
    EXPECT_EQ(*res,
              (std::pair{crane::grpc::JobStatus::Failed, kSigbusExitCode}));
    EXPECT_EQ(job.DaemonStep(), nullptr);
  }

  // 2) Single-node job still defers FreeSteps(daemon) until primary finishes.
  {
    constexpr job_id_t kJobId = 81;
    Ctld::JobInCtld job;
    InitRunningJob(&job, kJobId, {"node-a"}, {"node-a"});
    auto* daemon = job.DaemonStep();
    auto* primary = job.PrimaryStep();

    Ctld::StepStatusChangeContext ctx;
    EXPECT_FALSE(daemon
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Completing, kSigbusExitCode,
                         "SIGBUS", "node-a", TimestampAt(910), &ctx,
                         /*is_synthetic=*/false, /*node_launch_fault=*/false,
                         /*node_drain_reason=*/{},
                         /*supervisor_unexpected_exit=*/true)
                     .has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
    EXPECT_TRUE(
        ctx.craned_cancel_steps["node-a"][kJobId].contains(kPrimaryStepId));

    EXPECT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(911), &ctx)
                     .has_value());
    EXPECT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(912), &ctx)
                     .has_value());
    ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);

    auto res = daemon->StepStatusChange(
        crane::grpc::JobStatus::Failed, kSigbusExitCode, "SIGBUS", "node-a",
        TimestampAt(913), &ctx, /*is_synthetic=*/false,
        /*node_launch_fault=*/false, /*node_drain_reason=*/{},
        /*supervisor_unexpected_exit=*/true);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res,
              (std::pair{crane::grpc::JobStatus::Failed, kSigbusExitCode}));
  }
}

TEST(CtldStepStateMachineTest,
     MultiNodeDaemonUnexpectedExitCancelsConfiguringPrimaryWithoutLaunching) {
  constexpr job_id_t kJobId = 82;
  Ctld::JobInCtld job;
  InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a"});
  job.SetStatus(crane::grpc::Configuring);
  auto* daemon = job.DaemonStep();
  auto* primary = job.PrimaryStep();
  primary->SetConfiguringNodes({"node-a"});
  primary->SetStatus(crane::grpc::JobStatus::Configuring);

  Ctld::StepStatusChangeContext ctx;
  EXPECT_FALSE(daemon
                   ->StepStatusChange(
                       crane::grpc::JobStatus::Completing, kSigbusExitCode,
                       "SIGBUS", "node-b", TimestampAt(920), &ctx,
                       /*is_synthetic=*/false, /*node_launch_fault=*/false,
                       /*node_drain_reason=*/{},
                       /*supervisor_unexpected_exit=*/true)
                   .has_value());
  EXPECT_TRUE(ctx.craned_step_free_map.empty());
  EXPECT_EQ(daemon->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
  EXPECT_EQ(daemon->PendingFinalExitCode(), kSigbusExitCode);

  EXPECT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                      "node-a", TimestampAt(921), &ctx)
                   .has_value());
  EXPECT_TRUE(ctx.craned_step_exec_map.empty());
  EXPECT_TRUE(
      ctx.craned_cancel_steps["node-a"][kJobId].contains(kPrimaryStepId));
}

TEST(CtldStepStateMachineTest,
     MultiNodeNonDaemonUnexpectedExitCancelsPeersWhileNormalUserExitDoesNot) {
  // 1) Multi-node CommonStep and PrimaryStep unexpected supervisor exit both
  //    cancel peer nodes immediately and preserve SIGBUS.
  for (const bool is_primary : {false, true}) {
    const job_id_t job_id = is_primary ? 85 : 83;
    const step_id_t step_id = is_primary ? kPrimaryStepId : 2;
    Ctld::JobInCtld job;
    InitRunningJob(&job, job_id, {"node-a", "node-b"},
                   is_primary ? std::vector<CranedId>{"node-a", "node-b"}
                              : std::vector<CranedId>{"node-a"},
                   is_primary ? crane::grpc::Interactive : crane::grpc::Batch);
    auto* step = is_primary ? job.PrimaryStep()
                            : AddCommonStep(&job, 2, {"node-a", "node-b"});

    Ctld::StepStatusChangeContext ctx;
    EXPECT_FALSE(
        step->StepStatusChange(
                crane::grpc::JobStatus::Completing, kSigbusExitCode, "SIGBUS",
                "node-b", TimestampAt(930), &ctx, std::nullopt, false,
                /*is_synthetic=*/false, /*node_launch_fault=*/false,
                /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_EQ(step->Status(), crane::grpc::JobStatus::Running);
    EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(step->PendingFinalExitCode(), kSigbusExitCode);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
    EXPECT_TRUE(ctx.craned_cancel_steps["node-a"][job_id].contains(step_id));
    EXPECT_FALSE(ctx.craned_cancel_steps["node-b"][job_id].contains(step_id));

    EXPECT_FALSE(step->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(931), &ctx)
                     .has_value());
    EXPECT_EQ(step->Status(), crane::grpc::JobStatus::Completing);
    ExpectStepFreeRequested(ctx, "node-a", job_id, step_id);
    ExpectStepFreeRequested(ctx, "node-b", job_id, step_id);

    EXPECT_FALSE(step->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(932), &ctx)
                     .has_value());
    EXPECT_FALSE(
        step->StepStatusChange(
                crane::grpc::JobStatus::Failed, kSigbusExitCode, "SIGBUS",
                "node-b", TimestampAt(933), &ctx, std::nullopt, false,
                /*is_synthetic=*/false, /*node_launch_fault=*/false,
                /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_EQ(step->Status(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(step->ExitCode(), kSigbusExitCode);

    if (is_primary) {
      EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Failed);
      EXPECT_EQ(job.PrimaryStepExitCode(), kSigbusExitCode);
      EXPECT_FALSE(job.DaemonStep()
                       ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                          "", "node-a", TimestampAt(934), &ctx)
                       .has_value());
      auto job_res = job.DaemonStep()->StepStatusChange(
          crane::grpc::JobStatus::Completed, 0U, "", "node-b", TimestampAt(935),
          &ctx);
      ASSERT_TRUE(job_res.has_value());
      EXPECT_EQ(*job_res,
                (std::pair{crane::grpc::JobStatus::Failed, kSigbusExitCode}));
    } else {
      EXPECT_EQ(job.GetStep(2), nullptr);
    }
  }

  // 2) Negative control: user task killed by SIGBUS (not unexpected supervisor
  //    exit) must NOT cascade-terminate peer nodes.
  {
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.SetJobId(84);
    job.SetStatus(crane::grpc::Running);
    auto* step2 = AddCommonStep(&job, 2, {"node-a", "node-b"});

    Ctld::StepStatusChangeContext ctx;
    EXPECT_FALSE(step2
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Completing, kSigbusExitCode,
                         "user task SIGBUS", "node-a", TimestampAt(940), &ctx,
                         std::nullopt, false,
                         /*is_synthetic=*/false, /*node_launch_fault=*/false,
                         /*node_drain_reason=*/{},
                         /*supervisor_unexpected_exit=*/false)
                     .has_value());
    EXPECT_TRUE(ctx.craned_cancel_steps.empty());
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
    EXPECT_FALSE(step2->PendingFinalStatus().has_value());
  }
}

TEST(CtldStepStateMachineTest,
     DaemonFailurePreservesSigbusAcrossRecoveryWithoutOverridingUserCancel) {
  auto make_cancelled_job = [](job_id_t job_id, bool requeue) {
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.requeue_if_failed = requeue;
    job.SetJobId(job_id);
    job.SetCranedIds({"node-a"});
    job.SetStartTimeByUnixSecond(900);
    job.SetEndTimeByUnixSecond(1000);
    job.SetStatus(crane::grpc::Running);
    job.SetPrimaryStepStatus(crane::grpc::JobStatus::Cancelled);
    job.SetPrimaryStepExitCode(ExitCode::EC_TERMINATED);
    return job;
  };

  // Cascade-cancelled primary + unexpected daemon failure -> Failed(SIGBUS).
  {
    auto job = make_cancelled_job(86, false);
    ASSERT_TRUE(job.RecoverTerminalStepOutcomes(
        {MakeDaemonDbRecord(crane::grpc::JobStatus::Failed, kSigbusExitCode,
                            /*unexpected=*/true)}));
    EXPECT_EQ(job.Status(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(job.ExitCode(), kSigbusExitCode);
  }

  // Persisted user cancel_requested survives recovery and keeps Cancelled.
  {
    auto original = make_cancelled_job(87, true);
    original.SetCancelRequested(true);
    Ctld::JobInCtld recovered;
    recovered.type = crane::grpc::Batch;
    recovered.requeue_if_failed = true;
    recovered.SetFieldsByRuntimeAttrOfJob(original.RuntimeAttr());
    EXPECT_TRUE(recovered.CancelRequested());
    ASSERT_TRUE(recovered.RecoverTerminalStepOutcomes(
        {MakeDaemonDbRecord(crane::grpc::JobStatus::Failed, kSigbusExitCode,
                            /*unexpected=*/true)}));
    EXPECT_EQ(recovered.Status(), crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(recovered.ExitCode(), ExitCode::EC_TERMINATED);
    EXPECT_FALSE(recovered.RequeueRequested());
  }

  // Non-unexpected daemon failure never flips Cancelled primary into Failed.
  {
    auto job = make_cancelled_job(88, true);
    ASSERT_TRUE(job.RecoverTerminalStepOutcomes(
        {MakeDaemonDbRecord(crane::grpc::JobStatus::Failed,
                            ExitCode::EC_RPC_ERR, /*unexpected=*/false)}));
    EXPECT_EQ(job.Status(), crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(job.ExitCode(), ExitCode::EC_TERMINATED);
    EXPECT_FALSE(job.RequeueRequested());
  }
}

TEST(CtldStepStateMachineTest,
     CommonStepUnexpectedExitOverrideAndPersistenceAcrossRecovery) {
  constexpr uint32_t kSighupExitCode = ExitCode::kTerminationSignalBase + 1;
  constexpr uint32_t kSigsegvExitCode = ExitCode::kTerminationSignalBase + 11;

  // 1) Root-cause SIGBUS overrides earlier collateral peer SIGHUP.
  {
    Ctld::JobInCtld job;
    InitRunningJob(&job, 88, {"node-a", "node-b"}, {"node-a"});
    auto* step = AddCommonStep(&job, 2, {"node-a", "node-b"});

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(step->StepStatusChange(crane::grpc::JobStatus::Failed,
                                        kSighupExitCode, "SIGHUP", "node-a",
                                        TimestampAt(960), &ctx)
                     .has_value());
    EXPECT_EQ(step->PendingFinalExitCode(), kSighupExitCode);

    ASSERT_FALSE(
        step->StepStatusChange(
                crane::grpc::JobStatus::Completing, kSigbusExitCode, "SIGBUS",
                "node-b", TimestampAt(961), &ctx, std::nullopt, false,
                /*is_synthetic=*/false, /*node_launch_fault=*/false,
                /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(step->PendingFinalExitCode(), kSigbusExitCode);

    EXPECT_FALSE(
        step->StepStatusChange(
                crane::grpc::JobStatus::Failed, kSigbusExitCode, "SIGBUS",
                "node-b", TimestampAt(962), &ctx, std::nullopt, false,
                /*is_synthetic=*/false, /*node_launch_fault=*/false,
                /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_EQ(step->Status(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(step->ExitCode(), kSigbusExitCode);
  }

  // 2) Explicit job cancel is not overridden by subsequent unexpected exit.
  {
    Ctld::JobInCtld job;
    InitRunningJob(&job, 89, {"node-a", "node-b"}, {"node-a"});
    job.SetCancelRequested(true);
    auto* step = AddCommonStep(&job, 2, {"node-a", "node-b"});
    step->SetPendingFinalResultIfUnset(crane::grpc::JobStatus::Cancelled,
                                       ExitCode::EC_TERMINATED);

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(
        step->StepStatusChange(
                crane::grpc::JobStatus::Completing, kSigbusExitCode, "SIGBUS",
                "node-b", TimestampAt(963), &ctx, std::nullopt, false,
                /*is_synthetic=*/false, /*node_launch_fault=*/false,
                /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_EQ(step->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(step->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  }

  // 3) Per-step cancel_requested persists across RecoverFromDb and locks
  //    Cancelled even before any node reports terminal status.
  {
    Ctld::JobInCtld job;
    InitRunningJob(&job, 95, {"node-a", "node-b"}, {"node-a"});
    auto* step = AddCommonStep(&job, 2, {"node-a", "node-b"});
    step->SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
    step->SetCancelRequested(true);

    Ctld::JobInCtld recovered_job;
    InitRunningJob(&recovered_job, 95, {"node-a", "node-b"}, {"node-a"});
    auto recovered_step = std::make_unique<Ctld::CommonStepInCtld>();
    recovered_step->RecoverFromDb(recovered_job, SnapshotStep(*step));
    EXPECT_TRUE(recovered_step->CancelRequested());
    auto* raw = recovered_step.get();
    recovered_job.AddStep(std::move(recovered_step));

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(
        raw->StepStatusChange(
               crane::grpc::JobStatus::Completing, kSigbusExitCode, "SIGBUS",
               "node-b", TimestampAt(964), &ctx, std::nullopt, false,
               /*is_synthetic=*/false, /*node_launch_fault=*/false,
               /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_FALSE(recovered_job.CancelRequested());
    EXPECT_EQ(raw->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(raw->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  }

  // 4) supervisor_unexpected_exit persists across RecoverFromDb so a second
  //    unexpected exit after restart does not overwrite the original SIGBUS.
  {
    Ctld::JobInCtld job;
    InitRunningJob(&job, 92, {"node-a", "node-b"}, {"node-a"});
    auto* step = AddCommonStep(&job, 2, {"node-a", "node-b"});

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(
        step->StepStatusChange(
                crane::grpc::JobStatus::Completing, kSigbusExitCode, "SIGBUS",
                "node-a", TimestampAt(990), &ctx, std::nullopt, false,
                /*is_synthetic=*/false, /*node_launch_fault=*/false,
                /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_TRUE(step->HasSupervisorUnexpectedExit());
    EXPECT_TRUE(step->RuntimeAttr().supervisor_unexpected_exit());

    Ctld::JobInCtld recovered_job;
    InitRunningJob(&recovered_job, 92, {"node-a", "node-b"}, {"node-a"});
    auto recovered_step = std::make_unique<Ctld::CommonStepInCtld>();
    recovered_step->RecoverFromDb(recovered_job, SnapshotStep(*step));
    EXPECT_TRUE(recovered_step->HasSupervisorUnexpectedExit());
    auto* raw = recovered_step.get();
    recovered_job.AddStep(std::move(recovered_step));

    Ctld::StepStatusChangeContext ctx2;
    ASSERT_FALSE(
        raw->StepStatusChange(
               crane::grpc::JobStatus::Completing, kSigsegvExitCode, "SIGSEGV",
               "node-b", TimestampAt(991), &ctx2, std::nullopt, false,
               /*is_synthetic=*/false, /*node_launch_fault=*/false,
               /*node_drain_reason=*/{}, /*supervisor_unexpected_exit=*/true)
            .has_value());
    EXPECT_EQ(raw->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(raw->PendingFinalExitCode(), kSigbusExitCode);
  }
}

TEST(CtldStepStateMachineTest,
     DaemonCrashPreservesStrictFreeOrderWhenPrimaryFinishesBeforeCommonStep) {
  constexpr job_id_t kJobId = 90;
  Ctld::JobInCtld job;
  InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a"});
  auto* daemon = job.DaemonStep();
  auto* primary = job.PrimaryStep();
  auto* step2 = AddCommonStep(&job, 2, {"node-a", "node-b"});

  Ctld::StepStatusChangeContext ctx;
  ASSERT_FALSE(daemon
                   ->StepStatusChange(
                       crane::grpc::JobStatus::Completing, kSigbusExitCode,
                       "SIGBUS", "node-b", TimestampAt(970), &ctx,
                       /*is_synthetic=*/false, /*node_launch_fault=*/false,
                       /*node_drain_reason=*/{},
                       /*supervisor_unexpected_exit=*/true)
                   .has_value());
  EXPECT_TRUE(ctx.craned_step_free_map.empty());

  // Healthy peer daemon reaching Completing must still wait for active steps.
  ASSERT_FALSE(daemon
                   ->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                      "", "node-a", TimestampAt(971), &ctx)
                   .has_value());
  EXPECT_TRUE(ctx.craned_step_free_map.empty());
  EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);

  // Primary finishes before Step 2 -> FreeSteps(0) still waits for Step 2.
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                      ExitCode::EC_TERMINATED, "", "node-a",
                                      TimestampAt(972), &ctx)
                   .has_value());
  ctx.craned_step_free_map.clear();
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                      ExitCode::EC_TERMINATED, "", "node-a",
                                      TimestampAt(973), &ctx)
                   .has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_TRUE(ctx.craned_step_free_map.empty());
  EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);

  // Step 2 finishes -> FreeSteps(0) dispatched to both nodes.
  for (const auto& node : {"node-a", "node-b"}) {
    ASSERT_FALSE(step2
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", node,
                                        TimestampAt(974), &ctx)
                     .has_value());
  }
  ctx.craned_step_free_map.clear();
  for (const auto& node : {"node-a", "node-b"}) {
    ASSERT_FALSE(step2
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", node,
                                        TimestampAt(976), &ctx)
                     .has_value());
  }
  EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(ctx, "node-b", kJobId, kDaemonStepId);

  ASSERT_FALSE(daemon
                   ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-a", TimestampAt(978), &ctx)
                   .has_value());
  auto job_res = daemon->StepStatusChange(
      crane::grpc::JobStatus::Failed, kSigbusExitCode, "SIGBUS", "node-b",
      TimestampAt(979), &ctx, /*is_synthetic=*/false,
      /*node_launch_fault=*/false, /*node_drain_reason=*/{},
      /*supervisor_unexpected_exit=*/true);
  ASSERT_TRUE(job_res.has_value());
  EXPECT_EQ(*job_res,
            (std::pair{crane::grpc::JobStatus::Failed, kSigbusExitCode}));
}

TEST(CtldStepStateMachineTest,
     DaemonCrashCascadeRecordsMpiCancellationAndNotifiesInteractiveFrontend) {
  constexpr job_id_t kJobId = 91;
  Ctld::JobInCtld job;
  InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a", "node-b"},
                 crane::grpc::Interactive);
  auto* daemon = job.DaemonStep();
  auto* primary = job.PrimaryStep();
  crane::grpc::StepToCtld primary_spec;
  primary_spec.set_type(crane::grpc::Interactive);
  primary_spec.mutable_interactive_meta()->set_interactive_type(
      crane::grpc::InteractiveJobType::Crun);
  primary_spec.mutable_interactive_meta()->set_mpi(kMpiTypePmi2);
  primary->SetStepToCtld(std::move(primary_spec));

  std::optional<Ctld::StepInteractiveMeta::StepCancelArgs> cancel_args;
  std::optional<Ctld::StepInteractiveMeta::StepCompeteArgs> completed_args;
  Ctld::StepInteractiveMeta ia_meta;
  ia_meta.cfored_name = "login";
  ia_meta.cb_step_cancel = [&](Ctld::StepInteractiveMeta::StepCancelArgs args) {
    cancel_args = std::move(args);
  };
  ia_meta.cb_step_completed =
      [&](Ctld::StepInteractiveMeta::StepCompeteArgs args) {
        completed_args = std::move(args);
      };
  primary->ia_meta = std::move(ia_meta);

  Ctld::StepStatusChangeContext ctx;
  ASSERT_FALSE(daemon
                   ->StepStatusChange(
                       crane::grpc::JobStatus::Completing, kSigbusExitCode,
                       "SIGBUS", "node-b", TimestampAt(980), &ctx,
                       /*is_synthetic=*/false, /*node_launch_fault=*/false,
                       /*node_drain_reason=*/{},
                       /*supervisor_unexpected_exit=*/true)
                   .has_value());
  EXPECT_EQ(primary->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(primary->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  ASSERT_TRUE(cancel_args.has_value());
  EXPECT_EQ(cancel_args->final_status, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(cancel_args->final_exit_code, kSigbusExitCode);

  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                      ExitCode::EC_MPI_ERR, "fence broken",
                                      "node-a", TimestampAt(981), &ctx,
                                      crane::grpc::JobStatus::Failed,
                                      /*mpi_failure=*/true)
                   .has_value());
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                      ExitCode::EC_TERMINATED, "", "node-b",
                                      TimestampAt(982), &ctx)
                   .has_value());
  ASSERT_TRUE(completed_args.has_value());
  EXPECT_EQ(completed_args->final_status, crane::grpc::JobStatus::Failed);
  EXPECT_EQ(completed_args->final_exit_code, kSigbusExitCode);

  // Recovered interactive primary in Completing preserves the daemon override,
  // unless explicit user cancellation was recorded.
  Ctld::JobInCtld recovered_job;
  recovered_job.type = crane::grpc::Interactive;
  recovered_job.SetJobId(kJobId);
  recovered_job.SetCranedIds({"node-a", "node-b"});
  recovered_job.SetStatus(crane::grpc::Running);
  auto recovered_daemon = std::make_unique<Ctld::DaemonStepInCtld>();
  recovered_daemon->RecoverFromDb(recovered_job, SnapshotStep(*daemon));
  recovered_job.SetDaemonStep(std::move(recovered_daemon));
  auto recovered_primary = std::make_unique<Ctld::CommonStepInCtld>();
  recovered_primary->RecoverFromDb(recovered_job, SnapshotStep(*primary));
  recovered_job.SetPrimaryStep(std::move(recovered_primary));

  EXPECT_EQ(recovered_job.PrimaryStep()->ResolveInteractiveFinalResult(),
            (std::pair{crane::grpc::JobStatus::Failed, kSigbusExitCode}));
  recovered_job.SetCancelRequested(true);
  EXPECT_EQ(
      recovered_job.PrimaryStep()->ResolveInteractiveFinalResult(),
      (std::pair{crane::grpc::JobStatus::Cancelled, ExitCode::EC_TERMINATED}));
}

TEST(CtldStepStateMachineTest,
     DaemonStepConfiguringUnexpectedExitAndUserCancelPrecedence) {
  auto make_configuring = [](Ctld::JobInCtld* job, job_id_t job_id,
                             bool cancel_requested) {
    job->type = crane::grpc::Batch;
    job->SetJobId(job_id);
    job->SetCranedIds({"node-a", "node-b"});
    job->SetStatus(crane::grpc::Configuring);
    if (cancel_requested) job->SetCancelRequested(true);
    job->SetDaemonStep(MakeDaemonStep(job, {"node-a", "node-b"}));
    job->DaemonStep()->SetConfiguringNodes({"node-a", "node-b"});
    job->DaemonStep()->SetStatus(crane::grpc::JobStatus::Configuring);
    return job->DaemonStep();
  };

  // 1) Normal failure on node-a, unexpected SIGBUS terminal on node-b -> SIGBUS
  {
    Ctld::JobInCtld job;
    auto* daemon = make_configuring(&job, 93, false);
    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(daemon
                     ->StepStatusChange(crane::grpc::JobStatus::Failed, 1U,
                                        "config err", "node-a",
                                        TimestampAt(1000), &ctx)
                     .has_value());
    ASSERT_FALSE(daemon
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Failed, kSigbusExitCode,
                         "SIGBUS", "node-b", TimestampAt(1001), &ctx,
                         /*is_synthetic=*/false, /*node_launch_fault=*/false,
                         /*node_drain_reason=*/{},
                         /*supervisor_unexpected_exit=*/true)
                     .has_value());
    EXPECT_EQ(daemon->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(daemon->PendingFinalExitCode(), kSigbusExitCode);
  }

  // 2) Explicit user cancel during Configuring is not overridden by SIGBUS.
  {
    Ctld::JobInCtld job;
    auto* daemon = make_configuring(&job, 94, true);
    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(daemon
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Completing, kSigbusExitCode,
                         "SIGBUS", "node-a", TimestampAt(1002), &ctx,
                         /*is_synthetic=*/false, /*node_launch_fault=*/false,
                         /*node_drain_reason=*/{},
                         /*supervisor_unexpected_exit=*/true)
                     .has_value());
    ASSERT_FALSE(daemon
                     ->StepStatusChange(crane::grpc::JobStatus::Running, 0U, "",
                                        "node-b", TimestampAt(1003), &ctx)
                     .has_value());
    EXPECT_EQ(daemon->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(daemon->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  }
}

TEST(CtldStepStateMachineTest,
     PrimaryFinishDefersDaemonFreeUntilLastCommonStepFinishes) {
  constexpr job_id_t kJobId = 95;
  Ctld::JobInCtld job;
  InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a"});
  auto* daemon = job.DaemonStep();
  auto* primary = job.PrimaryStep();
  auto* step2 = AddCommonStep(&job, 2, {"node-a", "node-b"});

  // Direct guard: RequestCleanupFromPrimaryFinish must be a no-op while any
  // non-daemon step is still active.
  {
    Ctld::StepStatusChangeContext guard_ctx;
    daemon->RequestCleanupFromPrimaryFinish(&guard_ctx);
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
    EXPECT_TRUE(guard_ctx.craned_step_free_map.empty());
  }

  // Primary completes normally -> cancels Step 2, frees Primary, and defers
  // FreeSteps(daemon) while Step 2 is still active.
  Ctld::StepStatusChangeContext ctx;
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                      "", "node-a", TimestampAt(1010), &ctx)
                   .has_value());
  EXPECT_TRUE(ctx.craned_cancel_steps["node-a"][kJobId].contains(2));
  EXPECT_TRUE(ctx.craned_cancel_steps["node-b"][kJobId].contains(2));

  ctx.craned_step_free_map.clear();
  ctx.rn_step_raw_ptrs.clear();
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-a", TimestampAt(1011), &ctx)
                   .has_value());
  EXPECT_EQ(job.PrimaryStep(), nullptr);
  EXPECT_EQ(job.PrimaryStepStatus(), crane::grpc::JobStatus::Completed);
  EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(ctx.craned_step_free_map.empty());
  EXPECT_TRUE(ctx.rn_step_raw_ptrs.contains(daemon));

  // Step 2 finishes -> now FreeSteps(daemon) is dispatched to all daemon nodes.
  for (const auto& node : {"node-a", "node-b"}) {
    ASSERT_FALSE(step2
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", node,
                                        TimestampAt(1012), &ctx)
                     .has_value());
  }
  ctx.craned_step_free_map.clear();
  for (const auto& node : {"node-a", "node-b"}) {
    ASSERT_FALSE(step2
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", node,
                                        TimestampAt(1013), &ctx)
                     .has_value());
  }
  EXPECT_EQ(job.GetStep(2), nullptr);
  EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completing);
  ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);
  ExpectStepFreeRequested(ctx, "node-b", kJobId, kDaemonStepId);

  ASSERT_FALSE(daemon
                   ->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-a", TimestampAt(1014), &ctx)
                   .has_value());
  auto res = daemon->StepStatusChange(crane::grpc::JobStatus::Completed, 0U, "",
                                      "node-b", TimestampAt(1015), &ctx);
  ASSERT_TRUE(res.has_value());
  EXPECT_EQ(*res, (std::pair{crane::grpc::JobStatus::Completed, 0U}));
}

TEST(CtldStepStateMachineTest,
     SecondaryStepConfiguringDuringPrimaryTeardownCancelsWithoutLaunching) {
  constexpr job_id_t kJobId = 96;
  Ctld::JobInCtld job;
  InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a"});
  auto* primary = job.PrimaryStep();
  auto* step2 =
      AddCommonStep(&job, 2, {"node-a"}, crane::grpc::JobStatus::Configuring);
  step2->SetConfiguringNodes({"node-a"});

  Ctld::StepStatusChangeContext ctx;
  ASSERT_FALSE(primary
                   ->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                      "", "node-a", TimestampAt(1020), &ctx)
                   .has_value());
  ctx.craned_cancel_steps.clear();
  ctx.craned_step_exec_map.clear();

  ASSERT_FALSE(step2
                   ->StepStatusChange(crane::grpc::JobStatus::Starting, 0U, "",
                                      "node-a", TimestampAt(1021), &ctx)
                   .has_value());
  EXPECT_TRUE(ctx.craned_step_exec_map.empty());
  EXPECT_TRUE(ctx.craned_cancel_steps["node-a"][kJobId].contains(2));
  EXPECT_EQ(step2->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
}

TEST(CtldStepStateMachineTest,
     NonUnexpectedDaemonTeardownDefersDaemonFreeAndCancelsActiveSteps) {
  // 1) Single-node daemon fails (non-unexpected) while Primary is Configuring:
  //    defers FreeSteps(daemon), never launches ExecuteSteps, frees daemon only
  //    after Primary finishes.
  {
    constexpr job_id_t kJobId = 97;
    Ctld::JobInCtld job;
    InitRunningJob(&job, kJobId, {"node-a"}, {"node-a"});
    job.SetStatus(crane::grpc::Configuring);
    auto* daemon = job.DaemonStep();
    auto* primary = job.PrimaryStep();
    primary->SetConfiguringNodes({"node-a"});
    primary->SetStatus(crane::grpc::JobStatus::Configuring);

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(daemon
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Completing, 42U, "pod failed",
                         "node-a", TimestampAt(1030), &ctx,
                         /*is_synthetic=*/false, /*node_launch_fault=*/false,
                         /*node_drain_reason=*/{},
                         /*supervisor_unexpected_exit=*/false,
                         crane::grpc::JobStatus::Failed)
                     .has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
    EXPECT_EQ(daemon->PendingFinalStatus(), crane::grpc::JobStatus::Failed);
    EXPECT_EQ(daemon->PendingFinalExitCode(), 42U);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());

    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Starting, 0U,
                                        "", "node-a", TimestampAt(1031), &ctx)
                     .has_value());
    EXPECT_TRUE(ctx.craned_step_exec_map.empty());
    EXPECT_TRUE(
        ctx.craned_cancel_steps["node-a"][kJobId].contains(kPrimaryStepId));
    EXPECT_TRUE(ctx.craned_step_free_map.empty());

    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1032), &ctx)
                     .has_value());
    ctx.craned_step_free_map.clear();
    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1033), &ctx)
                     .has_value());
    EXPECT_EQ(job.PrimaryStep(), nullptr);
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completing);
    ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);

    auto res = daemon->StepStatusChange(crane::grpc::JobStatus::Failed, 42U,
                                        "pod failed", "node-a",
                                        TimestampAt(1034), &ctx);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, (std::pair{crane::grpc::JobStatus::Failed, 42U}));
  }

  // 2) Multi-node daemon reports non-unexpected Failed Completing on one node:
  //    cancels pending and active non-daemon steps, defers FreeSteps(daemon),
  //    frees daemon on all nodes once non-daemon steps finish, and preserves
  //    Failed/EC_CRANED_DOWN (and requeue eligibility).
  {
    constexpr job_id_t kJobId = 98;
    Ctld::JobInCtld job;
    InitRunningJob(&job, kJobId, {"node-a", "node-b"}, {"node-a"});
    job.requeue_if_failed = true;
    auto* daemon = job.DaemonStep();
    auto* primary = job.PrimaryStep();
    auto* pending = AddCommonStep(&job, 2, {}, crane::grpc::JobStatus::Pending);

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(daemon
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_CRANED_DOWN, "node lost",
                                        "node-a", TimestampAt(1040), &ctx,
                                        /*is_synthetic=*/false,
                                        /*node_launch_fault=*/false,
                                        /*node_drain_reason=*/{},
                                        /*supervisor_unexpected_exit=*/false,
                                        crane::grpc::JobStatus::Failed)
                     .has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
    EXPECT_EQ(job.GetStep(2), nullptr);
    EXPECT_EQ(pending->Status(), crane::grpc::JobStatus::Cancelled);
    EXPECT_TRUE(
        ctx.craned_cancel_steps["node-a"][kJobId].contains(kPrimaryStepId));

    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1041), &ctx)
                     .has_value());
    ctx.craned_step_free_map.clear();
    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1042), &ctx)
                     .has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completing);
    ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);
    ExpectStepFreeRequested(ctx, "node-b", kJobId, kDaemonStepId);

    ASSERT_FALSE(daemon
                     ->StepStatusChange(crane::grpc::JobStatus::Failed,
                                        ExitCode::EC_CRANED_DOWN, "node lost",
                                        "node-a", TimestampAt(1043), &ctx)
                     .has_value());
    auto res = daemon->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                        "", "node-b", TimestampAt(1044), &ctx);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, (std::pair{crane::grpc::JobStatus::Failed,
                               ExitCode::EC_CRANED_DOWN}));
    job.SetStatus(res->first);
    job.SetExitCode(res->second);
    EXPECT_TRUE(job.ShouldRequeue());
  }

  // 3) Single-node plain Completing without final_status while Primary is
  //    Running still cancels Primary first and defers FreeSteps(daemon).
  {
    constexpr job_id_t kJobId = 99;
    Ctld::JobInCtld job;
    InitRunningJob(&job, kJobId, {"node-a"}, {"node-a"});
    auto* daemon = job.DaemonStep();
    auto* primary = job.PrimaryStep();

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(daemon
                     ->StepStatusChange(crane::grpc::JobStatus::Completing, 0U,
                                        "", "node-a", TimestampAt(1050), &ctx)
                     .has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Running);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
    EXPECT_TRUE(
        ctx.craned_cancel_steps["node-a"][kJobId].contains(kPrimaryStepId));

    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1051), &ctx)
                     .has_value());
    ctx.craned_step_free_map.clear();
    ASSERT_FALSE(primary
                     ->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1052), &ctx)
                     .has_value());
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completing);
    ExpectStepFreeRequested(ctx, "node-a", kJobId, kDaemonStepId);

    auto res = daemon->StepStatusChange(crane::grpc::JobStatus::Completed, 0U,
                                        "", "node-a", TimestampAt(1053), &ctx);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, (std::pair{crane::grpc::JobStatus::Cancelled,
                               ExitCode::EC_TERMINATED}));
  }

  // 4) Explicit user cancel precedence: a non-unexpected Completing(Failed)
  //    report after cancel_requested must not overwrite Cancelled with Failed.
  {
    constexpr job_id_t kJobId = 100;
    Ctld::JobInCtld job;
    job.type = crane::grpc::Batch;
    job.SetJobId(kJobId);
    job.SetCranedIds({"node-a"});
    job.SetStatus(crane::grpc::Configuring);
    job.SetCancelRequested(true);
    job.SetDaemonStep(MakeDaemonStep(&job, {"node-a"}));
    auto* daemon = job.DaemonStep();
    daemon->SetConfiguringNodes({"node-a"});
    daemon->SetStatus(crane::grpc::JobStatus::Configuring);

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(daemon
                     ->StepStatusChange(
                         crane::grpc::JobStatus::Completing, 42U, "pod failed",
                         "node-a", TimestampAt(1060), &ctx,
                         /*is_synthetic=*/false, /*node_launch_fault=*/false,
                         /*node_drain_reason=*/{},
                         /*supervisor_unexpected_exit=*/false,
                         crane::grpc::JobStatus::Failed)
                     .has_value());
    EXPECT_EQ(daemon->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(daemon->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  }

  // 5) Legacy Completing daemon whose nodes already finished finalizes cleanly
  //    when the last active common step finishes (no deadlock).
  {
    constexpr job_id_t kJobId = 101;
    Ctld::JobInCtld job;
    InitRunningJob(&job, kJobId, {"node-a"}, {"node-a"});
    job.SetPrimaryStepStatus(crane::grpc::JobStatus::Completed);
    job.SetPrimaryStepExitCode(0U);
    std::unique_ptr<Ctld::CommonStepInCtld> drop_primary(
        job.ReleasePrimaryStep());
    auto* daemon = job.DaemonStep();
    daemon->SetStatus(crane::grpc::JobStatus::Completing);
    daemon->SetRunningNodes({});
    auto* step2 = AddCommonStep(&job, 2, {"node-a"});

    Ctld::StepStatusChangeContext ctx;
    ASSERT_FALSE(step2
                     ->StepStatusChange(crane::grpc::JobStatus::Completing,
                                        ExitCode::EC_TERMINATED, "", "node-a",
                                        TimestampAt(1070), &ctx)
                     .has_value());
    ctx.craned_step_free_map.clear();
    auto res = step2->StepStatusChange(crane::grpc::JobStatus::Cancelled,
                                       ExitCode::EC_TERMINATED, "", "node-a",
                                       TimestampAt(1071), &ctx);
    ASSERT_TRUE(res.has_value());
    EXPECT_EQ(*res, (std::pair{crane::grpc::JobStatus::Completed, 0U}));
    EXPECT_EQ(daemon->Status(), crane::grpc::JobStatus::Completed);
    EXPECT_TRUE(ctx.craned_step_free_map.empty());
  }
}
