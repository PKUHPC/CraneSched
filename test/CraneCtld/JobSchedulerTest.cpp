// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <absl/cleanup/cleanup.h>
#include <absl/time/clock.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

#include "Account/AccountDefs.h"
#include "Account/AccountManager.h"
#include "Accounting/AccountMetaContainer.h"
#include "Accounting/LicenseManager.h"
#include "Array.h"
#include "Database/DbClient.h"
#include "Database/EmbeddedDbClient.h"
#include "Database/RocksDbEmbeddedStore.h"
#include "JobScheduler.h"
#include "Node/CranedMetaContainer.h"
#include "RpcService/CranedKeeper.h"
#include "RpcService/CtldGrpcServer.h"
#include "crane/Logger.h"
#include "crane/PluginClient.h"
#include "crane/String.h"

namespace Ctld {

namespace {
struct TestMongodbOverrides {
  std::string username;
  uid_t uid{0};
  std::string partition;
  bool archive_live_inserts{false};
};

class SharedTestMongodbClient final : public MongodbClient {
 public:
  void SetOverrides(std::optional<TestMongodbOverrides> overrides) {
    overrides_ = std::move(overrides);
    fail_next_insert_job_for_id_.reset();
    fail_next_insert_recovered_job_for_id_.reset();
    archived_keys_.clear();
    archived_status_by_job_id_.clear();
  }

  void SetArchiveLiveInserts(bool enabled) {
    if (overrides_.has_value()) {
      overrides_->archive_live_inserts = enabled;
    }
  }

  void FailNextInsertJobFor(job_id_t job_id) {
    fail_next_insert_job_for_id_ = job_id;
  }

  void FailNextInsertRecoveredJobFor(job_id_t job_id) {
    fail_next_insert_recovered_job_for_id_ = job_id;
  }

  bool CheckJobDbIdExisted(int64_t job_db_id, int32_t requeue_count) override {
    if (overrides_.has_value()) {
      return archived_keys_.contains({job_db_id, requeue_count});
    }
    return MongodbClient::CheckJobDbIdExisted(job_db_id, requeue_count);
  }

  bool InsertRecoveredJob(
      const crane::grpc::JobInEmbeddedDb& job_in_embedded_db) override {
    if (fail_next_insert_recovered_job_for_id_.has_value() &&
        *fail_next_insert_recovered_job_for_id_ ==
            job_in_embedded_db.runtime_attr().job_id()) {
      fail_next_insert_recovered_job_for_id_.reset();
      return false;
    }
    if (overrides_.has_value()) {
      const auto& attr = job_in_embedded_db.runtime_attr();
      archived_keys_.emplace(attr.job_db_id(), attr.requeue_count());
      archived_status_by_job_id_[attr.job_id()] = {
          attr.status(), attr.exit_code(), attr.end_time().seconds(),
          attr.start_time().seconds()};
      return true;
    }
    return MongodbClient::InsertRecoveredJob(job_in_embedded_db);
  }

  bool InsertJob(JobInCtld* job) override {
    if (fail_next_insert_job_for_id_.has_value() &&
        *fail_next_insert_job_for_id_ == job->JobId()) {
      fail_next_insert_job_for_id_.reset();
      return false;
    }
    if (overrides_.has_value() && overrides_->archive_live_inserts) {
      archived_keys_.emplace(job->JobDbId(), job->RequeueCount());
      archived_status_by_job_id_[job->JobId()] = {
          job->Status(), job->ExitCode(), job->EndTimeInUnixSecond(),
          job->StartTimeInUnixSecond()};
      return true;
    }
    return MongodbClient::InsertJob(job);
  }

  bool InsertJobs(const std::unordered_set<JobInCtld*>& jobs) override {
    if (overrides_.has_value() && overrides_->archive_live_inserts) {
      for (JobInCtld* job : jobs) {
        archived_keys_.emplace(job->JobDbId(), job->RequeueCount());
        archived_status_by_job_id_[job->JobId()] = {
            job->Status(), job->ExitCode(), job->EndTimeInUnixSecond(),
            job->StartTimeInUnixSecond()};
      }
      return true;
    }
    return MongodbClient::InsertJobs(jobs);
  }

  bool InsertSteps(const std::unordered_set<StepInCtld*>& steps) override {
    if (overrides_.has_value() && overrides_->archive_live_inserts) {
      return true;
    }
    return MongodbClient::InsertSteps(steps);
  }

  std::unordered_map<
      job_id_t, std::tuple<crane::grpc::JobStatus, uint32_t, int64_t, int64_t>>
  FetchJobStatus(const std::unordered_set<job_id_t>& job_ids) override {
    if (!overrides_.has_value()) {
      return MongodbClient::FetchJobStatus(job_ids);
    }
    std::unordered_map<job_id_t, std::tuple<crane::grpc::JobStatus, uint32_t,
                                            int64_t, int64_t>>
        result;
    for (job_id_t job_id : job_ids) {
      if (auto it = archived_status_by_job_id_.find(job_id);
          it != archived_status_by_job_id_.end()) {
        result.emplace(job_id, it->second);
      }
    }
    return result;
  }

  const std::unordered_map<
      job_id_t, std::tuple<crane::grpc::JobStatus, uint32_t, int64_t, int64_t>>&
  ArchivedJobStatus() const {
    return archived_status_by_job_id_;
  }

  void SelectAllUser(std::list<User>* user_list) override {
    if (!overrides_.has_value()) {
      MongodbClient::SelectAllUser(user_list);
      return;
    }
    User user{};
    user.uid = overrides_->uid;
    user.name = overrides_->username;
    user.default_account = "root";
    user.admin_level = User::Root;
    User::AttrsInAccount attrs{};
    attrs.blocked = false;
    attrs.allowed_partition_qos_map[overrides_->partition] = {"normal",
                                                              {"normal"}};
    user.account_to_attrs_map["root"] = std::move(attrs);
    user_list->push_back(std::move(user));
  }

  void SelectAllAccount(std::list<Account>* account_list) override {
    if (!overrides_.has_value()) {
      MongodbClient::SelectAllAccount(account_list);
      return;
    }
    Account account{};
    account.name = "root";
    account.default_qos = "normal";
    account.allowed_qos_list = {"normal"};
    account.allowed_partition = {overrides_->partition};
    account.users = {overrides_->username};
    account_list->push_back(std::move(account));
  }

  void SelectAllQos(std::list<Qos>* qos_list) override {
    if (!overrides_.has_value()) {
      MongodbClient::SelectAllQos(qos_list);
      return;
    }
    Qos qos{};
    qos.name = "normal";
    qos.priority = 1;
    qos.max_jobs_per_user = std::numeric_limits<uint32_t>::max();
    qos.max_jobs_per_account = std::numeric_limits<uint32_t>::max();
    qos.max_running_jobs_per_user = std::numeric_limits<uint32_t>::max();
    qos.max_time_limit_per_job = absl::Hours(24);
    qos.max_cpus_per_user = cpu_t{1000};
    qos.max_tres.SetCpuCount(kUnlimitedCpu);
    qos.max_tres.SetMemoryBytes(kMaxJobMemoryBytes);
    qos.max_tres_per_user = qos.max_tres;
    qos.max_tres_per_account = qos.max_tres;
    qos.max_submit_jobs_per_user = std::numeric_limits<uint32_t>::max();
    qos.max_submit_jobs_per_account = std::numeric_limits<uint32_t>::max();
    qos.max_jobs = std::numeric_limits<uint32_t>::max();
    qos.max_submit_jobs = std::numeric_limits<uint32_t>::max();
    qos_list->push_back(std::move(qos));
  }

  void SelectAllWckey(std::list<Ctld::Wckey>* wckey_list) override {
    if (!overrides_.has_value()) {
      MongodbClient::SelectAllWckey(wckey_list);
    }
  }

 private:
  std::optional<TestMongodbOverrides> overrides_;
  std::optional<job_id_t> fail_next_insert_job_for_id_;
  std::optional<job_id_t> fail_next_insert_recovered_job_for_id_;
  std::set<std::pair<int64_t, int32_t>> archived_keys_;
  std::unordered_map<
      job_id_t, std::tuple<crane::grpc::JobStatus, uint32_t, int64_t, int64_t>>
      archived_status_by_job_id_;
};

std::unique_ptr<MongodbClient>& SharedTestMongodbClientStorage() {
  static std::unique_ptr<MongodbClient> client;
  return client;
}

class SharedTestMongodbClientCleanup : public ::testing::Environment {
 public:
  void TearDown() override {
    SharedTestMongodbClientStorage().reset();
    spdlog::drop("mongodb");
    g_runtime_status.db_logger.reset();
  }
};

const ::testing::Environment* const kSharedTestMongodbClientEnv =
    ::testing::AddGlobalTestEnvironment(new SharedTestMongodbClientCleanup());
}  // namespace

std::unique_ptr<MongodbClient> TakeSharedTestMongodbClient() {
  auto& storage = SharedTestMongodbClientStorage();
  if (!storage) {
    storage = std::make_unique<SharedTestMongodbClient>();
  }
  return std::move(storage);
}

void ReturnSharedTestMongodbClient(std::unique_ptr<MongodbClient> client) {
  if (auto* shared = dynamic_cast<SharedTestMongodbClient*>(client.get())) {
    shared->SetOverrides(std::nullopt);
  }
  SharedTestMongodbClientStorage() = std::move(client);
}

}  // namespace Ctld

namespace {

constexpr uint64_t kMemPerCpu = 3872ULL * 1024 * 1024;
constexpr uint64_t kJobMemPerNode = 4 * kMemPerCpu;
constexpr char kPartition[] = "step-memory-test";

class JobSchedulerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_partitions_ = std::exchange(g_config.Partitions, {});
    original_nodes_ = std::exchange(g_config.Nodes, {});
    auto& partition = g_config.Partitions[kPartition];
    partition.default_mem_per_cpu = kMemPerCpu;
    partition.max_mem_per_cpu = kMemPerCpu;
    SetJobAllocation(1);
  }

  void TearDown() override {
    g_meta_container.reset();
    g_config.Partitions = std::move(original_partitions_);
    g_config.Nodes = std::move(original_nodes_);
  }

  void SetJobAllocation(uint32_t nodes,
                        uint64_t memory_per_node = kJobMemPerNode) {
    crane::grpc::JobToCtld request;
    request.set_type(crane::grpc::Batch);
    request.set_uid(1001);
    request.add_gids(1001);
    request.set_partition_name(kPartition);
    request.set_node_num_min(nodes);
    request.set_node_num_max(nodes);
    request.set_ntasks_per_node(4);
    request.set_ntasks(4 * nodes);
    request.set_cpus_per_task(1);
    request.set_mem_per_node(memory_per_node);
    request.mutable_time_limit()->set_seconds(3600);
    job_.SetFieldsByJobToCtld(request);
    job_.SetJobId(42);
    job_.SetReqTotalResView(job_.req_node_res_view * nodes +
                            job_.req_task_res_view * request.ntasks());

    ResourceV3 allocation;
    std::vector<CranedId> craned_ids;
    for (uint32_t i = 0; i < nodes; ++i) {
      auto node = "node" + std::to_string(i);
      craned_ids.push_back(node);
      g_config.Partitions.at(kPartition).nodes.insert(node);
      g_config.Nodes.try_emplace(node, std::make_shared<Ctld::Config::Node>());
      ResourceInNodeV3 resource;
      resource.GetCpuSet().cpu_count = cpu_t{4};
      resource.GetCpuSet().core_ids = {0, 1, 2, 3};
      resource.SetMemoryBytes(memory_per_node);
      resource.SetMemorySwBytes(memory_per_node);
      allocation.AddResourceInNode(node, resource);
    }
    // Node filters are validated against the runtime node metadata.
    g_meta_container = std::make_unique<Ctld::CranedMetaContainer>();
    g_meta_container->InitFromConfig(g_config);
    job_.node_num = nodes;
    job_.SetCranedIds(std::move(craned_ids));
    job_.SetStepResAvail(allocation);
    job_.SetAllocatedRes(std::move(allocation));
    auto daemon = std::make_unique<Ctld::DaemonStepInCtld>();
    daemon->InitFromJob(job_);
    daemon->SetStepId(kDaemonStepId);
    daemon->SetStatus(crane::grpc::Running);
    std::unique_ptr<Ctld::DaemonStepInCtld> old_daemon(
        job_.ReleaseDaemonStep());
    job_.SetDaemonStep(std::move(daemon));
  }

  crane::grpc::StepToCtld Request(uint32_t ntasks = 1, uint32_t nodes = 1,
                                  uint32_t cpus_per_task = 1) {
    crane::grpc::StepToCtld request;
    request.set_job_id(job_.JobId());
    request.set_uid(job_.uid);
    request.add_gids(1001);
    request.set_type(crane::grpc::Interactive);
    request.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
    request.mutable_time_limit()->set_seconds(60);
    request.set_node_num(nodes);
    request.set_ntasks(ntasks);
    request.set_cpus_per_task(cpus_per_task);
    // crun inherits these fields even when -n selects fewer tasks.
    request.set_ntasks_per_node(4);
    request.set_mem_per_node(kJobMemPerNode);
    return request;
  }

  std::unique_ptr<Ctld::CommonStepInCtld> MakeStep(
      const crane::grpc::StepToCtld& request,
      step_id_t step_id = Ctld::kPrimaryStepId + 1) {
    auto step = std::make_unique<Ctld::CommonStepInCtld>();
    step->SetFieldsByStepToCtld(request);
    step->SetStepId(step_id);
    step->job = &job_;
    return step;
  }

  static CraneExpected<void> Admit(Ctld::CommonStepInCtld* step) {
    auto result = Ctld::JobScheduler::AcquireStepAttributes(step);
    if (!result) return result;
    return Ctld::JobScheduler::CheckStepValidity(step);
  }

  static std::shared_ptr<const CpuNumaMap> NumaTopology() {
    std::vector<NumaNodeInfo> topology(2);
    topology[0].numa_id = 0;
    topology[0].cpu_ids = {0, 2};
    topology[1].numa_id = 1;
    topology[1].cpu_ids = {1, 3};
    return AffinityManager::BuildCpuNumaMap(topology);
  }

  crane::grpc::StepToCtld CpuStepRequest() {
    auto request = Request(1, 1, 2);
    request.clear_mem_per_node();
    request.set_mem_per_cpu(kMemPerCpu);
    return request;
  }

  static crane::grpc::StepInEmbeddedDb SaveStep(const Ctld::StepInCtld& step) {
    crane::grpc::StepInEmbeddedDb record;
    *record.mutable_step_to_ctld() = step.StepToCtld();
    *record.mutable_runtime_attr() = step.RuntimeAttr();
    return record;
  }

  Ctld::JobInCtld job_;

 private:
  decltype(g_config.Partitions) original_partitions_;
  decltype(g_config.Nodes) original_nodes_;
};

TEST_F(JobSchedulerTest, GresRejectsInvalidDirectJobAndStepRequests) {
  constexpr auto max_count = std::numeric_limits<uint64_t>::max();
  SetJobAllocation(2);
  for (const auto& kind : {"shard", "typed_shard", "typed_overflow",
                           "total_mismatch", "node_overflow"}) {
    SCOPED_TRACE(kind);
    crane::grpc::GresMap gres;
    const bool shard =
        std::string_view(kind).find("shard") != std::string_view::npos;
    auto& count = (*gres.mutable_name_gres_map())[shard ? "shard" : "gpu"];
    if (std::string_view(kind) == "shard") {
      count.set_total(1);
    } else if (std::string_view(kind) == "typed_shard") {
      // A malformed total must not disguise an unsupported typed request.
      (*count.mutable_specified())["a100"] = 1;
    } else if (std::string_view(kind) == "typed_overflow") {
      count.set_total(max_count);
      (*count.mutable_specified())["a100"] = max_count;
      (*count.mutable_specified())["h100"] = 1;
    } else if (std::string_view(kind) == "total_mismatch") {
      count.set_total(1);
      (*count.mutable_specified())["a100"] = 1;
      (*count.mutable_specified())["h100"] = 1;
    } else {
      count.set_total(max_count / 2 + 1);
    }

    auto request = job_.JobToCtld();
    *request.mutable_gres_per_node() = gres;
    Ctld::JobInCtld job;
    job.SetFieldsByJobToCtld(request);
    auto job_result = Ctld::JobScheduler::AcquireJobAttributes(&job);
    ASSERT_FALSE(job_result.has_value());
    EXPECT_EQ(job_result.error().code(), CraneErrCode::ERR_INVALID_RESOURCE);
    if (shard)
      EXPECT_NE(job_result.error().description().find("not supported"),
                std::string::npos);

    auto step_request = Request(2, 2);
    *step_request.mutable_gres_per_node() = gres;
    auto step = MakeStep(step_request);
    auto step_result = Ctld::JobScheduler::AcquireStepAttributes(step.get());
    ASSERT_FALSE(step_result.has_value());
    EXPECT_EQ(step_result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
    EXPECT_TRUE(step->req_total_res_view.GetGresMap().empty());
  }
}

TEST_F(JobSchedulerTest, GresChecksFlexibleJobMaximumNodeCount) {
  auto request = job_.JobToCtld();
  request.set_node_num_min(1);
  request.set_node_num_max(2);
  auto& count =
      (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
  count.set_total(std::numeric_limits<uint64_t>::max() / 2 + 1);
  Ctld::JobInCtld job;
  job.SetFieldsByJobToCtld(request);
  auto result = Ctld::JobScheduler::AcquireJobAttributes(&job);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_RESOURCE);
}

TEST_F(JobSchedulerTest, GresAcceptsUint64BoundaryAndUntypedRemainder) {
  SetJobAllocation(2);
  constexpr auto per_node = std::numeric_limits<uint64_t>::max() / 2;
  auto request = Request(2, 2);
  auto& count =
      (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
  count.set_total(per_node);
  (*count.mutable_specified())["a100"] = per_node - 1;
  auto step = MakeStep(request);
  ASSERT_TRUE(
      Ctld::JobScheduler::AcquireStepAttributes(step.get()).has_value());
  const auto& total = step->req_total_res_view.GetGresMap().at("gpu");
  EXPECT_EQ(total.total, per_node * 2);
  EXPECT_EQ(total.specified.at("a100"), (per_node - 1) * 2);
  auto recovered_step = MakeStep(request);
  ASSERT_TRUE(
      Ctld::JobScheduler::AcquireStepAttributes(recovered_step.get(), true)
          .has_value());
  EXPECT_EQ(recovered_step->req_total_res_view.GetGresMap(),
            step->req_total_res_view.GetGresMap());

  // Stop after GRES validation, before account/QoS services are needed.
  auto job_request = job_.JobToCtld();
  job_request.set_partition_name("missing-gres-test-partition");
  *job_request.mutable_gres_per_node() = request.gres_per_node();
  Ctld::JobInCtld job;
  job.SetFieldsByJobToCtld(job_request);
  auto result = Ctld::JobScheduler::AcquireJobAttributes(&job);
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_PARTITION);
}

TEST_F(JobSchedulerTest, GresCanonicalizesFreshPersistedRequests) {
  for (const std::string_view kind : {"absent", "empty", "zeros", "mixed"}) {
    SCOPED_TRACE(kind);
    auto request = job_.JobToCtld();
    request.clear_gres_per_node();
    if (kind != "absent") request.mutable_gres_per_node();
    GresMap expected;
    if (kind == "zeros" || kind == "mixed") {
      auto* names = request.mutable_gres_per_node()->mutable_name_gres_map();
      (*(*names)["shard"].mutable_specified())["unconfigured"] = 0;
      (*names)["unconfigured"].set_total(0);
      if (kind == "mixed") {
        auto& gpu = (*names)["gpu"];
        gpu.set_total(1);
        (*gpu.mutable_specified())["a100"] = 1;
        (*gpu.mutable_specified())["unconfigured"] = 0;
        expected = {{"gpu", GresCount{1, {{"a100", 1}}}}};
      }
    }

    Ctld::JobInCtld admitted_job;
    admitted_job.SetFieldsByJobToCtld(request);
    admitted_job.SetStatus(crane::grpc::Pending);
    // Exercise admission's GRES boundary without requiring account services.
    admitted_job.partition_id = "missing-gres-test-partition";
    auto result = Ctld::JobScheduler::AcquireJobAttributes(&admitted_job);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_PARTITION);
    EXPECT_EQ(admitted_job.req_node_res_view.GetGresMap(), expected);
    crane::grpc::JobInEmbeddedDb saved_job;
    *saved_job.mutable_job_to_ctld() = admitted_job.JobToCtld();
    *saved_job.mutable_runtime_attr() = admitted_job.RuntimeAttr();
    Ctld::JobInCtld reloaded_job;
    reloaded_job.SetFieldsByJobToCtld(saved_job.job_to_ctld());
    reloaded_job.SetFieldsByRuntimeAttrOfJob(saved_job.runtime_attr());
    EXPECT_EQ(reloaded_job.JobToCtld().has_gres_per_node(), kind != "absent");
    EXPECT_EQ(reloaded_job.req_node_res_view.GetGresMap(), expected);
    crane::grpc::JobInfo job_info;
    reloaded_job.SetFieldsOfJobInfo(&job_info);
    EXPECT_EQ(job_info.has_gres_per_node(), kind != "absent");
    EXPECT_EQ(FromGrpcGresMap(job_info.gres_per_node()), expected);

    // A recovered parent can still carry historical zeros. Fresh inheritance
    // must prune its copy without rewriting the parent or requiring those
    // devices.
    job_.SetFieldsByJobToCtld(request);
    job_.SetReqTotalResView(job_.req_node_res_view +
                            job_.req_task_res_view * job_.ntasks);
    auto allocation = job_.AllocatedRes();
    allocation.At("node0").GetGres()["gpu"]["a100"].insert("/dev/gpu0");
    job_.SetAllocatedRes(std::move(allocation));
    job_.SetStatus(crane::grpc::Running);
    for (const bool inherit : {false, true}) {
      SCOPED_TRACE(inherit);
      auto step_request = CpuStepRequest();
      if (!inherit && request.has_gres_per_node())
        *step_request.mutable_gres_per_node() = request.gres_per_node();
      auto step = MakeStep(step_request);
      ASSERT_TRUE(Admit(step.get()).has_value());
      EXPECT_EQ(step->req_node_res_view.GetGresMap(), expected);
      EXPECT_EQ(step->req_total_res_view.GetGresMap(), expected);
      EXPECT_EQ(FromGrpcGresMap(job_.JobToCtld().gres_per_node()),
                FromGrpcGresMap(request.gres_per_node()));

      ResourceInNodeV3 used;
      used.GetCpuSet().cpu_count = cpu_t{2};
      used.GetCpuSet().core_ids = {0, 2};
      used.SetMemoryBytes(2 * kMemPerCpu);
      used.SetMemorySwBytes(2 * kMemPerCpu);
      if (kind == "mixed") used.GetGres()["gpu"]["a100"].insert("/dev/gpu0");
      ResourceV3 step_allocation;
      step_allocation.AddResourceInNode("node0", used);
      step->SetAllocatedRes(std::move(step_allocation));
      step->SetCranedIds({"node0"});
      step->SetExecutionNodes({"node0"});
      step->SetStatus(crane::grpc::Running);
      auto saved_step = SaveStep(*step);
      EXPECT_EQ(saved_step.step_to_ctld().has_gres_per_node(),
                kind != "absent");
      EXPECT_EQ(FromGrpcGresMap(saved_step.step_to_ctld().gres_per_node()),
                expected);

      // Deserialization alone, as on rollback, must already yield a feasible
      // request: recovery must not be needed to remove nonexistent zero
      // devices.
      auto reloaded_step = MakeStep(saved_step.step_to_ctld());
      ResourceInNodeV3 feasible;
      EXPECT_TRUE(reloaded_step->req_node_res_view.GetFeasibleResourceInNode(
          job_.AllocatedRes().At("node0"), &feasible));
      Ctld::JobInCtld recovered;
      recovered.SetFieldsByJobToCtld(job_.JobToCtld());
      recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
      recovered.SetReqTotalResView(job_.req_total_res_view);
      std::vector<crane::grpc::StepInEmbeddedDb> records{saved_step};
      std::vector<Ctld::step_db_id_t> rejected;
      Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
      ASSERT_TRUE(rejected.empty());
      const auto* restored = recovered.GetStep(step->StepId());
      ASSERT_NE(restored, nullptr);
      EXPECT_EQ(restored->AllocatedRes().At("node0").GetGres(), used.GetGres());
      EXPECT_EQ(restored->AllocatedRes().At("node0").GetCpuSet().core_ids,
                used.GetCpuSet().core_ids);
      crane::grpc::StepInfo info;
      restored->SetFieldsOfStepInfo(&info);
      EXPECT_EQ(info.has_gres_per_node(), kind != "absent");
      EXPECT_EQ(FromGrpcGresMap(info.gres_per_node()), expected);
      EXPECT_EQ(FromGrpcGresMap(info.req_total_res_view().gres_map()),
                expected);
      EXPECT_EQ(FromGrpcGresMap(info.allocated_res_view().gres_map()),
                expected);
    }
  }
}

TEST_F(JobSchedulerTest, GresStepPresenceControlsWholeRequestInheritance) {
  auto* parent_gres = job_.MutableJobToCtld()->mutable_gres_per_node();
  auto& gpu = (*parent_gres->mutable_name_gres_map())["gpu"];
  gpu.set_total(1);
  (*gpu.mutable_specified())["a100"] = 1;
  (*parent_gres->mutable_name_gres_map())["fpga"].set_total(1);
  job_.req_node_res_view.GetGresMap() = FromGrpcGresMap(*parent_gres);
  job_.SetReqTotalResView(job_.req_node_res_view * job_.node_num +
                          job_.req_task_res_view * job_.ntasks);
  auto allocation = job_.AllocatedRes();
  auto& node = allocation.At("node0");
  node.GetGres()["gpu"]["a100"].insert("/dev/gpu0");
  node.GetGres()["fpga"]["generic"].insert("/dev/fpga0");
  // A historical dedicated shard allocation permits inheritance, not a new
  // explicit shard request.
  node.GetGres()["shard"]["generic"].insert("/dev/shard0");
  job_.SetStepResAvail(allocation);
  job_.SetAllocatedRes(std::move(allocation));

  auto inherited = MakeStep(Request());
  ASSERT_TRUE(Admit(inherited.get()).has_value());
  EXPECT_EQ(inherited->req_node_res_view.GetGresMap(),
            job_.req_node_res_view.GetGresMap());
  EXPECT_TRUE(inherited->StepToCtld().has_gres_per_node());

  auto empty_request = Request();
  empty_request.mutable_gres_per_node();
  auto empty = MakeStep(empty_request);
  ASSERT_TRUE(Admit(empty.get()).has_value());
  EXPECT_TRUE(empty->req_node_res_view.GetGresMap().empty());
  EXPECT_TRUE(empty->StepToCtld().has_gres_per_node());
  EXPECT_TRUE(
      SaveStep(*empty).step_to_ctld().gres_per_node().name_gres_map().empty());

  auto zero_request = Request();
  auto& zero =
      (*zero_request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
  (*zero.mutable_specified())["a100"] = 0;
  auto zero_step = MakeStep(zero_request);
  ASSERT_TRUE(Admit(zero_step.get()).has_value());
  EXPECT_TRUE(zero_step->req_node_res_view.GetGresMap().empty());
  EXPECT_TRUE(zero_step->StepToCtld().has_gres_per_node());
  EXPECT_TRUE(SaveStep(*zero_step)
                  .step_to_ctld()
                  .gres_per_node()
                  .name_gres_map()
                  .empty());

  auto override_request = Request();
  (*override_request.mutable_gres_per_node()->mutable_name_gres_map())["fpga"]
      .set_total(1);
  auto override_step = MakeStep(override_request);
  ASSERT_TRUE(Admit(override_step.get()).has_value());
  EXPECT_EQ(override_step->req_node_res_view.GetGresMap(),
            (GresMap{{"fpga", GresCount{1}}}));

  auto shard_request = Request();
  (*shard_request.mutable_gres_per_node()->mutable_name_gres_map())["shard"]
      .set_total(1);
  auto shard_step = MakeStep(shard_request);
  auto result = Admit(shard_step.get());
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), CraneErrCode::ERR_INVALID_RESOURCE);

  *job_.MutableJobToCtld()->mutable_gres_per_node() =
      shard_request.gres_per_node();
  job_.req_node_res_view.GetGresMap() =
      FromGrpcGresMap(shard_request.gres_per_node());
  job_.SetReqTotalResView(job_.req_node_res_view +
                          job_.req_task_res_view * job_.ntasks);
  auto inherited_shard = MakeStep(Request());
  ASSERT_TRUE(Admit(inherited_shard.get()).has_value());
  EXPECT_EQ(inherited_shard->req_node_res_view.GetGresMap(),
            (GresMap{{"shard", GresCount{1}}}));

  // Equality to the parent is not proof that the client omitted GRES.
  auto explicit_shard = MakeStep(shard_request);
  result = Admit(explicit_shard.get());
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
}

TEST_F(JobSchedulerTest, GresExplicitRequestsUseEffectiveLegacyParentTotal) {
  for (const uint64_t stored_total : {0, 1, 2}) {
    for (const uint32_t nodes : {1, 2}) {
      SCOPED_TRACE(stored_total);
      SCOPED_TRACE(nodes);
      SetJobAllocation(nodes);
      auto* wire = job_.MutableJobToCtld()->mutable_gres_per_node();
      auto& parent_count = (*wire->mutable_name_gres_map())["gpu"];
      parent_count.set_total(stored_total);
      (*parent_count.mutable_specified())["a100"] = 1;
      (*parent_count.mutable_specified())["h100"] = 1;
      job_.req_node_res_view.GetGresMap() = FromGrpcGresMap(*wire);
      job_.SetReqTotalResView(job_.req_node_res_view * nodes +
                              job_.req_task_res_view * job_.ntasks);
      auto allocation = job_.AllocatedRes();
      for (auto& [node, resource] : allocation.EachNodeResMap()) {
        resource.GetGres()["gpu"]["a100"].insert("/dev/gpu0");
        resource.GetGres()["gpu"]["h100"].insert("/dev/gpu1");
      }
      job_.SetStepResAvail(allocation);
      job_.SetAllocatedRes(std::move(allocation));
      const auto original_request = job_.JobToCtld().SerializeAsString();
      const auto original_view = job_.req_total_res_view;
      const auto original_allocation = job_.AllocatedRes();

      auto request = Request(nodes, nodes);
      auto& count =
          (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
      count.set_total(1);
      (*count.mutable_specified())["a100"] = 1;
      auto step = MakeStep(request);
      ASSERT_TRUE(Admit(step.get()).has_value());
      job_.AddStep(std::move(step));
      std::vector<Ctld::CommonStepInCtld*> scheduled;
      ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
      ASSERT_EQ(scheduled.size(), 1);
      for (const auto& [node, resource] :
           scheduled.front()->AllocatedRes().EachNodeResMap()) {
        EXPECT_TRUE(
            resource.GetGres().At("gpu").At("a100").contains("/dev/gpu0"));
        EXPECT_EQ(resource.ToResourceView().GetGresMap().at("gpu").total, 1);
      }
      auto released = job_.EraseStep(scheduled.front()->StepId());
      ASSERT_NE(released, nullptr);
      ASSERT_EQ(job_.StepResAvail().EachNodeResMap().size(),
                original_allocation.EachNodeResMap().size());
      for (const auto& [node, resource] :
           original_allocation.EachNodeResMap()) {
        const auto& available = job_.StepResAvail().At(node);
        EXPECT_EQ(available.GetGres(), resource.GetGres());
        EXPECT_EQ(available.GetCpuSet().core_ids,
                  resource.GetCpuSet().core_ids);
        EXPECT_EQ(available.GetCpuSet().cpu_count,
                  resource.GetCpuSet().cpu_count);
        EXPECT_EQ(available.GetMemoryBytes(), resource.GetMemoryBytes());
        EXPECT_EQ(available.GetMemorySwBytes(), resource.GetMemorySwBytes());
      }
      EXPECT_EQ(job_.JobToCtld().SerializeAsString(), original_request);
      EXPECT_EQ(job_.req_total_res_view.GetGresMap(),
                original_view.GetGresMap());
      EXPECT_EQ(job_.req_total_res_view.GetCpuCount(),
                original_view.GetCpuCount());
      EXPECT_EQ(job_.req_total_res_view.GetMemoryBytes(),
                original_view.GetMemoryBytes());
      EXPECT_EQ(job_.req_total_res_view.GetMemorySwBytes(),
                original_view.GetMemorySwBytes());

      count.set_total(2);
      (*count.mutable_specified())["h100"] = 1;
      auto both = MakeStep(request);
      EXPECT_TRUE(Admit(both.get()).has_value());

      // Neither extra physical capacity nor a larger effective total may
      // override the parent's requested type limits.
      auto extra = job_.AllocatedRes();
      for (auto& [node, resource] : extra.EachNodeResMap())
        resource.GetGres()["gpu"]["a100"].insert("/dev/gpu2");
      job_.SetAllocatedRes(std::move(extra));
      count.mutable_specified()->erase("h100");
      (*count.mutable_specified())["a100"] = 2;
      auto beyond_type = MakeStep(request);
      auto result = Admit(beyond_type.get());
      ASSERT_FALSE(result.has_value());
      EXPECT_EQ(result.error(), CraneErrCode::ERR_STEP_RES_BEYOND);

      count.set_total(3);
      (*count.mutable_specified())["a100"] = 1;
      (*count.mutable_specified())["h100"] = 1;
      auto beyond_total = MakeStep(request);
      auto beyond_total_result = Admit(beyond_total.get());
      ASSERT_FALSE(beyond_total_result.has_value());
      EXPECT_EQ(beyond_total_result.error(), CraneErrCode::ERR_STEP_RES_BEYOND);

      count.set_total(1);
      count.clear_specified();
      (*count.mutable_specified())["unallocated"] = 1;
      auto extra_with_unknown = job_.AllocatedRes();
      for (auto& [node, resource] : extra_with_unknown.EachNodeResMap())
        resource.GetGres()["gpu"]["unallocated"].insert("/dev/gpu3");
      job_.SetAllocatedRes(std::move(extra_with_unknown));
      auto unknown = MakeStep(request);
      auto unknown_result = Admit(unknown.get());
      ASSERT_FALSE(unknown_result.has_value());
      EXPECT_EQ(unknown_result.error(), CraneErrCode::ERR_STEP_RES_BEYOND);
    }
  }
}

TEST_F(JobSchedulerTest, GresInheritedLegacyRequestsScheduleAndRecover) {
  for (const std::string_view kind :
       {"shard", "total_mismatch", "zero_total"}) {
    SCOPED_TRACE(kind);
    SetJobAllocation(1);
    const std::string name = kind == "shard" ? "shard" : "gpu";
    auto* parent = job_.MutableJobToCtld()->mutable_gres_per_node();
    auto& count = (*parent->mutable_name_gres_map())[name];
    count.set_total(kind == "zero_total" ? 0 : 1);
    (*count.mutable_specified())["a100"] = 1;
    if (kind == "total_mismatch") (*count.mutable_specified())["h100"] = 1;
    const auto expected = FromGrpcGresMap(*parent);
    // A recovered parent retains historical zeros, but a newly persisted step
    // must remove only zeros, not a positive typed request with total=0.
    (*count.mutable_specified())["unconfigured"] = 0;
    (*parent->mutable_name_gres_map())["unconfigured"].set_total(0);
    const auto historical = FromGrpcGresMap(*parent);
    job_.req_node_res_view.GetGresMap() = expected;
    job_.SetReqTotalResView(job_.req_node_res_view +
                            job_.req_task_res_view * job_.ntasks);
    auto allocation = job_.AllocatedRes();
    allocation.At("node0").GetGres()[name]["a100"].insert("/dev/device0");
    if (kind == "total_mismatch")
      allocation.At("node0").GetGres()[name]["h100"].insert("/dev/device1");
    job_.SetStepResAvail(allocation);
    job_.SetAllocatedRes(std::move(allocation));
    job_.SetStatus(crane::grpc::Running);

    auto explicit_request = CpuStepRequest();
    *explicit_request.mutable_gres_per_node() = *parent;
    for (const bool external : {false, true}) {
      explicit_request.set_external_launcher(external);
      auto explicit_step = MakeStep(explicit_request);
      auto result = Admit(explicit_step.get());
      ASSERT_FALSE(result.has_value());
      EXPECT_EQ(result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
    }

    auto inherited = MakeStep(CpuStepRequest(), 2);
    ASSERT_TRUE(Admit(inherited.get()).has_value());
    EXPECT_EQ(inherited->req_node_res_view.GetGresMap(), expected);
    job_.AddStep(std::move(inherited));
    auto launcher_request = Request();
    launcher_request.set_external_launcher(true);
    auto launcher = MakeStep(launcher_request, 3);
    ASSERT_TRUE(Admit(launcher.get()).has_value());
    EXPECT_EQ(launcher->req_node_res_view.GetGresMap(), expected);
    job_.AddStep(std::move(launcher));

    std::vector<Ctld::CommonStepInCtld*> scheduled;
    ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 2);
    ASSERT_EQ(scheduled.size(), 2);
    const auto& parent_node = job_.AllocatedRes().At("node0");
    EXPECT_EQ(scheduled[0]->AllocatedRes().At("node0").GetGres(),
              parent_node.GetGres());
    const auto& launcher_node = scheduled[1]->task_res_map.at(0);
    EXPECT_EQ(launcher_node.GetGres(), parent_node.GetGres());
    EXPECT_EQ(launcher_node.GetCpuSet().core_ids,
              parent_node.GetCpuSet().core_ids);
    EXPECT_EQ(launcher_node.GetMemoryBytes(), kJobMemPerNode);
    // Only the non-launcher step consumes resources, despite overlapping GRES.
    const auto& remaining = job_.StepResAvail().At("node0");
    EXPECT_EQ(remaining.GetCpuSet().cpu_count, cpu_t{2});
    EXPECT_EQ(remaining.GetMemoryBytes(), 2 * kMemPerCpu);
    ResourceInNodeV3 feasible;
    EXPECT_FALSE(
        job_.req_node_res_view.GetFeasibleResourceInNode(remaining, &feasible));
    EXPECT_EQ(FromGrpcGresMap(job_.JobToCtld().gres_per_node()), historical);

    std::vector<crane::grpc::StepInEmbeddedDb> records;
    for (const auto* step : scheduled) {
      records.push_back(SaveStep(*step));
      EXPECT_EQ(FromGrpcGresMap(records.back().step_to_ctld().gres_per_node()),
                expected);
      // Rollback deserialization must retain positive types and be feasible
      // without invoking recovery's zero pruning.
      auto reloaded = MakeStep(records.back().step_to_ctld());
      ASSERT_TRUE(reloaded->req_node_res_view.GetFeasibleResourceInNode(
          parent_node, &feasible));
      EXPECT_EQ(feasible.GetGres(), parent_node.GetGres());
    }
    Ctld::JobInCtld recovered;
    recovered.SetFieldsByJobToCtld(job_.JobToCtld());
    recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
    recovered.SetReqTotalResView(job_.req_total_res_view);
    std::vector<Ctld::step_db_id_t> rejected;
    Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
    ASSERT_TRUE(rejected.empty());
    for (const auto id : {2, 3}) {
      const auto* restored = recovered.GetStep(id);
      ASSERT_NE(restored, nullptr);
      EXPECT_EQ(restored->req_node_res_view.GetGresMap(), expected);
      EXPECT_EQ(restored->AllocatedRes().At("node0").GetGres(),
                parent_node.GetGres());
    }
    const auto& restored_remaining = recovered.StepResAvail().At("node0");
    EXPECT_TRUE(restored_remaining <= remaining);
    EXPECT_TRUE(remaining <= restored_remaining);
    recovered.EraseStep(3);
    EXPECT_TRUE(restored_remaining <= remaining);
    EXPECT_TRUE(remaining <= restored_remaining);
    recovered.EraseStep(2);
    EXPECT_TRUE(restored_remaining <= parent_node);
    EXPECT_TRUE(parent_node <= restored_remaining);
    // Keep iterations independent, including pending IDs and resource charges.
    job_.EraseStep(3);
    job_.EraseStep(2);
  }
}

TEST_F(JobSchedulerTest, GresInheritanceRetainsFreshValidationAndBounds) {
  auto& count = (*job_.MutableJobToCtld()
                      ->mutable_gres_per_node()
                      ->mutable_name_gres_map())["gpu"];
  // Legacy mismatch: two specified devices, but total=0 and only one allocated.
  (*count.mutable_specified())["a100"] = 2;
  job_.req_node_res_view.GetGresMap() =
      FromGrpcGresMap(job_.JobToCtld().gres_per_node());
  job_.SetReqTotalResView(job_.req_node_res_view +
                          job_.req_task_res_view * job_.ntasks);
  auto allocation = job_.AllocatedRes();
  allocation.At("node0").GetGres()["gpu"]["a100"].insert("/dev/gpu0");
  job_.SetAllocatedRes(std::move(allocation));

  auto inherited = MakeStep(Request());
  ASSERT_TRUE(
      Ctld::JobScheduler::AcquireStepAttributes(inherited.get()).has_value());
  auto result = Ctld::JobScheduler::CheckStepValidity(inherited.get());
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), CraneErrCode::ERR_NO_ENOUGH_NODE);

  auto empty_request = Request();
  empty_request.mutable_gres_per_node();
  auto empty = MakeStep(empty_request);
  ASSERT_TRUE(Admit(empty.get()).has_value());
  EXPECT_TRUE(empty->req_node_res_view.GetGresMap().empty());
  EXPECT_TRUE(
      SaveStep(*empty).step_to_ctld().gres_per_node().name_gres_map().empty());

  // Recovery ignores historical exclusions; a new inheriting step must not.
  auto invalid_request = Request();
  invalid_request.set_excludes("missing-legacy-node");
  auto invalid = MakeStep(invalid_request);
  result = Ctld::JobScheduler::AcquireStepAttributes(invalid.get());
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), CraneErrCode::ERR_INVALID_EX_NODE_LIST);
}

TEST_F(JobSchedulerTest, GresInheritedRequestsStillRejectOverflow) {
  constexpr auto max_count = std::numeric_limits<uint64_t>::max();
  SetJobAllocation(2);
  for (const bool typed_sum_overflow : {false, true}) {
    for (const bool external : {false, true}) {
      SCOPED_TRACE(typed_sum_overflow);
      SCOPED_TRACE(external);
      auto* parent = job_.MutableJobToCtld()->mutable_gres_per_node();
      parent->clear_name_gres_map();
      auto& count = (*parent->mutable_name_gres_map())["gpu"];
      if (typed_sum_overflow) {
        (*count.mutable_specified())["a100"] = max_count;
        (*count.mutable_specified())["h100"] = 1;
      } else {
        (*count.mutable_specified())["a100"] = max_count / 2 + 1;
      }
      auto request = Request(2, 2);
      request.set_external_launcher(external);
      auto step = MakeStep(request);
      auto result = Ctld::JobScheduler::AcquireStepAttributes(step.get());
      ASSERT_FALSE(result.has_value());
      EXPECT_EQ(result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
      EXPECT_TRUE(step->req_total_res_view.GetGresMap().empty());
    }
  }
}

TEST_F(JobSchedulerTest, GresRecoveryPreservesPersistedRequestsAndAllocations) {
  auto& parent_gpu = (*job_.MutableJobToCtld()
                           ->mutable_gres_per_node()
                           ->mutable_name_gres_map())["gpu"];
  parent_gpu.set_total(2);
  (*parent_gpu.mutable_specified())["a100"] = 2;
  job_.req_node_res_view.GetGresMap() =
      FromGrpcGresMap(job_.JobToCtld().gres_per_node());
  job_.SetReqTotalResView(job_.req_node_res_view * job_.node_num +
                          job_.req_task_res_view * job_.ntasks);
  auto parent_allocation = job_.AllocatedRes();
  parent_allocation.At("node0").GetGres()["gpu"]["a100"] = {"/dev/gpu0",
                                                            "/dev/gpu1"};
  job_.SetAllocatedRes(std::move(parent_allocation));
  job_.SetStatus(crane::grpc::Running);

  for (const std::string_view kind :
       {"absent", "empty", "zeros", "mixed_zeros", "nonempty"}) {
    SCOPED_TRACE(kind);
    auto request = CpuStepRequest();
    GresMap expected_gres;
    const bool positive = kind == "nonempty" || kind == "mixed_zeros";
    if (kind != "absent") request.mutable_gres_per_node();
    if (positive) {
      auto& gpu =
          (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
      gpu.set_total(1);
      (*gpu.mutable_specified())["a100"] = 1;
      expected_gres = FromGrpcGresMap(request.gres_per_node());
    }
    if (kind == "zeros" || kind == "mixed_zeros") {
      auto* names = request.mutable_gres_per_node()->mutable_name_gres_map();
      (*(*names)["unconfigured"].mutable_specified())["unconfigured"] = 0;
      (*(*names)["gpu"].mutable_specified())["unconfigured"] = 0;
    }
    const auto persisted_gres = FromGrpcGresMap(request.gres_per_node());

    // Historical records persisted raw zeros despite ignoring them internally.
    // Pending jobs must retain their feasibility after deserialization too.
    crane::grpc::JobInEmbeddedDb pending_record;
    auto* pending_request = pending_record.mutable_job_to_ctld();
    *pending_request = job_.JobToCtld();
    pending_request->clear_gres_per_node();
    if (request.has_gres_per_node())
      *pending_request->mutable_gres_per_node() = request.gres_per_node();
    pending_record.mutable_runtime_attr()->set_status(crane::grpc::Pending);
    Ctld::JobInCtld pending;
    pending.SetFieldsByJobToCtld(pending_record.job_to_ctld());
    pending.SetFieldsByRuntimeAttrOfJob(pending_record.runtime_attr());
    pending.SetReqTotalResView(pending.req_node_res_view +
                               pending.req_task_res_view * pending.ntasks);
    const auto historical_pending_requested =
        FromGrpcGresMap(pending.RuntimeAttr().requested_gres());
    pending.partition_id = "missing-gres-test-partition";
    auto pending_result =
        Ctld::JobScheduler::AcquireJobAttributes(&pending, true);
    ASSERT_FALSE(pending_result.has_value());
    EXPECT_EQ(pending_result.error().code(),
              CraneErrCode::ERR_INVALID_PARTITION);
    EXPECT_EQ(pending.req_node_res_view.GetGresMap(), expected_gres);
    EXPECT_EQ(FromGrpcGresMap(pending.JobToCtld().gres_per_node()),
              persisted_gres);
    pending.partition_id = kPartition;
    pending.UpdateReqTotalResView(true);
    const auto& parent_node = job_.AllocatedRes().At("node0");
    g_meta_container->GetCranedMetaPtr("node0")->res_total = parent_node;
    g_meta_container->GetPartitionMetasPtr(kPartition)
        ->partition_global_meta.res_total_inc_dead =
        parent_node.ToResourceView();
    EXPECT_TRUE(
        Ctld::JobScheduler::CheckJobValidity(&pending, true).has_value());
    EXPECT_EQ(pending.req_total_res_view.GetGresMap(), expected_gres);
    EXPECT_EQ(FromGrpcGresMap(pending.RuntimeAttr().requested_gres()),
              historical_pending_requested);
    crane::grpc::JobInfo job_info;
    pending.SetFieldsOfJobInfo(&job_info);
    EXPECT_EQ(job_info.has_gres_per_node(), kind != "absent");
    EXPECT_EQ(FromGrpcGresMap(job_info.gres_per_node()), persisted_gres);
    EXPECT_EQ(FromGrpcGresMap(job_info.req_total_res_view().gres_map()),
              expected_gres);

    // Construct historical records without fresh-submission inheritance.
    auto step = MakeStep(request);
    step->SetStatus(crane::grpc::Running);
    step->SetCranedIds({"node0"});
    step->SetExecutionNodes({"node0"});
    ResourceInNodeV3 used;
    used.GetCpuSet().cpu_count = cpu_t{2};
    used.GetCpuSet().core_ids = {0, 2};
    used.SetMemoryBytes(2 * kMemPerCpu);
    used.SetMemorySwBytes(2 * kMemPerCpu);
    if (positive) used.GetGres()["gpu"]["a100"].insert("/dev/gpu0");
    ResourceV3 allocation;
    allocation.AddResourceInNode("node0", used);
    step->SetAllocatedRes(allocation);
    step->SetReqTotalResView(step->req_node_res_view * step->node_num +
                             step->req_task_res_view * step->ntasks);
    const auto historical_step_requested =
        FromGrpcGresMap(step->RuntimeAttr().requested_gres());

    for (const auto status : {crane::grpc::Configuring, crane::grpc::Running,
                              crane::grpc::Completing}) {
      SCOPED_TRACE(status);
      step->SetStatus(status);
      Ctld::JobInCtld recovered;
      recovered.SetFieldsByJobToCtld(job_.JobToCtld());
      recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
      recovered.SetReqTotalResView(job_.req_total_res_view);
      std::vector<crane::grpc::StepInEmbeddedDb> records{SaveStep(*step)};
      std::vector<Ctld::step_db_id_t> rejected;
      Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
      ASSERT_TRUE(rejected.empty());
      const auto* restored = recovered.GetStep(step->StepId());
      ASSERT_NE(restored, nullptr);
      EXPECT_EQ(restored->Status(), status);
      EXPECT_EQ(restored->StepToCtld().has_gres_per_node(), kind != "absent");
      EXPECT_EQ(FromGrpcGresMap(restored->StepToCtld().gres_per_node()),
                persisted_gres);
      EXPECT_EQ(restored->req_node_res_view.GetGresMap(), expected_gres);
      EXPECT_EQ(restored->req_total_res_view.GetGresMap(), expected_gres);
      EXPECT_EQ(FromGrpcGresMap(restored->RuntimeAttr().requested_gres()),
                historical_step_requested);
      const auto& restored_node = restored->AllocatedRes().At("node0");
      EXPECT_TRUE(restored_node <= used);
      EXPECT_TRUE(used <= restored_node);
      EXPECT_EQ(restored_node.GetCpuSet().core_ids, used.GetCpuSet().core_ids);
      EXPECT_EQ(restored_node.GetGres(), used.GetGres());

      crane::grpc::StepInfo info;
      restored->SetFieldsOfStepInfo(&info);
      EXPECT_EQ(info.has_gres_per_node(), kind != "absent");
      EXPECT_EQ(FromGrpcGresMap(info.gres_per_node()), persisted_gres);
      EXPECT_EQ(FromGrpcGresMap(info.req_total_res_view().gres_map()),
                expected_gres);
      EXPECT_EQ(FromGrpcGresMap(info.allocated_res_view().gres_map()),
                expected_gres);
      const auto& remaining = recovered.StepResAvail().At("node0");
      EXPECT_EQ(remaining.GetCpuSet().core_ids, (std::set<uint32_t>{1, 3}));
      EXPECT_EQ(remaining.GetMemoryBytes(), 2 * kMemPerCpu);
      EXPECT_EQ(remaining.GetGres().At("gpu").At("a100").size(),
                positive ? 1 : 2);
      EXPECT_TRUE(
          remaining.GetGres().At("gpu").At("a100").contains("/dev/gpu1"));
    }
  }
}

TEST_F(JobSchedulerTest, GresRecoveryKeepsLegacyDedicatedRequests) {
  for (const std::string_view kind :
       {"shard", "untyped_shard", "total_mismatch", "zero_total"}) {
    SCOPED_TRACE(kind);
    SetJobAllocation(1);
    auto request = job_.JobToCtld();
    const std::string name =
        kind.find("shard") != std::string_view::npos ? "shard" : "gpu";
    const std::string type = kind == "untyped_shard" ? "generic" : "a100";
    auto& count =
        (*request.mutable_gres_per_node()->mutable_name_gres_map())[name];
    count.set_total(kind == "zero_total" ? 0 : 1);
    if (kind != "untyped_shard") (*count.mutable_specified())[type] = 1;
    if (kind == "total_mismatch") (*count.mutable_specified())["h100"] = 1;
    const auto expected = FromGrpcGresMap(request.gres_per_node());
    job_.SetFieldsByJobToCtld(request);
    job_.SetReqTotalResView(job_.req_node_res_view +
                            job_.req_task_res_view * job_.ntasks);
    auto allocation = job_.AllocatedRes();
    auto& node = allocation.At("node0");
    node.GetGres()[name][type].insert("/dev/device0");
    if (kind == "total_mismatch")
      node.GetGres()[name]["h100"].insert("/dev/device1");
    // The old allocator allocates specified types even when their sum exceeds
    // total; shard was an ordinary dedicated device name.
    ResourceInNodeV3 feasible;
    ASSERT_TRUE(
        job_.req_node_res_view.GetFeasibleResourceInNode(node, &feasible));
    EXPECT_EQ(feasible.GetGres(), node.GetGres());
    const auto allocated_gres = node.ToResourceView().GetGresMap();
    g_meta_container->GetCranedMetaPtr("node0")->res_total = node;
    g_meta_container->GetPartitionMetasPtr(kPartition)
        ->partition_global_meta.res_total_inc_dead = node.ToResourceView();
    job_.SetAllocatedRes(std::move(allocation));

    Ctld::JobInCtld fresh;
    fresh.SetFieldsByJobToCtld(request);
    auto result = Ctld::JobScheduler::AcquireJobAttributes(&fresh);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_RESOURCE);
    for (const auto status : {crane::grpc::Pending, crane::grpc::Running}) {
      SCOPED_TRACE(status);
      job_.SetStatus(status);
      crane::grpc::JobInEmbeddedDb record;
      *record.mutable_job_to_ctld() = job_.JobToCtld();
      *record.mutable_runtime_attr() = job_.RuntimeAttr();
      Ctld::JobInCtld recovered;
      recovered.SetFieldsByJobToCtld(record.job_to_ctld());
      recovered.SetFieldsByRuntimeAttrOfJob(record.runtime_attr());
      recovered.partition_id = "missing-gres-test-partition";
      result = Ctld::JobScheduler::AcquireJobAttributes(&recovered, true);
      ASSERT_FALSE(result.has_value());
      EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_PARTITION);
      EXPECT_EQ(recovered.req_node_res_view.GetGresMap(), expected);
      EXPECT_EQ(FromGrpcGresMap(recovered.JobToCtld().gres_per_node()),
                expected);
      recovered.partition_id = kPartition;
      recovered.SetReqTotalResView(recovered.req_node_res_view +
                                   recovered.req_task_res_view *
                                       recovered.ntasks);
      if (status == crane::grpc::Pending) {
        // Pending recovery must still be schedulable by the historical
        // allocator.
        EXPECT_TRUE(
            Ctld::JobScheduler::CheckJobValidity(&recovered, true).has_value());
      } else {
        EXPECT_EQ(recovered.AllocatedRes().At("node0").GetGres(),
                  job_.AllocatedRes().At("node0").GetGres());
      }
      crane::grpc::JobInfo info;
      recovered.SetFieldsOfJobInfo(&info);
      EXPECT_EQ(FromGrpcGresMap(info.gres_per_node()), expected);
      EXPECT_EQ(FromGrpcGresMap(info.req_total_res_view().gres_map()),
                expected);
      if (status == crane::grpc::Running)
        EXPECT_EQ(FromGrpcGresMap(info.allocated_res_view().gres_map()),
                  allocated_gres);
    }

    auto step_request = CpuStepRequest();
    *step_request.mutable_gres_per_node() = request.gres_per_node();
    auto step = MakeStep(step_request);
    auto fresh_step_result = Admit(step.get());
    ASSERT_FALSE(fresh_step_result.has_value());
    EXPECT_EQ(fresh_step_result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
    step->SetStepDbId(42);
    step->SetCranedIds({"node0"});
    step->SetExecutionNodes({"node0"});
    ResourceInNodeV3 used;
    used.GetCpuSet().cpu_count = cpu_t{2};
    used.GetCpuSet().core_ids = {0, 2};
    used.SetMemoryBytes(2 * kMemPerCpu);
    used.SetMemorySwBytes(2 * kMemPerCpu);
    used.GetGres() = job_.AllocatedRes().At("node0").GetGres();
    ResourceV3 step_allocation;
    step_allocation.AddResourceInNode("node0", used);
    step->SetAllocatedRes(std::move(step_allocation));
    for (const auto status : {crane::grpc::Configuring, crane::grpc::Running,
                              crane::grpc::Completing}) {
      SCOPED_TRACE(status);
      step->SetStatus(status);
      // Reject a nonexistent slot even though its historical request is valid.
      auto invalid_step = MakeStep(step_request, 3);
      invalid_step->SetStepDbId(43);
      invalid_step->SetStatus(status);
      invalid_step->SetCranedIds({"node0"});
      invalid_step->SetExecutionNodes({"node0"});
      auto invalid_allocation = step->AllocatedRes();
      invalid_allocation.At("node0").GetGres()[name][type] = {"/dev/missing"};
      invalid_step->SetAllocatedRes(std::move(invalid_allocation));
      auto conflict = SaveStep(*step);
      conflict.mutable_runtime_attr()->set_step_id(4);
      conflict.mutable_runtime_attr()->set_step_db_id(44);
      auto pending = SaveStep(*step);
      pending.mutable_runtime_attr()->set_step_id(5);
      pending.mutable_runtime_attr()->set_step_db_id(45);
      pending.mutable_runtime_attr()->set_status(crane::grpc::Pending);
      Ctld::JobInCtld recovered;
      recovered.SetFieldsByJobToCtld(job_.JobToCtld());
      recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
      recovered.SetReqTotalResView(job_.req_total_res_view);
      std::vector<crane::grpc::StepInEmbeddedDb> records{
          SaveStep(*invalid_step), SaveStep(*step), conflict, pending};
      std::vector<Ctld::step_db_id_t> rejected;
      Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
      EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{43, 44, 45}));
      const auto* restored = recovered.GetStep(step->StepId());
      ASSERT_NE(restored, nullptr);
      EXPECT_EQ(restored->Status(), status);
      EXPECT_EQ(restored->req_node_res_view.GetGresMap(), expected);
      EXPECT_EQ(restored->req_total_res_view.GetGresMap(), expected);
      EXPECT_EQ(restored->AllocatedRes().At("node0").GetGres(), used.GetGres());
      EXPECT_EQ(restored->AllocatedRes().At("node0").GetCpuSet().core_ids,
                used.GetCpuSet().core_ids);
      crane::grpc::StepInfo info;
      restored->SetFieldsOfStepInfo(&info);
      EXPECT_EQ(FromGrpcGresMap(info.gres_per_node()), expected);
      EXPECT_EQ(FromGrpcGresMap(info.req_total_res_view().gres_map()),
                expected);
      EXPECT_EQ(FromGrpcGresMap(info.allocated_res_view().gres_map()),
                allocated_gres);
      EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().core_ids,
                (std::set<uint32_t>{1, 3}));
    }
  }
}

TEST_F(JobSchedulerTest, GresRecoveryStillRejectsOverflow) {
  SetJobAllocation(2);
  constexpr auto max_count = std::numeric_limits<uint64_t>::max();
  for (const std::string_view kind :
       {"typed_sum", "total_nodes", "typed_nodes", "typed_sum_nodes"}) {
    SCOPED_TRACE(kind);
    auto request = job_.JobToCtld();
    auto& count =
        (*request.mutable_gres_per_node()->mutable_name_gres_map())["gpu"];
    if (kind == "typed_sum") {
      count.set_total(max_count);
      (*count.mutable_specified())["a100"] = max_count;
      (*count.mutable_specified())["h100"] = 1;
    } else if (kind == "total_nodes") {
      count.set_total(max_count / 2 + 1);
    } else if (kind == "typed_nodes") {
      (*count.mutable_specified())["a100"] = max_count / 2 + 1;
    } else {
      // Each type fits when multiplied, but their combined count does not.
      (*count.mutable_specified())["a100"] = max_count / 2;
      (*count.mutable_specified())["h100"] = 1;
    }
    for (const auto status : {crane::grpc::Pending, crane::grpc::Running}) {
      SCOPED_TRACE(status);
      Ctld::JobInCtld job;
      job.SetFieldsByJobToCtld(request);
      job.SetStatus(status);
      auto result = Ctld::JobScheduler::AcquireJobAttributes(&job, true);
      ASSERT_FALSE(result.has_value());
      EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_RESOURCE);
    }
    *job_.MutableJobToCtld()->mutable_gres_per_node() = request.gres_per_node();
    auto inherited = MakeStep(Request(2, 2));
    auto inherited_result = Admit(inherited.get());
    ASSERT_FALSE(inherited_result.has_value());
    EXPECT_EQ(inherited_result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
    EXPECT_TRUE(inherited->req_total_res_view.GetGresMap().empty());
    job_.MutableJobToCtld()->clear_gres_per_node();

    auto step_request = Request(2, 2);
    *step_request.mutable_gres_per_node() = request.gres_per_node();
    auto step = MakeStep(step_request);
    auto result = Ctld::JobScheduler::AcquireStepAttributes(step.get(), true);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), CraneErrCode::ERR_INVALID_RESOURCE);
    EXPECT_TRUE(step->req_total_res_view.GetGresMap().empty());
    step->SetStepDbId(42);
    step->SetStatus(crane::grpc::Running);
    std::vector<crane::grpc::StepInEmbeddedDb> records{SaveStep(*step)};
    std::vector<Ctld::step_db_id_t> rejected;
    Ctld::JobScheduler::RecoverJobSteps(job_, records, rejected);
    EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{42}));
    EXPECT_EQ(job_.GetStep(step->StepId()), nullptr);
  }
}

TEST_F(JobSchedulerTest, TasksPreferNumaDomainsAndReuseReleasedCpus) {
  job_.InitAffinityManager("node0", NumaTopology());
  for (step_id_t id = 2; id <= 4; ++id) {
    auto step = MakeStep(CpuStepRequest(), id);
    ASSERT_TRUE(Admit(step.get()).has_value());
    job_.AddStep(std::move(step));
  }
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 2);
  ASSERT_EQ(scheduled.size(), 2);
  EXPECT_EQ(scheduled[0]->task_res_map.at(0).GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 2}));
  EXPECT_EQ(scheduled[1]->task_res_map.at(0).GetCpuSet().core_ids,
            (std::set<uint32_t>{1, 3}));
  EXPECT_TRUE(job_.StepResAvail().At("node0").GetCpuSet().core_ids.empty());

  auto released = job_.EraseStep(2);
  ASSERT_NE(released, nullptr);
  scheduled.clear();
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->StepId(), 4);
  EXPECT_EQ(scheduled.front()->task_res_map.at(0).GetCpuSet().core_ids,
            released->AllocatedRes().At("node0").GetCpuSet().core_ids);
  EXPECT_EQ(job_.StepResAvail().At("node0").GetMemoryBytes(), 0);
}

TEST_F(JobSchedulerTest, PrimaryTasksUseTheSameNumaSelection) {
  job_.InitAffinityManager("node0", NumaTopology());
  auto request = job_.JobToCtld();
  request.set_type(crane::grpc::Interactive);
  request.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  request.set_ntasks(2);
  request.set_ntasks_per_node(2);
  request.set_cpus_per_task(2);
  job_.SetFieldsByJobToCtld(request);
  job_.meta.emplace<Ctld::InteractiveMeta>().interactive_type =
      crane::grpc::Crun;
  job_.ntasks_per_node_min = 2;
  job_.ntasks_per_node_max = 2;
  job_.executing_craned_ids = {"node0"};
  Ctld::CommonStepInCtld primary;
  primary.InitPrimaryStepFromJob(job_);
  ASSERT_EQ(primary.task_res_map.size(), 2);
  EXPECT_EQ(primary.task_res_map.at(0).GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 2}));
  EXPECT_EQ(primary.task_res_map.at(1).GetCpuSet().core_ids,
            (std::set<uint32_t>{1, 3}));
  EXPECT_EQ(job_.StepResAvail().At("node0").GetCpuSet().cpu_count, cpu_t{0});
}

TEST_F(JobSchedulerTest,
       ExplicitAffinityInitializationUsesRemainingAllocation) {
  EXPECT_EQ(job_.GetAffinityManager("node0"), nullptr);
  ResourceInNodeV3 used;
  used.GetCpuSet().cpu_count = cpu_t{1};
  used.GetCpuSet().core_ids = {0};
  job_.AllocateStepResource("node0", used);
  const auto topology = NumaTopology();
  job_.InitAffinityManager("node0", topology);
  auto* affinity = job_.GetAffinityManager("node0");
  ASSERT_NE(affinity, nullptr);
  EXPECT_EQ(affinity->SelectCpus(2), (std::set<uint32_t>{1, 3}));
  EXPECT_EQ(affinity->SelectCpus(3), (std::set<uint32_t>{1, 2, 3}));
  job_.InitAffinityManager("node0", std::make_shared<const CpuNumaMap>(
                                        CpuNumaMap{{1, 0}, {2, 0}, {8, 1}}));
  EXPECT_EQ(job_.GetAffinityManager("node0"), affinity);
  EXPECT_EQ(affinity->GetCpuNumaMap(), topology);
  EXPECT_EQ(job_.AllocatedRes().At("node0").GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 1, 2, 3}));
  EXPECT_EQ(job_.AllocatedRes().At("node0").GetCpuSet().cpu_count, cpu_t{4});
  EXPECT_EQ(job_.StepResAvail().At("node0").GetCpuSet().core_ids,
            (std::set<uint32_t>{1, 2, 3}));
  EXPECT_EQ(job_.StepResAvail().At("node0").GetCpuSet().cpu_count, cpu_t{3});
  EXPECT_EQ(affinity->SelectCpus(3), (std::set<uint32_t>{1, 2, 3}));
  EXPECT_EQ(affinity->SelectCpus(2), (std::set<uint32_t>{1, 3}));
  used.GetCpuSet().core_ids = {1};
  job_.AllocateStepResource("node0", used);
  EXPECT_EQ(affinity->SelectCpus(1), (std::set<uint32_t>{2}));
}

TEST_F(JobSchedulerTest, SkipsAffinityForUnknownTopologyAndSmallAllocations) {
  const auto topology = NumaTopology();
  for (const auto cpu_count : {cpu_t{0.5}, cpu_t{1}, cpu_t{4}}) {
    SCOPED_TRACE(static_cast<double>(cpu_count));
    ResourceInNodeV3 resource;
    resource.GetCpuSet().cpu_count = cpu_count;
    if (cpu_count == cpu_t{1}) resource.GetCpuSet().core_ids = {3};
    if (cpu_count == cpu_t{4}) resource.GetCpuSet().core_ids = {0, 1, 2, 3};
    ResourceV3 allocation;
    allocation.AddResourceInNode("node0", resource);
    job_.SetStepResAvail(allocation);
    job_.SetAllocatedRes(std::move(allocation));
    job_.InitAffinityManager("node0",
                             cpu_count == cpu_t{4} ? nullptr : topology);
    EXPECT_EQ(job_.GetAffinityManager("node0"), nullptr);
    ResourceView request;
    request.SetCpuCount(std::min(cpu_count, cpu_t{2}));
    ResourceInNodeV3 selected;
    ASSERT_TRUE(request.GetFeasibleResourceInNode(
        job_.StepResAvail().At("node0"), &selected,
        job_.GetAffinityManager("node0")));
    if (cpu_count == cpu_t{0.5})
      EXPECT_TRUE(selected.GetCpuSet().core_ids.empty());
    else if (cpu_count == cpu_t{1})
      EXPECT_EQ(selected.GetCpuSet().core_ids, (std::set<uint32_t>{3}));
    else
      EXPECT_EQ(selected.GetCpuSet().core_ids, (std::set<uint32_t>{0, 1}));
  }
}

TEST_F(JobSchedulerTest, RequeueClearsTheOldAllocationAndAffinity) {
  job_.InitAffinityManager("node0", NumaTopology());
  ASSERT_NE(job_.GetAffinityManager("node0"), nullptr);
  job_.ResetForRequeue();
  EXPECT_TRUE(job_.StepResAvail().EachNodeResMap().empty());
  EXPECT_TRUE(job_.AllocatedRes().EachNodeResMap().empty());
  ResourceV3 allocation;
  ResourceInNodeV3 resource;
  resource.GetCpuSet().cpu_count = cpu_t{2};
  resource.GetCpuSet().core_ids = {1, 3};
  allocation.AddResourceInNode("node0", resource);
  job_.SetStepResAvail(allocation);
  job_.SetAllocatedRes(std::move(allocation));
  EXPECT_EQ(job_.GetAffinityManager("node0"), nullptr);
  job_.InitAffinityManager("node0", NumaTopology());
  ASSERT_NE(job_.GetAffinityManager("node0"), nullptr);
  EXPECT_EQ(job_.GetAffinityManager("node0")->SelectCpus(2),
            (std::set<uint32_t>{1, 3}));
}

TEST_F(JobSchedulerTest, ExclusivePrimaryPersistsOnlyItsConsumedResources) {
  job_.InitAffinityManager("node0", NumaTopology());
  auto request = job_.JobToCtld();
  request.set_type(crane::grpc::Container);
  request.mutable_pod_meta()->set_userns(true);
  request.mutable_container_meta();
  request.set_exclusive(true);
  request.set_ntasks(1);
  request.set_ntasks_per_node(1);
  request.set_cpus_per_task(2);
  request.clear_mem_per_node();
  request.set_mem_per_cpu(kMemPerCpu);
  job_.SetFieldsByJobToCtld(request);
  job_.SetReqTotalResView(job_.req_task_res_view);
  job_.ntasks_per_node_min = 1;
  job_.executing_craned_ids = {"node0"};
  job_.SetStatus(crane::grpc::Running);
  Ctld::CommonStepInCtld primary;
  primary.InitPrimaryStepFromJob(job_);
  primary.SetStepId(Ctld::kPrimaryStepId);
  ASSERT_EQ(primary.AllocatedRes().At("node0").GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 2}));
  EXPECT_EQ(primary.AllocatedRes().At("node0").GetMemoryBytes(),
            2 * kMemPerCpu);
  EXPECT_EQ(job_.AllocatedRes().At("node0").GetCpuSet().cpu_count, cpu_t{4});

  auto peer = MakeStep(CpuStepRequest(), 2);
  ASSERT_TRUE(Admit(peer.get()).has_value());
  job_.AddStep(std::move(peer));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->AllocatedRes().At("node0").GetCpuSet().core_ids,
            (std::set<uint32_t>{1, 3}));

  for (bool reverse : {false, true}) {
    std::vector<crane::grpc::StepInEmbeddedDb> records{
        SaveStep(primary), SaveStep(*scheduled.front())};
    if (reverse) std::ranges::reverse(records);
    Ctld::JobInCtld recovered;
    recovered.SetFieldsByJobToCtld(job_.JobToCtld());
    recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
    recovered.SetReqTotalResView(job_.req_total_res_view);
    std::vector<Ctld::step_db_id_t> rejected;
    Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
    ASSERT_TRUE(rejected.empty());
    ASSERT_NE(recovered.PrimaryStep(), nullptr);
    ASSERT_NE(recovered.GetStep(2), nullptr);
    EXPECT_TRUE(recovered.StepResAvail().At("node0").IsZero());
    const auto& primary_res =
        recovered.PrimaryStep()->AllocatedRes().At("node0");
    EXPECT_EQ(primary_res.GetCpuSet().core_ids, (std::set<uint32_t>{0, 2}));
    recovered.EraseStep(2);
    EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().core_ids,
              (std::set<uint32_t>{1, 3}));
  }
}

TEST_F(JobSchedulerTest, RecoveryRetainsResourcesUntilTheStepIsReleased) {
  job_.InitAffinityManager("node0", NumaTopology());
  auto step = MakeStep(CpuStepRequest());
  ASSERT_TRUE(Admit(step.get()).has_value());
  job_.AddStep(std::move(step));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  job_.SetStatus(crane::grpc::Running);
  job_.SetPrimaryStepStatus(crane::grpc::Running);

  for (const auto status : {crane::grpc::Configuring, crane::grpc::Running,
                            crane::grpc::Completing}) {
    SCOPED_TRACE(status);
    scheduled.front()->SetStatus(status);
    auto conflicting = SaveStep(*scheduled.front());
    conflicting.mutable_runtime_attr()->set_step_id(4);
    conflicting.mutable_runtime_attr()->set_step_db_id(43);
    std::vector<crane::grpc::StepInEmbeddedDb> records{
        SaveStep(*job_.DaemonStep()), SaveStep(*scheduled.front()),
        conflicting};
    Ctld::JobInCtld recovered;
    recovered.SetFieldsByJobToCtld(job_.JobToCtld());
    recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
    recovered.SetReqTotalResView(job_.req_total_res_view);
    std::vector<Ctld::step_db_id_t> rejected;
    Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
    EXPECT_EQ(recovered.GetAffinityManager("node0"), nullptr);
    recovered.InitAffinityManager("node0", NumaTopology());
    EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{43}));
    EXPECT_EQ(recovered.GetStep(4), nullptr);
    ASSERT_NE(recovered.GetStep(2), nullptr);
    EXPECT_EQ(recovered.GetStep(2)->Status(), status);
    EXPECT_EQ(
        recovered.GetStep(2)->AllocatedRes().At("node0").GetCpuSet().core_ids,
        (std::set<uint32_t>{0, 2}));
    EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().core_ids,
              (std::set<uint32_t>{1, 3}));
    EXPECT_EQ(recovered.StepResAvail().At("node0").GetMemoryBytes(),
              2 * kMemPerCpu);

    auto next = MakeStep(CpuStepRequest(), 3);
    next->job = &recovered;
    ASSERT_TRUE(Admit(next.get()).has_value());
    recovered.AddStep(std::move(next));
    std::vector<Ctld::CommonStepInCtld*> new_steps;
    ASSERT_EQ(recovered.SchedulePendingSteps(&new_steps), 1);
    ASSERT_EQ(new_steps.size(), 1);
    EXPECT_EQ(new_steps.front()->StepId(), 3);
    EXPECT_EQ(new_steps.front()->task_res_map.at(0).GetCpuSet().core_ids,
              (std::set<uint32_t>{1, 3}));
    recovered.EraseStep(2);
    EXPECT_EQ(recovered.GetAffinityManager("node0")->SelectCpus(2),
              (std::set<uint32_t>{0, 2}));
    EXPECT_EQ(recovered.StepResAvail().At("node0").GetMemoryBytes(),
              2 * kMemPerCpu);
  }
}

TEST_F(JobSchedulerTest,
       RecoveryDoesNotChargeOrchestrationOrExternalLaunchers) {
  job_.executing_craned_ids = {"node0"};
  Ctld::CommonStepInCtld primary;
  primary.InitPrimaryStepFromJob(job_);
  auto launcher_request = Request();
  launcher_request.set_external_launcher(true);
  auto launcher = MakeStep(launcher_request, 2);
  ASSERT_TRUE(Admit(launcher.get()).has_value());
  job_.AddStep(std::move(launcher));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  auto terminal = SaveStep(*scheduled.front());
  terminal.mutable_step_to_ctld()->set_external_launcher(false);
  terminal.mutable_runtime_attr()->set_step_id(3);
  terminal.mutable_runtime_attr()->set_status(crane::grpc::Completed);
  auto pending = terminal;
  pending.mutable_runtime_attr()->set_step_id(4);
  pending.mutable_runtime_attr()->set_step_db_id(43);
  pending.mutable_runtime_attr()->set_status(crane::grpc::Pending);
  std::vector<crane::grpc::StepInEmbeddedDb> records{
      SaveStep(primary), SaveStep(*scheduled.front()), terminal, pending};
  Ctld::JobInCtld recovered;
  recovered.SetFieldsByJobToCtld(job_.JobToCtld());
  recovered.SetJobId(job_.JobId());
  recovered.SetCranedIds({"node0"});
  recovered.SetAllocatedRes(ResourceV3(job_.AllocatedRes()));
  recovered.SetReqTotalResView(job_.req_total_res_view);
  std::vector<Ctld::step_db_id_t> rejected;
  Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
  EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{43}));
  ASSERT_NE(recovered.PrimaryStep(), nullptr);
  ASSERT_NE(recovered.GetStep(2), nullptr);
  EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 1, 2, 3}));
  EXPECT_EQ(recovered.StepResAvail().At("node0").GetMemoryBytes(),
            kJobMemPerNode);
  recovered.EraseStep(2);
  EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().cpu_count,
            cpu_t{4});
  std::vector<Ctld::CommonStepInCtld*> new_steps;
  EXPECT_EQ(recovered.SchedulePendingSteps(&new_steps), 0);
  EXPECT_TRUE(new_steps.empty());
}

TEST_F(JobSchedulerTest,
       RecoveryRejectsInvalidAllocationsWithoutPartialCharges) {
  SetJobAllocation(2);
  auto job_allocation = job_.AllocatedRes();
  for (auto& [node, res] : job_allocation.EachNodeResMap())
    res.GetGres()["gpu"]["generic"].insert("/dev/gpu0");
  job_.SetAllocatedRes(std::move(job_allocation));
  auto request = Request(2, 2);
  request.clear_mem_per_node();
  request.set_mem_per_cpu(kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(Admit(step.get()).has_value());
  step->SetStepDbId(42);
  step->SetStatus(crane::grpc::Running);
  ResourceInNodeV3 used;
  used.GetCpuSet().cpu_count = cpu_t{1};
  used.GetCpuSet().core_ids = {0};
  used.SetMemoryBytes(kMemPerCpu);
  used.SetMemorySwBytes(kMemPerCpu);

  for (const std::string node : {"node0", "node1"}) {
    for (const std::string failure :
         {"node", "cpus", "memory", "swap", "cpu_id", "cpu_count",
          "negative_cpu", "gres"}) {
      SCOPED_TRACE(node + ": " + failure);
      ResourceV3 allocation;
      allocation.AddResourceInNode("node0", used);
      allocation.AddResourceInNode("node1", used);
      auto& invalid = allocation.At(node);
      if (failure == "node") {
        allocation.AddResourceInNode("unknown", invalid);
        allocation.EachNodeResMap().erase(node);
      } else if (failure == "cpus") {
        invalid.GetCpuSet().cpu_count = cpu_t{5};
        invalid.GetCpuSet().core_ids = {0, 1, 2, 3, 4};
      } else if (failure == "memory") {
        invalid.SetMemoryBytes(kJobMemPerNode + 1);
      } else if (failure == "swap") {
        invalid.SetMemorySwBytes(kJobMemPerNode + 1);
      } else if (failure == "cpu_id") {
        invalid.GetCpuSet().core_ids = {99};
      } else if (failure == "cpu_count") {
        invalid.GetCpuSet().cpu_count = cpu_t{2};
      } else if (failure == "negative_cpu") {
        invalid.GetCpuSet().core_ids.clear();
        invalid.GetCpuSet().cpu_count = cpu_t{-1};
      } else {
        invalid.GetGres()["gpu"]["generic"].insert("/dev/gpu1");
      }
      step->SetAllocatedRes(allocation);
      std::vector<crane::grpc::StepInEmbeddedDb> records{SaveStep(*step)};
      std::vector<Ctld::step_db_id_t> rejected;
      Ctld::JobScheduler::RecoverJobSteps(job_, records, rejected);
      EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{42}));
      EXPECT_TRUE(records.empty());
      EXPECT_EQ(job_.GetStep(Ctld::kPrimaryStepId + 1), nullptr);
      for (const auto& [id, expected] : job_.AllocatedRes().EachNodeResMap()) {
        const auto& remaining = job_.StepResAvail().At(id);
        EXPECT_TRUE(expected <= remaining);
        EXPECT_TRUE(remaining <= expected);
        EXPECT_EQ(remaining.GetCpuSet().core_ids,
                  expected.GetCpuSet().core_ids);
      }
    }
  }
}

TEST_F(JobSchedulerTest, OnlyRestorablePeersKeepFinishedAllocationRunning) {
  using namespace crane::grpc;
  struct Case {
    JobStatus peer_status;
    bool valid_uid;
    bool keep_running;
  };
  for (const Case test : {Case{Running, true, true}, Case{Pending, true, false},
                          Case{Running, false, false}}) {
    SCOPED_TRACE(::testing::Message() << "peer status=" << test.peer_status
                                      << " valid uid=" << test.valid_uid);
    Ctld::JobInCtld job{};
    job.SetFieldsByJobToCtld(job_.JobToCtld());
    job.SetJobId(job_.JobId());
    job.SetCranedIds({"node0"});
    job.SetAllocatedRes(::ResourceV3(job_.AllocatedRes()));
    job.SetReqTotalResView(job_.req_total_res_view);
    job.SetStatus(Running);
    job.SetPrimaryStepStatus(Invalid);
    job.SetEndTimeByUnixSecond(1000);
    std::vector<StepInEmbeddedDb> records(3);
    auto& peer = records[0];
    *peer.mutable_step_to_ctld() = Request();
    if (!test.valid_uid) peer.mutable_step_to_ctld()->set_uid(job.uid + 1);
    auto* worker = peer.mutable_runtime_attr();
    worker->set_step_id(2);
    worker->set_step_db_id(22);
    worker->set_step_type(COMMON);
    worker->set_pending_final_status(Invalid);
    worker->set_status(test.peer_status);
    auto* daemon = records[1].mutable_runtime_attr();
    daemon->set_step_type(DAEMON);
    daemon->set_status(Completed);
    daemon->set_pending_final_status(Invalid);
    daemon->mutable_end_time()->set_seconds(109);
    auto* primary = records[2].mutable_runtime_attr();
    primary->set_step_type(PRIMARY);
    primary->set_status(Failed);
    primary->set_exit_code(7);
    primary->mutable_end_time()->set_seconds(100);
    std::vector<Ctld::step_db_id_t> rejected;
    EXPECT_TRUE(Ctld::JobScheduler::RecoverJobSteps(job, records, rejected));
    EXPECT_EQ(job.PrimaryStepExitCode(), 7U);
    if (test.keep_running) {
      EXPECT_EQ(job.Status(), Running);
      EXPECT_NE(job.GetStep(2), nullptr);
      EXPECT_TRUE(rejected.empty());
    } else {
      EXPECT_EQ(job.Status(), Failed);
      EXPECT_EQ(job.ExitCode(), 7U);
      EXPECT_EQ(job.EndTimeInUnixSecond(), 109);
      EXPECT_EQ(job.GetStep(2), nullptr);
      EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{22}));
    }
  }
}

TEST_F(JobSchedulerTest, SchedulesFewerTasksWithInheritedNodeMemory) {
  auto step = MakeStep(Request(2));
  ASSERT_TRUE(Admit(step.get()).has_value());
  EXPECT_EQ(step->req_node_res_view.GetMemoryBytes(), kJobMemPerNode);

  job_.AddStep(std::move(step));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->task_res_map.size(), 2);
  const auto& allocation = scheduled.front()->AllocatedRes().At("node0");
  EXPECT_EQ(allocation.GetMemoryBytes(), kJobMemPerNode);
  EXPECT_EQ(allocation.GetCpuSet().cpu_count, cpu_t{2});
}

TEST_F(JobSchedulerTest, PreservesMemoryPerCpuAbovePartitionLimit) {
  auto request = Request();
  request.clear_mem_per_node();
  request.set_mem_per_cpu(2 * kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(Admit(step.get()).has_value());
  EXPECT_EQ(step->req_task_res_view.GetMemoryBytes(), 2 * kMemPerCpu);
  EXPECT_EQ(step->req_task_res_view.GetMemorySwBytes(), 2 * kMemPerCpu);

  job_.AddStep(std::move(step));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  EXPECT_EQ(job_.StepResAvail().At("node0").GetMemoryBytes(), 2 * kMemPerCpu);
}

TEST_F(JobSchedulerTest, PreservesNodeMemoryAfterPartitionLimitIsLowered) {
  auto& partition = g_config.Partitions.at(kPartition);
  partition.max_mem_per_cpu = 0;
  partition.max_mem_per_node = kMemPerCpu;
  auto request = Request();
  request.set_mem_per_node(2 * kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(Admit(step.get()).has_value());
  EXPECT_EQ(step->req_node_res_view.GetMemoryBytes(), 2 * kMemPerCpu);
  EXPECT_EQ(step->req_node_res_view.GetMemorySwBytes(), 2 * kMemPerCpu);
}

TEST_F(JobSchedulerTest, DoesNotReduceTaskCountForPartitionNodeMemoryLimit) {
  g_config.Partitions.at(kPartition).max_mem_per_node = 3 * kMemPerCpu;
  auto request = Request(4);
  request.clear_mem_per_node();
  request.set_mem_per_cpu(kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(Admit(step.get()).has_value());
  EXPECT_EQ(step->ntasks_per_node_min, 4);
  EXPECT_EQ(step->ntasks_per_node_max, 4);
  EXPECT_EQ(step->req_total_res_view.GetMemoryBytes(), kJobMemPerNode);
}

TEST_F(JobSchedulerTest, RejectsMemoryBeyondParentAllocationWithoutClamping) {
  g_config.Partitions.at(kPartition).max_mem_per_node = kJobMemPerNode;
  for (bool per_cpu : {false, true}) {
    SCOPED_TRACE(per_cpu);
    auto request = Request();
    if (per_cpu) {
      request.clear_mem_per_node();
      request.set_mem_per_cpu(kJobMemPerNode + 1);
    } else {
      request.set_mem_per_node(kJobMemPerNode + 1);
    }
    auto step = MakeStep(request);
    ASSERT_TRUE(
        Ctld::JobScheduler::AcquireStepAttributes(step.get()).has_value());
    EXPECT_EQ(step->req_total_res_view.GetMemoryBytes(), kJobMemPerNode + 1);
    const auto result = Ctld::JobScheduler::CheckStepValidity(step.get());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), CraneErrCode::ERR_NO_ENOUGH_NODE);
  }
}

TEST_F(JobSchedulerTest, ChecksFractionalCpuAgainstWholeTaskCapacity) {
  SetJobAllocation(2);
  auto allocation = job_.AllocatedRes();
  auto& first_node = allocation.At("node0").GetCpuSet();
  auto& second_node = allocation.At("node1").GetCpuSet();
  first_node.cpu_count = second_node.cpu_count =
      cpu_t::from_raw_value(cpu_t{4}.raw_value() - 1);

  auto request = Request(1, 1, 4);
  auto step = MakeStep(request);
  ASSERT_TRUE(
      Ctld::JobScheduler::AcquireStepAttributes(step.get()).has_value());
  job_.SetAllocatedRes(ResourceV3{allocation});
  const auto result = Ctld::JobScheduler::CheckStepValidity(step.get());
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), CraneErrCode::ERR_NO_ENOUGH_NODE);

  second_node.cpu_count = cpu_t{4};
  job_.SetStepResAvail(allocation);
  job_.SetAllocatedRes(std::move(allocation));
  ASSERT_TRUE(Ctld::JobScheduler::CheckStepValidity(step.get()).has_value());
  job_.AddStep(std::move(step));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->CranedIds(), std::vector<CranedId>{"node1"});
}

TEST_F(JobSchedulerTest, RejectsInsufficientCombinedCapacityOfRequestedNodes) {
  SetJobAllocation(3);
  auto request = Request(5, 2);
  request.clear_mem_per_node();
  request.set_mem_per_cpu(2 * kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(
      Ctld::JobScheduler::AcquireStepAttributes(step.get()).has_value());
  ASSERT_TRUE(step->req_total_res_view <= job_.req_total_res_view);
  const auto result = Ctld::JobScheduler::CheckStepValidity(step.get());
  ASSERT_FALSE(result.has_value());
  EXPECT_EQ(result.error(), CraneErrCode::ERR_NO_ENOUGH_NODE);
}

TEST_F(JobSchedulerTest, SchedulesUnevenTasksAcrossThreeNodes) {
  SetJobAllocation(3, 2 * kMemPerCpu);
  g_config.Partitions.at(kPartition).max_mem_per_node = 2 * kMemPerCpu;
  auto request = Request(5, 3);
  request.clear_mem_per_node();
  request.set_mem_per_cpu(kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(Admit(step.get()).has_value());
  job_.AddStep(std::move(step));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->task_res_map.size(), 5);
  std::vector<size_t> tasks_per_node;
  for (const auto& [node, tasks] : scheduled.front()->craned_task_map)
    tasks_per_node.push_back(tasks.size());
  std::ranges::sort(tasks_per_node);
  EXPECT_EQ(tasks_per_node, (std::vector<size_t>{1, 2, 2}));
}

TEST_F(JobSchedulerTest, UsesLargestCapacitiesAcrossRequestedNodes) {
  SetJobAllocation(3);
  auto allocation = job_.AllocatedRes();
  for (const auto* node : {"node0", "node1"}) {
    allocation.At(node).SetMemoryBytes(3 * kMemPerCpu);
    allocation.At(node).SetMemorySwBytes(3 * kMemPerCpu);
  }
  job_.SetStepResAvail(allocation);
  job_.SetAllocatedRes(std::move(allocation));
  auto request = Request(7, 2);
  request.clear_mem_per_node();
  request.set_mem_per_cpu(kMemPerCpu);
  auto step = MakeStep(request);
  ASSERT_TRUE(Admit(step.get()).has_value());
  job_.AddStep(std::move(step));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->task_res_map.size(), 7);
  EXPECT_EQ(scheduled.front()->craned_task_map.size(), 2);
  EXPECT_EQ(scheduled.front()->craned_task_map.at("node2").size(), 4);
}

TEST_F(JobSchedulerTest, ChecksCapacityWithinNodeFilters) {
  SetJobAllocation(2);
  auto allocation = job_.AllocatedRes();
  allocation.At("node0").SetMemoryBytes(kMemPerCpu);
  allocation.At("node0").SetMemorySwBytes(kMemPerCpu);
  job_.SetStepResAvail(allocation);
  job_.SetAllocatedRes(std::move(allocation));
  for (bool include : {false, true}) {
    SCOPED_TRACE(include);
    auto request = Request(2);
    request.clear_mem_per_node();
    request.set_mem_per_cpu(kMemPerCpu);
    if (include)
      request.set_nodelist("node0");
    else
      request.set_excludes("node1");
    auto step = MakeStep(request);
    ASSERT_TRUE(
        Ctld::JobScheduler::AcquireStepAttributes(step.get()).has_value());
    const auto result = Ctld::JobScheduler::CheckStepValidity(step.get());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), CraneErrCode::ERR_NO_ENOUGH_NODE);
  }
}

TEST_F(JobSchedulerTest, MinimumCpusPerTaskUsesSubmittedValue) {
  // 0.019 and 0.02 both round to 5/256 in the scheduler.
  const struct {
    std::optional<double> cpus;
    bool accepted;
  } cases[] = {{std::nullopt, true},
               {-1.0, false},
               {0.0, false},
               {0.01, false},
               {0.015625, false},
               {0.019, false},
               {0.02, true},
               {0.5, true},
               {std::numeric_limits<double>::quiet_NaN(), false},
               {std::numeric_limits<double>::infinity(), false}};
  for (const auto& [cpus, accepted] : cases) {
    auto job_request = job_.JobToCtld();
    auto request = Request();
    if (cpus) {
      job_request.set_cpus_per_task(*cpus);
      request.set_cpus_per_task(*cpus);
    } else {
      job_request.clear_cpus_per_task();
      request.clear_cpus_per_task();
    }
    SCOPED_TRACE(request.ShortDebugString());
    Ctld::JobInCtld job;
    job.SetFieldsByJobToCtld(job_request);
    auto step = MakeStep(request);

    auto job_check = Ctld::JobScheduler::PreJobSubmitCheck(&job);
    auto step_check = Ctld::JobScheduler::PreStepSubmitCheck(step.get());
    auto admission = Admit(step.get());
    EXPECT_EQ(job_check.has_value(), accepted);
    EXPECT_EQ(step_check.has_value(), accepted);
    EXPECT_EQ(admission.has_value(), accepted);
    if (!job_check)
      EXPECT_NE(job_check.error().find("0.02"), std::string::npos);
    if (!step_check)
      EXPECT_NE(step_check.error().find("0.02"), std::string::npos);
    if (!admission)
      EXPECT_EQ(admission.error(), CraneErrCode::ERR_INVALID_PARAM);
    if (!accepted) {
      const auto invalid_job =
          Ctld::JobScheduler::CheckJobValidity(&job, /*recovering=*/true);
      ASSERT_FALSE(invalid_job.has_value());
      EXPECT_EQ(invalid_job.error().code(), CraneErrCode::ERR_INVALID_PARAM);
      EXPECT_NE(invalid_job.error().description().find("0.02"),
                std::string::npos);
      const auto invalid_step = Ctld::JobScheduler::AcquireStepAttributes(
          step.get(), /*is_recovery=*/true);
      ASSERT_FALSE(invalid_step.has_value());
      EXPECT_EQ(invalid_step.error(), CraneErrCode::ERR_INVALID_PARAM);
    }
  }
}

namespace {
crane::grpc::JobToCtld MakeValidContainerJobRequest(
    bool batch_pod, bool userns,
    crane::grpc::PodJobAdditionalMeta::NamespaceMode net_mode,
    uint32_t nodes = 1, uint32_t ntasks = 1, uint32_t ntasks_per_node = 1) {
  crane::grpc::JobToCtld req;
  req.set_type(crane::grpc::JobType::Container);
  req.set_uid(1000);
  req.add_gids(1000);
  req.set_node_num_min(nodes);
  req.set_node_num_max(nodes);
  req.set_ntasks(ntasks);
  req.set_ntasks_per_node(ntasks_per_node);
  req.mutable_time_limit()->set_seconds(60);
  auto* pod = req.mutable_pod_meta();
  pod->set_userns(userns);
  pod->set_run_as_user(userns ? 0 : 1000);
  pod->set_run_as_group(userns ? 0 : 1000);
  pod->mutable_namespace_()->set_network(net_mode);
  if (batch_pod) {
    req.mutable_batch_meta();
  } else {
    req.mutable_container_meta()->mutable_image()->set_image(
        "example.invalid/test:1");
  }
  return req;
}

std::unique_ptr<Ctld::JobInCtld> MakeContainerJobFromRequest(
    const crane::grpc::JobToCtld& req) {
  auto job = std::make_unique<Ctld::JobInCtld>();
  job->SetFieldsByJobToCtld(req);
  return job;
}
}  // namespace

TEST(ContainerSubmitCheckTest,
     PreJobSubmitCheckRejectsHostNetworkWithUsernsAndMultiTaskContainers) {
  auto make_container_job =
      [](bool batch_pod, bool userns,
         crane::grpc::PodJobAdditionalMeta::NamespaceMode net_mode,
         uint32_t nodes, uint32_t ntasks, uint32_t ntasks_per_node) {
        return MakeContainerJobFromRequest(MakeValidContainerJobRequest(
            batch_pod, userns, net_mode, nodes, ntasks, ntasks_per_node));
      };

  // Host network + userns is rejected for both standalone and batch Pod jobs.
  for (bool batch_pod : {false, true}) {
    auto bad = make_container_job(
        batch_pod, true, crane::grpc::PodJobAdditionalMeta::NODE, 1, 1, 1);
    auto res = Ctld::JobScheduler::PreJobSubmitCheck(bad.get());
    ASSERT_FALSE(res.has_value());
    EXPECT_NE(res.error().find("host network"), std::string::npos);

    auto ok = make_container_job(
        batch_pod, false, crane::grpc::PodJobAdditionalMeta::NODE, 1, 1, 1);
    EXPECT_TRUE(Ctld::JobScheduler::PreJobSubmitCheck(ok.get()).has_value());
  }

  // Standalone container jobs enforce <= 1 task per node.
  auto multi_node_ok = make_container_job(
      false, false, crane::grpc::PodJobAdditionalMeta::POD, 3, 3, 1);
  EXPECT_TRUE(
      Ctld::JobScheduler::PreJobSubmitCheck(multi_node_ok.get()).has_value());

  auto too_many_tasks = make_container_job(
      false, false, crane::grpc::PodJobAdditionalMeta::POD, 1, 2, 0);
  EXPECT_FALSE(
      Ctld::JobScheduler::PreJobSubmitCheck(too_many_tasks.get()).has_value());

  auto too_many_per_node = make_container_job(
      false, false, crane::grpc::PodJobAdditionalMeta::POD, 2, 2, 2);
  EXPECT_FALSE(Ctld::JobScheduler::PreJobSubmitCheck(too_many_per_node.get())
                   .has_value());

  // Batch Pod jobs may still allocate multiple tasks per node for the job pool.
  auto batch_pod_multi = make_container_job(
      true, false, crane::grpc::PodJobAdditionalMeta::POD, 3, 6, 2);
  EXPECT_TRUE(
      Ctld::JobScheduler::PreJobSubmitCheck(batch_pod_multi.get()).has_value());

  // Malformed direct gRPC payloads carrying both batch_meta and container_meta
  // must be rejected rather than bypassing the single-container-per-node limit.
  auto hybrid_job = make_container_job(
      false, false, crane::grpc::PodJobAdditionalMeta::POD, 1, 2, 2);
  hybrid_job->MutableJobToCtld()->mutable_batch_meta();
  auto hybrid_res = Ctld::JobScheduler::PreJobSubmitCheck(hybrid_job.get());
  ASSERT_FALSE(hybrid_res.has_value());
  EXPECT_NE(hybrid_res.error().find("both batch metadata and container"),
            std::string::npos);
}

TEST(ContainerSubmitCheckTest,
     PreJobSubmitCheckRejectsContainerRequeueAndAllowsRecovery) {
  for (bool batch_pod : {false, true}) {
    auto bad_req = MakeValidContainerJobRequest(
        batch_pod, /*userns=*/false, crane::grpc::PodJobAdditionalMeta::POD);
    bad_req.set_requeue_if_failed(true);
    auto bad = MakeContainerJobFromRequest(bad_req);
    auto res = Ctld::JobScheduler::PreJobSubmitCheck(bad.get());
    ASSERT_FALSE(res.has_value());
    EXPECT_NE(res.error().find("container jobs cannot be requeued"),
              std::string::npos);

    // Recovery of a legacy persisted container job must stay compatible.
    EXPECT_TRUE(
        Ctld::JobScheduler::PreJobSubmitCheck(bad.get(), /*recovering=*/true)
            .has_value());

    // Lua submit hooks may toggle job->requeue_if_failed without mutating the
    // original JobToCtld proto; pre-submit validation must reject that too.
    auto lua_set = MakeContainerJobFromRequest(MakeValidContainerJobRequest(
        batch_pod, /*userns=*/false, crane::grpc::PodJobAdditionalMeta::POD));
    lua_set->requeue_if_failed = true;
    auto lua_res = Ctld::JobScheduler::PreJobSubmitCheck(lua_set.get());
    ASSERT_FALSE(lua_res.has_value());
    EXPECT_NE(lua_res.error().find("container jobs cannot be requeued"),
              std::string::npos);

    // Explicit --no-requeue remains harmless and allowed on container jobs.
    auto no_requeue_req = MakeValidContainerJobRequest(
        batch_pod, /*userns=*/false, crane::grpc::PodJobAdditionalMeta::POD);
    no_requeue_req.set_no_requeue(true);
    auto no_requeue_ok = MakeContainerJobFromRequest(no_requeue_req);
    EXPECT_TRUE(
        Ctld::JobScheduler::PreJobSubmitCheck(no_requeue_ok.get()).has_value());
  }
}

TEST_F(JobSchedulerTest, CheckStepValidityEnforcesSingleContainerPerNode) {
  SetJobAllocation(3);
  job_.type = crane::grpc::JobType::Container;
  crane::grpc::PodJobAdditionalMeta pod_proto;
  pod_proto.set_userns(false);
  pod_proto.set_run_as_user(job_.uid);
  pod_proto.set_run_as_group(1001);
  job_.pod_meta = Ctld::PodMetaInJob(pod_proto);

  auto make_container_step = [&](uint32_t nodes, uint32_t ntasks,
                                 uint32_t ntasks_per_node) {
    auto request = Request(ntasks, nodes);
    request.set_type(crane::grpc::JobType::Container);
    request.clear_interactive_meta();
    request.mutable_container_meta()->mutable_image()->set_image(
        "example.invalid/test:1");
    request.set_ntasks_per_node(ntasks_per_node);
    return MakeStep(request);
  };

  auto valid = make_container_step(3, 3, 1);
  EXPECT_TRUE(Ctld::JobScheduler::PreStepSubmitCheck(valid.get()).has_value());
  EXPECT_TRUE(Admit(valid.get()).has_value());

  auto too_many_tasks = make_container_step(1, 2, 0);
  EXPECT_FALSE(
      Ctld::JobScheduler::PreStepSubmitCheck(too_many_tasks.get()).has_value());
  auto res_tasks = Admit(too_many_tasks.get());
  ASSERT_FALSE(res_tasks.has_value());
  EXPECT_EQ(res_tasks.error(), CraneErrCode::ERR_INVALID_PARAM);

  auto too_many_per_node = make_container_step(2, 2, 2);
  EXPECT_FALSE(Ctld::JobScheduler::PreStepSubmitCheck(too_many_per_node.get())
                   .has_value());
  auto res_per_node = Admit(too_many_per_node.get());
  ASSERT_FALSE(res_per_node.has_value());
  EXPECT_EQ(res_per_node.error(), CraneErrCode::ERR_INVALID_PARAM);

  // Recovered DAEMON and cbatch --pod orchestration PRIMARY steps carry
  // JobType::Container without container_meta and inherit the parent job's
  // multi-task pool (e.g. -N 3 -n 6 --ntasks-per-node=2).
  auto batch_pod_primary = make_container_step(3, 6, 2);
  batch_pod_primary->SetStepType(crane::grpc::StepType::PRIMARY);
  batch_pod_primary->container_meta.reset();
  batch_pod_primary->MutableStepToCtld()->clear_container_meta();
  EXPECT_TRUE(Admit(batch_pod_primary.get()).has_value());
}

}  // namespace

namespace Ctld {
class ArrayRequeueCancellationTest : public ::testing::Test {
 protected:
  class FailingStore : public RocksDbEmbeddedStore {
   public:
    bool fail_reset{false};
    bool fail_pending{false};
    bool fail_fixed_update{false};
    std::optional<db_id_t> fail_update_if_exists_for_id;
    bool fail_update_if_exists_sticky{false};
    bool failed{false};
    std::function<void(job_id_t)> on_reset_step_counter;
    std::function<void()> on_after_update_runtime_attr;

    bool ResetJobStepIdCounter(job_id_t job_id) override {
      if (auto cb = std::exchange(on_reset_step_counter, nullptr)) {
        cb(job_id);
      }
      if (std::exchange(fail_reset, false)) {
        failed = true;
        return false;
      }
      return RocksDbEmbeddedStore::ResetJobStepIdCounter(job_id);
    }
    bool UpdateRuntimeAttrOfJob(
        txn_id_t txn, db_id_t id,
        const crane::grpc::RuntimeAttrOfJob& attr) override {
      if (std::exchange(fail_pending, false)) {
        failed = true;
        return false;
      }
      const bool ok =
          RocksDbEmbeddedStore::UpdateRuntimeAttrOfJob(txn, id, attr);
      if (ok) {
        if (auto cb = std::exchange(on_after_update_runtime_attr, nullptr)) {
          cb();
        }
      }
      return ok;
    }
    bool UpdateJobToCtldIfExists(
        rocks_txn_id_t txn, db_id_t id,
        const crane::grpc::JobToCtld& job_to_ctld) override {
      if (std::exchange(fail_fixed_update, false)) {
        failed = true;
        return false;
      }
      return RocksDbEmbeddedStore::UpdateJobToCtldIfExists(txn, id,
                                                           job_to_ctld);
    }
    bool UpdateRuntimeAttrOfJobIfExists(
        txn_id_t txn, db_id_t id,
        const crane::grpc::RuntimeAttrOfJob& attr) override {
      if (fail_update_if_exists_for_id.has_value() &&
          *fail_update_if_exists_for_id == id) {
        if (!fail_update_if_exists_sticky) {
          fail_update_if_exists_for_id.reset();
        }
        failed = true;
        return false;
      }
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfJobIfExists(txn, id,
                                                                  attr);
    }
  };

  void ExerciseFailedRequeue(bool fail_counter_reset) {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    const auto parent_id = parent->JobId();
    auto& arrays = *scheduler.m_array_manager_;
    auto child = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(child, nullptr);
    const auto child_id = child->JobId();
    const auto child_db_id = child->JobDbId();
    child->SetCranedIds({"node0"});
    child->SetStatus(crane::grpc::Failed);
    child->SetExitCode(17);
    child->SetStartTime(absl::FromUnixSeconds(100));
    child->SetEndTime(absl::FromUnixSeconds(120));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_db_id, child->RuntimeAttr()));
    const auto terminal_attr = child->RuntimeAttr();

    auto step = std::make_unique<CommonStepInCtld>();
    step->job = child.get();
    step->job_id = child_id;
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({step.get()}));
    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_reset = fail_counter_reset;
    fault->fail_pending = !fail_counter_reset;

    // Cover a recorded result before the drop and a later explicit cancel.
    if (!fail_counter_reset)
      arrays.RecordParentTerminalResult(parent_id, crane::grpc::Deadline,
                                        ExitCode::EC_REACHED_DEADLINE);
    std::vector<std::unique_ptr<JobInCtld>> jobs;
    jobs.emplace_back(std::move(child));
    auto final_parents = scheduler.ResetAndRequeueJobs_(jobs);
    EXPECT_TRUE(fault->failed);
    ASSERT_NE(jobs.front(), nullptr);
    EXPECT_EQ(jobs.front()->RuntimeAttr().SerializeAsString(),
              terminal_attr.SerializeAsString());
    EXPECT_TRUE(arrays.UnfinishedChildJobIdsForParent(parent_id).empty());
    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(child_id));
    crane::grpc::JobInEmbeddedDb stored;
    EXPECT_FALSE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored));
    if (fail_counter_reset) {
      EXPECT_TRUE(final_parents.empty());
      EXPECT_TRUE(arrays.IsRegisteredParent(parent_id));
      ExpectSubmitSlots(*parent, 1);
      arrays.RecordParentTerminalResult(parent_id, crane::grpc::Cancelled,
                                        ExitCode::EC_TERMINATED);
      auto result = arrays.ApplyParentTerminalResult(parent_id, absl::Now());
      final_parents = std::move(result.final_parents);
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.SpliceFinalArrayParentsFromPendingMapNoLock_(final_parents);
    }
    ASSERT_EQ(final_parents.size(), 1U);
    ASSERT_NE(final_parents.front().parent_job, nullptr);
    EXPECT_EQ(final_parents.front().array_job_id, parent_id);
    EXPECT_EQ(parent->Status(), fail_counter_reset ? crane::grpc::Cancelled
                                                   : crane::grpc::Deadline);
    EXPECT_FALSE(arrays.IsRegisteredParent(parent_id));
    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(parent_id));
    ExpectSubmitSlots(*parent, 0);
    EXPECT_FALSE(g_account_meta_container->UserHasJob(parent->Username()));
  }

  void ExercisePendingChildCancellation() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    auto parent_id = parent->JobId();
    auto child = scheduler.m_array_manager_->MaterializeChildForAllocation(
        parent, absl::Now());
    ASSERT_NE(child, nullptr);
    auto child_id = child->JobId();
    child->ResetForRequeue();
    scheduler.RequeueRecoveredJobIntoPendingQueueLock_(std::move(child));
    ExpectSubmitSlots(*parent, 1);
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      auto ids = scheduler.CancelArrayParentNoLock_(
          parent_id, crane::grpc::Cancelled, ExitCode::EC_TERMINATED, true);
      ASSERT_EQ(ids.size(), 1U);
      EXPECT_EQ(ids.front(), child_id);
    }

    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(child_id));
    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelArrayParentQueueElem{}};
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    ASSERT_TRUE(
        std::holds_alternative<JobScheduler::CancelArrayParentQueueElem>(
            queued));
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    auto* cancelled =
        std::get_if<JobScheduler::CancelPendingJobQueueElem>(&queued);
    ASSERT_NE(cancelled, nullptr);
    ASSERT_NE(cancelled->job, nullptr);
    EXPECT_EQ(cancelled->job->JobId(), child_id);
    EXPECT_EQ(cancelled->finish_status, crane::grpc::Cancelled);
    // Exercise the same accounting operation as the Pending queue consumer.
    // The child must not consume the parent's only remaining submit slot.
    auto release_count = scheduler.QosSubmitReserveCount_(*cancelled->job);
    EXPECT_EQ(release_count, 0U);
    g_account_meta_container->FreeMetaSubmitResource(*cancelled->job,
                                                     release_count);
    EXPECT_TRUE(g_account_meta_container->UserHasJob(parent->Username()));
    // A duplicate request queues only the parent, never the same child twice.
    JobScheduler::CancelJobQueueElem duplicate{
        JobScheduler::CancelArrayParentQueueElem{}};
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent_id, crane::grpc::Cancelled,
                                         ExitCode::EC_TERMINATED, true);
    }
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(duplicate));
    EXPECT_TRUE(
        std::holds_alternative<JobScheduler::CancelArrayParentQueueElem>(
            duplicate));
    EXPECT_FALSE(scheduler.m_cancel_job_queue_.try_dequeue(duplicate));
    cancelled->job->SetStatus(crane::grpc::Cancelled);
    auto final = scheduler.m_array_manager_->OnChildTerminal(
        cancelled->job.get(), {cancelled->job.get()});
    ASSERT_EQ(final.size(), 1U);
    EXPECT_EQ(parent->Status(), crane::grpc::Cancelled);
    EXPECT_EQ(parent->ExitCode(), ExitCode::EC_TERMINATED);
    EXPECT_FALSE(g_account_meta_container->UserHasJob(parent->Username()));
    ExpectSubmitSlots(*parent, 0);
  }

  void ExerciseTerminationBeforeChildCompletion(crane::grpc::JobStatus status) {
    auto& scheduler = *g_job_scheduler;
    auto parent = MakeParent(scheduler);
    auto parent_id = parent->JobId();
    auto child = scheduler.m_array_manager_->MaterializeChildForAllocation(
        parent, absl::Now());
    ASSERT_NE(child, nullptr);
    AddParentDependents(parent);

    const auto expected_exit_code = status == crane::grpc::Deadline
                                        ? ExitCode::EC_REACHED_DEADLINE
                                        : ExitCode::EC_TERMINATED;
    if (status == crane::grpc::Deadline) {
      parent->deadline_time = absl::Now() - absl::Seconds(1);
      scheduler.m_job_deadline_timer_queue_.enqueue(parent_id);
      scheduler.CancelDeadlineJobCb_();
    } else {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent_id, status, expected_exit_code,
                                         false);
    }
    EXPECT_EQ(parent->Status(), crane::grpc::Pending);
    EXPECT_EQ(parent->StartTime(), absl::UnixEpoch());
    EXPECT_EQ(parent->EndTime(), absl::UnixEpoch());
    EXPECT_EQ(scheduler.m_array_manager_->MaterializeChildForAllocation(
                  parent, absl::Now()),
              nullptr);
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));

    // Complete the last child while the actual parent message is still queued.
    child->SetStatus(crane::grpc::Failed);
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      auto final = scheduler.m_array_manager_->OnChildTerminal(child.get(), {});
      ASSERT_EQ(final.size(), 1U);
    }
    EXPECT_EQ(parent->Status(), status);
    EXPECT_EQ(parent->ExitCode(), expected_exit_code);
    ExpectParentEvents(scheduler, *parent);
    EXPECT_FALSE(g_account_meta_container->UserHasJob(parent->Username()));

    scheduler.CleanCancelJobQueueCb_();
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
  }

  void ExerciseParentWithoutChildren() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    AddParentDependents(parent);
    auto* arrays = scheduler.m_array_manager_.get();
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent->JobId(), crane::grpc::Deadline,
                                         ExitCode::EC_REACHED_DEADLINE, false);
    }
    EXPECT_EQ(parent->Status(), crane::grpc::Pending);
    EXPECT_EQ(parent->EndTime(), absl::UnixEpoch());
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    // A later cancellation may widen the scope but must keep the first result.
    arrays->RecordParentTerminalResult(parent->JobId(), crane::grpc::Cancelled,
                                       ExitCode::EC_TERMINATED);
    const auto finish_time =
        absl::FromUnixSeconds(1234) + absl::Milliseconds(500);
    auto result =
        arrays->ApplyParentTerminalResult(parent->JobId(), finish_time);
    ASSERT_EQ(result.final_parents.size(), 1U);
    EXPECT_EQ(parent->Status(), crane::grpc::Deadline);
    EXPECT_EQ(parent->ExitCode(), ExitCode::EC_REACHED_DEADLINE);
    EXPECT_EQ(parent->StartTime(), absl::FromUnixSeconds(1234));
    EXPECT_EQ(parent->EndTime(), absl::FromUnixSeconds(1234));
    ExpectParentEvents(scheduler, *parent);
  }

  void ExerciseDeadlineBeforeCancel() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 2);
    auto& arrays = *scheduler.m_array_manager_;
    auto child = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(child, nullptr);
    auto other_child =
        arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(other_child, nullptr);
    child->ResetForRequeue();
    const auto child_id = child->JobId();
    scheduler.m_pending_job_map_.emplace(child_id, std::move(child));
    other_child->SetStatus(crane::grpc::Configuring);
    auto* configuring_child = other_child.get();
    scheduler.m_running_job_map_.emplace(other_child->JobId(),
                                         std::move(other_child));

    AddParentDependents(parent);
    parent->deadline_time = absl::Now() - absl::Seconds(1);
    scheduler.m_job_deadline_timer_queue_.enqueue(parent->JobId());
    scheduler.CancelDeadlineJobCb_();
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_EQ(parent->Status(), crane::grpc::Deadline);
    EXPECT_TRUE(scheduler.m_pending_job_map_.contains(child_id));
    EXPECT_FALSE(configuring_child->CancelRequested());
    const auto first_end_time = parent->EndTime();
    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, parent->JobDbId(), &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Deadline);
    EXPECT_EQ(stored.runtime_attr().exit_code(), ExitCode::EC_REACHED_DEADLINE);

    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent->JobId(),
                                         crane::grpc::Cancelled,
                                         ExitCode::EC_TERMINATED, true);
    }
    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(child_id));
    // Inspect Pending dispatch without invoking external history storage.
    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelArrayParentQueueElem{}};
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    ASSERT_TRUE(
        std::holds_alternative<JobScheduler::CancelArrayParentQueueElem>(
            queued));
    auto parent_cancel = std::move(queued);
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    auto* pending =
        std::get_if<JobScheduler::CancelPendingJobQueueElem>(&queued);
    ASSERT_NE(pending, nullptr);
    ASSERT_NE(pending->job, nullptr);
    EXPECT_EQ(pending->job->JobId(), child_id);
    EXPECT_EQ(pending->finish_status, crane::grpc::Cancelled);
    scheduler.m_cancel_job_queue_.enqueue(std::move(parent_cancel));
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_TRUE(configuring_child->CancelRequested());
    EXPECT_EQ(parent->Status(), crane::grpc::Deadline);
    EXPECT_EQ(parent->EndTime(), first_end_time);
    EXPECT_EQ(arrays.UnfinishedChildJobIdsForParent(parent->JobId()).size(),
              2U);
    EXPECT_TRUE(arrays.IsRegisteredParent(parent->JobId()));
    EXPECT_TRUE(g_account_meta_container->UserHasJob(parent->Username()));
    ExpectSubmitSlots(*parent, 2);

    pending->job->SetStatus(pending->finish_status);
    EXPECT_TRUE(arrays.OnChildTerminal(pending->job.get(), {}).empty());
    EXPECT_TRUE(arrays.IsRegisteredParent(parent->JobId()));
    EXPECT_TRUE(g_account_meta_container->UserHasJob(parent->Username()));
    ExpectSubmitSlots(*parent, 2);

    configuring_child->SetStatus(crane::grpc::Cancelled);
    configuring_child->SetExitCode(ExitCode::EC_TERMINATED);
    auto final_parents = arrays.OnChildTerminal(configuring_child, {});
    ASSERT_EQ(final_parents.size(), 1U);
    EXPECT_EQ(final_parents.front().array_job_id, parent->JobId());
    EXPECT_EQ(parent->Status(), crane::grpc::Deadline);
    EXPECT_EQ(parent->ExitCode(), ExitCode::EC_REACHED_DEADLINE);
    EXPECT_FALSE(arrays.IsRegisteredParent(parent->JobId()));
    EXPECT_FALSE(g_account_meta_container->UserHasJob(parent->Username()));
    ExpectSubmitSlots(*parent, 0);
    ExpectParentEvents(scheduler, *parent);
    EXPECT_TRUE(arrays.OnChildTerminal(configuring_child, {}).empty());
  }

  void ExerciseArrayChildCompletionTriggersOwnDependents() {
    ScopedArchiveClient archive;
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 1, 3);
    const job_id_t parent_id = parent->JobId();
    auto& arrays = *scheduler.m_array_manager_;

    const auto install_running_child = [&](absl::Time start_time,
                                           crane::grpc::JobStatus primary_st,
                                           uint32_t primary_ec) {
      auto child = arrays.MaterializeChildForAllocation(parent, start_time);
      EXPECT_NE(child, nullptr);
      child->MutableJobToCtld()->set_no_requeue(true);
      child->SetStatus(crane::grpc::Running);
      child->SetStartTime(start_time);
      child->SetEndTime(start_time + absl::Seconds(60));
      child->SetPrimaryStepStatus(primary_st);
      child->SetPrimaryStepExitCode(primary_ec);
      const job_id_t child_id = child->JobId();

      auto daemon = std::make_unique<DaemonStepInCtld>();
      daemon->job = child.get();
      daemon->job_id = child_id;
      daemon->type = crane::grpc::Batch;
      daemon->SetStepType(crane::grpc::DAEMON);
      daemon->SetStepId(kDaemonStepId);
      daemon->SetExecutionNodes({"n1"});
      daemon->SetRunningNodes({"n1"});
      daemon->SetStatus(crane::grpc::Completing);
      EXPECT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
      child->SetDaemonStep(std::move(daemon));

      auto* raw = child.get();
      scheduler.m_running_job_map_.emplace(child_id, std::move(child));
      arrays.OnChildStarted(raw);
      return raw;
    };

    auto* child1 = install_running_child(absl::FromUnixSeconds(1000),
                                         crane::grpc::Completed, 0);
    const job_id_t child1_id = child1->JobId();
    child1->AddDependent(crane::grpc::AFTER_ANY, 910);
    child1->AddDependent(crane::grpc::AFTER_OK, 911);
    child1->AddDependent(crane::grpc::AFTER_NOT_OK, 912);

    google::protobuf::Timestamp end1_ts;
    end1_ts.set_seconds(1015);
    scheduler.StepStatusChangeAsync(child1_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", end1_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    scheduler.m_rpc_worker_pool_->wait();

    EXPECT_TRUE(arrays.IsRegisteredParent(parent_id));
    for (auto [dependent, expected_time] :
         {std::pair{910U, absl::FromUnixSeconds(1015)},
          {911U, absl::FromUnixSeconds(1015)},
          {912U, absl::InfiniteFuture()}}) {
      JobScheduler::DependencyEvent event;
      ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
      EXPECT_EQ(event.dependent_job_id, dependent);
      EXPECT_EQ(event.dependee_job_id, child1_id);
      EXPECT_EQ(event.event_time, expected_time);
    }
    JobScheduler::DependencyEvent extra;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(extra));

    auto* child2 = install_running_child(absl::FromUnixSeconds(1020),
                                         crane::grpc::Failed, 7);
    const job_id_t child2_id = child2->JobId();
    child2->AddDependent(crane::grpc::AFTER_ANY, 920);
    child2->AddDependent(crane::grpc::AFTER_OK, 921);
    child2->AddDependent(crane::grpc::AFTER_NOT_OK, 922);

    google::protobuf::Timestamp end2_ts;
    end2_ts.set_seconds(1035);
    scheduler.StepStatusChangeAsync(child2_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", end2_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    scheduler.m_rpc_worker_pool_->wait();

    EXPECT_TRUE(arrays.IsRegisteredParent(parent_id));
    for (auto [dependent, expected_time] :
         {std::pair{920U, absl::FromUnixSeconds(1035)},
          {921U, absl::InfiniteFuture()},
          {922U, absl::FromUnixSeconds(1035)}}) {
      JobScheduler::DependencyEvent event;
      ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
      EXPECT_EQ(event.dependent_job_id, dependent);
      EXPECT_EQ(event.dependee_job_id, child2_id);
      EXPECT_EQ(event.event_time, expected_time);
    }
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(extra));
  }

  void ExerciseStartedArrayParentImmediatelySatisfiesAfterDependent() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 1);
    const job_id_t parent_id = parent->JobId();
    auto& arrays = *scheduler.m_array_manager_;

    auto child = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(child, nullptr);
    const absl::Time child_start = absl::FromUnixSeconds(2000);
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(child_start);
    ASSERT_TRUE(arrays.OnChildStarted(child.get()));
    EXPECT_EQ(parent->Status(), crane::grpc::Pending);

    parent->AddDependent(crane::grpc::AFTER, 940);
    parent->AddDependent(crane::grpc::AFTER_OK, 941);

    JobScheduler::DependencyEvent event;
    ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, 940U);
    EXPECT_EQ(event.dependee_job_id, parent_id);
    EXPECT_EQ(event.event_time, child_start);
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));

    auto* recovered_parent = MakeParent(scheduler, 1);
    const job_id_t recovered_parent_id = recovered_parent->JobId();
    auto recovered_child = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld child_sub;
    child_sub.set_uid(::getuid());
    child_sub.set_type(crane::grpc::Batch);
    recovered_child->SetFieldsByJobToCtld(child_sub);
    recovered_child->SetJobId(recovered_parent_id + 100);
    recovered_child->SetArrayTaskIdentity(recovered_parent_id, 1);
    recovered_child->SetArrayChildStarted(true);
    const absl::Time recovered_start = absl::FromUnixSeconds(2500);
    recovered_child->SetStartTime(recovered_start);
    recovered_child->SetStatus(crane::grpc::Failed);
    ASSERT_TRUE(
        arrays.TrackRecoveredTerminalChild(recovered_child.get()).has_value());

    recovered_parent->AddDependent(crane::grpc::AFTER, 950);
    ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, 950U);
    EXPECT_EQ(event.dependee_job_id, recovered_parent_id);
    EXPECT_EQ(event.event_time, recovered_start);
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
  }

  void ExerciseFailedRequeueNotifiesChildDependents() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 1);
    auto& arrays = *scheduler.m_array_manager_;
    auto child = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(child, nullptr);
    const job_id_t child_id = child->JobId();
    const absl::Time end_time = absl::FromUnixSeconds(3020);
    child->SetCranedIds({"node0"});
    child->SetStatus(crane::grpc::Failed);
    child->SetExitCode(17);
    child->SetStartTime(absl::FromUnixSeconds(3000));
    child->SetEndTime(end_time);
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child->JobDbId(), child->RuntimeAttr()));
    child->AddDependent(crane::grpc::AFTER_ANY, 960);
    child->AddDependent(crane::grpc::AFTER_OK, 961);
    child->AddDependent(crane::grpc::AFTER_NOT_OK, 962);

    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_pending = true;
    std::vector<std::unique_ptr<JobInCtld>> jobs;
    jobs.emplace_back(std::move(child));
    (void)scheduler.ResetAndRequeueJobs_(jobs);

    for (auto [dependent, expected_time] : {std::pair{960U, end_time},
                                            {961U, absl::InfiniteFuture()},
                                            {962U, end_time}}) {
      JobScheduler::DependencyEvent event;
      ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
      EXPECT_EQ(event.dependent_job_id, dependent);
      EXPECT_EQ(event.dependee_job_id, child_id);
      EXPECT_EQ(event.event_time, expected_time);
    }
    JobScheduler::DependencyEvent extra;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(extra));
  }

  void ExpectParentAfterReadyTime(JobInCtld& parent, job_id_t dependent_id,
                                  uint32_t delay_seconds,
                                  absl::Time expected_event_time,
                                  absl::Time expected_ready_time) {
    JobInCtld dependent;
    crane::grpc::Dependencies deps;
    auto* cond = deps.add_deps();
    cond->set_job_id(parent.JobId());
    cond->set_type(crane::grpc::AFTER);
    cond->set_delay_seconds(delay_seconds);
    dependent.SetDependency(deps);

    parent.AddDependent(crane::grpc::AFTER, dependent_id);

    JobScheduler::DependencyEvent event;
    ASSERT_TRUE(g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, dependent_id);
    EXPECT_EQ(event.dependee_job_id, parent.JobId());
    EXPECT_EQ(event.event_time, expected_event_time);
    EXPECT_FALSE(g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));

    dependent.UpdateDependency(event.dependee_job_id, event.event_time);
    EXPECT_TRUE(dependent.Dependencies().deps.empty());
    EXPECT_EQ(dependent.Dependencies().ready_time, expected_ready_time);
  }

  struct RecoveryTestScope {
    std::string partition;
    uid_t uid{0};
    gid_t gid{0};
    decltype(g_config.Partitions) saved_partitions;
    decltype(g_config.PartitionOrder) saved_partition_order;
    decltype(g_config.Nodes) saved_nodes;
    decltype(g_config.NodeOrder) saved_node_order;
    decltype(g_config.CranedIdByAlias) saved_aliases;
    bool saved_wckey_valid{false};
    std::string saved_log_level;

    explicit RecoveryTestScope(std::string part,
                               bool archive_live_inserts = false)
        : partition(std::move(part)),
          uid(::getuid()),
          gid(::getgid()),
          saved_partitions(std::exchange(g_config.Partitions, {})),
          saved_partition_order(std::exchange(g_config.PartitionOrder, {})),
          saved_nodes(std::exchange(g_config.Nodes, {})),
          saved_node_order(std::exchange(g_config.NodeOrder, {})),
          saved_aliases(std::exchange(g_config.CranedIdByAlias, {})),
          saved_wckey_valid(std::exchange(g_config.WckeyValid, false)),
          saved_log_level(std::exchange(g_config.CraneCtldDebugLevel, "off")) {
      PasswordEntry pw(uid);
      EXPECT_TRUE(pw.Valid());

      auto node_cfg = std::make_shared<Config::Node>();
      node_cfg->node_hostname = "node0";
      node_cfg->cpu = 4;
      node_cfg->memory_bytes = 8ULL * 1024 * 1024 * 1024;
      g_config.Nodes["node0"] = std::move(node_cfg);
      g_config.NodeOrder = {"node0"};
      g_config.CranedIdByAlias = {{"node0", "node0"}};

      auto& part_cfg = g_config.Partitions[partition];
      part_cfg.nodes = {"node0"};
      part_cfg.priority = 1;
      part_cfg.default_mem_per_cpu = 1024ULL * 1024;
      part_cfg.max_mem_per_cpu = 1024ULL * 1024 * 1024;
      g_config.PartitionOrder = {partition};

      g_meta_container = std::make_unique<CranedMetaContainer>();
      g_meta_container->InitFromConfig(g_config);
      g_ctld_server = std::make_unique<CtldServer>();
      g_craned_keeper = std::make_unique<CranedKeeper>(1);
      g_license_manager = std::make_unique<LicenseManager>();
      g_db_client = TakeSharedTestMongodbClient();
      static_cast<SharedTestMongodbClient*>(g_db_client.get())
          ->SetOverrides(TestMongodbOverrides{
              .username = pw.Username(),
              .uid = uid,
              .partition = partition,
              .archive_live_inserts = archive_live_inserts,
          });
      g_account_manager = std::make_unique<AccountManager>();
    }

    ~RecoveryTestScope() {
      if (g_job_scheduler) {
        if (g_job_scheduler->m_rpc_worker_pool_) {
          g_job_scheduler->m_rpc_worker_pool_->wait();
        }
        g_job_scheduler->Shutdown();
        g_job_scheduler.reset();
      }
      if (g_craned_keeper) {
        g_craned_keeper->Shutdown();
        g_craned_keeper.reset();
      }
      g_ctld_server.reset();
      spdlog::drop("conn");
      g_runtime_status.conn_logger.reset();
      g_license_manager.reset();
      g_account_manager.reset();
      g_meta_container.reset();
      ReturnSharedTestMongodbClient(std::move(g_db_client));
      g_config.Partitions = std::move(saved_partitions);
      g_config.PartitionOrder = std::move(saved_partition_order);
      g_config.Nodes = std::move(saved_nodes);
      g_config.NodeOrder = std::move(saved_node_order);
      g_config.CranedIdByAlias = std::move(saved_aliases);
      g_config.WckeyValid = saved_wckey_valid;
      g_config.CraneCtldDebugLevel = std::move(saved_log_level);
    }

    crane::grpc::JobToCtld MakeSubmission(
        const std::string& override_partition = "") const {
      crane::grpc::JobToCtld req;
      req.set_uid(uid);
      req.add_gids(gid);
      req.set_type(crane::grpc::Batch);
      req.set_partition_name(override_partition.empty() ? partition
                                                        : override_partition);
      req.set_account("root");
      req.set_qos("normal");
      req.set_node_num_min(1);
      req.set_node_num_max(1);
      req.set_ntasks(1);
      req.set_ntasks_per_node(1);
      req.set_cpus_per_task(1);
      req.mutable_time_limit()->set_seconds(300);
      return req;
    }

    std::unique_ptr<JobInCtld> MakeHeldParent(
        uint32_t start = 1, uint32_t end = 3,
        uint32_t max_concurrent = 1) const {
      auto parent = std::make_unique<JobInCtld>();
      auto sub = MakeSubmission();
      sub.set_hold(true);
      sub.mutable_array_spec()->set_start(start);
      sub.mutable_array_spec()->set_end(end);
      sub.mutable_array_spec()->set_max_concurrent(max_concurrent);
      parent->SetFieldsByJobToCtld(sub);
      parent->SetStatus(crane::grpc::Pending);
      parent->SetHeld(true);
      parent->SetStartTime(absl::UnixEpoch());
      parent->SetEndTime(absl::UnixEpoch());
      EXPECT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
          {parent.get()}));
      return parent;
    }

    job_id_t MakeDependent(job_id_t dependee_id,
                           crane::grpc::DependencyType type,
                           uint32_t delay_seconds = 60) const {
      auto dep = std::make_unique<JobInCtld>();
      auto sub = MakeSubmission();
      sub.set_hold(true);
      auto* cond = sub.mutable_dependencies()->add_deps();
      cond->set_job_id(dependee_id);
      cond->set_type(type);
      cond->set_delay_seconds(delay_seconds);
      dep->SetFieldsByJobToCtld(sub);
      dep->SetStatus(crane::grpc::Pending);
      dep->SetHeld(true);
      EXPECT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
          {dep.get()}));
      return dep->JobId();
    }
  };

  void ResetSchedulerForFreshInit() {
    if (g_job_scheduler) {
      if (g_job_scheduler->m_rpc_worker_pool_) {
        g_job_scheduler->m_rpc_worker_pool_->wait();
      }
      if (g_job_scheduler->m_cancel_job_async_handle_) {
        g_job_scheduler->m_cancel_job_async_handle_->close();
        g_job_scheduler->m_job_status_change_async_handle_->close();
        g_job_scheduler->m_clean_job_status_change_handle_->close();
        loop_->run();
      } else {
        g_job_scheduler->Shutdown();
      }
    }
    g_account_meta_container = std::make_unique<AccountMetaContainer>();
    g_job_scheduler = std::make_unique<JobScheduler>();
  }

  void ExerciseFinalQueueTerminalChildRecoveryRestoresParentAfter(
      bool inject_parent_write_failure) {
    RecoveryTestScope env("array-recovery-cpu");

    auto parent = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();

    const absl::Time first_start = absl::FromUnixSeconds(2500);
    const absl::Time second_start = absl::FromUnixSeconds(2600);
    std::vector<job_db_id_t> child_db_ids;
    for (auto [task_id, start_time, end_time] :
         {std::tuple{2U, second_start, absl::FromUnixSeconds(2610)},
          std::tuple{1U, first_start, absl::FromUnixSeconds(2510)}}) {
      auto child = std::make_unique<JobInCtld>();
      child->SetFieldsByJobToCtld(env.MakeSubmission());
      child->SetArrayTaskIdentity(parent_id, task_id);
      child->SetArrayChildStarted(true);
      child->SetStatus(crane::grpc::Completed);
      child->SetExitCode(0);
      child->SetStartTime(start_time);
      child->SetEndTime(end_time);
      ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
          {child.get()}));
      ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
          0, child->JobDbId(), child->RuntimeAttr()));
      child_db_ids.push_back(child->JobDbId());
    }

    const job_id_t dependent_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);

    job_id_t unstarted_parent_id = 0;
    job_db_id_t unstarted_parent_db_id = 0;
    job_id_t pending_child_id = 0;
    job_db_id_t pending_child_db_id = 0;
    job_id_t unstarted_dependent_id = 0;
    job_id_t pending_child_dependent_id = 0;
    if (inject_parent_write_failure) {
      auto unstarted_parent = env.MakeHeldParent(1, 3, 1);
      unstarted_parent_id = unstarted_parent->JobId();
      unstarted_parent_db_id = unstarted_parent->JobDbId();

      auto pending_child = std::make_unique<JobInCtld>();
      pending_child->SetFieldsByJobToCtld(env.MakeSubmission());
      pending_child->SetArrayTaskIdentity(unstarted_parent_id, 1);
      pending_child->SetStatus(crane::grpc::Pending);
      pending_child->SetStartTime(absl::UnixEpoch());
      pending_child->SetEndTime(absl::UnixEpoch());
      ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
          {pending_child.get()}));
      pending_child_id = pending_child->JobId();
      pending_child_db_id = pending_child->JobDbId();

      unstarted_dependent_id =
          env.MakeDependent(unstarted_parent_id, crane::grpc::AFTER, 60);
      pending_child_dependent_id =
          env.MakeDependent(pending_child_id, crane::grpc::AFTER, 60);
    }

    ResetSchedulerForFreshInit();

    int64_t pending_child_end_sec = 0;
    if (inject_parent_write_failure) {
      auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
      fault->fail_update_if_exists_for_id = parent_db_id;
      EXPECT_FALSE(g_job_scheduler->Init());
      EXPECT_TRUE(fault->failed);

      crane::grpc::JobInEmbeddedDb stored;
      for (job_db_id_t child_db_id : child_db_ids) {
        EXPECT_TRUE(
            g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored));
      }
      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &stored));
      EXPECT_FALSE(stored.runtime_attr().array_parent_started());
      ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, pending_child_db_id,
                                                         &stored));
      EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Failed);
      EXPECT_EQ(stored.runtime_attr().start_time().seconds(), 0);
      pending_child_end_sec = stored.runtime_attr().end_time().seconds();
      EXPECT_GT(pending_child_end_sec, 0);

      g_job_scheduler->Shutdown();
      g_account_meta_container = std::make_unique<AccountMetaContainer>();
      g_job_scheduler = std::make_unique<JobScheduler>();
    }

    ASSERT_TRUE(g_job_scheduler->Init());

    {
      crane::grpc::JobInEmbeddedDb stored;
      for (job_db_id_t child_db_id : child_db_ids) {
        EXPECT_FALSE(
            g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored));
      }
      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &stored));
      EXPECT_TRUE(stored.runtime_attr().array_parent_started());
      EXPECT_EQ(stored.runtime_attr().start_time().seconds(),
                absl::ToUnixSeconds(first_start));
      if (inject_parent_write_failure) {
        EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(
            0, pending_child_db_id, &stored));
        ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(
            0, unstarted_parent_db_id, &stored));
        EXPECT_FALSE(stored.runtime_attr().array_parent_started());
        EXPECT_EQ(stored.runtime_attr().start_time().seconds(), 0);

        const auto& archived =
            static_cast<SharedTestMongodbClient*>(g_db_client.get())
                ->ArchivedJobStatus();
        auto archived_it = archived.find(pending_child_id);
        ASSERT_NE(archived_it, archived.end());
        const auto& [archived_status, archived_exit, archived_end,
                     archived_start] = archived_it->second;
        EXPECT_EQ(archived_status, crane::grpc::Failed);
        EXPECT_EQ(archived_end, pending_child_end_sec);
        EXPECT_EQ(archived_start, pending_child_end_sec);
      }
    }

    bool dep_updated = false;
    bool child_dep_updated = !inject_parent_write_failure;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dependent_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (!dep_updated && it->second->Dependencies().deps.empty()) {
          dep_updated = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
        }
        if (!child_dep_updated) {
          auto child_dep_it = g_job_scheduler->m_pending_job_map_.find(
              pending_child_dependent_id);
          ASSERT_NE(child_dep_it, g_job_scheduler->m_pending_job_map_.end());
          if (child_dep_it->second->Dependencies().deps.empty()) {
            child_dep_updated = true;
            EXPECT_EQ(child_dep_it->second->Dependencies().ready_time,
                      absl::FromUnixSeconds(pending_child_end_sec) +
                          absl::Seconds(60));
          }
        }
        if (dep_updated && child_dep_updated) break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_updated);
    EXPECT_TRUE(child_dep_updated);

    g_job_scheduler->Shutdown();

    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto it = g_job_scheduler->m_pending_job_map_.find(parent_id);
      ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
      JobInCtld* recovered_parent = it->second.get();
      EXPECT_EQ(recovered_parent->Status(), crane::grpc::Pending);
      EXPECT_TRUE(recovered_parent->IsArrayParentStarted());
      EXPECT_EQ(recovered_parent->StartTime(), first_start);
      auto remaining =
          g_job_scheduler->m_array_manager_->RemainingTaskSpec(parent_id);
      ASSERT_TRUE(remaining.has_value());
      EXPECT_EQ(remaining->start(), 3U);
      EXPECT_EQ(remaining->end(), 3U);

      recovered_parent->AddDependent(crane::grpc::AFTER, 999);
    }

    JobScheduler::DependencyEvent event;
    ASSERT_TRUE(g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, 999U);
    EXPECT_EQ(event.dependee_job_id, parent_id);
    EXPECT_EQ(event.event_time, first_start);
    EXPECT_FALSE(g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));

    if (inject_parent_write_failure) {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto parent_it =
          g_job_scheduler->m_pending_job_map_.find(unstarted_parent_id);
      ASSERT_NE(parent_it, g_job_scheduler->m_pending_job_map_.end());
      JobInCtld* unstarted_parent = parent_it->second.get();
      EXPECT_EQ(unstarted_parent->Status(), crane::grpc::Pending);
      EXPECT_FALSE(unstarted_parent->IsArrayParentStarted());
      EXPECT_EQ(unstarted_parent->StartTime(), absl::UnixEpoch());
      auto remaining = g_job_scheduler->m_array_manager_->RemainingTaskSpec(
          unstarted_parent_id);
      ASSERT_TRUE(remaining.has_value());
      EXPECT_EQ(remaining->start(), 2U);
      EXPECT_EQ(remaining->end(), 3U);

      auto dep_it =
          g_job_scheduler->m_pending_job_map_.find(unstarted_dependent_id);
      ASSERT_NE(dep_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(
          dep_it->second->Dependencies().deps.contains(unstarted_parent_id));

      unstarted_parent->AddDependent(crane::grpc::AFTER, 1000);
      EXPECT_FALSE(
          g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));
    }
  }

  void ExerciseLaterFailedChildDoesNotOverrideEarlierRunningChildStartTime() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 2, 3);
    const job_id_t parent_id = parent->JobId();
    auto& arrays = *scheduler.m_array_manager_;

    const auto make_recovered_child =
        [&](job_id_t child_id, array_task_id_t task_id,
            crane::grpc::JobStatus status, absl::Time start_time) {
          auto child = std::make_unique<JobInCtld>();
          crane::grpc::JobToCtld sub;
          sub.set_uid(::getuid());
          sub.set_type(crane::grpc::Batch);
          child->SetFieldsByJobToCtld(sub);
          child->SetJobId(child_id);
          child->SetArrayTaskIdentity(parent_id, task_id);
          child->SetArrayChildStarted(true);
          child->SetStatus(status);
          child->SetStartTime(start_time);
          return child;
        };

    const absl::Time earlier_start = absl::FromUnixSeconds(1000);
    const absl::Time later_start = absl::FromUnixSeconds(2000);
    auto child_b_failed = make_recovered_child(
        parent_id + 20, 2, crane::grpc::Failed, later_start);
    auto child_a_running = make_recovered_child(
        parent_id + 10, 1, crane::grpc::Running, earlier_start);

    ASSERT_TRUE(
        arrays.TrackRecoveredTerminalChild(child_b_failed.get()).has_value());
    EXPECT_TRUE(parent->IsArrayParentStarted());
    EXPECT_EQ(parent->StartTime(), later_start);

    ASSERT_TRUE(arrays
                    .BindRecoveredRunningChildrenForParent(
                        parent_id, {child_a_running.get()})
                    .has_value());
    EXPECT_TRUE(parent->IsArrayParentStarted());
    EXPECT_EQ(parent->StartTime(), earlier_start);

    ExpectParentAfterReadyTime(*parent, 970, 600, earlier_start,
                               absl::FromUnixSeconds(1600));
  }

  void ExerciseRecoveredParentPreservesPersistedStartTimeOverLaterChild() {
    auto& scheduler = *g_job_scheduler;
    const absl::Time first_start = absl::FromUnixSeconds(1000);
    const absl::Time second_start = absl::FromUnixSeconds(1200);

    // 1. New checkpoint: OnChildStarted persists array_parent_started=true and
    //    start_time=1000. After task 1 is archived/purged and only task 2
    //    (start=1200) remains across restart, recovery preserves 1000.
    {
      auto* parent = MakeParent(scheduler, 1, 2);
      const job_id_t parent_id = parent->JobId();
      const job_db_id_t parent_db_id = parent->JobDbId();
      auto& arrays = *scheduler.m_array_manager_;

      auto child_a = arrays.MaterializeChildForAllocation(parent, absl::Now());
      ASSERT_NE(child_a, nullptr);
      child_a->SetStatus(crane::grpc::Running);
      child_a->SetStartTime(first_start);
      ASSERT_TRUE(arrays.OnChildStarted(child_a.get()));

      crane::grpc::JobInEmbeddedDb persisted;
      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
      EXPECT_TRUE(persisted.runtime_attr().array_parent_started());
      EXPECT_EQ(persisted.runtime_attr().start_time().seconds(), 1000);

      // Materialize task 2 as the final task (simulating task 1 already
      // finished & purged before restart).
      child_a->SetStatus(crane::grpc::Completed);
      arrays.OnChildTerminal(child_a.get(), {child_a.get()});
      auto child_b = arrays.MaterializeChildForAllocation(parent, absl::Now());
      ASSERT_NE(child_b, nullptr);
      child_b->SetStatus(crane::grpc::Running);
      child_b->SetStartTime(second_start);
      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
      EXPECT_TRUE(persisted.runtime_attr().array_children_expanded());
      EXPECT_TRUE(persisted.runtime_attr().array_parent_started());
      EXPECT_EQ(persisted.runtime_attr().start_time().seconds(), 1000);

      // Simulate restart into a fresh ArrayManager with only persisted parent
      // and running child B (task 1 is gone from EmbeddedDB).
      ArrayManager recovered_arrays;
      auto recovered_parent = std::make_unique<JobInCtld>();
      recovered_parent->SetFieldsByJobToCtld(persisted.job_to_ctld());
      recovered_parent->SetFieldsByRuntimeAttrOfJob(persisted.runtime_attr());
      recovered_arrays.RegisterParent(recovered_parent.get());

      ASSERT_TRUE(
          recovered_arrays
              .BindRecoveredRunningChildrenForParent(parent_id, {child_b.get()})
              .has_value());
      EXPECT_TRUE(recovered_parent->IsArrayParentStarted());
      EXPECT_EQ(recovered_parent->StartTime(), first_start);

      ExpectParentAfterReadyTime(*recovered_parent, 975, 600, first_start,
                                 absl::FromUnixSeconds(1600));
    }

    // 2. Legacy checkpoint (no array_parent_started field, but
    //    array_children_expanded=true and start_time=1000 persisted when task 2
    //    was materialized): recovering terminal task 2 (start=1200) from
    //    final_queue must preserve 1000 instead of overwriting with 1200.
    {
      auto* parent = MakeParent(scheduler, 1, 2);
      const job_id_t parent_id = parent->JobId();
      const job_db_id_t parent_db_id = parent->JobDbId();
      parent->SetArrayMaterializationComplete(true);
      parent->SetStartTime(first_start);
      auto legacy_attr = parent->RuntimeAttr();
      legacy_attr.clear_array_parent_started();
      ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
          0, parent_db_id, legacy_attr));

      crane::grpc::JobInEmbeddedDb persisted;
      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
      EXPECT_FALSE(persisted.runtime_attr().has_array_parent_started());

      ArrayManager recovered_arrays;
      auto recovered_parent = std::make_unique<JobInCtld>();
      recovered_parent->SetFieldsByJobToCtld(persisted.job_to_ctld());
      recovered_parent->SetFieldsByRuntimeAttrOfJob(persisted.runtime_attr());
      recovered_arrays.RegisterParent(recovered_parent.get());

      ASSERT_TRUE(recovered_arrays
                      .TrackRecoveredTerminalChild(parent_id, 2, parent_id + 50,
                                                   second_start)
                      .has_value());
      EXPECT_TRUE(recovered_parent->IsArrayParentStarted());
      EXPECT_EQ(recovered_parent->StartTime(), first_start);

      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
      EXPECT_TRUE(persisted.runtime_attr().array_parent_started());
      EXPECT_EQ(persisted.runtime_attr().start_time().seconds(), 1000);

      ExpectParentAfterReadyTime(*recovered_parent, 976, 600, first_start,
                                 absl::FromUnixSeconds(1600));
    }

    // 3. New unstarted checkpoint with array_children_expanded=true and
    //    explicit array_parent_started=false (e.g., first allocation failed and
    //    requeued before any child actually started): recovery must NOT fall
    //    back to the stale failed-attempt timestamp (1000) when the retried
    //    child starts at 1200.
    {
      auto* parent = MakeParent(scheduler, 1, 1);
      const job_id_t parent_id = parent->JobId();
      const job_db_id_t parent_db_id = parent->JobDbId();
      parent->SetArrayMaterializationComplete(true);
      parent->SetStartTime(first_start);
      parent->SetArrayParentStarted(false);
      ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
          0, parent_db_id, parent->RuntimeAttr()));

      crane::grpc::JobInEmbeddedDb persisted;
      ASSERT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
      EXPECT_TRUE(persisted.runtime_attr().has_array_parent_started());
      EXPECT_FALSE(persisted.runtime_attr().array_parent_started());
      EXPECT_TRUE(persisted.runtime_attr().array_children_expanded());

      ArrayManager recovered_arrays;
      auto recovered_parent = std::make_unique<JobInCtld>();
      recovered_parent->SetFieldsByJobToCtld(persisted.job_to_ctld());
      recovered_parent->SetFieldsByRuntimeAttrOfJob(persisted.runtime_attr());
      recovered_arrays.RegisterParent(recovered_parent.get());

      auto child = std::make_unique<JobInCtld>();
      crane::grpc::JobToCtld sub;
      sub.set_uid(::getuid());
      sub.set_type(crane::grpc::Batch);
      child->SetFieldsByJobToCtld(sub);
      child->SetJobId(parent_id + 55);
      child->SetArrayTaskIdentity(parent_id, 1);
      child->SetArrayChildStarted(true);
      child->SetStatus(crane::grpc::Running);
      child->SetStartTime(second_start);

      ASSERT_TRUE(
          recovered_arrays
              .BindRecoveredRunningChildrenForParent(parent_id, {child.get()})
              .has_value());
      EXPECT_TRUE(recovered_parent->IsArrayParentStarted());
      EXPECT_EQ(recovered_parent->StartTime(), second_start);

      ExpectParentAfterReadyTime(*recovered_parent, 977, 600, second_start,
                                 absl::FromUnixSeconds(1800));
    }
  }

  void ExerciseOnChildStartedRetriesParentPersistenceAfterWriteFailure() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 3, 3);
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();
    auto& arrays = *scheduler.m_array_manager_;
    parent->AddDependent(crane::grpc::AFTER, 985);

    const absl::Time first_start = absl::FromUnixSeconds(1000);
    const absl::Time second_start = absl::FromUnixSeconds(1200);
    const absl::Time third_start = absl::FromUnixSeconds(1400);

    auto child1 = arrays.MaterializeChildForAllocation(parent, absl::Now());
    auto child2 = arrays.MaterializeChildForAllocation(parent, absl::Now());
    auto child3 = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(child1, nullptr);
    ASSERT_NE(child2, nullptr);
    ASSERT_NE(child3, nullptr);
    child1->SetStartTime(first_start);
    child2->SetStartTime(second_start);
    child3->SetStartTime(third_start);

    // 1. First child start hits an EmbeddedDB write failure: AFTER event fires
    //    once with 1000, but EmbeddedDB still reflects unstarted state.
    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_update_if_exists_for_id = parent_db_id;
    EXPECT_TRUE(arrays.OnChildStarted(child1.get()));
    EXPECT_TRUE(fault->failed);

    JobScheduler::DependencyEvent event;
    ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, 985U);
    EXPECT_EQ(event.dependee_job_id, parent_id);
    EXPECT_EQ(event.event_time, first_start);
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));

    crane::grpc::JobInEmbeddedDb persisted;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
    EXPECT_FALSE(persisted.runtime_attr().array_parent_started());

    // 2. Second child start retries persistence without re-emitting AFTER and
    //    preserves the original first_start (1000).
    EXPECT_FALSE(arrays.OnChildStarted(child2.get()));
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
    EXPECT_TRUE(persisted.runtime_attr().array_parent_started());
    EXPECT_EQ(persisted.runtime_attr().start_time().seconds(), 1000);

    // 3. Once persisted, subsequent child starts skip redundant DB writes.
    fault->failed = false;
    fault->fail_update_if_exists_for_id = parent_db_id;
    EXPECT_FALSE(arrays.OnChildStarted(child3.get()));
    EXPECT_FALSE(fault->failed);
    fault->fail_update_if_exists_for_id.reset();
  }

  void ExerciseAllocFailedArrayChildRecoveryDoesNotStartOrRollbackParent() {
    RecoveryTestScope env("array-alloc-fail-cpu");

    const absl::Time failed_alloc_end = absl::FromUnixSeconds(1005);
    const absl::Time real_start = absl::FromUnixSeconds(1200);
    const absl::Time real_end = absl::FromUnixSeconds(1210);

    const auto persist_alloc_failed_child = [&](job_id_t parent_id,
                                                array_task_id_t task_id) {
      auto child = std::make_unique<JobInCtld>();
      child->SetFieldsByJobToCtld(env.MakeSubmission());
      child->SetArrayTaskIdentity(parent_id, task_id);
      // Simulate ScheduleThread_ pre-RPC start_time followed by AllocJobs
      // failure clearing start_time before EmbeddedDB persistence and MongoDB
      // InsertJobs failing (uninitialized pool leaves the record in
      // final_queue for Init() replay).
      child->SetStatus(crane::grpc::Running);
      child->SetStartTime(absl::FromUnixSeconds(1000));
      EXPECT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
          {child.get()}));
      child->SetStatus(crane::grpc::Failed);
      child->SetExitCode(ExitCode::EC_CGROUP_ERR);
      child->SetStartTimeByUnixSecond(0);
      child->SetEndTime(failed_alloc_end);
      auto res =
          g_job_scheduler->PersistAndTransferJobsToMongodb_({child.get()});
      EXPECT_FALSE(res.ok);
      EXPECT_EQ(res.failed_stage, "job_final_mongo_insert_failed");
      // In-memory start_time was backfilled to end_time for MongoDB archival,
      // while EmbeddedDB retains start_time=0 as unstarted recovery evidence.
      EXPECT_EQ(child->StartTime(), failed_alloc_end);
      crane::grpc::JobInEmbeddedDb stored;
      EXPECT_TRUE(
          g_embedded_db_client->FetchJobDataInDb(0, child->JobDbId(), &stored));
      EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Failed);
      EXPECT_EQ(stored.runtime_attr().start_time().seconds(), 0);
      EXPECT_EQ(stored.runtime_attr().end_time().seconds(),
                absl::ToUnixSeconds(failed_alloc_end));
      return child->JobId();
    };

    // Group 1: unmaterialized 1-3%1 parent with ONLY an AllocJobs-failed child.
    auto parent_only_failed = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_only_failed_id = parent_only_failed->JobId();
    const job_id_t failed_child_a_id =
        persist_alloc_failed_child(parent_only_failed_id, 1);
    const job_id_t dep_parent_only_failed_id =
        env.MakeDependent(parent_only_failed_id, crane::grpc::AFTER, 60);
    const job_id_t dep_failed_child_a_id =
        env.MakeDependent(failed_child_a_id, crane::grpc::AFTER, 60);

    // Group 2: unmaterialized 1-3%1 parent with an AllocJobs-failed task 1
    // (end=1005) AND a later genuinely started task 2 (start=1200).
    auto parent_with_real = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_with_real_id = parent_with_real->JobId();
    const job_id_t failed_child_b_id =
        persist_alloc_failed_child(parent_with_real_id, 1);
    auto real_child_b = std::make_unique<JobInCtld>();
    real_child_b->SetFieldsByJobToCtld(env.MakeSubmission());
    real_child_b->SetArrayTaskIdentity(parent_with_real_id, 2);
    real_child_b->SetArrayChildStarted(true);
    real_child_b->SetStatus(crane::grpc::Completed);
    real_child_b->SetExitCode(0);
    real_child_b->SetStartTime(real_start);
    real_child_b->SetEndTime(real_end);
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {real_child_b.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, real_child_b->JobDbId(), real_child_b->RuntimeAttr()));
    const job_id_t dep_parent_with_real_id =
        env.MakeDependent(parent_with_real_id, crane::grpc::AFTER, 60);
    const job_id_t dep_failed_child_b_id =
        env.MakeDependent(failed_child_b_id, crane::grpc::AFTER, 60);

    ResetSchedulerForFreshInit();

    ASSERT_TRUE(g_job_scheduler->Init());

    // Direct child AFTER dependents and the real-started parent dependent must
    // resolve with consistent timestamps (1005+60 and 1200+60).
    bool resolved_all = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it_a =
            g_job_scheduler->m_pending_job_map_.find(dep_failed_child_a_id);
        auto it_b =
            g_job_scheduler->m_pending_job_map_.find(dep_failed_child_b_id);
        auto it_p =
            g_job_scheduler->m_pending_job_map_.find(dep_parent_with_real_id);
        ASSERT_NE(it_a, g_job_scheduler->m_pending_job_map_.end());
        ASSERT_NE(it_b, g_job_scheduler->m_pending_job_map_.end());
        ASSERT_NE(it_p, g_job_scheduler->m_pending_job_map_.end());
        if (it_a->second->Dependencies().deps.empty() &&
            it_b->second->Dependencies().deps.empty() &&
            it_p->second->Dependencies().deps.empty()) {
          resolved_all = true;
          EXPECT_EQ(it_a->second->Dependencies().ready_time,
                    failed_alloc_end + absl::Seconds(60));
          EXPECT_EQ(it_b->second->Dependencies().ready_time,
                    failed_alloc_end + absl::Seconds(60));
          EXPECT_EQ(it_p->second->Dependencies().ready_time,
                    real_start + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(resolved_all);

    g_job_scheduler->Shutdown();

    // Verify archived timestamps for both failed children match end_time=1005.
    const auto& archived =
        static_cast<SharedTestMongodbClient*>(g_db_client.get())
            ->ArchivedJobStatus();
    for (job_id_t failed_child_id : {failed_child_a_id, failed_child_b_id}) {
      auto it = archived.find(failed_child_id);
      ASSERT_NE(it, archived.end());
      const auto& [status, exit_code, end_sec, start_sec] = it->second;
      EXPECT_EQ(status, crane::grpc::Failed);
      EXPECT_EQ(end_sec, absl::ToUnixSeconds(failed_alloc_end));
      EXPECT_EQ(start_sec, absl::ToUnixSeconds(failed_alloc_end));
    }

    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      // Group 1 parent must remain unstarted and its AFTER dependent waiting.
      auto p1_it =
          g_job_scheduler->m_pending_job_map_.find(parent_only_failed_id);
      ASSERT_NE(p1_it, g_job_scheduler->m_pending_job_map_.end());
      JobInCtld* recovered_p1 = p1_it->second.get();
      EXPECT_EQ(recovered_p1->Status(), crane::grpc::Pending);
      EXPECT_FALSE(recovered_p1->IsArrayParentStarted());
      EXPECT_EQ(recovered_p1->StartTime(), absl::UnixEpoch());
      auto p1_rem = g_job_scheduler->m_array_manager_->RemainingTaskSpec(
          parent_only_failed_id);
      ASSERT_TRUE(p1_rem.has_value());
      EXPECT_EQ(p1_rem->start(), 2U);
      EXPECT_EQ(p1_rem->end(), 3U);

      auto dep1_it =
          g_job_scheduler->m_pending_job_map_.find(dep_parent_only_failed_id);
      ASSERT_NE(dep1_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(
          dep1_it->second->Dependencies().deps.contains(parent_only_failed_id));

      // Group 2 parent must reflect real_start (1200), not failed_alloc (1000).
      auto p2_it =
          g_job_scheduler->m_pending_job_map_.find(parent_with_real_id);
      ASSERT_NE(p2_it, g_job_scheduler->m_pending_job_map_.end());
      JobInCtld* recovered_p2 = p2_it->second.get();
      EXPECT_EQ(recovered_p2->Status(), crane::grpc::Pending);
      EXPECT_TRUE(recovered_p2->IsArrayParentStarted());
      EXPECT_EQ(recovered_p2->StartTime(), real_start);
      auto p2_rem = g_job_scheduler->m_array_manager_->RemainingTaskSpec(
          parent_with_real_id);
      ASSERT_TRUE(p2_rem.has_value());
      EXPECT_EQ(p2_rem->start(), 3U);
      EXPECT_EQ(p2_rem->end(), 3U);
    }
  }

  void ExercisePendingEstimatedStartTimeIsNotTreatedAsStarted() {
    auto& scheduler = *g_job_scheduler;
    const absl::Time estimated_start = absl::FromUnixSeconds(1000);
    const absl::Time actual_child_start = absl::FromUnixSeconds(1200);

    auto* parent = MakeParent(scheduler, 1, 3);
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();
    // Simulate a pending unstarted parent whose estimated scheduling start_time
    // was persisted (e.g. by chold/cmodify) before any child ever started.
    parent->SetStartTime(estimated_start);
    parent->SetArrayParentStarted(false);
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
        0, parent_db_id, parent->RuntimeAttr()));

    crane::grpc::JobInEmbeddedDb persisted;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, parent_db_id, &persisted));
    EXPECT_FALSE(persisted.runtime_attr().array_parent_started());
    EXPECT_FALSE(persisted.runtime_attr().array_children_expanded());

    ArrayManager recovered_arrays;
    auto recovered_parent = std::make_unique<JobInCtld>();
    recovered_parent->SetFieldsByJobToCtld(persisted.job_to_ctld());
    recovered_parent->SetFieldsByRuntimeAttrOfJob(persisted.runtime_attr());
    recovered_arrays.RegisterParent(recovered_parent.get());

    EXPECT_FALSE(recovered_parent->IsArrayParentStarted());
    recovered_parent->AddDependent(crane::grpc::AFTER, 980);
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));

    // When the first real child recovers with actual_child_start=1200, it must
    // replace the stale pending estimate (1000) rather than preserving 1000.
    auto child = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld sub;
    sub.set_uid(::getuid());
    sub.set_type(crane::grpc::Batch);
    child->SetFieldsByJobToCtld(sub);
    child->SetJobId(parent_id + 60);
    child->SetArrayTaskIdentity(parent_id, 1);
    child->SetArrayChildStarted(true);
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(actual_child_start);

    ASSERT_TRUE(
        recovered_arrays
            .BindRecoveredRunningChildrenForParent(parent_id, {child.get()})
            .has_value());
    EXPECT_TRUE(recovered_parent->IsArrayParentStarted());
    EXPECT_EQ(recovered_parent->StartTime(), actual_child_start);

    ExpectParentAfterReadyTime(*recovered_parent, 981, 600, actual_child_start,
                               absl::FromUnixSeconds(1800));
  }

  void ExerciseUnstartedConfiguringAndAllocStepFailedChildDoesNotStartParent() {
    RecoveryTestScope env("array-unstarted-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time pre_alloc_ts = absl::FromUnixSeconds(1000);

    // Group A: partially materialized array whose first child was persisted in
    // Configuring with a positive pre-RPC start_time and NO daemon step
    // (controller crashed between job commit and AppendSteps ->
    // mark_job_invalid).
    auto parent_a = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_a_id = parent_a->JobId();
    auto child_a = std::make_unique<JobInCtld>();
    child_a->SetFieldsByJobToCtld(env.MakeSubmission());
    child_a->SetArrayTaskIdentity(parent_a_id, 1);
    child_a->SetStatus(crane::grpc::Configuring);
    child_a->SetStartTime(pre_alloc_ts);
    child_a->SetEndTime(pre_alloc_ts + absl::Seconds(300));
    child_a->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_a.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_a->JobDbId(), child_a->RuntimeAttr()));
    const job_id_t dep_a_id =
        env.MakeDependent(parent_a_id, crane::grpc::AFTER, 60);

    // Group B: legacy checkpoint (no array_child_started field) in Configuring
    // with positive start_time and NO daemon step -> mark_job_invalid must
    // still refuse to treat the stepless child as a parent start.
    auto parent_b = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_b_id = parent_b->JobId();
    auto child_b = std::make_unique<JobInCtld>();
    child_b->SetFieldsByJobToCtld(env.MakeSubmission());
    child_b->SetArrayTaskIdentity(parent_b_id, 1);
    child_b->SetStatus(crane::grpc::Configuring);
    child_b->SetStartTime(pre_alloc_ts);
    child_b->SetEndTime(pre_alloc_ts + absl::Seconds(300));
    child_b->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_b.get()}));
    auto legacy_child_attr = child_b->RuntimeAttr();
    legacy_child_attr.clear_array_child_started();
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_b->JobDbId(), legacy_child_attr));
    const job_id_t dep_b_id =
        env.MakeDependent(parent_b_id, crane::grpc::AFTER, 60);

    // Group C: child failed daemon AllocSteps (OnChildStarted skipped, so
    // array_child_started stays false) and finalized into final_queue with its
    // pre-RPC positive start_time still present.
    auto parent_c = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_c_id = parent_c->JobId();
    auto child_c = std::make_unique<JobInCtld>();
    child_c->SetFieldsByJobToCtld(env.MakeSubmission());
    child_c->SetArrayTaskIdentity(parent_c_id, 1);
    child_c->SetStatus(crane::grpc::Failed);
    child_c->SetExitCode(ExitCode::EC_RPC_ERR);
    child_c->SetStartTime(pre_alloc_ts);
    child_c->SetEndTime(pre_alloc_ts + absl::Seconds(5));
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_c.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_c->JobDbId(), child_c->RuntimeAttr()));
    const job_id_t dep_c_id =
        env.MakeDependent(parent_c_id, crane::grpc::AFTER, 60);

    auto set_node0_alloc = [](JobInCtld& child) {
      child.node_num = 1;
      child.req_task_res_view.SetCpuCount(cpu_t{1});
      child.req_task_res_view.SetMemoryBytes(1024ULL * 1024);
      child.req_total_res_view = child.req_task_res_view;
      ResourceInNodeV3 node_res;
      node_res.GetCpuSet().cpu_count = cpu_t{1};
      node_res.SetMemoryBytes(1024ULL * 1024);
      node_res.SetMemorySwBytes(1024ULL * 1024);
      ResourceV3 allocation;
      allocation.AddResourceInNode("node0", node_res);
      child.SetStepResAvail(allocation);
      child.SetAllocatedRes(std::move(allocation));
    };

    // Group D: new checkpoint (array_child_started=false) whose daemon step
    // failed during Configuring (e.g., partial multi-node AllocSteps failure)
    // and entered Completing waiting for cleanup, with no PrimaryStep.
    auto parent_d = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_d_id = parent_d->JobId();
    auto child_d = std::make_unique<JobInCtld>();
    child_d->SetFieldsByJobToCtld(env.MakeSubmission());
    child_d->SetArrayTaskIdentity(parent_d_id, 1);
    child_d->SetStatus(crane::grpc::Running);
    child_d->SetStartTime(pre_alloc_ts);
    child_d->SetEndTime(pre_alloc_ts + absl::Seconds(300));
    child_d->SetCranedIds({"node0"});
    set_node0_alloc(*child_d);
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_d.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_d->JobDbId(), child_d->RuntimeAttr()));
    auto daemon_d = std::make_unique<DaemonStepInCtld>();
    daemon_d->InitFromJob(*child_d);
    daemon_d->SetStatus(crane::grpc::Completing);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon_d.get()}));
    const job_id_t child_d_id = child_d->JobId();
    const job_id_t dep_d_id =
        env.MakeDependent(parent_d_id, crane::grpc::AFTER, 60);

    // Group E: legacy checkpoint (array_child_started unset) with a valid
    // daemon step still in Configuring (never reached Running).
    auto parent_e = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_e_id = parent_e->JobId();
    auto child_e = std::make_unique<JobInCtld>();
    child_e->SetFieldsByJobToCtld(env.MakeSubmission());
    child_e->SetArrayTaskIdentity(parent_e_id, 1);
    child_e->SetStatus(crane::grpc::Running);
    child_e->SetStartTime(pre_alloc_ts);
    child_e->SetEndTime(pre_alloc_ts + absl::Seconds(300));
    child_e->SetCranedIds({"node0"});
    set_node0_alloc(*child_e);
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_e.get()}));
    auto legacy_e_attr = child_e->RuntimeAttr();
    legacy_e_attr.clear_array_child_started();
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_e->JobDbId(), legacy_e_attr));
    auto daemon_e = std::make_unique<DaemonStepInCtld>();
    daemon_e->InitFromJob(*child_e);
    daemon_e->SetStatus(crane::grpc::Configuring);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon_e.get()}));
    const job_id_t child_e_id = child_e->JobId();
    const job_id_t dep_e_id =
        env.MakeDependent(parent_e_id, crane::grpc::AFTER, 60);

    // Group F: legacy checkpoint (array_child_started unset) whose daemon step
    // ALREADY reached Running -> positive start evidence must still recover
    // parent start and resolve AFTER+60.
    auto parent_f = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_f_id = parent_f->JobId();
    auto child_f = std::make_unique<JobInCtld>();
    child_f->SetFieldsByJobToCtld(env.MakeSubmission());
    child_f->SetArrayTaskIdentity(parent_f_id, 1);
    child_f->SetStatus(crane::grpc::Running);
    child_f->SetStartTime(pre_alloc_ts);
    child_f->SetEndTime(pre_alloc_ts + absl::Seconds(300));
    child_f->SetCranedIds({"node0"});
    set_node0_alloc(*child_f);
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_f.get()}));
    auto legacy_f_attr = child_f->RuntimeAttr();
    legacy_f_attr.clear_array_child_started();
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_f->JobDbId(), legacy_f_attr));
    auto daemon_f = std::make_unique<DaemonStepInCtld>();
    daemon_f->InitFromJob(*child_f);
    daemon_f->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon_f.get()}));
    const job_id_t child_f_id = child_f->JobId();
    const job_id_t dep_f_id =
        env.MakeDependent(parent_f_id, crane::grpc::AFTER, 60);

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_f_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_f_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          dep_f_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    pre_alloc_ts + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_f_resolved);

    g_job_scheduler->Shutdown();

    absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
    for (auto [parent_id, dep_id] :
         {std::pair{parent_a_id, dep_a_id}, std::pair{parent_b_id, dep_b_id},
          std::pair{parent_c_id, dep_c_id}, std::pair{parent_d_id, dep_d_id},
          std::pair{parent_e_id, dep_e_id}}) {
      auto p_it = g_job_scheduler->m_pending_job_map_.find(parent_id);
      ASSERT_NE(p_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_EQ(p_it->second->Status(), crane::grpc::Pending);
      EXPECT_FALSE(p_it->second->IsArrayParentStarted());
      EXPECT_EQ(p_it->second->StartTime(), absl::UnixEpoch());
      auto rem =
          g_job_scheduler->m_array_manager_->RemainingTaskSpec(parent_id);
      ASSERT_TRUE(rem.has_value());
      EXPECT_EQ(rem->start(), 2U);
      EXPECT_EQ(rem->end(), 3U);

      auto d_it = g_job_scheduler->m_pending_job_map_.find(dep_id);
      ASSERT_NE(d_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(d_it->second->Dependencies().deps.contains(parent_id));
    }

    auto pf_it = g_job_scheduler->m_pending_job_map_.find(parent_f_id);
    ASSERT_NE(pf_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_TRUE(pf_it->second->IsArrayParentStarted());
    EXPECT_EQ(pf_it->second->StartTime(), pre_alloc_ts);

    // Ensure Groups D, E, and F actually recovered as live running jobs and
    // were bound via BindRecoveredRunningChildrenForParent (not rejected by
    // mark_job_invalid).
    absl::MutexLock running_guard(&g_job_scheduler->m_running_job_map_mtx_);
    EXPECT_TRUE(g_job_scheduler->m_running_job_map_.contains(child_d_id));
    EXPECT_TRUE(g_job_scheduler->m_running_job_map_.contains(child_e_id));
    EXPECT_TRUE(g_job_scheduler->m_running_job_map_.contains(child_f_id));
  }

  void ExerciseFirstChildFinishRetainsOrRetriesParentStartBeforeRestart(
      bool retry_also_fails) {
    RecoveryTestScope env("array-serial-retry-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time first_start = absl::FromUnixSeconds(1000);
    const absl::Time first_end = absl::FromUnixSeconds(1020);

    auto parent = env.MakeHeldParent(0, 1, 1);
    parent->account_chain.emplace_back("root");
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();
    g_account_meta_container->MallocMetaSubmitResource(*parent, 1);
    g_account_meta_container->UserAddJob(parent->Username(), 1);
    g_job_scheduler->m_array_manager_->RegisterParent(parent.get());
    JobInCtld* parent_raw = parent.get();
    g_job_scheduler->m_pending_job_map_.emplace(parent_id, std::move(parent));

    auto child =
        g_job_scheduler->m_array_manager_->MaterializeChildForAllocation(
            parent_raw, absl::Now());
    ASSERT_NE(child, nullptr);
    const job_id_t child_id = child->JobId();
    const job_db_id_t child_db_id = child->JobDbId();
    child->account_chain.emplace_back("root");
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(first_start);
    child->SetEndTime(first_start + absl::Seconds(300));
    child->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_db_id, child->RuntimeAttr()));

    // First child starts while parent persistence fails; OnChildStarted falls
    // back to persisting array_child_started=true on the child record.
    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_update_if_exists_for_id = parent_db_id;
    ASSERT_TRUE(g_job_scheduler->m_array_manager_->OnChildStarted(child.get()));
    EXPECT_TRUE(fault->failed);
    EXPECT_TRUE(child->IsArrayChildStarted());

    crane::grpc::JobInEmbeddedDb persisted_parent;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    EXPECT_FALSE(persisted_parent.runtime_attr().array_parent_started());

    // Simulate child completing and archiving via CleanJobStatusChangeQueueCb_
    // BEFORE task 1 is materialized.
    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->InitFromJob(*child);
    daemon->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
    child->SetDaemonStep(std::move(daemon));
    g_job_scheduler->m_running_job_map_.emplace(child_id, std::move(child));

    if (retry_also_fails) {
      fault->failed = false;
      fault->fail_update_if_exists_for_id = parent_db_id;
    }
    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(absl::ToUnixSeconds(first_end));
    g_job_scheduler->StepCompletingAndStatusChangeAsync(
        child_id, kDaemonStepId, "node0", crane::grpc::Completed, 0, "",
        exit_ts);
    g_job_scheduler->CleanJobStatusChangeQueueCb_();

    crane::grpc::JobInEmbeddedDb stored_child;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    if (retry_also_fails) {
      // Retry failed: parent is still unpersisted, so child record MUST be
      // retained in EmbeddedDB with array_child_started=true for replay.
      EXPECT_TRUE(fault->failed);
      EXPECT_FALSE(persisted_parent.runtime_attr().array_parent_started());
      ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                         &stored_child));
      EXPECT_EQ(stored_child.runtime_attr().status(), crane::grpc::Completed);
      EXPECT_TRUE(stored_child.runtime_attr().array_child_started());
      EXPECT_EQ(stored_child.runtime_attr().start_time().seconds(), 1000);
    } else {
      // Retry succeeded before purge: parent now carries durable start=1000 and
      // child record was cleanly purged from EmbeddedDB.
      EXPECT_TRUE(persisted_parent.runtime_attr().array_parent_started());
      EXPECT_EQ(persisted_parent.runtime_attr().start_time().seconds(), 1000);
      EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                          &stored_child));
    }

    // Add a pending after:<parent>+60 dependent and restart BEFORE task 1 is
    // materialized; original first_start=1000 must determine ready_time=1060.
    const job_id_t dep_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          dep_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_resolved);

    g_job_scheduler->Shutdown();

    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    EXPECT_TRUE(persisted_parent.runtime_attr().array_parent_started());
    EXPECT_EQ(persisted_parent.runtime_attr().start_time().seconds(), 1000);
    EXPECT_FALSE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored_child));
  }

  void ExerciseFirstChildRequeuePreservesParentStartBeforeRestart(
      bool retry_also_fails) {
    RecoveryTestScope env("array-requeue-retry-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time first_start = absl::FromUnixSeconds(1000);
    const absl::Time first_end = absl::FromUnixSeconds(1020);

    auto parent = env.MakeHeldParent(0, 1, 1);
    parent->account_chain.emplace_back("root");
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();
    g_account_meta_container->MallocMetaSubmitResource(*parent, 1);
    g_account_meta_container->UserAddJob(parent->Username(), 1);
    g_job_scheduler->m_array_manager_->RegisterParent(parent.get());
    JobInCtld* parent_raw = parent.get();
    g_job_scheduler->m_pending_job_map_.emplace(parent_id, std::move(parent));

    auto child =
        g_job_scheduler->m_array_manager_->MaterializeChildForAllocation(
            parent_raw, absl::Now());
    ASSERT_NE(child, nullptr);
    const job_id_t child_id = child->JobId();
    const job_db_id_t child_db_id = child->JobDbId();
    child->account_chain.emplace_back("root");
    child->MutableJobToCtld()->set_requeue_if_failed(true);
    child->requeue_if_failed = true;
    child->SetRequeueRequested(true);
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(first_start);
    child->SetEndTime(first_start + absl::Seconds(300));
    child->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_db_id, child->RuntimeAttr()));

    // First child starts while parent persistence fails; OnChildStarted falls
    // back to persisting array_child_started=true on the child record.
    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_update_if_exists_for_id = parent_db_id;
    ASSERT_TRUE(g_job_scheduler->m_array_manager_->OnChildStarted(child.get()));
    EXPECT_TRUE(fault->failed);
    EXPECT_TRUE(child->IsArrayChildStarted());

    crane::grpc::JobInEmbeddedDb persisted_parent;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    EXPECT_FALSE(persisted_parent.runtime_attr().array_parent_started());

    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->InitFromJob(*child);
    daemon->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
    child->SetDaemonStep(std::move(daemon));
    g_job_scheduler->m_running_job_map_.emplace(child_id, std::move(child));

    if (retry_also_fails) {
      fault->failed = false;
      fault->fail_update_if_exists_for_id = parent_db_id;
      fault->fail_update_if_exists_sticky = true;
    }

    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(absl::ToUnixSeconds(first_end));
    g_job_scheduler->StepCompletingAndStatusChangeAsync(
        child_id, kDaemonStepId, "node0", crane::grpc::Failed,
        ExitCode::EC_CRANED_DOWN, "CranedDown", exit_ts);
    g_job_scheduler->CleanJobStatusChangeQueueCb_();
    if (retry_also_fails) {
      fault->fail_update_if_exists_sticky = false;
      fault->fail_update_if_exists_for_id.reset();
    }

    crane::grpc::JobInEmbeddedDb stored_child;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored_child));
    if (retry_also_fails) {
      // Retry also failed: ResetAndRequeueJobs_ must NOT overwrite the child
      // record with Pending/start=0/array_child_started=false, and must retain
      // the terminal child record for restart replay.
      EXPECT_TRUE(fault->failed);
      EXPECT_FALSE(persisted_parent.runtime_attr().array_parent_started());
      EXPECT_EQ(stored_child.runtime_attr().status(), crane::grpc::Failed);
      EXPECT_TRUE(stored_child.runtime_attr().array_child_started());
      EXPECT_EQ(stored_child.runtime_attr().start_time().seconds(), 1000);
    } else {
      // Retry succeeded before ResetForRequeue: parent now carries durable
      // start=1000 and child was successfully requeued as Pending.
      EXPECT_TRUE(persisted_parent.runtime_attr().array_parent_started());
      EXPECT_EQ(persisted_parent.runtime_attr().start_time().seconds(), 1000);
      EXPECT_EQ(stored_child.runtime_attr().status(), crane::grpc::Pending);
      EXPECT_EQ(stored_child.runtime_attr().requeue_count(), 1);
      EXPECT_EQ(stored_child.runtime_attr().start_time().seconds(), 0);
      EXPECT_FALSE(stored_child.runtime_attr().array_child_started());
    }

    // Add a pending after:<parent>+60 dependent and restart IMMEDIATELY after
    // requeue (before the requeued child runs again or task 1 materializes).
    const job_id_t dep_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          dep_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_resolved);

    g_job_scheduler->Shutdown();

    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    EXPECT_TRUE(persisted_parent.runtime_attr().array_parent_started());
    EXPECT_EQ(persisted_parent.runtime_attr().start_time().seconds(), 1000);
    if (retry_also_fails) {
      // Dropped child was replayed from final_queue and purged.
      EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                          &stored_child));
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      EXPECT_TRUE(g_job_scheduler->m_array_manager_
                      ->UnfinishedChildJobIdsForParent(parent_id)
                      .empty());
    } else {
      // Legitimately requeued child (requeue_count == 1) must remain Pending
      // across restart, without incrementing requeue_count, and stay tracked
      // as unfinished so %1 (ArrayTaskLimit) remains enforced.
      ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                         &stored_child));
      EXPECT_EQ(stored_child.runtime_attr().status(), crane::grpc::Pending);
      EXPECT_EQ(stored_child.runtime_attr().requeue_count(), 1);
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto p_it = g_job_scheduler->m_pending_job_map_.find(parent_id);
      ASSERT_NE(p_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_EQ(
          g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
              parent_id),
          (std::vector<job_id_t>{child_id}));
      auto decision =
          g_job_scheduler->m_array_manager_->PrepareParentForMaterialization(
              *p_it->second, absl::Now());
      EXPECT_FALSE(decision.can_materialize);
      EXPECT_EQ(decision.pending_reason, "ArrayTaskLimit");
      auto c_it = g_job_scheduler->m_pending_job_map_.find(child_id);
      ASSERT_NE(c_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_EQ(c_it->second->Status(), crane::grpc::Pending);
      EXPECT_EQ(c_it->second->RequeueCount(), 1);
    }
  }

  void ExerciseRunningQueueArrayChildRequeuePreservesParentStartAcrossInit(
      bool inject_parent_write_failure) {
    RecoveryTestScope env("array-rq-init-cpu",
                          /*archive_live_inserts=*/true);
    // Configure cluster nodes {nodeA, nodeB, nodeC} where nodeA still exists in
    // the cluster but has left the partition (leaving {nodeB, nodeC}).
    auto add_node = [](const std::string& name) {
      auto cfg = std::make_shared<Config::Node>();
      cfg->node_hostname = name;
      cfg->cpu = 4;
      cfg->memory_bytes = 8ULL * 1024 * 1024 * 1024;
      g_config.Nodes[name] = std::move(cfg);
      g_config.NodeOrder.push_back(name);
      g_config.CranedIdByAlias[name] = name;
    };
    g_config.Nodes.clear();
    g_config.NodeOrder.clear();
    g_config.CranedIdByAlias.clear();
    add_node("nodeA");
    add_node("nodeB");
    add_node("nodeC");
    g_config.Partitions[env.partition].nodes = {"nodeB", "nodeC"};
    g_meta_container = std::make_unique<CranedMetaContainer>();
    g_meta_container->InitFromConfig(g_config);

    const absl::Time first_start = absl::FromUnixSeconds(1000);

    auto parent = env.MakeHeldParent(1, 2, 1);
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();

    // Child in running_queue on nodeA (left partition) with --exclude=nodeC
    // (nodeB remains eligible). AcquireJobAttributes rejects the old allocation
    // and defers requeue through snapshot.final_queue.
    auto child = std::make_unique<JobInCtld>();
    auto child_sub = env.MakeSubmission();
    child_sub.set_requeue_if_failed(true);
    child_sub.set_excludes("nodeC");
    child->SetFieldsByJobToCtld(child_sub);
    child->SetArrayTaskIdentity(parent_id, 1);
    child->SetArrayChildStarted(true);
    child->SetRequeueRequested(true);
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(first_start);
    child->SetEndTime(first_start + absl::Seconds(300));
    child->SetCranedIds({"nodeA"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child->JobDbId(), child->RuntimeAttr()));
    const job_id_t child_id = child->JobId();
    const job_db_id_t child_db_id = child->JobDbId();

    const job_id_t dep_after_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);

    if (inject_parent_write_failure) {
      // First Init(): inject parent write failure. Must abort BEFORE
      // overwriting or purging the child record so start_time=1000 survives.
      ResetSchedulerForFreshInit();
      auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
      fault->fail_update_if_exists_for_id = parent_db_id;
      EXPECT_FALSE(g_job_scheduler->Init());
      EXPECT_TRUE(fault->failed);

      crane::grpc::JobInEmbeddedDb persisted_parent;
      crane::grpc::JobInEmbeddedDb stored_child;
      ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                         &persisted_parent));
      EXPECT_FALSE(persisted_parent.runtime_attr().array_parent_started());
      ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                         &stored_child));
      EXPECT_EQ(stored_child.runtime_attr().status(), crane::grpc::Failed);
      EXPECT_TRUE(stored_child.runtime_attr().requeue_requested());
      EXPECT_TRUE(stored_child.runtime_attr().array_child_started());
      EXPECT_EQ(stored_child.runtime_attr().start_time().seconds(), 1000);
    }

    // Recovery Init(): persists parent start=1000, requeues child into Pending
    // with account_chain and excluded_nodes={"nodeC"} preserved, registers
    // child as unfinished (enforcing %1), and resolves after:<parent>+60.
    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_after_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          dep_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_resolved);

    g_job_scheduler->Shutdown();

    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto p_it = g_job_scheduler->m_pending_job_map_.find(parent_id);
      ASSERT_NE(p_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(p_it->second->IsArrayParentStarted());
      EXPECT_EQ(p_it->second->StartTime(), first_start);

      auto unfinished =
          g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
              parent_id);
      EXPECT_EQ(unfinished, std::vector<job_id_t>{child_id});

      auto decision =
          g_job_scheduler->m_array_manager_->PrepareParentForMaterialization(
              *p_it->second, absl::Now());
      EXPECT_FALSE(decision.can_materialize);
      EXPECT_EQ(decision.pending_reason, "ArrayTaskLimit");

      auto c_it = g_job_scheduler->m_pending_job_map_.find(child_id);
      ASSERT_NE(c_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_EQ(c_it->second->Status(), crane::grpc::Pending);
      EXPECT_EQ(c_it->second->RequeueCount(), 1);
      EXPECT_EQ(c_it->second->account_chain, std::list<std::string>{"root"});
      EXPECT_EQ(c_it->second->excluded_nodes,
                std::unordered_set<std::string>{"nodeC"});
    }
  }

  void ExerciseRejectedDaemonStepPreservesConfirmedChildStartTime() {
    RecoveryTestScope env("array-rejected-step-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time first_start = absl::FromUnixSeconds(1000);

    auto parent = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();

    // Child with explicit array_child_started=true and start_time=1000 (saved
    // when OnChildStarted's parent write failed), whose daemon step fails
    // validation on restart (e.g. step requests more memory than AllocatedRes)
    // and routes through RecoverJobSteps -> mark_job_invalid.
    auto child = std::make_unique<JobInCtld>();
    child->SetFieldsByJobToCtld(env.MakeSubmission());
    child->SetArrayTaskIdentity(parent_id, 1);
    child->SetArrayChildStarted(true);
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(first_start);
    child->SetEndTime(first_start + absl::Seconds(300));
    child->SetCranedIds({"node0"});
    child->node_num = 1;
    child->req_task_res_view.SetCpuCount(cpu_t{1});
    child->req_task_res_view.SetMemoryBytes(1024ULL * 1024);
    child->req_total_res_view = child->req_task_res_view;
    ResourceInNodeV3 node_res;
    node_res.GetCpuSet().cpu_count = cpu_t{1};
    node_res.SetMemoryBytes(1024ULL * 1024);
    node_res.SetMemorySwBytes(1024ULL * 1024);
    ResourceV3 allocation;
    allocation.AddResourceInNode("node0", node_res);
    child->SetStepResAvail(allocation);
    child->SetAllocatedRes(std::move(allocation));
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child->JobDbId(), child->RuntimeAttr()));

    // Persist a daemon step that exceeds the job's memory allocation so
    // CheckStepValidity rejects it on restart and triggers mark_job_invalid.
    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->InitFromJob(*child);
    daemon->SetStatus(crane::grpc::Running);
    daemon->MutableStepToCtld()->set_mem_per_node(64ULL * 1024 * 1024);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));

    const job_id_t dep_after_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_after_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          dep_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_resolved);

    g_job_scheduler->Shutdown();

    crane::grpc::JobInEmbeddedDb persisted_parent;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &persisted_parent));
    EXPECT_TRUE(persisted_parent.runtime_attr().array_parent_started());
    EXPECT_EQ(persisted_parent.runtime_attr().start_time().seconds(), 1000);
  }

  void ExerciseLastChildFinishRetainsStartWhenParentPersistFails() {
    RecoveryTestScope env("array-last-child-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time first_start = absl::FromUnixSeconds(1000);
    const absl::Time first_end = absl::FromUnixSeconds(1020);

    // Single-task array 0-0%1: child 0 is BOTH the first and the last child, so
    // OnChildTerminal finalizes and erases ArrayMeta in the same batch.
    auto parent = env.MakeHeldParent(0, 0, 1);
    parent->account_chain.emplace_back("root");
    const job_id_t parent_id = parent->JobId();
    const job_db_id_t parent_db_id = parent->JobDbId();
    g_account_meta_container->MallocMetaSubmitResource(*parent, 1);
    g_account_meta_container->UserAddJob(parent->Username(), 1);
    g_job_scheduler->m_array_manager_->RegisterParent(parent.get());
    JobInCtld* parent_raw = parent.get();
    g_job_scheduler->m_pending_job_map_.emplace(parent_id, std::move(parent));

    auto child =
        g_job_scheduler->m_array_manager_->MaterializeChildForAllocation(
            parent_raw, absl::Now());
    ASSERT_NE(child, nullptr);
    const job_id_t child_id = child->JobId();
    const job_db_id_t child_db_id = child->JobDbId();
    child->account_chain.emplace_back("root");
    child->SetStatus(crane::grpc::Running);
    child->SetStartTime(first_start);
    child->SetEndTime(first_start + absl::Seconds(300));
    child->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_db_id, child->RuntimeAttr()));

    // Parent start write fails on OnChildStarted -> child saves
    // array_child_started=true and start_time=1000.
    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_update_if_exists_for_id = parent_db_id;
    ASSERT_TRUE(g_job_scheduler->m_array_manager_->OnChildStarted(child.get()));
    EXPECT_TRUE(fault->failed);
    EXPECT_TRUE(child->IsArrayChildStarted());

    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->InitFromJob(*child);
    daemon->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
    child->SetDaemonStep(std::move(daemon));
    g_job_scheduler->m_running_job_map_.emplace(child_id, std::move(child));

    // Inject both parent retry failure (EnsureParentStartPersisted) AND parent
    // Mongo archival failure (InsertRecoveredJob) during last-child completion.
    fault->failed = false;
    fault->fail_update_if_exists_for_id = parent_db_id;
    static_cast<SharedTestMongodbClient*>(g_db_client.get())
        ->FailNextInsertRecoveredJobFor(parent_id);

    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(absl::ToUnixSeconds(first_end));
    g_job_scheduler->StepCompletingAndStatusChangeAsync(
        child_id, kDaemonStepId, "node0", crane::grpc::Completed, 0, "",
        exit_ts);
    g_job_scheduler->CleanJobStatusChangeQueueCb_();

    // EnsureParentStartPersisted MUST have run before OnChildTerminal erased
    // ArrayMeta, detected the failure, and retained the child record with
    // start_time=1000; and PersistAndTransferParentsToMongodb_ must retain the
    // unarchived parent record in EmbeddedDB too.
    EXPECT_TRUE(fault->failed);
    crane::grpc::JobInEmbeddedDb stored_child;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored_child));
    EXPECT_EQ(stored_child.runtime_attr().status(), crane::grpc::Completed);
    EXPECT_TRUE(stored_child.runtime_attr().array_child_started());
    EXPECT_EQ(stored_child.runtime_attr().start_time().seconds(), 1000);

    crane::grpc::JobInEmbeddedDb stored_parent;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                       &stored_parent));
    EXPECT_EQ(stored_parent.runtime_attr().status(), crane::grpc::Completed);
    EXPECT_EQ(stored_parent.runtime_attr().start_time().seconds(), 1000);

    // Restart replays and archives the parent with start_time=1000, satisfying
    // after:<parent>+60 at 1060.
    const job_id_t dep_after_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);
    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_after_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          dep_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_resolved);

    g_job_scheduler->Shutdown();
    EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(0, parent_db_id,
                                                        &stored_parent));
    EXPECT_FALSE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored_child));
  }

  void ExerciseFinalQueueRequeuedArrayChildAbortsBeforePurgeOnInsertFailure() {
    RecoveryTestScope env("array-fq-requeue-insert-fail-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time first_start = absl::FromUnixSeconds(1000);
    const absl::Time first_end = absl::FromUnixSeconds(1040);

    auto parent = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_id = parent->JobId();

    auto sub = env.MakeSubmission();
    sub.set_requeue_if_failed(true);
    // Exclude the only node in the partition so CheckJobValidity rejects the
    // requeued Pending attempt and routes into the drop/purge branch.
    sub.set_excludes("node0");

    auto child = std::make_unique<JobInCtld>();
    child->SetFieldsByJobToCtld(sub);
    child->SetArrayTaskIdentity(parent_id, 1);
    child->SetArrayChildStarted(true);
    child->SetRequeueRequested(true);
    child->SetStatus(crane::grpc::Failed);
    child->SetExitCode(ExitCode::EC_CRANED_DOWN);
    child->SetStartTime(first_start);
    child->SetEndTime(first_end);
    child->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child.get()}));
    const job_id_t child_id = child->JobId();
    const job_db_id_t child_db_id = child->JobDbId();
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_db_id, child->RuntimeAttr()));

    const job_id_t dep_child_any_id =
        env.MakeDependent(child_id, crane::grpc::AFTER_ANY, 30);
    const job_id_t dep_parent_after_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER, 60);

    auto* mongo = static_cast<SharedTestMongodbClient*>(g_db_client.get());
    mongo->FailNextInsertJobFor(child_id);

    ResetSchedulerForFreshInit();
    EXPECT_FALSE(g_job_scheduler->Init());
    g_job_scheduler->Shutdown();

    // Terminal record must stay intact in EmbeddedDB so the next Init can
    // replay archival before dropping/purging the invalid requeue attempt.
    crane::grpc::JobInEmbeddedDb retained_child;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                       &retained_child));
    EXPECT_EQ(retained_child.runtime_attr().status(), crane::grpc::Failed);
    EXPECT_TRUE(retained_child.runtime_attr().requeue_requested());
    EXPECT_EQ(retained_child.runtime_attr().end_time().seconds(), 1040);
    EXPECT_FALSE(mongo->ArchivedJobStatus().contains(child_id));

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool child_dep_resolved = false;
    bool parent_dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto c_it = g_job_scheduler->m_pending_job_map_.find(dep_child_any_id);
        ASSERT_NE(c_it, g_job_scheduler->m_pending_job_map_.end());
        if (!child_dep_resolved && c_it->second->Dependencies().deps.empty()) {
          child_dep_resolved = true;
          EXPECT_EQ(c_it->second->Dependencies().ready_time,
                    first_end + absl::Seconds(30));
        }

        auto p_it =
            g_job_scheduler->m_pending_job_map_.find(dep_parent_after_id);
        ASSERT_NE(p_it, g_job_scheduler->m_pending_job_map_.end());
        if (!parent_dep_resolved && p_it->second->Dependencies().deps.empty()) {
          parent_dep_resolved = true;
          EXPECT_EQ(p_it->second->Dependencies().ready_time,
                    first_start + absl::Seconds(60));
        }
      }
      if (child_dep_resolved && parent_dep_resolved) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(child_dep_resolved);
    EXPECT_TRUE(parent_dep_resolved);

    g_job_scheduler->Shutdown();

    EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(0, child_db_id,
                                                        &retained_child));
    auto archived_it = mongo->ArchivedJobStatus().find(child_id);
    ASSERT_NE(archived_it, mongo->ArchivedJobStatus().end());
    EXPECT_EQ(std::get<0>(archived_it->second), crane::grpc::Failed);
    EXPECT_EQ(std::get<2>(archived_it->second), 1040);
    EXPECT_EQ(std::get<3>(archived_it->second), 1000);
  }

  void ExerciseFinalQueueRequeuedArrayChildStaysUnfinishedAndEnforcesLimit() {
    RecoveryTestScope env("array-fq-requeue-cpu",
                          /*archive_live_inserts=*/true);
    const absl::Time start_a = absl::FromUnixSeconds(1000);
    const absl::Time start_b = absl::FromUnixSeconds(1500);

    // Array A (1-1%1, fully materialized once task 1 is tracked): child is in
    // final_queue with requeue_requested=true. Must NOT finalize parent A or
    // release afterany:<parent_a> prematurely.
    auto parent_a = env.MakeHeldParent(1, 1, 1);
    const job_id_t parent_a_id = parent_a->JobId();
    auto child_a = std::make_unique<JobInCtld>();
    auto sub_a = env.MakeSubmission();
    sub_a.set_requeue_if_failed(true);
    child_a->SetFieldsByJobToCtld(sub_a);
    child_a->SetArrayTaskIdentity(parent_a_id, 1);
    child_a->SetArrayChildStarted(true);
    child_a->SetRequeueRequested(true);
    child_a->SetStatus(crane::grpc::Failed);
    child_a->SetExitCode(ExitCode::EC_CRANED_DOWN);
    child_a->SetStartTime(start_a);
    child_a->SetEndTime(start_a + absl::Seconds(20));
    child_a->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_a.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_a->JobDbId(), child_a->RuntimeAttr()));
    auto child_a_db_id = child_a->JobDbId();
    const job_id_t child_a_id = child_a->JobId();
    const job_id_t dep_a_after_id =
        env.MakeDependent(parent_a_id, crane::grpc::AFTER, 60);
    const job_id_t dep_a_any_id =
        env.MakeDependent(parent_a_id, crane::grpc::AFTER_ANY, 0);

    // Array B (1-3%1, partially materialized): task 1 child is in final_queue
    // with requeue_requested=true. Must remain unfinished so %1 blocks task 2
    // materialization until task 1 finishes.
    auto parent_b = env.MakeHeldParent(1, 3, 1);
    const job_id_t parent_b_id = parent_b->JobId();
    auto child_b = std::make_unique<JobInCtld>();
    auto sub_b = env.MakeSubmission();
    sub_b.set_requeue_if_failed(true);
    child_b->SetFieldsByJobToCtld(sub_b);
    child_b->SetArrayTaskIdentity(parent_b_id, 1);
    child_b->SetArrayChildStarted(true);
    child_b->SetRequeueRequested(true);
    child_b->SetStatus(crane::grpc::Failed);
    child_b->SetExitCode(ExitCode::EC_CRANED_DOWN);
    child_b->SetStartTime(start_b);
    child_b->SetEndTime(start_b + absl::Seconds(20));
    child_b->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child_b.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child_b->JobDbId(), child_b->RuntimeAttr()));
    auto child_b_db_id = child_b->JobDbId();
    const job_id_t child_b_id = child_b->JobId();
    const job_id_t dep_b_after_id =
        env.MakeDependent(parent_b_id, crane::grpc::AFTER, 60);

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool dep_a_after_resolved = false;
    bool dep_b_after_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it_a = g_job_scheduler->m_pending_job_map_.find(dep_a_after_id);
        ASSERT_NE(it_a, g_job_scheduler->m_pending_job_map_.end());
        if (!dep_a_after_resolved &&
            it_a->second->Dependencies().deps.empty()) {
          dep_a_after_resolved = true;
          EXPECT_EQ(it_a->second->Dependencies().ready_time,
                    start_a + absl::Seconds(60));
        }
        auto it_b = g_job_scheduler->m_pending_job_map_.find(dep_b_after_id);
        ASSERT_NE(it_b, g_job_scheduler->m_pending_job_map_.end());
        if (!dep_b_after_resolved &&
            it_b->second->Dependencies().deps.empty()) {
          dep_b_after_resolved = true;
          EXPECT_EQ(it_b->second->Dependencies().ready_time,
                    start_b + absl::Seconds(60));
        }
        if (dep_a_after_resolved && dep_b_after_resolved) break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(dep_a_after_resolved);
    EXPECT_TRUE(dep_b_after_resolved);

    g_job_scheduler->Shutdown();

    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      // Array A must still be Pending with child_a tracked as unfinished, and
      // afterany:<parent_a> must still be waiting.
      auto pa_it = g_job_scheduler->m_pending_job_map_.find(parent_a_id);
      ASSERT_NE(pa_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_EQ(pa_it->second->Status(), crane::grpc::Pending);
      EXPECT_TRUE(pa_it->second->IsArrayParentStarted());
      EXPECT_EQ(pa_it->second->StartTime(), start_a);
      EXPECT_EQ(
          g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
              parent_a_id),
          (std::vector<job_id_t>{child_a_id}));
      auto dep_any_it = g_job_scheduler->m_pending_job_map_.find(dep_a_any_id);
      ASSERT_NE(dep_any_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(
          dep_any_it->second->Dependencies().deps.contains(parent_a_id));
      auto ca_it = g_job_scheduler->m_pending_job_map_.find(child_a_id);
      ASSERT_NE(ca_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_EQ(ca_it->second->Status(), crane::grpc::Pending);
      EXPECT_EQ(ca_it->second->RequeueCount(), 1);

      // Array B must remain blocked by %1 (ArrayTaskLimit) while child_b is
      // requeued Pending.
      auto pb_it = g_job_scheduler->m_pending_job_map_.find(parent_b_id);
      ASSERT_NE(pb_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(pb_it->second->IsArrayParentStarted());
      EXPECT_EQ(pb_it->second->StartTime(), start_b);
      auto rem_b =
          g_job_scheduler->m_array_manager_->RemainingTaskSpec(parent_b_id);
      ASSERT_TRUE(rem_b.has_value());
      EXPECT_EQ(rem_b->start(), 2U);
      EXPECT_EQ(rem_b->end(), 3U);
      EXPECT_EQ(
          g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
              parent_b_id),
          (std::vector<job_id_t>{child_b_id}));
      auto decision_b =
          g_job_scheduler->m_array_manager_->PrepareParentForMaterialization(
              *pb_it->second, absl::Now());
      EXPECT_FALSE(decision_b.can_materialize);
      EXPECT_EQ(decision_b.pending_reason, "ArrayTaskLimit");
    }

    // Second Init() BEFORE either requeued child runs again: both children now
    // enter via snapshot.pending_queue with requeue_count == 1. They must stay
    // Pending with requeue_count == 1, keep parent_a unfinalized (AFTER_ANY
    // still waiting), and preserve ArrayTaskLimit on parent_b.
    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());
    g_job_scheduler->Shutdown();

    crane::grpc::JobInEmbeddedDb stored_a;
    crane::grpc::JobInEmbeddedDb stored_b;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_a_db_id, &stored_a));
    EXPECT_EQ(stored_a.runtime_attr().status(), crane::grpc::Pending);
    EXPECT_EQ(stored_a.runtime_attr().requeue_count(), 1);
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_b_db_id, &stored_b));
    EXPECT_EQ(stored_b.runtime_attr().status(), crane::grpc::Pending);
    EXPECT_EQ(stored_b.runtime_attr().requeue_count(), 1);

    absl::MutexLock guard2(&g_job_scheduler->m_pending_job_map_mtx_);
    auto pa2_it = g_job_scheduler->m_pending_job_map_.find(parent_a_id);
    ASSERT_NE(pa2_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_EQ(pa2_it->second->Status(), crane::grpc::Pending);
    EXPECT_TRUE(pa2_it->second->IsArrayParentStarted());
    EXPECT_EQ(pa2_it->second->StartTime(), start_a);
    EXPECT_EQ(g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
                  parent_a_id),
              (std::vector<job_id_t>{child_a_id}));
    auto dep_any2_it = g_job_scheduler->m_pending_job_map_.find(dep_a_any_id);
    ASSERT_NE(dep_any2_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_TRUE(dep_any2_it->second->Dependencies().deps.contains(parent_a_id));
    auto ca2_it = g_job_scheduler->m_pending_job_map_.find(child_a_id);
    ASSERT_NE(ca2_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_EQ(ca2_it->second->Status(), crane::grpc::Pending);
    EXPECT_EQ(ca2_it->second->RequeueCount(), 1);

    auto pb2_it = g_job_scheduler->m_pending_job_map_.find(parent_b_id);
    ASSERT_NE(pb2_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_TRUE(pb2_it->second->IsArrayParentStarted());
    EXPECT_EQ(pb2_it->second->StartTime(), start_b);
    auto rem_b2 =
        g_job_scheduler->m_array_manager_->RemainingTaskSpec(parent_b_id);
    ASSERT_TRUE(rem_b2.has_value());
    EXPECT_EQ(rem_b2->start(), 2U);
    EXPECT_EQ(rem_b2->end(), 3U);
    EXPECT_EQ(g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
                  parent_b_id),
              (std::vector<job_id_t>{child_b_id}));
    auto decision_b2 =
        g_job_scheduler->m_array_manager_->PrepareParentForMaterialization(
            *pb2_it->second, absl::Now());
    EXPECT_FALSE(decision_b2.can_materialize);
    EXPECT_EQ(decision_b2.pending_reason, "ArrayTaskLimit");
    auto cb2_it = g_job_scheduler->m_pending_job_map_.find(child_b_id);
    ASSERT_NE(cb2_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_EQ(cb2_it->second->Status(), crane::grpc::Pending);
    EXPECT_EQ(cb2_it->second->RequeueCount(), 1);
  }

  void ExerciseMaxRequeueCountHoldPersistsAcrossDoubleInitAndExplicitRelease() {
    RecoveryTestScope env("array-max-rq-cpu",
                          /*archive_live_inserts=*/true);
    const auto saved_max_requeue =
        std::exchange(g_config.CtldConf.MaxRequeueCount, 1);
    absl::Cleanup restore_max_requeue = [&] {
      g_config.CtldConf.MaxRequeueCount = saved_max_requeue;
    };

    const absl::Time start_a = absl::FromUnixSeconds(1000);
    auto parent = env.MakeHeldParent(1, 1, 1);
    const job_id_t parent_id = parent->JobId();
    auto child = std::make_unique<JobInCtld>();
    auto sub = env.MakeSubmission();
    sub.set_requeue_if_failed(true);
    child->SetFieldsByJobToCtld(sub);
    child->SetArrayTaskIdentity(parent_id, 1);
    child->SetArrayChildStarted(true);
    child->SetRequeueRequested(true);
    child->SetStatus(crane::grpc::Failed);
    child->SetExitCode(ExitCode::EC_CRANED_DOWN);
    child->SetStartTime(start_a);
    child->SetEndTime(start_a + absl::Seconds(20));
    child->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {child.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child->JobDbId(), child->RuntimeAttr()));
    const job_id_t child_id = child->JobId();
    const job_db_id_t child_db_id = child->JobDbId();
    const job_id_t dep_any_id =
        env.MakeDependent(parent_id, crane::grpc::AFTER_ANY, 0);

    // First Init(): final_queue requeues child -> requeue_count reaches
    // MaxRequeueCount (1), so held=true must be persisted in EmbeddedDB before
    // writing Pending.
    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());
    g_job_scheduler->Shutdown();

    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Pending);
    EXPECT_EQ(stored.runtime_attr().requeue_count(), 1);
    EXPECT_TRUE(stored.runtime_attr().held());
    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto c_it = g_job_scheduler->m_pending_job_map_.find(child_id);
      ASSERT_NE(c_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(c_it->second->Held());
      EXPECT_EQ(c_it->second->RequeueCount(), 1);
    }

    // Second Init(): child enters via pending_queue and must stay Held so it
    // does not auto-run after restart; parent stays unfinalized.
    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Pending);
    EXPECT_EQ(stored.runtime_attr().requeue_count(), 1);
    EXPECT_TRUE(stored.runtime_attr().held());
    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto c_it = g_job_scheduler->m_pending_job_map_.find(child_id);
      ASSERT_NE(c_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(c_it->second->Held());
      EXPECT_EQ(c_it->second->RequeueCount(), 1);
      auto dep_it = g_job_scheduler->m_pending_job_map_.find(dep_any_id);
      ASSERT_NE(dep_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_TRUE(dep_it->second->Dependencies().deps.contains(parent_id));
      EXPECT_EQ(
          g_job_scheduler->m_array_manager_->UnfinishedChildJobIdsForParent(
              parent_id),
          (std::vector<job_id_t>{child_id}));
    }

    // Explicit release via the real HoldReleaseJobAsync API must persist
    // held=false and be preserved across a subsequent Init() rather than
    // re-holding due to requeue_count.
    EXPECT_EQ(
        g_job_scheduler->HoldReleaseJobAsync(child_id, 0, /*by_admin=*/true)
            .get(),
        CraneErrCode::SUCCESS);
    g_job_scheduler->Shutdown();

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());
    g_job_scheduler->Shutdown();

    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child_db_id, &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Pending);
    EXPECT_EQ(stored.runtime_attr().requeue_count(), 1);
    EXPECT_FALSE(stored.runtime_attr().held());
    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      auto c_it = g_job_scheduler->m_pending_job_map_.find(child_id);
      ASSERT_NE(c_it, g_job_scheduler->m_pending_job_map_.end());
      EXPECT_FALSE(c_it->second->Held());
      EXPECT_EQ(c_it->second->RequeueCount(), 1);
    }
  }

  void ExerciseOrphanAndOutOfRangeRequeuedArrayChildrenAreNotEnqueued() {
    RecoveryTestScope env("array-orphan-rq-cpu",
                          /*archive_live_inserts=*/true);

    auto valid_parent = env.MakeHeldParent(1, 2, 1);
    const job_id_t valid_parent_id = valid_parent->JobId();
    constexpr job_id_t kMissingParentId = 9999;

    // Case 1: pending_queue requeued child (requeue_count=1) with missing
    // parent.
    auto orphan_pending = std::make_unique<JobInCtld>();
    orphan_pending->SetFieldsByJobToCtld(env.MakeSubmission());
    orphan_pending->SetArrayTaskIdentity(kMissingParentId, 1);
    orphan_pending->SetStatus(crane::grpc::Pending);
    orphan_pending->ResetForRequeue();
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {orphan_pending.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, orphan_pending->JobDbId(), orphan_pending->RuntimeAttr()));
    const job_id_t orphan_pending_id = orphan_pending->JobId();
    const job_db_id_t orphan_pending_db_id = orphan_pending->JobDbId();
    const job_id_t dep_orphan_any_id =
        env.MakeDependent(orphan_pending_id, crane::grpc::AFTER_ANY, 0);

    // Case 2: pending_queue requeued child (requeue_count=1) with out-of-range
    // task_id (99 not in 1-2).
    auto oob_pending = std::make_unique<JobInCtld>();
    oob_pending->SetFieldsByJobToCtld(env.MakeSubmission());
    oob_pending->SetArrayTaskIdentity(valid_parent_id, 99);
    oob_pending->SetStatus(crane::grpc::Pending);
    oob_pending->ResetForRequeue();
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {oob_pending.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, oob_pending->JobDbId(), oob_pending->RuntimeAttr()));
    const job_id_t oob_pending_id = oob_pending->JobId();
    const job_db_id_t oob_pending_db_id = oob_pending->JobDbId();

    // Case 3: final_queue requeue_requested=true child with missing parent.
    auto orphan_final = std::make_unique<JobInCtld>();
    auto sub_f = env.MakeSubmission();
    sub_f.set_requeue_if_failed(true);
    orphan_final->SetFieldsByJobToCtld(sub_f);
    orphan_final->SetArrayTaskIdentity(kMissingParentId, 1);
    orphan_final->SetArrayChildStarted(true);
    orphan_final->SetRequeueRequested(true);
    orphan_final->SetStatus(crane::grpc::Failed);
    orphan_final->SetStartTime(absl::FromUnixSeconds(1000));
    orphan_final->SetEndTime(absl::FromUnixSeconds(1010));
    orphan_final->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {orphan_final.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, orphan_final->JobDbId(), orphan_final->RuntimeAttr()));
    const job_id_t orphan_final_id = orphan_final->JobId();
    const job_db_id_t orphan_final_db_id = orphan_final->JobDbId();

    // Case 4: final_queue requeue_requested=true child with out-of-range
    // task_id (99 not in 1-2).
    auto oob_final = std::make_unique<JobInCtld>();
    oob_final->SetFieldsByJobToCtld(sub_f);
    oob_final->SetArrayTaskIdentity(valid_parent_id, 99);
    oob_final->SetArrayChildStarted(true);
    oob_final->SetRequeueRequested(true);
    oob_final->SetStatus(crane::grpc::Failed);
    oob_final->SetStartTime(absl::FromUnixSeconds(1000));
    oob_final->SetEndTime(absl::FromUnixSeconds(1010));
    oob_final->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {oob_final.get()}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, oob_final->JobDbId(), oob_final->RuntimeAttr()));
    const job_id_t oob_final_id = oob_final->JobId();
    const job_db_id_t oob_final_db_id = oob_final->JobDbId();

    // First Init(): inject a one-shot Mongo InsertJob failure for
    // orphan_pending. Init() must abort and retain the Failed record in
    // EmbeddedDB instead of purging it before archival succeeds.
    ResetSchedulerForFreshInit();
    static_cast<SharedTestMongodbClient*>(g_db_client.get())
        ->FailNextInsertJobFor(orphan_pending_id);
    EXPECT_FALSE(g_job_scheduler->Init());

    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, orphan_pending_db_id,
                                                       &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Failed);
    EXPECT_EQ(stored.runtime_attr().requeue_count(), 1);
    const int64_t persisted_end_sec =
        stored.runtime_attr().end_time().seconds();
    EXPECT_GT(persisted_end_sec, 0);
    EXPECT_EQ(stored.runtime_attr().start_time().seconds(), persisted_end_sec);

    // Second Init(): replays the retained Failed record from final_queue,
    // archives it to Mongo, purges EmbeddedDB, and satisfies direct
    // afterany:<orphan_pending_id> with the archived end_time.
    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());

    bool orphan_dep_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it = g_job_scheduler->m_pending_job_map_.find(dep_orphan_any_id);
        ASSERT_NE(it, g_job_scheduler->m_pending_job_map_.end());
        if (it->second->Dependencies().deps.empty()) {
          orphan_dep_resolved = true;
          EXPECT_EQ(it->second->Dependencies().ready_time,
                    absl::FromUnixSeconds(persisted_end_sec));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(orphan_dep_resolved);

    g_job_scheduler->Shutdown();

    for (auto [cid, cdb] : {std::pair{orphan_pending_id, orphan_pending_db_id},
                            std::pair{oob_pending_id, oob_pending_db_id},
                            std::pair{orphan_final_id, orphan_final_db_id},
                            std::pair{oob_final_id, oob_final_db_id}}) {
      EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(0, cdb, &stored));
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      EXPECT_FALSE(g_job_scheduler->m_pending_job_map_.contains(cid));
    }

    absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
    auto p_it = g_job_scheduler->m_pending_job_map_.find(valid_parent_id);
    ASSERT_NE(p_it, g_job_scheduler->m_pending_job_map_.end());
    EXPECT_FALSE(p_it->second->IsArrayParentStarted());
    EXPECT_TRUE(g_job_scheduler->m_array_manager_
                    ->UnfinishedChildJobIdsForParent(valid_parent_id)
                    .empty());
  }

  void
  ExerciseOrdinaryPendingJobWithFutureEstimateFailsRecoveryAtRecoveryTime() {
    RecoveryTestScope env("ordinary-recovery-cpu",
                          /*archive_live_inserts=*/true);

    const int64_t before_sec = absl::ToUnixSeconds(absl::Now());
    const absl::Time future_estimate = absl::FromUnixSeconds(before_sec + 3600);

    auto ordinary_job = std::make_unique<JobInCtld>();
    auto sub = env.MakeSubmission("removed-partition");
    sub.set_hold(true);
    ordinary_job->SetFieldsByJobToCtld(sub);
    ordinary_job->SetStatus(crane::grpc::Pending);
    ordinary_job->SetHeld(true);
    ordinary_job->SetStartTime(future_estimate);
    ordinary_job->SetEndTime(absl::UnixEpoch());
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {ordinary_job.get()}));
    const job_id_t ordinary_job_id = ordinary_job->JobId();

    const job_id_t dep_any_id =
        env.MakeDependent(ordinary_job_id, crane::grpc::AFTER_ANY, 0);
    const job_id_t dep_not_ok_id =
        env.MakeDependent(ordinary_job_id, crane::grpc::AFTER_NOT_OK, 0);

    ResetSchedulerForFreshInit();
    ASSERT_TRUE(g_job_scheduler->Init());
    const int64_t after_sec = absl::ToUnixSeconds(absl::Now());

    const auto& archived =
        static_cast<SharedTestMongodbClient*>(g_db_client.get())
            ->ArchivedJobStatus();
    auto arch_it = archived.find(ordinary_job_id);
    ASSERT_NE(arch_it, archived.end());
    const auto& [status, exit_code, archived_end_sec, archived_start_sec] =
        arch_it->second;
    EXPECT_EQ(status, crane::grpc::Failed);
    EXPECT_GE(archived_start_sec, before_sec - 5);
    EXPECT_LE(archived_start_sec, after_sec + 5);
    EXPECT_LT(archived_end_sec, absl::ToUnixSeconds(future_estimate));
    EXPECT_EQ(archived_end_sec, archived_start_sec);

    bool both_resolved = false;
    for (int i = 0; i < 200; ++i) {
      {
        absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
        auto it_any = g_job_scheduler->m_pending_job_map_.find(dep_any_id);
        auto it_not_ok =
            g_job_scheduler->m_pending_job_map_.find(dep_not_ok_id);
        ASSERT_NE(it_any, g_job_scheduler->m_pending_job_map_.end());
        ASSERT_NE(it_not_ok, g_job_scheduler->m_pending_job_map_.end());
        if (it_any->second->Dependencies().deps.empty() &&
            it_not_ok->second->Dependencies().deps.empty()) {
          both_resolved = true;
          EXPECT_EQ(it_any->second->Dependencies().ready_time,
                    absl::FromUnixSeconds(archived_end_sec));
          EXPECT_EQ(it_not_ok->second->Dependencies().ready_time,
                    absl::FromUnixSeconds(archived_end_sec));
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_TRUE(both_resolved);

    g_job_scheduler->Shutdown();
  }

  JobInCtld* MakeParent(JobScheduler& scheduler, uint32_t concurrency = 1,
                        uint32_t end = 2) {
    auto parent = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld submission;
    submission.set_uid(::getuid());
    submission.set_type(crane::grpc::Batch);
    submission.mutable_time_limit()->set_seconds(300);
    submission.mutable_array_spec()->set_start(1);
    submission.mutable_array_spec()->set_end(end);
    submission.mutable_array_spec()->set_max_concurrent(concurrency);
    parent->SetFieldsByJobToCtld(submission);
    parent->account_chain.emplace_back("test-account");
    parent->SetStatus(crane::grpc::Pending);
    parent->SetStartTime(absl::UnixEpoch());
    parent->SetEndTime(absl::UnixEpoch());
    EXPECT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {parent.get()}));
    g_account_meta_container->MallocMetaSubmitResource(*parent, concurrency);
    g_account_meta_container->UserAddJob(parent->Username(), concurrency);
    scheduler.m_array_manager_->RegisterParent(parent.get());
    auto* raw = parent.get();
    scheduler.m_pending_job_map_.emplace(raw->JobId(), std::move(parent));
    return raw;
  }

  void ExpectSubmitSlots(const JobInCtld& job, uint32_t expected) {
    uint32_t reserved = 0;
    g_account_meta_container->m_qos_meta_map_.if_contains(
        job.qos,
        [&](const auto& entry) { reserved = entry.second.submit_jobs_count; });
    EXPECT_EQ(reserved, expected);
  }

  void AddParentDependents(JobInCtld* parent) {
    parent->AddDependent(crane::grpc::AFTER, 900);
    parent->AddDependent(crane::grpc::AFTER_ANY, 901);
    parent->AddDependent(crane::grpc::AFTER_OK, 902);
    parent->AddDependent(crane::grpc::AFTER_NOT_OK, 903);
  }

  void ExpectParentEvents(JobScheduler& scheduler, const JobInCtld& parent) {
    for (auto [dependent, time] : {std::pair{900U, parent.StartTime()},
                                   {901U, parent.EndTime()},
                                   {902U, absl::InfiniteFuture()},
                                   {903U, parent.EndTime()}}) {
      JobScheduler::DependencyEvent event;
      ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
      EXPECT_EQ(event.dependent_job_id, dependent);
      EXPECT_EQ(event.dependee_job_id, parent.JobId());
      EXPECT_EQ(event.event_time, time);
    }
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
  }

  struct ScopedArchiveClient {
    std::string old_log_level;

    ScopedArchiveClient()
        : old_log_level(std::exchange(g_config.CraneCtldDebugLevel, "off")) {
      g_db_client = TakeSharedTestMongodbClient();
      g_meta_container = std::make_unique<CranedMetaContainer>();
      g_craned_keeper = std::make_unique<CranedKeeper>(1);
    }
    ~ScopedArchiveClient() {
      if (g_job_scheduler && g_job_scheduler->m_rpc_worker_pool_) {
        g_job_scheduler->m_rpc_worker_pool_->wait();
      }
      g_craned_keeper.reset();
      spdlog::drop("conn");
      g_runtime_status.conn_logger.reset();
      g_meta_container.reset();
      ReturnSharedTestMongodbClient(std::move(g_db_client));
      g_config.CraneCtldDebugLevel = std::move(old_log_level);
    }
  };

  struct RunningJobFixture {
    job_id_t job_id{0};
    job_db_id_t job_db_id{0};
    step_db_id_t daemon_db_id{0};
    step_id_t peer_step_id{0};
  };

  RunningJobFixture InstallRunningJobWithDaemon(
      JobScheduler& scheduler, crane::grpc::JobStatus primary_status,
      uint32_t primary_exit_code, crane::grpc::JobStatus daemon_status,
      bool add_peer_step = false, int64_t time_limit_sec = 60,
      absl::Time deadline_time = absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld submission;
    submission.set_uid(::getuid());
    submission.set_type(crane::grpc::Batch);
    submission.set_no_requeue(true);
    submission.mutable_time_limit()->set_seconds(time_limit_sec);
    if (deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
      submission.mutable_deadline_time()->set_seconds(
          ToUnixSeconds(deadline_time));
    }
    job->SetFieldsByJobToCtld(submission);
    job->account_chain.emplace_back("test-account");
    job->SetStatus(crane::grpc::Running);
    job->SetStartTime(absl::FromUnixSeconds(1000));
    job->SetEndTime(absl::FromUnixSeconds(1000 + time_limit_sec));
    job->SetPrimaryStepStatus(primary_status);
    job->SetPrimaryStepExitCode(primary_exit_code);
    job->AddDependent(crane::grpc::AFTER_ANY, 901);
    EXPECT_TRUE(
        g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds({job.get()}));

    const job_id_t job_id = job->JobId();
    const job_db_id_t job_db_id = job->JobDbId();
    g_account_meta_container->MallocMetaSubmitResource(*job, 1);
    g_account_meta_container->UserAddJob(job->Username(), 1);

    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->job = job.get();
    daemon->job_id = job_id;
    daemon->type = crane::grpc::Batch;
    daemon->SetStepType(crane::grpc::DAEMON);
    daemon->SetStepId(kDaemonStepId);
    daemon->SetExecutionNodes({"n1"});
    daemon->SetRunningNodes({"n1"});
    daemon->SetStatus(daemon_status);
    EXPECT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
    const step_db_id_t daemon_db_id = daemon->StepDbId();
    job->SetDaemonStep(std::move(daemon));

    step_id_t peer_step_id = 0;
    if (add_peer_step) {
      auto peer = std::make_unique<CommonStepInCtld>();
      peer->job = job.get();
      peer->job_id = job_id;
      peer->type = crane::grpc::Interactive;
      peer->SetStepType(crane::grpc::COMMON);
      peer->SetExecutionNodes({"n1"});
      peer->SetRunningNodes({"n1"});
      peer->SetPendingFinalStatus(crane::grpc::Invalid);
      peer->SetStatus(crane::grpc::Completing);
      EXPECT_TRUE(g_embedded_db_client->AppendSteps({peer.get()}));
      peer_step_id = peer->StepId();
      job->AddStep(std::move(peer));
    }

    scheduler.m_running_job_map_.emplace(job_id, std::move(job));
    return {.job_id = job_id,
            .job_db_id = job_db_id,
            .daemon_db_id = daemon_db_id,
            .peer_step_id = peer_step_id};
  }

  void ExpectFinalCheckpoint(const RunningJobFixture& fixture,
                             crane::grpc::JobStatus status, uint32_t exit_code,
                             int64_t end_sec) {
    // Without a MongoDB connection, terminal records remain in RocksDB for
    // replay.
    crane::grpc::JobInEmbeddedDb job;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, fixture.job_db_id, &job));
    EXPECT_EQ(job.runtime_attr().status(), status);
    EXPECT_EQ(job.runtime_attr().exit_code(), exit_code);
    EXPECT_EQ(job.runtime_attr().end_time().seconds(), end_sec);
    crane::grpc::StepInEmbeddedDb daemon;
    ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, fixture.daemon_db_id,
                                                        &daemon));
    EXPECT_EQ(daemon.runtime_attr().end_time().seconds(), end_sec);

    JobScheduler::DependencyEvent event;
    ASSERT_TRUE(g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, 901U);
    EXPECT_EQ(event.dependee_job_id, fixture.job_id);
    EXPECT_EQ(event.event_time, absl::FromUnixSeconds(end_sec));
  }

  void ExerciseCleanJobStatusChangePreservesActualExitTime() {
    ScopedArchiveClient archive;
    auto& scheduler = *g_job_scheduler;
    const auto report_lost_daemon = [&](job_id_t job_id, int64_t seconds) {
      google::protobuf::Timestamp reconnect_ts;
      reconnect_ts.set_seconds(seconds);
      scheduler.StepCompletingAndStatusChangeAsync(
          job_id, kDaemonStepId, "n1", crane::grpc::Failed,
          ExitCode::EC_CRANED_DOWN, "Craned re-registered but step lost.",
          reconnect_ts);
      scheduler.CleanJobStatusChangeQueueCb_();
      scheduler.m_rpc_worker_pool_->wait();
    };
    const auto timeout = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::ExceedTimeLimit, 325, crane::grpc::Completing);
    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(1090);
    scheduler.StepStatusChangeAsync(timeout.job_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", exit_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    ExpectFinalCheckpoint(timeout, crane::grpc::ExceedTimeLimit, 325U, 1090);
    const auto lost = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::Invalid, 0, crane::grpc::Running);
    report_lost_daemon(lost.job_id, 7200);
    ExpectFinalCheckpoint(lost, crane::grpc::Failed, ExitCode::EC_CRANED_DOWN,
                          1060);

    const auto deadline = absl::FromUnixSeconds(1300);
    const auto lost_after_deadline = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::Invalid, 0, crane::grpc::Running,
        /*add_peer_step=*/false, /*time_limit_sec=*/3600, deadline);
    report_lost_daemon(lost_after_deadline.job_id, 3700);
    ExpectFinalCheckpoint(lost_after_deadline, crane::grpc::Failed,
                          ExitCode::EC_CRANED_DOWN, 1300);

    const auto real_exit = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::Deadline, ExitCode::EC_REACHED_DEADLINE,
        crane::grpc::Completing, /*add_peer_step=*/false,
        /*time_limit_sec=*/3600, deadline);
    exit_ts.set_seconds(1330);
    scheduler.StepStatusChangeAsync(real_exit.job_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", exit_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    ExpectFinalCheckpoint(real_exit, crane::grpc::Deadline,
                          ExitCode::EC_REACHED_DEADLINE, 1330);

    // A live peer keeps the daemon checkpoint available for recovery.
    const auto active = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::ExceedTimeLimit, 325, crane::grpc::Running,
        /*add_peer_step=*/true);
    report_lost_daemon(active.job_id, 7200);
    EXPECT_TRUE(scheduler.m_running_job_map_.contains(active.job_id));
    crane::grpc::StepInEmbeddedDb stored_daemon;
    ASSERT_TRUE(g_embedded_db_client->FetchStepDataInDb(0, active.daemon_db_id,
                                                        &stored_daemon));
    EXPECT_EQ(stored_daemon.runtime_attr().end_time().seconds(), 1060);
  }

  void ExerciseOnlineFinalizationUsesLatestConfirmedStepExit() {
    ScopedArchiveClient archive;
    auto& scheduler = *g_job_scheduler;
    const auto fixture = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::ExceedTimeLimit, 325, crane::grpc::Completing,
        /*add_peer_step=*/true);

    google::protobuf::Timestamp daemon_ts;
    daemon_ts.set_seconds(1090);
    scheduler.StepStatusChangeAsync(fixture.job_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", daemon_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    EXPECT_TRUE(scheduler.m_running_job_map_.contains(fixture.job_id));

    // A late peer report with an earlier timestamp must not move job end_time
    // backward from the daemon's confirmed exit at 1090.
    google::protobuf::Timestamp peer_ts;
    peer_ts.set_seconds(1080);
    scheduler.StepStatusChangeAsync(fixture.job_id, fixture.peer_step_id, "n1",
                                    crane::grpc::Completed, 0, "", peer_ts);
    scheduler.CleanJobStatusChangeQueueCb_();

    ExpectFinalCheckpoint(fixture, crane::grpc::ExceedTimeLimit, 325U, 1090);
  }

  void ExerciseChangeJobExtraAttrsPropagatesToRunningAndPendingChildren() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 2);
    const auto parent_id = parent->JobId();
    auto& arrays = *scheduler.m_array_manager_;

    auto running_child =
        arrays.MaterializeChildForAllocation(parent, absl::Now());
    auto requeued_child =
        arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(running_child, nullptr);
    ASSERT_NE(requeued_child, nullptr);

    const auto running_id = running_child->JobId();
    const auto running_db_id = running_child->JobDbId();
    running_child->SetStatus(crane::grpc::Running);
    JobInCtld* running_ptr = running_child.get();

    const auto requeued_id = requeued_child->JobId();
    const auto requeued_db_id = requeued_child->JobDbId();
    auto requeued_attr = requeued_child->RuntimeAttr();
    requeued_attr.set_requeue_count(1);
    requeued_child->SetFieldsByRuntimeAttrOfJob(requeued_attr);
    requeued_child->SetStatus(crane::grpc::Pending);
    JobInCtld* requeued_ptr = requeued_child.get();

    {
      absl::MutexLock pending_guard(&scheduler.m_pending_job_map_mtx_);
      absl::MutexLock running_guard(&scheduler.m_running_job_map_mtx_);
      scheduler.m_running_job_map_.emplace(running_id,
                                           std::move(running_child));
      scheduler.m_pending_job_map_.emplace(requeued_id,
                                           std::move(requeued_child));
    }

    const std::string updated =
        R"({"mail":{"type":"END","user":"ops@pku.edu.cn"}})";
    EXPECT_EQ(scheduler.ChangeJobExtraAttrs(parent_id, updated),
              CraneErrCode::SUCCESS);

    for (JobInCtld* target : {parent, running_ptr, requeued_ptr}) {
      EXPECT_EQ(target->extra_attr, updated);
      EXPECT_EQ(target->JobToCtld().extra_attr(), updated);
    }
    for (job_db_id_t db_id :
         {parent->JobDbId(), running_db_id, requeued_db_id}) {
      crane::grpc::JobInEmbeddedDb stored;
      ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, db_id, &stored));
      EXPECT_EQ(stored.job_to_ctld().extra_attr(), updated);
    }

    // Now drive running_child through the real CleanJobStatusChangeQueueCb_
    // requeue path so it populates m_requeuing_jobs_, and intercept the
    // in-flight window inside ResetJobStepIdCounter before it re-enters
    // m_pending_job_map_.
    ScopedArchiveClient archive;
    running_ptr->requeue_if_failed = true;
    running_ptr->SetCranedIds({"n1"});
    running_ptr->executing_craned_ids = {"n1"};
    running_ptr->SetStartTime(absl::FromUnixSeconds(1000));
    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->job = running_ptr;
    daemon->job_id = running_id;
    daemon->type = crane::grpc::Batch;
    daemon->SetStepType(crane::grpc::DAEMON);
    daemon->SetStepId(kDaemonStepId);
    daemon->SetExecutionNodes({"n1"});
    daemon->SetRunningNodes({"n1"});
    daemon->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
    running_ptr->SetDaemonStep(std::move(daemon));

    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    const std::string updated2 =
        R"({"mail":{"type":"FAIL","user":"oncall@pku.edu.cn"}})";
    const std::string child_only =
        R"({"mail":{"type":"OOM","user":"child@pku.edu.cn"}})";
    bool intercepted = false;
    fault->on_reset_step_counter = [&](job_id_t id) {
      if (id != running_id) return;
      intercepted = true;

      // Fixed-DB write failure must fail ChangeJobExtraAttrs without mutating
      // parent or in-flight child metadata.
      fault->fail_fixed_update = true;
      EXPECT_EQ(scheduler.ChangeJobExtraAttrs(parent_id,
                                              R"({"mail":{"type":"NONE"}})"),
                CraneErrCode::ERR_UPDATE_DATABASE);
      EXPECT_EQ(parent->extra_attr, updated);
      {
        absl::MutexLock pending_guard(&scheduler.m_pending_job_map_mtx_);
        ASSERT_TRUE(scheduler.m_requeuing_jobs_.contains(running_id));
        EXPECT_FALSE(
            scheduler.m_requeuing_jobs_.at(running_id).committed_extra_attr);
      }

      // Parent update persists in-flight child to fixed-DB immediately.
      EXPECT_EQ(scheduler.ChangeJobExtraAttrs(parent_id, updated2),
                CraneErrCode::SUCCESS);
      {
        crane::grpc::JobInEmbeddedDb stored_before_requeue;
        ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(
            0, running_db_id, &stored_before_requeue));
        EXPECT_EQ(stored_before_requeue.job_to_ctld().extra_attr(), updated2);
      }

      // Direct single-child update while in-flight overrides only that child.
      EXPECT_EQ(scheduler.ChangeJobExtraAttrs(running_id, child_only),
                CraneErrCode::SUCCESS);
      EXPECT_EQ(parent->extra_attr, updated2);
    };

    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(1050);
    scheduler.StepCompletingAndStatusChangeAsync(
        running_id, kDaemonStepId, "n1", crane::grpc::Failed,
        ExitCode::EC_CRANED_DOWN, "node lost during requeue test", exit_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    EXPECT_TRUE(intercepted);

    {
      absl::MutexLock pending_guard(&scheduler.m_pending_job_map_mtx_);
      EXPECT_TRUE(scheduler.m_requeuing_jobs_.empty());
      auto it = scheduler.m_pending_job_map_.find(running_id);
      ASSERT_NE(it, scheduler.m_pending_job_map_.end());
      EXPECT_EQ(it->second->extra_attr, child_only);
      EXPECT_EQ(it->second->JobToCtld().extra_attr(), child_only);
    }
    crane::grpc::JobInEmbeddedDb stored_inflight;
    ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, running_db_id,
                                                       &stored_inflight));
    EXPECT_EQ(stored_inflight.job_to_ctld().extra_attr(), child_only);
  }

  void ExerciseChangeJobTimeConstraintRejectsCancelledParentWithoutSpinning() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 2);
    const auto parent_id = parent->JobId();
    auto& arrays = *scheduler.m_array_manager_;

    auto running_child =
        arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(running_child, nullptr);
    running_child->SetStatus(crane::grpc::Running);
    running_child->SetStartTime(absl::FromUnixSeconds(1000));
    running_child->SetEndTime(absl::FromUnixSeconds(1300));
    const auto child_id = running_child->JobId();
    {
      absl::MutexLock running_guard(&scheduler.m_running_job_map_mtx_);
      scheduler.m_running_job_map_.emplace(child_id, std::move(running_child));
    }

    // Mark the array parent terminal while it still resides in
    // m_pending_job_map_ awaiting unfinished running children.
    // ChangeJobTimeConstraint must return promptly with ERR_INVALID_PARAM
    // instead of spinning on lock coverage.
    parent->SetStatus(crane::grpc::Cancelled);
    const auto t0 = std::chrono::steady_clock::now();
    const auto err =
        scheduler.ChangeJobTimeConstraint(parent_id, 600, std::nullopt);
    EXPECT_LT(std::chrono::steady_clock::now() - t0,
              std::chrono::milliseconds(500));
    EXPECT_EQ(err.code(), CraneErrCode::ERR_INVALID_PARAM);
  }

  void ExerciseEndHookSentOnArchiveFailureAndRequeueDrop() {
    class RecordingEndHookService final
        : public crane::grpc::plugin::CranePluginD::Service {
     public:
      grpc::Status EndHook(
          grpc::ServerContext* /*context*/,
          const crane::grpc::plugin::EndHookRequest* request,
          crane::grpc::plugin::EndHookReply* /*reply*/) override {
        {
          std::lock_guard lock(mu_);
          for (const auto& info : request->job_info_list()) {
            ended_[info.job_id()] = info;
          }
        }
        cv_.notify_all();
        return grpc::Status::OK;
      }

      bool WaitForJobs(const std::vector<job_id_t>& ids,
                       std::chrono::seconds timeout) {
        std::unique_lock lock(mu_);
        return cv_.wait_for(lock, timeout, [&] {
          return std::all_of(ids.begin(), ids.end(),
                             [&](job_id_t id) { return ended_.contains(id); });
        });
      }

      std::unordered_map<job_id_t, crane::grpc::JobInfo> Ended() const {
        std::lock_guard lock(mu_);
        return ended_;
      }

     private:
      mutable std::mutex mu_;
      std::condition_variable cv_;
      std::unordered_map<job_id_t, crane::grpc::JobInfo> ended_;
    };

    const std::string endpoint = "unix:" + (db_dir_ / "plugind.sock").string();
    const char* prev_env = std::getenv("CRANE_TRACE_HOOK_MAX_REQUEST_BYTES");
    const bool had_prev_env = prev_env != nullptr;
    const std::string saved_env = had_prev_env ? prev_env : "";
    const bool prev_plugin_enabled = g_config.Plugin.Enabled;

    RecordingEndHookService service;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);

    auto prev_plugin_client = std::move(g_plugin_client);
    g_plugin_client = std::make_unique<plugin::PluginClient>();
    g_plugin_client->InitChannelAndStub(endpoint);
    g_config.Plugin.Enabled = true;

    absl::Cleanup restore = [&] {
      if (g_plugin_client) {
        g_plugin_client->Shutdown();
        g_plugin_client.reset();
      }
      server->Shutdown();
      server->Wait();
      g_plugin_client = std::move(prev_plugin_client);
      g_config.Plugin.Enabled = prev_plugin_enabled;
      if (had_prev_env) {
        setenv("CRANE_TRACE_HOOK_MAX_REQUEST_BYTES", saved_env.c_str(), 1);
      } else {
        unsetenv("CRANE_TRACE_HOOK_MAX_REQUEST_BYTES");
      }
    };

    auto& scheduler = *g_job_scheduler;
    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());

    // Sub-case A: ProcessFinalJobs_ still enqueues EndHook when pre-MongoDB
    // runtime persistence fails (result.ok == false && !result.mongo_inserted).
    auto job_a = std::make_unique<JobInCtld>();
    job_a->type = crane::grpc::Batch;
    job_a->extra_attr = R"({"mail":{"type":"END"}})";
    job_a->SetStatus(crane::grpc::Failed);
    job_a->SetExitCode(9);
    job_a->SetCranedIds({"node0"});
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {job_a.get()}));
    const job_id_t job_a_id = job_a->JobId();
    fault->failed = false;
    fault->fail_pending = true;
    auto res = scheduler.ProcessFinalJobs_({job_a.get()});
    EXPECT_TRUE(fault->failed);
    EXPECT_FALSE(res.ok);
    EXPECT_FALSE(res.mongo_inserted);

    // Sub-case B: Drive a real non-array running job through
    // CleanJobStatusChangeQueueCb_ -> m_requeuing_jobs_ -> ResetAndRequeueJobs_
    // and fail requeue persistence after an in-flight ChangeJobExtraAttrs
    // succeeds; verify terminal_attr restoration, committed extra_attr, and
    // EndHook enqueue.
    ScopedArchiveClient archive;
    auto job_b = std::make_unique<JobInCtld>();
    job_b->type = crane::grpc::Batch;
    job_b->extra_attr = R"({"mail":{"type":"FAIL"}})";
    job_b->MutableJobToCtld()->set_extra_attr(job_b->extra_attr);
    job_b->account_chain.emplace_back("test-account");
    job_b->requeue_if_failed = true;
    job_b->SetCranedIds({"n1"});
    job_b->executing_craned_ids = {"n1"};
    job_b->SetStartTime(absl::FromUnixSeconds(1000));
    job_b->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
        {job_b.get()}));
    g_account_meta_container->MallocMetaSubmitResource(*job_b, 1);
    g_account_meta_container->UserAddJob(job_b->Username(), 1);
    const job_id_t job_b_id = job_b->JobId();
    auto daemon_b = std::make_unique<DaemonStepInCtld>();
    daemon_b->job = job_b.get();
    daemon_b->job_id = job_b_id;
    daemon_b->type = crane::grpc::Batch;
    daemon_b->SetStepType(crane::grpc::DAEMON);
    daemon_b->SetStepId(kDaemonStepId);
    daemon_b->SetExecutionNodes({"n1"});
    daemon_b->SetRunningNodes({"n1"});
    daemon_b->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon_b.get()}));
    job_b->SetDaemonStep(std::move(daemon_b));
    {
      absl::MutexLock running_guard(&scheduler.m_running_job_map_mtx_);
      scheduler.m_running_job_map_.emplace(job_b_id, std::move(job_b));
    }

    const std::string updated_b_extra =
        R"({"mail":{"type":"FAIL","user":"dropped-updated@pku.edu.cn"}})";
    bool intercepted = false;
    fault->failed = false;
    fault->on_reset_step_counter = [&](job_id_t id) {
      if (id != job_b_id) return;
      intercepted = true;
      EXPECT_EQ(scheduler.ChangeJobExtraAttrs(job_b_id, updated_b_extra),
                CraneErrCode::SUCCESS);
      fault->fail_pending = true;
    };

    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(1050);
    scheduler.StepCompletingAndStatusChangeAsync(
        job_b_id, kDaemonStepId, "n1", crane::grpc::Failed,
        ExitCode::EC_CRANED_DOWN, "node lost during requeue drop test",
        exit_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    EXPECT_TRUE(intercepted);
    EXPECT_TRUE(fault->failed);
    {
      absl::MutexLock pending_guard(&scheduler.m_pending_job_map_mtx_);
      absl::MutexLock running_guard(&scheduler.m_running_job_map_mtx_);
      EXPECT_TRUE(scheduler.m_requeuing_jobs_.empty());
      EXPECT_FALSE(scheduler.m_pending_job_map_.contains(job_b_id));
      EXPECT_FALSE(scheduler.m_running_job_map_.contains(job_b_id));
    }

    ASSERT_TRUE(
        service.WaitForJobs({job_a_id, job_b_id}, std::chrono::seconds(5)));
    const auto ended = service.Ended();
    ASSERT_TRUE(ended.contains(job_a_id));
    EXPECT_EQ(ended.at(job_a_id).status(), crane::grpc::Failed);
    EXPECT_EQ(ended.at(job_a_id).exit_code(), 9U);
    ASSERT_TRUE(ended.contains(job_b_id));
    EXPECT_EQ(ended.at(job_b_id).status(), crane::grpc::Failed);
    EXPECT_EQ(ended.at(job_b_id).exit_code(),
              static_cast<uint32_t>(ExitCode::EC_CRANED_DOWN));
    EXPECT_EQ(ended.at(job_b_id).requeue_count(), 0);
    EXPECT_EQ(ended.at(job_b_id).extra_attr(), updated_b_extra);
  }

  JobInCtld* AddDependencyTestJob(crane::grpc::JobStatus status,
                                  absl::Time start_time = absl::UnixEpoch(),
                                  bool is_array_parent = false) {
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld submission;
    submission.set_uid(::getuid());
    submission.set_type(crane::grpc::Batch);
    submission.mutable_time_limit()->set_seconds(300);
    if (is_array_parent) {
      submission.mutable_array_spec()->set_start(1);
      submission.mutable_array_spec()->set_end(2);
    }
    job->SetFieldsByJobToCtld(submission);
    job->SetStatus(status);
    job->SetStartTime(start_time);
    job->SetEndTime(absl::UnixEpoch());
    EXPECT_TRUE(
        g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
    auto* raw = job.get();
    if (status == crane::grpc::Pending) {
      if (is_array_parent) {
        g_job_scheduler->m_array_manager_->RegisterParent(raw);
      }
      g_job_scheduler->m_pending_job_map_.emplace(raw->JobId(), std::move(job));
    } else {
      g_job_scheduler->m_running_job_map_.emplace(raw->JobId(), std::move(job));
    }
    return raw;
  }

  static crane::grpc::Dependencies MakeDeps(
      std::initializer_list<
          std::tuple<job_id_t, crane::grpc::DependencyType, uint64_t>>
          items) {
    crane::grpc::Dependencies deps;
    for (auto [id, type, delay] : items) {
      auto* c = deps.add_deps();
      c->set_job_id(id);
      c->set_type(type);
      c->set_delay_seconds(delay);
    }
    return deps;
  }

  void ExerciseChangeJobDependencyStaleEventsAndStartedAfter() {
    const absl::Time now =
        absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
    auto* dep_a = AddDependencyTestJob(crane::grpc::Pending);
    auto* target = AddDependencyTestJob(crane::grpc::Pending);
    ASSERT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{dep_a->JobId(), crane::grpc::AFTER, 0}})),
              CraneErrCode::SUCCESS);

    dep_a->TriggerDependencyEvents(crane::grpc::AFTER, now);
    ASSERT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{dep_a->JobId(), crane::grpc::AFTER_OK, 0}})),
              CraneErrCode::SUCCESS);
    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      g_job_scheduler->DrainDependencyEventsNoLock_();
    }
    EXPECT_FALSE(target->Dependencies().is_met(now));
    EXPECT_TRUE(target->Dependencies().deps.contains(dep_a->JobId()));

    dep_a->SetStatus(crane::grpc::Completed);
    dep_a->SetExitCode(0);
    dep_a->TriggerTerminalDependencyEvents(now);
    {
      absl::MutexLock guard(&g_job_scheduler->m_pending_job_map_mtx_);
      g_job_scheduler->DrainDependencyEventsNoLock_();
    }
    EXPECT_TRUE(target->Dependencies().is_met(now));

    auto* running =
        AddDependencyTestJob(crane::grpc::Running, now - absl::Seconds(10));
    auto* started_parent = AddDependencyTestJob(
        crane::grpc::Pending, now - absl::Seconds(5), /*is_array_parent=*/true);
    started_parent->SetArrayParentStarted(true);
    target->pending_reason = "Dependency";

    ASSERT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{running->JobId(), crane::grpc::AFTER, 0}})),
              CraneErrCode::SUCCESS);
    EXPECT_TRUE(target->Dependencies().is_met(now));
    EXPECT_TRUE(target->pending_reason.empty());

    ASSERT_EQ(
        g_job_scheduler->ChangeJobDependency(
            target->JobId(),
            MakeDeps({{started_parent->JobId(), crane::grpc::AFTER, 60}})),
        CraneErrCode::SUCCESS);
    EXPECT_FALSE(target->Dependencies().is_met(now));
    EXPECT_TRUE(target->Dependencies().is_met(now + absl::Seconds(60)));
    EXPECT_EQ(target->pending_reason, "Dependency");
  }

  void ExerciseChangeJobDependencyGuardsAndDbAtomicity() {
    auto* dep_a = AddDependencyTestJob(crane::grpc::Pending);
    auto* dep_b = AddDependencyTestJob(crane::grpc::Pending);
    auto* running = AddDependencyTestJob(crane::grpc::Running, absl::Now());
    auto* target = AddDependencyTestJob(crane::grpc::Pending);
    const auto dep_a_ok =
        MakeDeps({{dep_a->JobId(), crane::grpc::AFTER_OK, 0}});
    ASSERT_EQ(g_job_scheduler->ChangeJobDependency(target->JobId(), dep_a_ok),
              CraneErrCode::SUCCESS);

    EXPECT_EQ(g_job_scheduler->ChangeJobDependency(running->JobId(), dep_a_ok),
              CraneErrCode::ERR_NON_EXISTENT);
    EXPECT_EQ(
        g_job_scheduler->ChangeJobDependency(
            target->JobId(), MakeDeps({{999999U, crane::grpc::AFTER_OK, 0}})),
        CraneErrCode::ERR_MISSING_DEPENDENCY);
    EXPECT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{target->JobId(), crane::grpc::AFTER_OK, 0}})),
              CraneErrCode::ERR_INVALID_PARAM);
    EXPECT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{dep_a->JobId(), crane::grpc::AFTER_OK, 0},
                            {dep_a->JobId(), crane::grpc::AFTER_ANY, 0}})),
              CraneErrCode::ERR_INVALID_PARAM);
    EXPECT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{dep_b->JobId(), crane::grpc::AFTER_OK, 0},
                            {dep_b->JobId(), crane::grpc::AFTER_OK, 0}})),
              CraneErrCode::ERR_INVALID_PARAM);

    auto* fresh_parent = AddDependencyTestJob(
        crane::grpc::Pending, absl::UnixEpoch(), /*is_array_parent=*/true);
    EXPECT_EQ(
        g_job_scheduler->ChangeJobDependency(fresh_parent->JobId(), dep_a_ok),
        CraneErrCode::SUCCESS);

    auto* started_parent = AddDependencyTestJob(
        crane::grpc::Pending, absl::UnixEpoch(), /*is_array_parent=*/true);
    started_parent->SetArrayParentStarted(true);
    EXPECT_EQ(
        g_job_scheduler->ChangeJobDependency(started_parent->JobId(), dep_a_ok),
        CraneErrCode::ERR_INVALID_PARAM);

    auto* partial_parent = AddDependencyTestJob(
        crane::grpc::Pending, absl::UnixEpoch(), /*is_array_parent=*/true);
    ASSERT_NE(g_job_scheduler->m_array_manager_->MaterializeChildForAllocation(
                  partial_parent, absl::Now()),
              nullptr);
    EXPECT_EQ(
        g_job_scheduler->ChangeJobDependency(partial_parent->JobId(), dep_a_ok),
        CraneErrCode::ERR_INVALID_PARAM);

    auto* expanded_parent = AddDependencyTestJob(
        crane::grpc::Pending, absl::UnixEpoch(), /*is_array_parent=*/true);
    expanded_parent->SetArrayMaterializationComplete(true);
    EXPECT_EQ(g_job_scheduler->ChangeJobDependency(expanded_parent->JobId(),
                                                   dep_a_ok),
              CraneErrCode::ERR_INVALID_PARAM);

    auto* fault = static_cast<FailingStore*>(g_embedded_db_client.get());
    fault->fail_fixed_update = true;
    const uint64_t gen_before = target->DependencyGeneration();
    EXPECT_EQ(g_job_scheduler->ChangeJobDependency(
                  target->JobId(),
                  MakeDeps({{dep_b->JobId(), crane::grpc::AFTER_OK, 0}})),
              CraneErrCode::ERR_UPDATE_DATABASE);
    EXPECT_EQ(target->DependencyGeneration(), gen_before);
    EXPECT_TRUE(target->Dependencies().deps.contains(dep_a->JobId()));
    EXPECT_FALSE(target->Dependencies().deps.contains(dep_b->JobId()));
  }

  struct ScopedDeadlineLoop {
    JobScheduler& scheduler;
    std::shared_ptr<uvw::loop> loop{uvw::loop::create()};
    explicit ScopedDeadlineLoop(JobScheduler& s) : scheduler(s) {
      scheduler.uvw_deadline_loop = loop;
      scheduler.m_job_deadline_timer_async_handle_ =
          loop->resource<uvw::async_handle>();
      scheduler.m_job_deadline_timer_create_async_handle_ =
          loop->resource<uvw::async_handle>();
    }
    ~ScopedDeadlineLoop() {
      while (!scheduler.m_deadline_timer_map_.empty()) {
        scheduler.DelDeadlineTimer_(
            scheduler.m_deadline_timer_map_.begin()->first);
      }
      scheduler.m_job_deadline_timer_async_handle_->close();
      scheduler.m_job_deadline_timer_create_async_handle_->close();
      loop->run();
      scheduler.m_job_deadline_timer_async_handle_.reset();
      scheduler.m_job_deadline_timer_create_async_handle_.reset();
      scheduler.uvw_deadline_loop.reset();
    }
  };

  void ExerciseCreateDeadlineTimerCbContinuesPastExpiredEntries() {
    auto& scheduler = *g_job_scheduler;
    ScopedDeadlineLoop deadline_loop(scheduler);
    const int64_t now_sec = absl::ToUnixSeconds(absl::Now());

    const std::vector<JobScheduler::DeadlineTimerQueueElem> batch{
        {101, now_sec - 10},
        {102, now_sec + 600},
    };
    scheduler.m_job_deadline_timer_create_queue_.enqueue_bulk(batch.data(),
                                                              batch.size());
    scheduler.CreateDeadlineTimerCb_();

    job_id_t expired_id = 0;
    ASSERT_TRUE(scheduler.m_job_deadline_timer_queue_.try_dequeue(expired_id));
    EXPECT_EQ(expired_id, 101U);
    EXPECT_FALSE(scheduler.m_job_deadline_timer_queue_.try_dequeue(expired_id));
    EXPECT_FALSE(scheduler.m_deadline_timer_map_.contains(101));
    ASSERT_TRUE(scheduler.m_deadline_timer_map_.contains(102));
    EXPECT_NE(scheduler.m_deadline_timer_map_.at(102), nullptr);
    JobScheduler::DeadlineTimerQueueElem leftover;
    EXPECT_FALSE(
        scheduler.m_job_deadline_timer_create_queue_.try_dequeue(leftover));
  }

  void ExerciseCancelDeadlineJobCbRevalidatesAndRearmsFalsePositives() {
    auto& scheduler = *g_job_scheduler;
    ScopedDeadlineLoop deadline_loop(scheduler);
    const absl::Time now =
        absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
    const int64_t expired_sec = absl::ToUnixSeconds(now - absl::Seconds(10));
    const int64_t future_sec = absl::ToUnixSeconds(now + absl::Seconds(3600));

    auto* expired_job = AddDependencyTestJob(crane::grpc::Pending);
    expired_job->deadline_time = now - absl::Seconds(10);
    const job_id_t expired_job_id = expired_job->JobId();
    auto* extended_job = AddDependencyTestJob(crane::grpc::Pending);
    extended_job->deadline_time = now + absl::Seconds(3600);
    auto* cleared_job = AddDependencyTestJob(crane::grpc::Pending);
    auto* early_fired_job = AddDependencyTestJob(crane::grpc::Pending);
    early_fired_job->deadline_time = now + absl::Seconds(3600);
    auto* extended_parent =
        AddDependencyTestJob(crane::grpc::Pending, absl::UnixEpoch(), true);
    extended_parent->deadline_time = now + absl::Seconds(3600);
    auto* expired_parent =
        AddDependencyTestJob(crane::grpc::Pending, absl::UnixEpoch(), true);
    expired_parent->deadline_time = now - absl::Seconds(10);

    // Batch has an obsolete expired entry for extended_job followed by its
    // replacement, plus expired/cleared/early-fired notifications.
    const std::vector<JobScheduler::DeadlineTimerQueueElem> batch{
        {expired_job_id, expired_sec},
        {extended_job->JobId(), expired_sec},
        {extended_job->JobId(), future_sec},
        {cleared_job->JobId(), expired_sec},
        {extended_parent->JobId(), expired_sec},
        {extended_parent->JobId(), future_sec},
        {expired_parent->JobId(), expired_sec},
    };
    scheduler.m_job_deadline_timer_create_queue_.enqueue_bulk(batch.data(),
                                                              batch.size());
    scheduler.CreateDeadlineTimerCb_();
    // Simulate a timer firing slightly early (already removed from timer map).
    scheduler.m_job_deadline_timer_queue_.enqueue(early_fired_job->JobId());

    scheduler.CancelDeadlineJobCb_();

    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(expired_job_id));
    EXPECT_TRUE(scheduler.m_pending_job_map_.contains(extended_job->JobId()));
    EXPECT_TRUE(scheduler.m_pending_job_map_.contains(cleared_job->JobId()));
    EXPECT_TRUE(
        scheduler.m_pending_job_map_.contains(early_fired_job->JobId()));
    EXPECT_TRUE(
        scheduler.m_pending_job_map_.contains(extended_parent->JobId()));
    EXPECT_TRUE(scheduler.m_pending_job_map_.contains(expired_parent->JobId()));

    // Only the early-fired job without an active timer is re-armed.
    JobScheduler::DeadlineTimerQueueElem rearmed;
    ASSERT_TRUE(
        scheduler.m_job_deadline_timer_create_queue_.try_dequeue(rearmed));
    EXPECT_EQ(rearmed.first, early_fired_job->JobId());
    EXPECT_EQ(rearmed.second, future_sec);
    EXPECT_FALSE(
        scheduler.m_job_deadline_timer_create_queue_.try_dequeue(rearmed));

    std::vector<job_id_t> cancelled_jobs;
    std::vector<job_id_t> cancelled_parents;
    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelArrayParentQueueElem{}};
    while (scheduler.m_cancel_job_queue_.try_dequeue(queued)) {
      if (auto* pending =
              std::get_if<JobScheduler::CancelPendingJobQueueElem>(&queued)) {
        EXPECT_EQ(pending->finish_status, crane::grpc::JobStatus::Deadline);
        cancelled_jobs.push_back(pending->job->JobId());
      } else if (auto* parent =
                     std::get_if<JobScheduler::CancelArrayParentQueueElem>(
                         &queued)) {
        cancelled_parents.push_back(parent->parent_job_id);
      }
    }
    EXPECT_EQ(cancelled_jobs, (std::vector<job_id_t>{expired_job_id}));
    EXPECT_EQ(cancelled_parents,
              (std::vector<job_id_t>{expired_parent->JobId()}));
  }

  void ExerciseResetAndRequeueJobsInsertsPendingJobBeforePublishingTimer() {
    auto& scheduler = *g_job_scheduler;
    ScopedDeadlineLoop deadline_loop(scheduler);
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld submission;
    submission.set_uid(::getuid());
    submission.set_type(crane::grpc::Batch);
    submission.mutable_time_limit()->set_seconds(60);
    submission.mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()) - 10);
    job->SetFieldsByJobToCtld(submission);
    job->SetStatus(crane::grpc::Failed);
    ASSERT_TRUE(
        g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
    const job_id_t job_id = job->JobId();

    std::promise<void> db_updated;
    auto db_updated_future = db_updated.get_future();
    auto* store = static_cast<FailingStore*>(g_embedded_db_client.get());
    store->on_after_update_runtime_attr = [&]() { db_updated.set_value(); };

    std::vector<std::unique_ptr<JobInCtld>> jobs;
    jobs.emplace_back(std::move(job));
    std::vector<ArrayManager::FinalizedArrayParent> final_parents;
    std::thread requeue_thread;
    {
      absl::MutexLock hold_pending_map(&scheduler.m_pending_job_map_mtx_);
      requeue_thread = std::thread(
          [&]() { final_parents = scheduler.ResetAndRequeueJobs_(jobs); });
      db_updated_future.wait();
      // While m_pending_job_map_mtx_ is held, the requeued job cannot yet be
      // inserted into m_pending_job_map_, so its deadline timer must not be
      // published to m_job_deadline_timer_create_queue_ either.
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      JobScheduler::DeadlineTimerQueueElem premature;
      EXPECT_FALSE(
          scheduler.m_job_deadline_timer_create_queue_.try_dequeue(premature));
    }
    requeue_thread.join();

    EXPECT_TRUE(final_parents.empty());
    ASSERT_TRUE(scheduler.m_pending_job_map_.contains(job_id));

    scheduler.CreateDeadlineTimerCb_();
    scheduler.CancelDeadlineJobCb_();
    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(job_id));

    JobScheduler::CancelJobQueueElem queued{
        JobScheduler::CancelArrayParentQueueElem{}};
    ASSERT_TRUE(scheduler.m_cancel_job_queue_.try_dequeue(queued));
    auto* cancelled =
        std::get_if<JobScheduler::CancelPendingJobQueueElem>(&queued);
    ASSERT_NE(cancelled, nullptr);
    EXPECT_EQ(cancelled->job->JobId(), job_id);
    EXPECT_EQ(cancelled->finish_status, crane::grpc::JobStatus::Deadline);
  }

  void SetUp() override {
    char path[] = "/tmp/crane-array-requeue-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    g_embedded_db_client = std::make_unique<FailingStore>();
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
    g_account_meta_container = std::make_unique<AccountMetaContainer>();
    g_job_scheduler = std::make_unique<JobScheduler>();
    loop_ = uvw::loop::create();
    g_job_scheduler->m_cancel_job_async_handle_ =
        loop_->resource<uvw::async_handle>();
    g_job_scheduler->m_job_status_change_async_handle_ =
        loop_->resource<uvw::async_handle>();
    g_job_scheduler->m_clean_job_status_change_handle_ =
        loop_->resource<uvw::async_handle>();
  }
  void TearDown() override {
    if (g_job_scheduler) {
      g_job_scheduler->m_cancel_job_async_handle_->close();
      g_job_scheduler->m_job_status_change_async_handle_->close();
      g_job_scheduler->m_clean_job_status_change_handle_->close();
      loop_->run();
    }
    g_job_scheduler.reset();
    g_thread_pool.reset();
    g_account_meta_container.reset();
    g_embedded_db_client.reset();
    if (!db_dir_.empty()) std::filesystem::remove_all(db_dir_);
  }
  std::filesystem::path db_dir_;
  std::shared_ptr<uvw::loop> loop_;
};

TEST_F(ArrayRequeueCancellationTest, FailedStepCounterResetAllowsLaterCancel) {
  ExerciseFailedRequeue(true);
}
TEST_F(ArrayRequeueCancellationTest,
       FailedPendingWriteFinalizesRecordedDeadline) {
  ExerciseFailedRequeue(false);
}
TEST_F(ArrayRequeueCancellationTest, CancelAfterChildIsRequeued) {
  ExercisePendingChildCancellation();
}
TEST_F(ArrayRequeueCancellationTest, RecordedCancelPrecedesChildCompletion) {
  ExerciseTerminationBeforeChildCompletion(crane::grpc::Cancelled);
}
TEST_F(ArrayRequeueCancellationTest, DeadlinePrecedesChildCompletion) {
  ExerciseTerminationBeforeChildCompletion(crane::grpc::Deadline);
}
TEST_F(ArrayRequeueCancellationTest, ParentWithoutChildrenUsesOneFinishTime) {
  ExerciseParentWithoutChildren();
}
TEST_F(ArrayRequeueCancellationTest,
       ParentDeadlineKeepsResultAfterLaterCancel) {
  ExerciseDeadlineBeforeCancel();
}
TEST_F(ArrayRequeueCancellationTest,
       CreateDeadlineTimerCbContinuesPastExpiredEntries) {
  ExerciseCreateDeadlineTimerCbContinuesPastExpiredEntries();
}
TEST_F(ArrayRequeueCancellationTest,
       CancelDeadlineJobCbRevalidatesAndRearmsFalsePositives) {
  ExerciseCancelDeadlineJobCbRevalidatesAndRearmsFalsePositives();
}
TEST_F(ArrayRequeueCancellationTest,
       ResetAndRequeueJobsInsertsPendingJobBeforePublishingTimer) {
  ExerciseResetAndRequeueJobsInsertsPendingJobBeforePublishingTimer();
}

class AccountMetaWallTimeTest : public ::testing::Test {
 protected:
  void SetUp() override {
    char path[] = "/tmp/crane-meta-wall-time-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    g_embedded_db_client = std::make_unique<RocksDbEmbeddedStore>();
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));
    g_meta_container = std::make_unique<CranedMetaContainer>();
    g_account_meta_container = std::make_unique<AccountMetaContainer>();
    g_job_scheduler = std::make_unique<JobScheduler>();
  }

  void TearDown() override {
    g_job_scheduler.reset();
    g_account_meta_container.reset();
    g_meta_container.reset();
    g_embedded_db_client.reset();
    if (!db_dir_.empty()) std::filesystem::remove_all(db_dir_);
  }

  static std::unique_ptr<JobInCtld> MakeJob(job_id_t id,
                                            absl::Duration time_limit,
                                            cpu_t cpus, uint64_t mem_bytes) {
    auto job = std::make_unique<JobInCtld>();
    job->SetJobId(id);
    job->SetUsername("u1");
    job->account = "acct1";
    job->account_chain = {"acct1", "root"};
    job->qos = "normal";
    job->partition_id = "p1";
    job->SetTimeLimit(time_limit);
    job->allocated_res_view.SetCpuCount(cpus);
    job->allocated_res_view.SetMemoryBytes(mem_bytes);
    job->allocated_res_view.SetMemorySwBytes(mem_bytes);
    return job;
  }

  static void ReserveRunning(const JobInCtld& job) {
    MetaResource running{.resource = job.allocated_res_view,
                         .jobs_count = 1,
                         .submit_jobs_count = 0,
                         .wall_time = job.time_limit};
    g_account_meta_container->DoMallocResource_(job.JobId(), job.Username(),
                                                job.account_chain, job.qos,
                                                job.partition_id, running);
  }

  static std::optional<MetaResource> UserQosMeta(const std::string& user,
                                                 const std::string& qos) {
    std::optional<MetaResource> out;
    g_account_meta_container->m_user_meta_map_.if_contains(
        user, [&](const std::pair<const std::string, MetaResourceStat>& pair) {
          auto it = pair.second.qos_to_resource_map.find(qos);
          if (it != pair.second.qos_to_resource_map.end()) out = it->second;
        });
    return out;
  }

  static std::optional<MetaResource> UserPartitionMeta(
      const std::string& user, const std::string& account,
      const std::string& partition) {
    std::optional<MetaResource> out;
    g_account_meta_container->m_user_meta_map_.if_contains(
        user, [&](const std::pair<const std::string, MetaResourceStat>& pair) {
          auto ait =
              pair.second.account_to_partition_to_resource_map.find(account);
          if (ait == pair.second.account_to_partition_to_resource_map.end())
            return;
          auto pit = ait->second.find(partition);
          if (pit != ait->second.end()) out = pit->second;
        });
    return out;
  }

  static std::optional<MetaResource> AccountQosMeta(const std::string& account,
                                                    const std::string& qos) {
    std::optional<MetaResource> out;
    g_account_meta_container->m_account_meta_map_.if_contains(
        account,
        [&](const std::pair<const std::string, MetaResourceStat>& pair) {
          auto it = pair.second.qos_to_resource_map.find(qos);
          if (it != pair.second.qos_to_resource_map.end()) out = it->second;
        });
    return out;
  }

  static std::optional<MetaResource> GlobalQosMeta(const std::string& qos) {
    std::optional<MetaResource> out;
    g_account_meta_container->m_qos_meta_map_.if_contains(
        qos, [&](const std::pair<const std::string, MetaResource>& pair) {
          out = pair.second;
        });
    return out;
  }

  static void PersistJob(JobInCtld* job, crane::grpc::JobStatus status) {
    job->SetStatus(crane::grpc::Pending);
    std::vector<JobInCtld*> batch{job};
    ASSERT_TRUE(
        g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(batch));
    if (status != crane::grpc::Pending) {
      job->SetStatus(status);
      job->SetStartTime(absl::Now());
      job->SetEndTime(job->StartTime() + job->time_limit);
      ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
          0, job->JobDbId(), job->RuntimeAttr()));
    }
  }

  static void InsertRunningJob(job_id_t id, std::unique_ptr<JobInCtld> job) {
    g_job_scheduler->m_running_job_map_.emplace(id, std::move(job));
  }

  static void InsertPendingJob(job_id_t id, std::unique_ptr<JobInCtld> job) {
    g_job_scheduler->m_pending_job_map_.emplace(id, std::move(job));
  }

  static JobInCtld& RunningJob(job_id_t id) {
    return *g_job_scheduler->m_running_job_map_.at(id);
  }

  std::filesystem::path db_dir_;
};

TEST_F(AccountMetaWallTimeTest,
       UpdateRunningWallTimeTracksIncreaseDecreaseAndRequeue) {
  auto job1 = MakeJob(1, absl::Hours(24 * 5), cpu_t{32}, 1024);
  auto job2 = MakeJob(2, absl::Hours(24 * 5), cpu_t{32}, 1024);

  g_account_meta_container->MallocMetaSubmitResource(*job1, 1);
  g_account_meta_container->UserAddJob(job1->Username(), 1);
  g_account_meta_container->MallocMetaSubmitResource(*job2, 1);
  g_account_meta_container->UserAddJob(job2->Username(), 1);
  ReserveRunning(*job1);

  g_account_meta_container->UpdateRunningWallTime(*job1, absl::Hours(24 * 5),
                                                  absl::Hours(24 * 10));
  job1->SetTimeLimit(absl::Hours(24 * 10));

  for (const auto& entry :
       {UserQosMeta("u1", "normal"), UserPartitionMeta("u1", "acct1", "p1"),
        AccountQosMeta("acct1", "normal"), AccountQosMeta("root", "normal"),
        GlobalQosMeta("normal")}) {
    ASSERT_TRUE(entry.has_value());
    EXPECT_EQ(entry->wall_time, absl::Hours(24 * 10));
    EXPECT_EQ(entry->submit_jobs_count, 2u);
    EXPECT_EQ(entry->jobs_count, 1u);
  }

  g_account_meta_container->UpdateRunningWallTime(*job1, absl::Hours(24 * 10),
                                                  absl::Hours(24 * 7));
  job1->SetTimeLimit(absl::Hours(24 * 7));

  auto updated = UserQosMeta("u1", "normal");
  ASSERT_TRUE(updated.has_value());
  EXPECT_EQ(updated->wall_time, absl::Hours(24 * 7));

  g_account_meta_container->FreeMetaRunningResource(*job1);
  auto after_requeue = UserQosMeta("u1", "normal");
  ASSERT_TRUE(after_requeue.has_value());
  EXPECT_EQ(after_requeue->wall_time, absl::ZeroDuration());
  EXPECT_EQ(after_requeue->jobs_count, 0u);
  EXPECT_EQ(after_requeue->submit_jobs_count, 2u);
  EXPECT_TRUE(after_requeue->resource.IsZero());

  g_account_meta_container->FreeMetaSubmitResource(*job1, 1);
  g_account_meta_container->FreeMetaSubmitResource(*job2, 1);
  EXPECT_FALSE(UserQosMeta("u1", "normal").has_value());
  EXPECT_FALSE(UserPartitionMeta("u1", "acct1", "p1").has_value());
  EXPECT_FALSE(AccountQosMeta("acct1", "normal").has_value());
  auto global_after = GlobalQosMeta("normal");
  ASSERT_TRUE(global_after.has_value());
  EXPECT_TRUE(global_after->IsZero());
}

TEST_F(AccountMetaWallTimeTest,
       UnderflowClampsOnlyOffendingFieldAndPreservesPendingEntries) {
  auto job1 = MakeJob(1, absl::Hours(24 * 5), cpu_t{32}, 1024);
  job1->allocated_res_view.GetGresMap()["gpu"] = GresCount{2, {{"tesla", 2}}};
  auto job2 = MakeJob(2, absl::Hours(24 * 5), cpu_t{16}, 2048);
  job2->allocated_res_view.GetGresMap()["gpu"] = GresCount{1, {{"tesla", 1}}};
  auto job3 = MakeJob(3, absl::Hours(24 * 5), cpu_t{8}, 512);

  for (const JobInCtld* job : {job1.get(), job2.get(), job3.get()}) {
    g_account_meta_container->MallocMetaSubmitResource(*job, 1);
    g_account_meta_container->UserAddJob(job->Username(), 1);
  }
  ReserveRunning(*job1);
  ReserveRunning(*job2);

  job1->SetTimeLimit(absl::Hours(24 * 12));
  g_account_meta_container->FreeMetaRunningResource(*job1);

  auto after_wall_underflow = UserQosMeta("u1", "normal");
  ASSERT_TRUE(after_wall_underflow.has_value());
  EXPECT_EQ(after_wall_underflow->submit_jobs_count, 3u);
  EXPECT_EQ(after_wall_underflow->jobs_count, 1u);
  EXPECT_EQ(after_wall_underflow->wall_time, absl::ZeroDuration());
  EXPECT_EQ(after_wall_underflow->resource.GetCpuCount(), cpu_t{16});
  EXPECT_EQ(after_wall_underflow->resource.GetMemoryBytes(), 2048u);
  EXPECT_EQ(after_wall_underflow->resource.GpuCount(), 1u);
  ASSERT_TRUE(UserPartitionMeta("u1", "acct1", "p1").has_value());
  ASSERT_TRUE(AccountQosMeta("acct1", "normal").has_value());

  job2->allocated_res_view.SetCpuCount(cpu_t{64});
  job2->allocated_res_view.SetMemoryBytes(1024);
  job2->allocated_res_view.SetMemorySwBytes(1024);
  g_account_meta_container->FreeMetaResource(*job2);

  auto after_cpu_underflow = UserQosMeta("u1", "normal");
  ASSERT_TRUE(after_cpu_underflow.has_value());
  EXPECT_EQ(after_cpu_underflow->submit_jobs_count, 2u);
  EXPECT_EQ(after_cpu_underflow->jobs_count, 0u);
  EXPECT_EQ(after_cpu_underflow->wall_time, absl::ZeroDuration());
  EXPECT_EQ(after_cpu_underflow->resource.GetCpuCount(), cpu_t{0});
  EXPECT_EQ(after_cpu_underflow->resource.GetMemoryBytes(), 1024u);
  EXPECT_EQ(after_cpu_underflow->resource.GpuCount(), 0u);
}

TEST_F(AccountMetaWallTimeTest,
       ChangeJobTimeConstraintUpdatesOnlyRunningJobsWallTime) {
  auto running_job = MakeJob(0, absl::Hours(24 * 5), cpu_t{32}, 1024);
  auto pending_job = MakeJob(0, absl::Hours(24 * 5), cpu_t{32}, 1024);
  PersistJob(running_job.get(), crane::grpc::Running);
  PersistJob(pending_job.get(), crane::grpc::Pending);

  const job_id_t running_id = running_job->JobId();
  const job_id_t pending_id = pending_job->JobId();

  g_account_meta_container->MallocMetaSubmitResource(*running_job, 1);
  g_account_meta_container->UserAddJob(running_job->Username(), 1);
  g_account_meta_container->MallocMetaSubmitResource(*pending_job, 1);
  g_account_meta_container->UserAddJob(pending_job->Username(), 1);
  ReserveRunning(*running_job);

  InsertRunningJob(running_id, std::move(running_job));
  InsertPendingJob(pending_id, std::move(pending_job));

  auto err = g_job_scheduler->ChangeJobTimeConstraint(
      running_id, absl::ToInt64Seconds(absl::Hours(24 * 10)), std::nullopt);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS);

  auto after_running_mod = UserQosMeta("u1", "normal");
  ASSERT_TRUE(after_running_mod.has_value());
  EXPECT_EQ(after_running_mod->wall_time, absl::Hours(24 * 10));

  err = g_job_scheduler->ChangeJobTimeConstraint(
      pending_id, absl::ToInt64Seconds(absl::Hours(24 * 10)), std::nullopt);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS);

  auto after_pending_mod = UserQosMeta("u1", "normal");
  ASSERT_TRUE(after_pending_mod.has_value());
  EXPECT_EQ(after_pending_mod->wall_time, absl::Hours(24 * 10));

  g_account_meta_container->FreeMetaRunningResource(RunningJob(running_id));
  auto after_requeue = UserQosMeta("u1", "normal");
  ASSERT_TRUE(after_requeue.has_value());
  EXPECT_EQ(after_requeue->wall_time, absl::ZeroDuration());
  EXPECT_EQ(after_requeue->jobs_count, 0u);
  EXPECT_EQ(after_requeue->submit_jobs_count, 2u);
}

TEST_F(ArrayRequeueCancellationTest,
       CleanJobStatusChangePreservesActualExitTime) {
  ExerciseCleanJobStatusChangePreservesActualExitTime();
}

TEST_F(ArrayRequeueCancellationTest,
       OnlineFinalizationUsesLatestConfirmedStepExit) {
  ExerciseOnlineFinalizationUsesLatestConfirmedStepExit();
}
TEST_F(ArrayRequeueCancellationTest,
       ArrayChildCompletionTriggersOwnDependents) {
  ExerciseArrayChildCompletionTriggersOwnDependents();
}
TEST_F(ArrayRequeueCancellationTest,
       StartedArrayParentImmediatelySatisfiesAfterDependent) {
  ExerciseStartedArrayParentImmediatelySatisfiesAfterDependent();
}
TEST_F(ArrayRequeueCancellationTest, FailedRequeueNotifiesChildDependents) {
  ExerciseFailedRequeueNotifiesChildDependents();
}
TEST_F(ArrayRequeueCancellationTest,
       FinalQueueTerminalChildRecoveryRestoresParentAfter) {
  ExerciseFinalQueueTerminalChildRecoveryRestoresParentAfter(false);
}
TEST_F(ArrayRequeueCancellationTest,
       FinalQueueRecoveryPreservesChildrenOnParentWriteFailure) {
  ExerciseFinalQueueTerminalChildRecoveryRestoresParentAfter(true);
}
TEST_F(ArrayRequeueCancellationTest,
       LaterFailedChildDoesNotOverrideEarlierRunningChildStartTime) {
  ExerciseLaterFailedChildDoesNotOverrideEarlierRunningChildStartTime();
}
TEST_F(ArrayRequeueCancellationTest,
       RecoveredParentPreservesPersistedStartTimeOverLaterChild) {
  ExerciseRecoveredParentPreservesPersistedStartTimeOverLaterChild();
}
TEST_F(ArrayRequeueCancellationTest,
       PendingEstimatedStartTimeIsNotTreatedAsStarted) {
  ExercisePendingEstimatedStartTimeIsNotTreatedAsStarted();
}
TEST_F(ArrayRequeueCancellationTest,
       OnChildStartedRetriesParentPersistenceAfterWriteFailure) {
  ExerciseOnChildStartedRetriesParentPersistenceAfterWriteFailure();
}
TEST_F(ArrayRequeueCancellationTest,
       AllocFailedArrayChildRecoveryDoesNotStartOrRollbackParent) {
  ExerciseAllocFailedArrayChildRecoveryDoesNotStartOrRollbackParent();
}
TEST_F(ArrayRequeueCancellationTest,
       UnstartedConfiguringAndAllocStepFailedChildDoesNotStartParent) {
  ExerciseUnstartedConfiguringAndAllocStepFailedChildDoesNotStartParent();
}
TEST_F(ArrayRequeueCancellationTest,
       FirstChildFinishRetriesParentStartPersistenceBeforeRestart) {
  ExerciseFirstChildFinishRetainsOrRetriesParentStartBeforeRestart(false);
}
TEST_F(ArrayRequeueCancellationTest,
       FirstChildFinishRetainsChildEvidenceWhenParentRetryFails) {
  ExerciseFirstChildFinishRetainsOrRetriesParentStartBeforeRestart(true);
}
TEST_F(ArrayRequeueCancellationTest,
       FirstChildRequeueRetriesParentStartPersistenceBeforeRestart) {
  ExerciseFirstChildRequeuePreservesParentStartBeforeRestart(false);
}
TEST_F(ArrayRequeueCancellationTest,
       FirstChildRequeueBlocksOverwriteWhenParentRetryFails) {
  ExerciseFirstChildRequeuePreservesParentStartBeforeRestart(true);
}
TEST_F(ArrayRequeueCancellationTest,
       RunningQueueArrayChildRequeuePreservesAccountChainAndNodeFilters) {
  ExerciseRunningQueueArrayChildRequeuePreservesParentStartAcrossInit(false);
}
TEST_F(ArrayRequeueCancellationTest,
       RunningQueueArrayChildRequeuePreservesParentStartAcrossInitRetry) {
  ExerciseRunningQueueArrayChildRequeuePreservesParentStartAcrossInit(true);
}
TEST_F(ArrayRequeueCancellationTest,
       RejectedDaemonStepPreservesConfirmedChildStartTime) {
  ExerciseRejectedDaemonStepPreservesConfirmedChildStartTime();
}
TEST_F(ArrayRequeueCancellationTest,
       LastChildFinishRetainsStartWhenParentPersistFails) {
  ExerciseLastChildFinishRetainsStartWhenParentPersistFails();
}
TEST_F(ArrayRequeueCancellationTest,
       FinalQueueRequeuedArrayChildAbortsBeforePurgeOnInsertFailure) {
  ExerciseFinalQueueRequeuedArrayChildAbortsBeforePurgeOnInsertFailure();
}
TEST_F(ArrayRequeueCancellationTest,
       FinalQueueRequeuedArrayChildStaysUnfinishedAndEnforcesRunLimit) {
  ExerciseFinalQueueRequeuedArrayChildStaysUnfinishedAndEnforcesLimit();
}
TEST_F(ArrayRequeueCancellationTest,
       MaxRequeueCountHoldPersistsAcrossDoubleInitAndExplicitRelease) {
  ExerciseMaxRequeueCountHoldPersistsAcrossDoubleInitAndExplicitRelease();
}
TEST_F(ArrayRequeueCancellationTest,
       OrphanAndOutOfRangeRequeuedArrayChildrenAreNotEnqueued) {
  ExerciseOrphanAndOutOfRangeRequeuedArrayChildrenAreNotEnqueued();
}
TEST_F(ArrayRequeueCancellationTest,
       OrdinaryPendingJobWithFutureEstimateFailsRecoveryAtRecoveryTime) {
  ExerciseOrdinaryPendingJobWithFutureEstimateFailsRecoveryAtRecoveryTime();
}

TEST_F(ArrayRequeueCancellationTest,
       ChangeJobExtraAttrsPropagatesToRunningAndRequeuedPendingChildren) {
  ExerciseChangeJobExtraAttrsPropagatesToRunningAndPendingChildren();
}

TEST_F(ArrayRequeueCancellationTest,
       EndHookSentOnArchiveFailureAndRequeueDrop) {
  ExerciseEndHookSentOnArchiveFailureAndRequeueDrop();
}

TEST_F(ArrayRequeueCancellationTest,
       ChangeJobDependencyFiltersStaleEventsAndSettlesStartedAfter) {
  ExerciseChangeJobDependencyStaleEventsAndStartedAfter();
}

TEST_F(ArrayRequeueCancellationTest,
       ChangeJobDependencyEnforcesGuardsAndDbAtomicity) {
  ExerciseChangeJobDependencyGuardsAndDbAtomicity();
}

TEST_F(ArrayRequeueCancellationTest,
       ChangeJobTimeConstraintRejectsCancelledParentWithoutSpinning) {
  ExerciseChangeJobTimeConstraintRejectsCancelledParentWithoutSpinning();
}

class RunningDeadlineUpdateTest : public ::testing::Test {
 protected:
  class FakeCranedService final : public crane::grpc::Craned::Service {
   public:
    grpc::Status ChangeJobTimeConstraint(
        grpc::ServerContext*,
        const crane::grpc::ChangeJobTimeConstraintRequest* request,
        crane::grpc::ChangeJobTimeConstraintReply* reply) override {
      absl::MutexLock lock(&mu_);
      rpc_events_.emplace_back("change_enter");
      requests_.push_back(*request);
      if (fail_next_change_) {
        fail_next_change_ = false;
        reply->set_ok(false);
        return grpc::Status::OK;
      }
      reply->set_ok(true);
      return grpc::Status::OK;
    }

    grpc::Status SuspendJobs(grpc::ServerContext*,
                             const crane::grpc::SuspendJobsRequest* request,
                             crane::grpc::SuspendJobsReply* reply) override {
      absl::MutexLock lock(&mu_);
      rpc_events_.emplace_back("suspend_enter");
      suspend_requests_.push_back(*request);
      if (fail_next_suspend_.has_value()) {
        const CraneErrCode code = *fail_next_suspend_;
        fail_next_suspend_.reset();
        reply->set_ok(false);
        reply->set_code(static_cast<crane::grpc::ErrCode>(code));
        return grpc::Status::OK;
      }
      reply->set_ok(true);
      reply->set_code(static_cast<crane::grpc::ErrCode>(CraneErrCode::SUCCESS));
      return grpc::Status::OK;
    }

    grpc::Status ResumeJobs(grpc::ServerContext*,
                            const crane::grpc::ResumeJobsRequest* request,
                            crane::grpc::ResumeJobsReply* reply) override {
      std::function<void()> hook;
      std::optional<CraneErrCode> fail_code;
      {
        absl::MutexLock lock(&mu_);
        rpc_events_.emplace_back("resume_enter");
        resume_requests_.push_back(*request);
        hook = on_resume_;
        fail_code = fail_next_resume_;
        fail_next_resume_.reset();
      }
      if (hook) hook();
      {
        absl::MutexLock lock(&mu_);
        rpc_events_.emplace_back("resume_exit");
      }
      if (fail_code.has_value()) {
        reply->set_ok(false);
        reply->set_code(static_cast<crane::grpc::ErrCode>(*fail_code));
        return grpc::Status::OK;
      }
      reply->set_ok(true);
      reply->set_code(static_cast<crane::grpc::ErrCode>(CraneErrCode::SUCCESS));
      return grpc::Status::OK;
    }

    void SetOnResume(std::function<void()> fn) {
      absl::MutexLock lock(&mu_);
      on_resume_ = std::move(fn);
    }

    void FailNextChange() {
      absl::MutexLock lock(&mu_);
      fail_next_change_ = true;
    }

    void FailNextSuspend(CraneErrCode code) {
      absl::MutexLock lock(&mu_);
      fail_next_suspend_ = code;
    }

    void FailNextResume(CraneErrCode code) {
      absl::MutexLock lock(&mu_);
      fail_next_resume_ = code;
    }

    std::vector<crane::grpc::ChangeJobTimeConstraintRequest> Requests() const {
      absl::MutexLock lock(&mu_);
      return requests_;
    }

    std::vector<crane::grpc::SuspendJobsRequest> SuspendRequests() const {
      absl::MutexLock lock(&mu_);
      return suspend_requests_;
    }

    std::vector<crane::grpc::ResumeJobsRequest> ResumeRequests() const {
      absl::MutexLock lock(&mu_);
      return resume_requests_;
    }

    std::vector<std::string> RpcEvents() const {
      absl::MutexLock lock(&mu_);
      return rpc_events_;
    }

    void ClearRequests() {
      absl::MutexLock lock(&mu_);
      requests_.clear();
      suspend_requests_.clear();
      resume_requests_.clear();
      rpc_events_.clear();
    }

   private:
    mutable absl::Mutex mu_;
    bool fail_next_change_{false};
    std::optional<CraneErrCode> fail_next_suspend_;
    std::optional<CraneErrCode> fail_next_resume_;
    std::function<void()> on_resume_;
    std::vector<crane::grpc::ChangeJobTimeConstraintRequest> requests_;
    std::vector<crane::grpc::SuspendJobsRequest> suspend_requests_;
    std::vector<crane::grpc::ResumeJobsRequest> resume_requests_;
    std::vector<std::string> rpc_events_;
  };

  void SetUp() override {
    char path[] = "/tmp/crane-running-deadline-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    tmp_dir_ = path;

    old_logger_ = spdlog::default_logger();
    old_debug_level_ = g_config.CraneCtldDebugLevel;
    old_log_to_console_ = g_config.CtldConf.LogToConsole;
    g_config.CraneCtldDebugLevel = "info";
    g_config.CtldConf.LogToConsole = false;
    InitLogger(spdlog::level::info, (tmp_dir_ / "test.log").string(), false,
               1024 * 1024, 1);

    g_embedded_db_client = std::make_unique<RocksDbEmbeddedStore>();
    ASSERT_TRUE(g_embedded_db_client->Init((tmp_dir_ / "jobs").string()));
    g_meta_container = std::make_unique<CranedMetaContainer>();
    g_account_meta_container = std::make_unique<AccountMetaContainer>();
    g_thread_pool = std::make_unique<BS::thread_pool>(2);
    g_job_scheduler = std::make_unique<JobScheduler>();

    const std::string endpoint = "unix:" + (tmp_dir_ / "craned.sock").string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&fake_craned_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    g_craned_keeper = std::make_unique<CranedKeeper>(1);
    auto stub = std::make_shared<CranedStub>(g_craned_keeper.get());
    stub->m_craned_id_ = "n1";
    stub->m_channel_ =
        grpc::CreateChannel(endpoint, grpc::InsecureChannelCredentials());
    stub->m_stub_ = crane::grpc::Craned::NewStub(stub->m_channel_);
    stub->m_disconnected_.store(false, std::memory_order_release);
    stub->m_registered_.store(true, std::memory_order_release);
    {
      util::lock_guard lock(g_craned_keeper->m_connect_craned_mtx_);
      g_craned_keeper->m_connected_craned_id_stub_map_.emplace("n1", stub);
    }
  }

  void TearDown() override {
    if (g_craned_keeper) {
      g_craned_keeper->Shutdown();
      g_craned_keeper.reset();
    }
    if (server_) {
      server_->Shutdown();
      server_.reset();
    }
    g_job_scheduler.reset();
    g_thread_pool.reset();
    g_account_meta_container.reset();
    g_meta_container.reset();
    g_embedded_db_client.reset();
    g_runtime_status.conn_logger.reset();
    spdlog::shutdown();
    spdlog::set_default_logger(std::move(old_logger_));
    g_config.CraneCtldDebugLevel = old_debug_level_;
    g_config.CtldConf.LogToConsole = old_log_to_console_;
    if (!tmp_dir_.empty()) std::filesystem::remove_all(tmp_dir_);
  }

  JobInCtld* InstallRunningJob(absl::Time start_time, int64_t time_limit_sec,
                               std::optional<absl::Time> deadline_time) {
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld submission;
    submission.set_uid(1001);
    submission.set_type(crane::grpc::Batch);
    submission.set_account("acct1");
    submission.set_qos("normal");
    submission.set_partition_name("batch");
    submission.mutable_time_limit()->set_seconds(time_limit_sec);
    if (deadline_time) {
      submission.mutable_deadline_time()->set_seconds(
          absl::ToUnixSeconds(*deadline_time));
    }
    job->SetFieldsByJobToCtld(submission);
    job->SetUsername("u1");
    job->account = "acct1";
    job->account_chain = {"acct1", "root"};
    job->qos = "normal";
    job->partition_id = "batch";
    job->SetStatus(crane::grpc::Running);
    job->SetStartTime(start_time);
    absl::Time end_time = start_time + absl::Seconds(time_limit_sec);
    if (deadline_time) end_time = std::min(end_time, *deadline_time);
    job->SetEndTime(end_time);
    job->SetCranedIds({"n1"});
    job->executing_craned_ids = {"n1"};
    EXPECT_TRUE(
        g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds({job.get()}));
    auto* raw = job.get();
    g_job_scheduler->m_running_job_map_.emplace(raw->JobId(), std::move(job));
    return raw;
  }

  JobInCtld* InstallAllocatedJobOnN1(
      absl::Time start_time, int64_t time_limit_sec,
      std::optional<absl::Time> deadline_time = std::nullopt) {
    JobInCtld* job =
        InstallRunningJob(start_time, time_limit_sec, deadline_time);
    ResourceV3 allocation;
    allocation.AddResourceInNode(
        "n1", g_meta_container->GetCranedMetaPtr("n1")->res_total);
    job->SetAllocatedRes(std::move(allocation));
    return job;
  }

  JobInCtld* ReloadRunningJobFromDb(job_id_t job_id, job_db_id_t job_db_id) {
    crane::grpc::JobInEmbeddedDb persisted;
    EXPECT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, job_db_id, &persisted));
    EXPECT_TRUE(persisted.runtime_attr().has_accumulated_suspended_duration());
    auto reloaded = std::make_unique<JobInCtld>();
    reloaded->SetFieldsByJobToCtld(persisted.job_to_ctld());
    reloaded->SetFieldsByRuntimeAttrOfJob(persisted.runtime_attr());
    reloaded->account_chain = {"acct1", "root"};
    auto* raw = reloaded.get();
    g_job_scheduler->m_running_job_map_[job_id] = std::move(reloaded);
    return raw;
  }

  static std::mutex& StepRuntimeMutex() {
    return g_job_scheduler->m_step_runtime_mtx_;
  }

  static void TrackRunningNodeJob(const CranedId& craned_id, job_id_t job_id) {
    g_job_scheduler->m_node_to_jobs_map_[craned_id].insert(job_id);
  }

  struct ScopedSingleNodeConfig {
    decltype(g_config.Nodes) saved_nodes;
    decltype(g_config.NodeOrder) saved_node_order;
    decltype(g_config.CranedIdByAlias) saved_aliases;
    decltype(g_config.Partitions) saved_parts;
    decltype(g_config.PartitionOrder) saved_part_order;

    explicit ScopedSingleNodeConfig(
        std::optional<bool> freezer_supported = std::nullopt)
        : saved_nodes(std::move(g_config.Nodes)),
          saved_node_order(std::move(g_config.NodeOrder)),
          saved_aliases(std::move(g_config.CranedIdByAlias)),
          saved_parts(std::move(g_config.Partitions)),
          saved_part_order(std::move(g_config.PartitionOrder)) {
      auto node = std::make_shared<Config::Node>();
      node->cpu = 4;
      node->memory_bytes = 8192;
      g_config.Nodes = {{"n1", node}};
      g_config.NodeOrder = {"n1"};
      g_config.CranedIdByAlias = {{"n1", "n1"}};
      g_config.Partitions.clear();
      g_config.Partitions["batch"].nodes.emplace("n1");
      g_config.PartitionOrder = {"batch"};
      g_meta_container->InitFromConfig(g_config);
      crane::grpc::CranedRemoteMeta remote_meta;
      if (freezer_supported.has_value()) {
        remote_meta.set_cgroup_freezer_supported(*freezer_supported);
      }
      g_meta_container->CranedUp("n1", remote_meta);
    }

    ~ScopedSingleNodeConfig() {
      g_config.Nodes = std::move(saved_nodes);
      g_config.NodeOrder = std::move(saved_node_order);
      g_config.CranedIdByAlias = std::move(saved_aliases);
      g_config.Partitions = std::move(saved_parts);
      g_config.PartitionOrder = std::move(saved_part_order);
    }
  };

  std::filesystem::path tmp_dir_;
  std::shared_ptr<spdlog::logger> old_logger_;
  std::string old_debug_level_;
  bool old_log_to_console_{false};
  FakeCranedService fake_craned_;
  std::unique_ptr<grpc::Server> server_;
};

TEST_F(RunningDeadlineUpdateTest,
       RunningTimeConstraintUpdatesKeepTimeLimitAndDeadlineIndependent) {
  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  JobInCtld* job = InstallRunningJob(start, 30, std::nullopt);
  const int64_t new_deadline_sec = absl::ToUnixSeconds(start) + 11;

  // Deadline-only update must not send a truncated time_limit to nodes.
  auto err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, new_deadline_sec);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();
  EXPECT_EQ(job->time_limit, absl::Seconds(30));
  EXPECT_EQ(job->deadline_time, absl::FromUnixSeconds(new_deadline_sec));
  EXPECT_EQ(job->EndTime(), absl::FromUnixSeconds(new_deadline_sec));

  // Extending the deadline within the original 30s limit keeps time_limit.
  const int64_t extended_deadline_sec = absl::ToUnixSeconds(start) + 22;
  err = g_job_scheduler->ChangeJobTimeConstraint(job->JobId(), std::nullopt,
                                                 extended_deadline_sec);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();
  EXPECT_EQ(job->EndTime(), absl::FromUnixSeconds(extended_deadline_sec));

  // Time-limit-only update with a tighter deadline must send the full limit.
  err =
      g_job_scheduler->ChangeJobTimeConstraint(job->JobId(), 60, std::nullopt);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();
  EXPECT_EQ(job->time_limit, absl::Seconds(60));
  EXPECT_EQ(job->deadline_time, absl::FromUnixSeconds(extended_deadline_sec));
  EXPECT_EQ(job->EndTime(), absl::FromUnixSeconds(extended_deadline_sec));

  const auto requests = fake_craned_.Requests();
  ASSERT_EQ(requests.size(), 3U);
  EXPECT_FALSE(requests[0].has_time_limit_seconds());
  ASSERT_TRUE(requests[0].has_deadline_time());
  EXPECT_EQ(requests[0].deadline_time(), new_deadline_sec);

  EXPECT_FALSE(requests[1].has_time_limit_seconds());
  ASSERT_TRUE(requests[1].has_deadline_time());
  EXPECT_EQ(requests[1].deadline_time(), extended_deadline_sec);

  ASSERT_TRUE(requests[2].has_time_limit_seconds());
  EXPECT_EQ(requests[2].time_limit_seconds(), 60);
  EXPECT_FALSE(requests[2].has_deadline_time());
}

TEST_F(RunningDeadlineUpdateTest,
       ExtendingDeadlineAfterResumePreservesSuspendedDurationAndChecksResv) {
  ScopedSingleNodeConfig single_node;

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  const absl::Time initial_deadline = start + absl::Seconds(20);
  JobInCtld* job = InstallAllocatedJobOnN1(start, 30, initial_deadline);
  job->SetStatus(crane::grpc::Suspended);
  job->SetSuspendTime(absl::Now() - absl::Seconds(8));

  // Exercise the production resume entry point so
  // accumulated_suspended_duration is written through the real resume path
  // rather than seeded directly.
  const auto resume_results =
      g_job_scheduler->ResumeSuspendedJobs({job->JobId()});
  ASSERT_EQ(resume_results.size(), 1U);
  ASSERT_EQ(resume_results[0].code(), CraneErrCode::SUCCESS)
      << resume_results[0].DebugString();
  EXPECT_GE(job->AccumulatedSuspendedDuration(), absl::Seconds(8));
  EXPECT_LE(job->AccumulatedSuspendedDuration(), absl::Seconds(10));
  const absl::Duration suspended = job->AccumulatedSuspendedDuration();
  // Resume no longer sends a second ChangeJobTimeConstraint RPC.
  EXPECT_TRUE(fake_craned_.Requests().empty());
  fake_craned_.ClearRequests();

  // Verify RuntimeAttr round-trip preserves accumulated_suspended_duration and
  // arms full constraint resync for recovered running jobs.
  JobInCtld recovered;
  recovered.SetFieldsByJobToCtld(job->JobToCtld());
  recovered.SetFieldsByRuntimeAttrOfJob(job->RuntimeAttr());
  EXPECT_EQ(recovered.AccumulatedSuspendedDuration(), suspended);
  EXPECT_TRUE(recovered.NeedsLegacyTimeConstraintResync());

  // Place a future reservation on n1 starting at start + 35s (after
  // un-suspended start + 30s, but before the node's resumed time_limit endpoint
  // start + 30s + suspended).
  ResvMeta resv;
  resv.name = "future-resv";
  resv.creation_order = 1;
  resv.start_time = start + absl::Seconds(35);
  resv.end_time = start + absl::Seconds(60);
  resv.flex = false;
  resv.craned_ids.insert("n1");
  {
    auto n = g_meta_container->GetCranedMetaPtr("n1");
    resv.res_total.AddResourceInNode("n1", n->res_total);
    n->resv_in_node_map.emplace(resv.name,
                                std::make_pair(resv.start_time, resv.end_time));
  }
  resv.res_avail = resv.res_total;
  g_meta_container->GetResvMetaMapExclusivePtr()->emplace(resv.name,
                                                          std::move(resv));

  // Extending deadline to start + 50s would let the node run until
  // start + 30s + suspended, overlapping future-resv at start + 35s; reject.
  auto err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, absl::ToUnixSeconds(start) + 50);
  EXPECT_NE(err.code(), CraneErrCode::SUCCESS);
  EXPECT_EQ(job->EndTime(), initial_deadline);
  EXPECT_TRUE(fake_craned_.Requests().empty());

  // Removing the reservation allows extending deadline to start + 50s, and
  // controller EndTime aligns with the node's resumed target.
  g_meta_container->GetResvMetaMapExclusivePtr()->erase("future-resv");
  g_meta_container->GetCranedMetaPtr("n1")->resv_in_node_map.erase(
      "future-resv");

  err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, absl::ToUnixSeconds(start) + 50);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();
  EXPECT_EQ(job->EndTime(), absl::FromUnixSeconds(absl::ToUnixSeconds(
                                start + absl::Seconds(30) + suspended)));

  const auto requests = fake_craned_.Requests();
  ASSERT_EQ(requests.size(), 1U);
  EXPECT_FALSE(requests[0].has_time_limit_seconds());
  ASSERT_TRUE(requests[0].has_deadline_time());
  EXPECT_EQ(requests[0].deadline_time(), absl::ToUnixSeconds(start) + 50);
}

TEST_F(RunningDeadlineUpdateTest,
       LegacyRecoveredJobPersistsInferredSuspensionAndResyncsConstraints) {
  ScopedSingleNodeConfig single_node;

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));

  // Build a legacy persisted RuntimeAttr without accumulated_suspended_duration
  // representing a 30s job with 8s already suspended (end_time = start + 38s).
  JobInCtld* job = InstallAllocatedJobOnN1(start, 30, std::nullopt);
  crane::grpc::RuntimeAttrOfJob legacy_attr = job->RuntimeAttr();
  legacy_attr.mutable_end_time()->set_seconds(absl::ToUnixSeconds(start) + 38);
  legacy_attr.clear_accumulated_suspended_duration();
  job->executing_craned_ids.clear();
  job->SetFieldsByRuntimeAttrOfJob(legacy_attr);
  job->executing_craned_ids = {"n1"};
  ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
      0, job->JobDbId(), job->RuntimeAttr()));
  EXPECT_EQ(job->AccumulatedSuspendedDuration(), absl::Seconds(8));
  EXPECT_TRUE(job->NeedsLegacyTimeConstraintResync());

  // 1. First post-upgrade edit shortens deadline to start + 20s. Even when
  //    node RPC fails on the first attempt, inferred suspension (8s) is
  //    persisted before the clipped end_time write, and legacy resync stays
  //    armed until a node synchronization succeeds.
  fake_craned_.FailNextChange();
  auto err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, absl::ToUnixSeconds(start) + 20);
  EXPECT_NE(err.code(), CraneErrCode::SUCCESS);
  EXPECT_EQ(job->EndTime(), start + absl::Seconds(20));
  EXPECT_TRUE(job->NeedsLegacyTimeConstraintResync());
  {
    const auto failed_reqs = fake_craned_.Requests();
    ASSERT_FALSE(failed_reqs.empty());
    ASSERT_TRUE(failed_reqs.front().has_time_limit_seconds());
    EXPECT_EQ(failed_reqs.front().time_limit_seconds(), 30);
    fake_craned_.ClearRequests();
  }

  crane::grpc::JobInEmbeddedDb persisted;
  ASSERT_TRUE(
      g_embedded_db_client->FetchJobDataInDb(0, job->JobDbId(), &persisted));
  ASSERT_TRUE(persisted.runtime_attr().has_accumulated_suspended_duration());
  EXPECT_EQ(persisted.runtime_attr().accumulated_suspended_duration().seconds(),
            8);
  EXPECT_EQ(persisted.runtime_attr().end_time().seconds(),
            absl::ToUnixSeconds(start) + 20);

  // 2. Retrying a deadline-only extension to start + 25s succeeds and resends
  //    both the unclipped time_limit (30 + 8 = 38s) and the new deadline so a
  //    legacy supervisor does not keep an old clipped node limit.
  err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, absl::ToUnixSeconds(start) + 25);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();
  EXPECT_FALSE(job->NeedsLegacyTimeConstraintResync());

  // 3. A subsequent deadline-only edit to start + 28s omits time_limit_seconds.
  err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, absl::ToUnixSeconds(start) + 28);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();

  const auto requests = fake_craned_.Requests();
  ASSERT_EQ(requests.size(), 2U);
  // First successful sync after recovery carries both raw time_limit=30 and
  // deadline (supervisors track pure active runtime locally).
  ASSERT_TRUE(requests[0].has_time_limit_seconds());
  EXPECT_EQ(requests[0].time_limit_seconds(), 30);
  ASSERT_TRUE(requests[0].has_deadline_time());
  EXPECT_EQ(requests[0].deadline_time(), absl::ToUnixSeconds(start) + 25);
  // Subsequent deadline-only edit omits time_limit_seconds.
  EXPECT_FALSE(requests[1].has_time_limit_seconds());
  ASSERT_TRUE(requests[1].has_deadline_time());
  EXPECT_EQ(requests[1].deadline_time(), absl::ToUnixSeconds(start) + 28);

  // 4. Extending deadline to start + 50s after the earlier clipped write must
  //    still preserve the 8s suspension and reject overlap with a reservation
  //    at start + 35s.
  ResvMeta resv;
  resv.name = "future-resv-legacy";
  resv.creation_order = 2;
  resv.start_time = start + absl::Seconds(35);
  resv.end_time = start + absl::Seconds(60);
  resv.flex = false;
  resv.craned_ids.insert("n1");
  {
    auto n = g_meta_container->GetCranedMetaPtr("n1");
    resv.res_total.AddResourceInNode("n1", n->res_total);
    n->resv_in_node_map.emplace(resv.name,
                                std::make_pair(resv.start_time, resv.end_time));
  }
  resv.res_avail = resv.res_total;
  g_meta_container->GetResvMetaMapExclusivePtr()->emplace(resv.name,
                                                          std::move(resv));

  err = g_job_scheduler->ChangeJobTimeConstraint(
      job->JobId(), std::nullopt, absl::ToUnixSeconds(start) + 50);
  EXPECT_NE(err.code(), CraneErrCode::SUCCESS);
}

TEST_F(RunningDeadlineUpdateTest,
       ResendsUnacknowledgedTimeLimitOnSubsequentDeadlineEdit) {
  const absl::Time start = absl::Now() - absl::Seconds(5);
  JobInCtld* job = InstallRunningJob(start, 30, std::nullopt);
  const job_id_t job_id = job->JobId();
  const job_db_id_t job_db_id = job->JobDbId();
  EXPECT_FALSE(job->NeedsLegacyTimeConstraintResync());

  // 1. Time-limit increase commits on the controller, but the node RPC fails.
  fake_craned_.FailNextChange();
  auto err = g_job_scheduler->ChangeJobTimeConstraint(job_id, 60, std::nullopt);
  EXPECT_NE(err.code(), CraneErrCode::SUCCESS);
  EXPECT_EQ(job->time_limit, absl::Seconds(60));
  EXPECT_TRUE(job->NeedsLegacyTimeConstraintResync());
  fake_craned_.ClearRequests();

  // 2. Simulate a cranectld restart by reloading the job from its persisted
  //    checkpoint before the next edit. Even though the checkpoint already
  //    carries accumulated_suspended_duration, recovery must keep the running
  //    job armed for a full sync so the unacknowledged 60s limit is not lost.
  job = ReloadRunningJobFromDb(job_id, job_db_id);
  ASSERT_EQ(job->time_limit, absl::Seconds(60));
  EXPECT_TRUE(job->NeedsLegacyTimeConstraintResync());

  // 3. A subsequent deadline-only edit resends both the unacknowledged 60s
  //    time limit and the new deadline, then clears pending resync on success.
  err = g_job_scheduler->ChangeJobTimeConstraint(
      job_id, std::nullopt, absl::ToUnixSeconds(start) + 50);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();
  EXPECT_FALSE(job->NeedsLegacyTimeConstraintResync());

  // 4. Once acknowledged, a later deadline-only edit omits time_limit_seconds.
  err = g_job_scheduler->ChangeJobTimeConstraint(
      job_id, std::nullopt, absl::ToUnixSeconds(start) + 55);
  ASSERT_EQ(err.code(), CraneErrCode::SUCCESS) << err.DebugString();

  const auto requests = fake_craned_.Requests();
  ASSERT_EQ(requests.size(), 2U);
  ASSERT_TRUE(requests[0].has_time_limit_seconds());
  EXPECT_EQ(requests[0].time_limit_seconds(), 60);
  ASSERT_TRUE(requests[0].has_deadline_time());
  EXPECT_EQ(requests[0].deadline_time(), absl::ToUnixSeconds(start) + 50);
  EXPECT_FALSE(requests[1].has_time_limit_seconds());
  ASSERT_TRUE(requests[1].has_deadline_time());
  EXPECT_EQ(requests[1].deadline_time(), absl::ToUnixSeconds(start) + 55);
}

TEST(AccountEntityNameValidationTest, AcceptsAlnumUnderscoreAndRejectsDash) {
  EXPECT_TRUE(IsValidEntityName("teama"));
  EXPECT_TRUE(IsValidEntityName("team_a_1"));
  EXPECT_TRUE(IsValidEntityName("0team"));
  EXPECT_TRUE(IsValidEntityName("xscow_" + std::string(32, 'a')));
  EXPECT_TRUE(IsValidEntityName(std::string(255, 'a')));

  EXPECT_FALSE(IsValidEntityName(""));
  EXPECT_FALSE(IsValidEntityName("ALL"));
  EXPECT_FALSE(IsValidEntityName("teama-a"));
  EXPECT_FALSE(IsValidEntityName("zzdash1-zzz"));
  EXPECT_FALSE(IsValidEntityName("_leading"));
  EXPECT_FALSE(IsValidEntityName("-leading"));
  EXPECT_FALSE(IsValidEntityName("name with space"));
  EXPECT_FALSE(IsValidEntityName(std::string(256, 'a')));
}

TEST(ResourceViewParseTest, RejectsNegativeAndNonFiniteCpuValues) {
  ResourceView view;
  EXPECT_FALSE(util::ConvertStringToResourceView("cpu:-1", &view));
  EXPECT_FALSE(util::ConvertStringToResourceView("cpu:-0.5", &view));
  EXPECT_FALSE(util::ConvertStringToResourceView("cpu:-0.0", &view));
  EXPECT_FALSE(util::ConvertStringToResourceView("cpu:nan", &view));
  EXPECT_FALSE(util::ConvertStringToResourceView("cpu:inf", &view));
  EXPECT_FALSE(util::ConvertStringToResourceView("cpu:-inf", &view));
  EXPECT_TRUE(util::ConvertStringToResourceView("cpu:+0.0", &view));
  EXPECT_DOUBLE_EQ(view.CpuCountDouble(), 0.0);
  EXPECT_TRUE(util::ConvertStringToResourceView("cpu:2", &view));
  EXPECT_DOUBLE_EQ(view.CpuCountDouble(), 2.0);
}

TEST_F(AccountMetaWallTimeTest,
       RequeueJobRejectsContainerAndNonBatchWithoutMutating) {
  const bool old_default = g_config.CtldConf.JobRequeue;
  g_config.CtldConf.JobRequeue = true;
  auto restore =
      absl::MakeCleanup([&] { g_config.CtldConf.JobRequeue = old_default; });

  auto make_running = [&](job_id_t id, crane::grpc::JobType type,
                          crane::grpc::JobStatus status, bool requeue_if_failed,
                          bool no_requeue) {
    crane::grpc::JobToCtld req;
    req.set_type(type);
    req.set_uid(1001);
    req.set_requeue_if_failed(requeue_if_failed);
    req.set_no_requeue(no_requeue);
    auto job = std::make_unique<JobInCtld>();
    job->SetFieldsByJobToCtld(req);
    job->SetJobId(id);
    job->SetStatus(status);
    auto primary = std::make_unique<CommonStepInCtld>();
    primary->job = job.get();
    primary->job_id = id;
    primary->type = type;
    primary->SetStepType(crane::grpc::PRIMARY);
    primary->SetStepId(kPrimaryStepId);
    primary->SetStatus(status);
    job->SetPrimaryStep(std::move(primary));
    JobInCtld* raw = job.get();
    InsertRunningJob(id, std::move(job));
    return raw;
  };

  JobInCtld* running_container = make_running(
      101, crane::grpc::Container, crane::grpc::Running, false, false);
  JobInCtld* configuring_container = make_running(
      102, crane::grpc::Container, crane::grpc::Configuring, true, true);
  JobInCtld* interactive_job = make_running(103, crane::grpc::Interactive,
                                            crane::grpc::Running, true, false);
  JobInCtld* invalid_type_job =
      make_running(104, static_cast<crane::grpc::JobType>(99),
                   crane::grpc::Running, true, false);

  crane::grpc::RequeueJobRequest request;
  request.set_operator_uid(1001);
  request.add_job_ids(101);
  request.add_job_ids(102);
  request.add_job_ids(103);
  request.add_job_ids(104);

  auto reply = g_job_scheduler->RequeueJob(request);
  EXPECT_TRUE(reply.requeued_jobs().empty());
  ASSERT_EQ(reply.not_requeued_jobs_size(), 4);
  EXPECT_EQ(reply.not_requeued_jobs().at(101),
            "Container jobs cannot be requeued");
  EXPECT_EQ(reply.not_requeued_jobs().at(102),
            "Container jobs cannot be requeued");
  EXPECT_EQ(reply.not_requeued_jobs().at(103),
            "Interactive jobs cannot be requeued");
  EXPECT_EQ(reply.not_requeued_jobs().at(104),
            "Only batch jobs can be requeued");

  for (JobInCtld* job : {running_container, configuring_container,
                         interactive_job, invalid_type_job}) {
    EXPECT_FALSE(job->RequeueRequested());
    EXPECT_FALSE(job->CancelRequested());
    ASSERT_NE(job->PrimaryStep(), nullptr);
  }
  EXPECT_EQ(running_container->Status(), crane::grpc::Running);
  EXPECT_EQ(running_container->PrimaryStep()->Status(), crane::grpc::Running);
  EXPECT_EQ(configuring_container->Status(), crane::grpc::Configuring);
  EXPECT_EQ(configuring_container->PrimaryStep()->Status(),
            crane::grpc::Configuring);
}

TEST_F(RunningDeadlineUpdateTest,
       SuspendRejectsContainerJobAndUnsupportedFreezerNode) {
  ScopedSingleNodeConfig single_node(/*freezer_supported=*/false);

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  JobInCtld* job = InstallAllocatedJobOnN1(start, 60);

  // Node explicitly reporting no freezer support must reject before DB commit.
  auto res = g_job_scheduler->SuspendRunningJobs({job->JobId()});
  ASSERT_EQ(res.size(), 1U);
  EXPECT_EQ(res[0], CraneErrCode::ERR_CGROUP);
  EXPECT_EQ(job->Status(), crane::grpc::Running);

  // Container jobs must be rejected on both Suspend and Resume.
  g_meta_container->CranedDown("n1");
  crane::grpc::CranedRemoteMeta freezer_meta;
  freezer_meta.set_cgroup_freezer_supported(true);
  g_meta_container->CranedUp("n1", freezer_meta);
  job->type = crane::grpc::Container;
  res = g_job_scheduler->SuspendRunningJobs({job->JobId()});
  ASSERT_EQ(res.size(), 1U);
  EXPECT_EQ(res[0], CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(job->Status(), crane::grpc::Running);

  job->SetStatus(crane::grpc::Suspended);
  auto resume_res = g_job_scheduler->ResumeSuspendedJobs({job->JobId()});
  ASSERT_EQ(resume_res.size(), 1U);
  EXPECT_EQ(resume_res[0].code(), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(job->Status(), crane::grpc::Suspended);
}

TEST_F(RunningDeadlineUpdateTest,
       ConcurrentResumeAndSuspendSerializePerJobControlOpMutex) {
  ScopedSingleNodeConfig single_node;

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  JobInCtld* job = InstallAllocatedJobOnN1(start, 30);
  job->SetStatus(crane::grpc::Suspended);
  job->SetSuspendTime(absl::Now() - absl::Seconds(10));

  std::promise<void> resume_in_rpc;
  auto resume_in_rpc_fut = resume_in_rpc.get_future();
  std::promise<void> release_resume_rpc;
  auto release_resume_rpc_fut = release_resume_rpc.get_future().share();
  std::atomic<bool> resume_released{false};
  std::atomic<bool> resume_rpc_finished{false};
  fake_craned_.SetOnResume([&] {
    resume_in_rpc.set_value();
    (void)release_resume_rpc_fut.wait_for(std::chrono::seconds(5));
    resume_rpc_finished.store(true, std::memory_order_release);
  });

  const job_id_t job_id = job->JobId();
  std::promise<void> suspend_entered;
  auto suspend_entered_fut = suspend_entered.get_future();
  std::atomic<bool> suspend_done{false};
  std::thread resume_thr;
  std::thread suspend_thr;
  absl::Cleanup join_threads = [&] {
    fake_craned_.SetOnResume(nullptr);
    if (!resume_released.exchange(true)) {
      release_resume_rpc.set_value();
    }
    if (resume_thr.joinable()) resume_thr.join();
    if (suspend_thr.joinable()) suspend_thr.join();
  };

  resume_thr = std::thread([&] {
    auto res = g_job_scheduler->ResumeSuspendedJobs({job_id});
    ASSERT_EQ(res.size(), 1U);
    EXPECT_EQ(res[0].code(), CraneErrCode::SUCCESS);
  });

  ASSERT_EQ(resume_in_rpc_fut.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  auto op_mtx = job->ControlOpMutex();
  ASSERT_NE(op_mtx, nullptr);
  const bool unexpectedly_locked = op_mtx->try_lock();
  if (unexpectedly_locked) op_mtx->unlock();
  EXPECT_FALSE(unexpectedly_locked);

  suspend_thr = std::thread([&] {
    suspend_entered.set_value();
    auto res = g_job_scheduler->SuspendRunningJobs({job_id});
    ASSERT_EQ(res.size(), 1U);
    EXPECT_EQ(res[0], CraneErrCode::SUCCESS);
    EXPECT_TRUE(resume_rpc_finished.load(std::memory_order_acquire));
    suspend_done.store(true, std::memory_order_release);
  });

  ASSERT_EQ(suspend_entered_fut.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_TRUE(fake_craned_.SuspendRequests().empty());

  if (!resume_released.exchange(true)) {
    release_resume_rpc.set_value();
  }
  resume_thr.join();
  suspend_thr.join();
  EXPECT_TRUE(suspend_done.load(std::memory_order_acquire));
  EXPECT_EQ(job->Status(), crane::grpc::Suspended);
  EXPECT_EQ(fake_craned_.ResumeRequests().size(), 1U);
  EXPECT_EQ(fake_craned_.SuspendRequests().size(), 1U);
}

TEST_F(RunningDeadlineUpdateTest,
       RequeueJobSerializesWithRuntimePersistenceMutex) {
  const bool old_requeue_conf = g_config.CtldConf.JobRequeue;
  g_config.CtldConf.JobRequeue = true;
  absl::Cleanup restore_conf = [&] {
    g_config.CtldConf.JobRequeue = old_requeue_conf;
  };

  struct InterceptingStore final : public RocksDbEmbeddedStore {
    std::atomic<bool> armed{false};
    job_db_id_t target_id{0};
    std::promise<void> entered_write;
    std::promise<void> release_write;
    std::shared_future<void> release_write_fut{
        release_write.get_future().share()};
    std::atomic<bool> hooked{false};

    bool UpdateRuntimeAttrOfJob(
        rocks_txn_id_t txn_id, db_id_t db_id,
        const crane::grpc::RuntimeAttrOfJob& attr) override {
      if (armed.load(std::memory_order_acquire) && db_id == target_id &&
          !hooked.exchange(true, std::memory_order_acq_rel)) {
        entered_write.set_value();
        release_write_fut.wait();
      }
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfJob(txn_id, db_id, attr);
    }
  };

  auto store = std::make_unique<InterceptingStore>();
  auto* raw_store = store.get();
  ASSERT_TRUE(store->Init((tmp_dir_ / "jobs-requeue-sync").string()));
  g_embedded_db_client = std::move(store);

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  JobInCtld* job = InstallRunningJob(start, 60, std::nullopt);
  const job_id_t job_id = job->JobId();
  const job_db_id_t job_db_id = job->JobDbId();
  raw_store->target_id = job_db_id;
  raw_store->armed.store(true, std::memory_order_release);

  auto entered_fut = raw_store->entered_write.get_future();
  std::atomic<bool> write_released{false};
  std::thread requeue_thr;
  absl::Cleanup cleanup = [&] {
    if (!write_released.exchange(true, std::memory_order_acq_rel)) {
      raw_store->release_write.set_value();
    }
    if (requeue_thr.joinable()) requeue_thr.join();
  };

  requeue_thr = std::thread([&] {
    crane::grpc::RequeueJobRequest req;
    req.set_operator_uid(0);
    req.add_job_ids(job_id);
    const auto reply = g_job_scheduler->RequeueJob(req);
    EXPECT_EQ(reply.requeued_jobs_size(), 1);
  });

  // Pause RequeueJob inside its UpdateRuntimeAttrOfJob DB write and verify from
  // another thread that m_step_runtime_mtx_ is held across the persistence
  // call, preventing concurrent CleanJobStatusChangeQueueCb_ writes from
  // interleaving or overwriting requeue_requested.
  ASSERT_EQ(entered_fut.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  {
    std::unique_lock<std::mutex> try_persist(StepRuntimeMutex(),
                                             std::try_to_lock);
    EXPECT_FALSE(try_persist.owns_lock());
  }

  if (!write_released.exchange(true, std::memory_order_acq_rel)) {
    raw_store->release_write.set_value();
  }
  requeue_thr.join();

  {
    std::unique_lock<std::mutex> after_persist(StepRuntimeMutex(),
                                               std::try_to_lock);
    EXPECT_TRUE(after_persist.owns_lock());
  }

  crane::grpc::JobInEmbeddedDb persisted;
  ASSERT_TRUE(g_embedded_db_client->FetchJobDataInDb(0, job_db_id, &persisted));
  EXPECT_TRUE(persisted.runtime_attr().requeue_requested());
}

TEST_F(RunningDeadlineUpdateTest,
       SuspendAndResumeSurfaceNodeFreezerFailureAndAllowIdempotentRetry) {
  ScopedSingleNodeConfig single_node(/*freezer_supported=*/true);

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()) - 10);
  JobInCtld* job = InstallAllocatedJobOnN1(start, 60);
  const job_id_t job_id = job->JobId();
  auto daemon = std::make_unique<DaemonStepInCtld>();
  daemon->InitFromJob(*job);
  daemon->SetStepId(kDaemonStepId);
  daemon->SetExecutionNodes({"n1"});
  daemon->SetRunningNodes({"n1"});
  daemon->SetStatus(crane::grpc::Running);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
  job->SetDaemonStep(std::move(daemon));

  auto primary = std::make_unique<CommonStepInCtld>();
  primary->InitPrimaryStepFromJob(*job);
  primary->SetStepId(kPrimaryStepId);
  primary->SetExecutionNodes({"n1"});
  primary->SetRunningNodes({"n1"});
  primary->SetStatus(crane::grpc::Running);
  ASSERT_TRUE(g_embedded_db_client->AppendSteps({primary.get()}));
  job->SetPrimaryStep(std::move(primary));
  TrackRunningNodeJob("n1", job_id);

  // 1. Node freezer failure on SuspendJobs surfaces ERR_CGROUP while preserving
  //    forward-committed Suspended state; retry converges without resetting
  //    SuspendTime; subsequent duplicate suspend rejects with
  //    ERR_INVALID_PARAM.
  fake_craned_.FailNextSuspend(CraneErrCode::ERR_CGROUP);
  auto s1 = g_job_scheduler->SuspendRunningJobs({job_id});
  ASSERT_EQ(s1.size(), 1U);
  EXPECT_EQ(s1[0], CraneErrCode::ERR_CGROUP);
  EXPECT_EQ(job->Status(), crane::grpc::Suspended);
  EXPECT_TRUE(job->IsControlBroadcastIncomplete());
  {
    crane::grpc::ConfigureCranedRequest cfg_req;
    g_job_scheduler->QueryRnJobOnCtldForNodeConfig("n1", &cfg_req);
    ASSERT_TRUE(cfg_req.job_steps().contains(job_id));
    EXPECT_TRUE(cfg_req.job_steps().at(job_id).job_suspended());
  }

  const absl::Time seeded_suspend_at = absl::Now() - absl::Seconds(7);
  job->SetSuspendTime(seeded_suspend_at);

  auto s2 = g_job_scheduler->SuspendRunningJobs({job_id});
  ASSERT_EQ(s2.size(), 1U);
  EXPECT_EQ(s2[0], CraneErrCode::SUCCESS);
  EXPECT_EQ(job->Status(), crane::grpc::Suspended);
  EXPECT_FALSE(job->IsControlBroadcastIncomplete());
  EXPECT_EQ(job->SuspendTime(), seeded_suspend_at);

  auto s3 = g_job_scheduler->SuspendRunningJobs({job_id});
  ASSERT_EQ(s3.size(), 1U);
  EXPECT_EQ(s3[0], CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(fake_craned_.SuspendRequests().size(), 2U);

  // 2. Node thaw failure on ResumeJobs surfaces ERR_CGROUP while preserving
  //    forward-committed Running state; retry converges without double-counting
  //    AccumulatedSuspendedDuration, and subsequent duplicate resume rejects
  //    with ERR_INVALID_PARAM.
  fake_craned_.FailNextResume(CraneErrCode::ERR_CGROUP);
  auto r1 = g_job_scheduler->ResumeSuspendedJobs({job_id});
  ASSERT_EQ(r1.size(), 1U);
  EXPECT_EQ(r1[0].code(), CraneErrCode::ERR_CGROUP);
  EXPECT_EQ(job->Status(), crane::grpc::Running);
  EXPECT_TRUE(job->IsControlBroadcastIncomplete());
  const absl::Duration committed_susp = job->AccumulatedSuspendedDuration();
  EXPECT_GE(committed_susp, absl::Seconds(7));
  {
    crane::grpc::ConfigureCranedRequest cfg_req;
    g_job_scheduler->QueryRnJobOnCtldForNodeConfig("n1", &cfg_req);
    ASSERT_TRUE(cfg_req.job_steps().contains(job_id));
    const auto& js = cfg_req.job_steps().at(job_id);
    EXPECT_FALSE(js.job_suspended());
    ASSERT_TRUE(js.steps().contains(kPrimaryStepId));
    EXPECT_EQ(js.steps().at(kPrimaryStepId).time_limit().seconds(), 60);
  }
  EXPECT_EQ(fake_craned_.ResumeRequests().size(), 1U);

  auto r2 = g_job_scheduler->ResumeSuspendedJobs({job_id});
  ASSERT_EQ(r2.size(), 1U);
  EXPECT_EQ(r2[0].code(), CraneErrCode::SUCCESS);
  EXPECT_EQ(job->Status(), crane::grpc::Running);
  EXPECT_FALSE(job->IsControlBroadcastIncomplete());
  EXPECT_EQ(job->AccumulatedSuspendedDuration(), committed_susp);

  auto r3 = g_job_scheduler->ResumeSuspendedJobs({job_id});
  ASSERT_EQ(r3.size(), 1U);
  EXPECT_EQ(r3[0].code(), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(fake_craned_.ResumeRequests().size(), 2U);
}

class ReservationUpdateTest : public ::testing::Test {
 protected:
  class RequeueStore : public RocksDbEmbeddedStore {
   public:
    std::function<void()> on_reset;
    bool ResetJobStepIdCounter(job_id_t id) override {
      if (auto callback = std::exchange(on_reset, nullptr)) callback();
      return RocksDbEmbeddedStore::ResetJobStepIdCounter(id);
    }
  };

  void SetUp() override {
    m_saved_config_ = std::exchange(g_config, Config{});
    g_config.CtldConf.SchedulerRpcThreadPoolSize = 1;
    g_config.CraneCtldDebugLevel = "off";
    for (const std::string id : {"n1", "n2", "n3"}) {
      auto node = std::make_shared<Config::Node>();
      node->node_hostname = id;
      node->cpu = id == "n2" ? 8 : 4;
      node->memory_bytes = 8ULL << 30;
      g_config.Nodes.emplace(id, node);
      g_config.NodeOrder.push_back(id);
      g_config.CranedIdByAlias.emplace(id, id);
      auto& part = g_config.Partitions[id == "n3" ? "other" : "batch"];
      part.nodes.insert(id);
      part.priority = 1;
      part.default_mem_per_cpu = 1ULL << 20;
      part.max_mem_per_cpu = 1ULL << 30;
    }
    g_config.CranedIdByAlias["alias2"] = "n2";
    g_config.PartitionOrder = {"batch", "other"};
    g_meta_container = std::make_unique<CranedMetaContainer>();
    g_meta_container->InitFromConfig(g_config);
    g_ctld_server = std::make_unique<CtldServer>();
    g_craned_keeper = std::make_unique<CranedKeeper>(1);
    g_license_manager = std::make_unique<LicenseManager>();
    g_db_client = TakeSharedTestMongodbClient();
    static_cast<SharedTestMongodbClient*>(g_db_client.get())
        ->SetOverrides(TestMongodbOverrides{
            .username = PasswordEntry(::getuid()).Username(),
            .uid = ::getuid(),
            .partition = "batch",
            .archive_live_inserts = true,
        });
    g_account_manager = std::make_unique<AccountManager>();
    g_account_meta_container = std::make_unique<AccountMetaContainer>();
    g_thread_pool = std::make_unique<BS::thread_pool>(2);
    char path[] = "/tmp/crane-reservation-update-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    m_db_dir_ = path;
    g_embedded_db_client = std::make_unique<RequeueStore>();
    ASSERT_TRUE(g_embedded_db_client->Init((m_db_dir_ / "jobs").string()));
    m_now_ = absl::ToUnixSeconds(absl::Now());
  }

  void TearDown() override {
    if (g_job_scheduler) g_job_scheduler->Shutdown();
    g_job_scheduler.reset();
    if (g_craned_keeper) g_craned_keeper->Shutdown();
    g_craned_keeper.reset();
    g_thread_pool.reset();
    g_ctld_server.reset();
    spdlog::drop("conn");
    g_runtime_status.conn_logger.reset();
    g_license_manager.reset();
    g_account_manager.reset();
    g_account_meta_container.reset();
    g_meta_container.reset();
    ReturnSharedTestMongodbClient(std::move(g_db_client));
    g_embedded_db_client.reset();
    g_config = std::move(m_saved_config_);
    if (!m_db_dir_.empty()) std::filesystem::remove_all(m_db_dir_);
  }

  crane::grpc::CreateReservationRequest Reservation(bool flex, int start,
                                                    int end,
                                                    const std::string& nodes) {
    crane::grpc::CreateReservationRequest request;
    request.set_reservation_name("r");
    request.set_craned_regex(nodes);
    request.set_partition("batch");
    request.set_start_time_unix_seconds(m_now_ + start);
    request.set_duration_seconds(end - start);
    request.set_flex(flex);
    request.add_allowed_accounts("root");
    return request;
  }

  void Reserve(bool flex = false, int start = 3600, int end = 7200,
               const std::string& name = "r", const std::string& nodes = "n1") {
    if (!g_job_scheduler) {
      g_job_scheduler = std::make_unique<JobScheduler>();
      ASSERT_TRUE(g_job_scheduler->Init());
    }
    auto request = Reservation(flex, start, end, nodes);
    request.set_reservation_name(name);
    auto reply = g_job_scheduler->CreateResv(request);
    ASSERT_TRUE(reply.ok()) << reply.reason();
  }

  crane::grpc::JobToCtld Submission(const std::string& node) {
    crane::grpc::JobToCtld req;
    req.set_uid(::getuid());
    req.add_gids(::getgid());
    req.set_type(crane::grpc::Batch);
    req.set_partition_name("batch");
    req.set_account("root");
    req.set_qos("normal");
    req.set_node_num_min(1);
    req.set_node_num_max(1);
    req.set_ntasks(1);
    req.set_ntasks_per_node(1);
    req.set_cpus_per_task(1);
    req.mutable_time_limit()->set_seconds(1800);
    req.set_nodelist(node);
    req.set_reservation("r");
    return req;
  }

  void Submit(crane::grpc::JobToCtld req) {
    auto job = std::make_unique<JobInCtld>();
    job->SetFieldsByJobToCtld(req);
    auto submission = g_job_scheduler->SubmitJobToScheduler(std::move(job));
    ASSERT_TRUE(submission) << submission.error().description();
    ASSERT_EQ(submission->wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    ASSERT_TRUE(submission->get());
  }

  void RecoverRunning(crane::grpc::CreateReservationRequest reservation,
                      const std::string& node, uint64_t order = 7) {
    reservation.set_creation_order(7);
    ASSERT_TRUE(
        g_embedded_db_client->UpdateReservationInfo(0, "r", reservation));
    auto req = Submission(node);
    req.set_requeue_if_failed(true);
    JobInCtld job;
    job.SetFieldsByJobToCtld(req);
    job.SetReservationCreationOrder(order);
    job.SetStatus(crane::grpc::Running);
    job.SetStartTime(absl::FromUnixSeconds(m_now_ - 60));
    job.SetEndTime(absl::FromUnixSeconds(m_now_ + 1740));
    job.SetCranedIds({node});
    ResourceV3 allocation;
    ResourceInNodeV3 resource;
    resource.GetCpuSet().cpu_count = cpu_t{1};
    resource.GetCpuSet().core_ids = {0};
    resource.SetMemoryBytes(1ULL << 20);
    resource.SetMemorySwBytes(1ULL << 20);
    allocation.AddResourceInNode(node, resource);
    job.SetStepResAvail(allocation);
    job.SetAllocatedRes(std::move(allocation));
    ASSERT_TRUE(
        g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds({&job}));
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, job.JobDbId(), job.RuntimeAttr()));
    DaemonStepInCtld daemon;
    daemon.InitFromJob(job);
    daemon.SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({&daemon}));
    m_running_id_ = job.JobId();
    g_job_scheduler = std::make_unique<JobScheduler>();
    ASSERT_TRUE(g_job_scheduler->Init());
    ASSERT_TRUE(
        g_meta_container->GetCranedMetaPtr(node)->rn_job_res_map.contains(
            m_running_id_));
  }

  crane::grpc::UpdateReservationRequest Request() {
    crane::grpc::UpdateReservationRequest request;
    request.set_reservation_name("r");
    return request;
  }

  crane::grpc::CreateReservationRequest Stored() {
    std::unordered_map<ResvId, crane::grpc::CreateReservationRequest> records;
    EXPECT_TRUE(g_embedded_db_client->RetrieveReservationInfo(&records));
    return records.at("r");
  }

  Config m_saved_config_;
  std::filesystem::path m_db_dir_;
  int64_t m_now_{0};
  job_id_t m_running_id_{0};
};

TEST_F(ReservationUpdateTest,
       ClearingBothAccessListsLeavesReservationUnchanged) {
  Reserve();
  auto original = Stored();
  auto request = Request();
  request.mutable_accounts();
  request.mutable_users();
  request.set_duration_seconds(5400);
  auto result = g_job_scheduler->UpdateResv(request);
  ASSERT_FALSE(result);
  EXPECT_EQ(result.error().code(), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(Stored().SerializeAsString(), original.SerializeAsString());
  auto meta = g_meta_container->GetResvMetaPtr("r");
  EXPECT_EQ(meta->end_time, absl::FromUnixSeconds(m_now_ + 7200));
  EXPECT_FALSE(meta->accounts_black_list);
  EXPECT_EQ(meta->accounts, (std::unordered_set<std::string>{"root"}));
}

TEST_F(ReservationUpdateTest, ExtensionPreservesIdentityAndSupersedesOldTimer) {
  Reserve(true, -60, 3);
  const auto order = Stored().creation_order();
  const auto old_end = absl::FromUnixSeconds(m_now_ + 3);
  const auto new_end = absl::FromUnixSeconds(m_now_ + 6);
  g_meta_container->StartLogging();
  auto request = Request();
  request.set_end_time_unix_seconds(m_now_ + 6);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  auto persisted = Stored();
  EXPECT_EQ(persisted.creation_order(), order);
  EXPECT_EQ(persisted.duration_seconds(), 66);
  EXPECT_EQ(
      g_meta_container->GetCranedMetaPtr("n1")->resv_in_node_map.at("r").second,
      new_end);
  absl::SleepFor(old_end + absl::Milliseconds(250) - absl::Now());
  ASSERT_TRUE(static_cast<bool>(g_meta_container->GetResvMetaPtr("r")));
  while (g_meta_container->GetResvMetaPtr("r") &&
         absl::Now() < new_end + absl::Seconds(2))
    absl::SleepFor(absl::Milliseconds(25));
  EXPECT_GE(absl::Now(), new_end);
  EXPECT_FALSE(g_meta_container->GetResvMetaPtr("r"));
  std::unordered_map<ResvId, crane::grpc::CreateReservationRequest> records;
  ASSERT_TRUE(g_embedded_db_client->RetrieveReservationInfo(&records));
  EXPECT_FALSE(records.contains("r"));
  const auto& events = g_meta_container->LockAndGetResReduceEvents();
  absl::Cleanup unlock_events = [] {
    g_meta_container->StopLoggingAndUnlock();
  };
  ASSERT_EQ(events.size(), 2);
  EXPECT_FALSE(events[0].reservation.has_value());
  EXPECT_EQ(events[0].reduce_time, old_end);
  EXPECT_EQ(events[0].affected_nodes, (std::vector<CranedId>{"n1"}));
  EXPECT_EQ(events[1].reservation, "r");
  EXPECT_EQ(events[1].affected_nodes, (std::vector<CranedId>{"n1"}));
}

TEST_F(ReservationUpdateTest, MoveStartPreservesDurationAndRejectsOverlap) {
  Reserve();
  Reserve(false, 10000, 12000, "other");
  g_meta_container->StartLogging();
  auto request = Request();
  request.set_start_time_unix_seconds(m_now_ + 9000);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().start_time_unix_seconds(), m_now_ + 3600);
  request.set_start_time_unix_seconds(m_now_ + 4000);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().start_time_unix_seconds(), m_now_ + 4000);
  EXPECT_EQ(Stored().duration_seconds(), 3600);

  request.set_start_time_unix_seconds(m_now_ + 2000);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  request.clear_start_time_unix_seconds();
  request.set_end_time_unix_seconds(m_now_ + 5000);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  crane::grpc::DeleteReservationRequest remove;
  remove.set_reservation_name("r");
  ASSERT_TRUE(g_job_scheduler->DeleteResv(remove).ok());

  const auto& events = g_meta_container->LockAndGetResReduceEvents();
  absl::Cleanup unlock_events = [] {
    g_meta_container->StopLoggingAndUnlock();
  };
  ASSERT_EQ(events.size(), 6);
  for (const auto& event : events) {
    EXPECT_EQ(event.affected_nodes, (std::vector<CranedId>{"n1"}));
  }
  for (size_t i : {0, 2}) {
    EXPECT_FALSE(events[i].reservation.has_value());
  }
  for (size_t i : {1, 3, 4, 5}) {
    EXPECT_EQ(events[i].reservation, "r");
  }
  EXPECT_EQ(events[0].reduce_time, absl::FromUnixSeconds(m_now_ + 7200));
  EXPECT_EQ(events[1].reduce_time, absl::FromUnixSeconds(m_now_ + 3600));
  EXPECT_EQ(events[2].reduce_time, absl::FromUnixSeconds(m_now_ + 2000));
  EXPECT_EQ(events[3].reduce_time, absl::FromUnixSeconds(m_now_ + 5600));
  EXPECT_EQ(events[4].reduce_time, absl::FromUnixSeconds(m_now_ + 5000));
}

TEST_F(ReservationUpdateTest, ShorteningChecksPendingLimitAndBeginTime) {
  Reserve();
  Submit(Submission("n1"));
  auto request = Request();
  request.set_end_time_unix_seconds(m_now_ + 5399);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().duration_seconds(), 3600);
  auto later = Submission("n1");
  later.mutable_begin_time()->set_seconds(m_now_ + 3601);
  Submit(later);
  request.set_end_time_unix_seconds(m_now_ + 5400);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  request.set_craned_regex("n2");
  request.set_end_time_unix_seconds(m_now_ + 5401);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().craned_regex(), "n2");
  EXPECT_TRUE(g_job_scheduler->GetPendingJobIncludedNodes().contains("n1"));
}

TEST_F(ReservationUpdateTest, CombinedWindowAndFlexUseFinalConstraints) {
  Reserve();
  Submit(Submission("n1"));
  auto request = Request();
  request.set_duration_seconds(900);
  request.set_flex(true);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  const auto flex_reservation = Stored();
  EXPECT_TRUE(flex_reservation.flex());
  EXPECT_EQ(flex_reservation.duration_seconds(), 900);

  request.set_flex(false);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().SerializeAsString(), flex_reservation.SerializeAsString());
  {
    auto meta = g_meta_container->GetResvMetaPtr("r");
    EXPECT_TRUE(meta->flex);
    EXPECT_EQ(meta->end_time, absl::FromUnixSeconds(m_now_ + 4500));
  }

  request.set_duration_seconds(1800);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_FALSE(Stored().flex());
  EXPECT_EQ(Stored().duration_seconds(), 1800);
}

TEST_F(ReservationUpdateTest, ShorteningChecksRunningEndAndKeepsBinding) {
  RecoverRunning(Reservation(false, -120, 7200, "n1"), "n1");
  auto request = Request();
  request.set_end_time_unix_seconds(m_now_ + 1739);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  request.set_end_time_unix_seconds(m_now_ + 1740);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_TRUE(g_meta_container->GetResvMetaPtr("r")->rn_job_res_map.contains(
      m_running_id_));
  request.clear_end_time_unix_seconds();
  request.set_start_time_unix_seconds(m_now_ + 1);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  request.clear_start_time_unix_seconds();
  request.set_craned_regex("n2");
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().craned_regex(), "n1");
}

TEST_F(ReservationUpdateTest, DisablingFlexChecksPendingCapacity) {
  Reserve(true);
  auto request = Request();
  request.set_flex(false);
  auto large = Submission("");
  large.set_cpus_per_task(5);
  Submit(large);
  auto result = g_job_scheduler->UpdateResv(request);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().description().find("cannot fit the nodes"),
            std::string::npos);
  request.set_craned_regex("n2");
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_FALSE(Stored().flex());
}

TEST_F(ReservationUpdateTest, DisablingFlexChecksPendingNodeList) {
  Reserve(true);
  Submit(Submission("n2"));
  auto request = Request();
  request.set_flex(false);
  auto result = g_job_scheduler->UpdateResv(request);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().description().find("requests node n2 outside"),
            std::string::npos);
  request.set_craned_regex("n2");
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_FALSE(Stored().flex());
  EXPECT_EQ(Stored().craned_regex(), "n2");
}

TEST_F(ReservationUpdateTest, DisablingFlexChecksRunningWindowAndAllocation) {
  RecoverRunning(Reservation(true, -120, 7200, "n1"), "n1");
  auto request = Request();
  request.set_flex(false);
  request.set_end_time_unix_seconds(m_now_ + 1739);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  request.set_end_time_unix_seconds(m_now_ + 1740);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_FALSE(Stored().flex());
}

TEST_F(ReservationUpdateTest, ShorteningChecksJobDuringRequeue) {
  auto result = std::make_shared<std::promise<CraneExpectedRich<void>>>();
  auto future = result->get_future();
  auto request = Request();
  request.set_end_time_unix_seconds(m_now_ + 900);
  // The store resets the step counter after running removal and before
  // pending insertion. Exercise the update exactly in that gap.
  auto* store = static_cast<RequeueStore*>(g_embedded_db_client.get());
  store->on_reset = [request, result] {
    result->set_value(g_job_scheduler->UpdateResv(request));
  };
  RecoverRunning(Reservation(false, -120, 7200, "n1"), "n1");
  google::protobuf::Timestamp exit;
  exit.set_seconds(m_now_);
  g_job_scheduler->StepCompletingAndStatusChangeAsync(
      m_running_id_, kDaemonStepId, "n1", crane::grpc::Failed,
      ExitCode::EC_CRANED_DOWN, "node lost", exit);
  ASSERT_EQ(future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  auto update = future.get();
  ASSERT_FALSE(update);
  EXPECT_EQ(update.error().code(), CraneErrCode::ERR_EXISTING_JOB);
  EXPECT_EQ(Stored().duration_seconds(), 7320);
}

TEST_F(ReservationUpdateTest, NodeChangesValidateFinalSetAndPersist) {
  Reserve();
  const auto original = Stored();
  auto request = Request();
  request.set_duration_seconds(4000);
  for (const auto& invalid : {"", "n[", "missing"}) {
    request.set_craned_regex(invalid);
    EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
    EXPECT_EQ(Stored().SerializeAsString(), original.SerializeAsString());
  }
  request.set_craned_regex("n3");
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  request.set_craned_regex("n2");
  Reserve(false, 10000, 12000, "other", "n2");
  request.set_start_time_unix_seconds(m_now_ + 9000);
  const auto conflict = g_job_scheduler->UpdateResv(request);
  ASSERT_FALSE(conflict);
  EXPECT_NE(conflict.error().description().find("reservation other"),
            std::string::npos);
  EXPECT_EQ(Stored().SerializeAsString(), original.SerializeAsString());
  request.clear_start_time_unix_seconds();
  request.clear_duration_seconds();
  request.set_craned_regex("n1,alias2,n2");
  g_meta_container->StartLogging();
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().node_num(), 2);
  request.set_craned_regex("alias2");
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  const auto persisted = Stored();
  EXPECT_EQ(persisted.craned_regex(), "n2");
  EXPECT_EQ(persisted.node_num(), 1);
  EXPECT_EQ(persisted.creation_order(), original.creation_order());
  EXPECT_FALSE(
      g_meta_container->GetCranedMetaPtr("n1")->resv_in_node_map.contains("r"));
  {
    const auto& events = g_meta_container->LockAndGetResReduceEvents();
    absl::Cleanup stop = [] { g_meta_container->StopLoggingAndUnlock(); };
    ASSERT_EQ(events.size(), 2);
    EXPECT_FALSE(events[0].reservation.has_value());
    EXPECT_EQ(events[0].affected_nodes, (std::vector<CranedId>{"n2"}));
    EXPECT_EQ(events[0].reduce_time, absl::FromUnixSeconds(m_now_ + 3600));
    EXPECT_EQ(events[1].reservation, "r");
    EXPECT_EQ(events[1].affected_nodes, (std::vector<CranedId>{"n1"}));
    EXPECT_EQ(events[1].reduce_time, absl::FromUnixSeconds(m_now_ + 3600));
  }
  CranedMetaContainer restored_nodes;
  restored_nodes.InitFromConfig(g_config);
  ASSERT_TRUE(restored_nodes.RestoreReservation(persisted));
  auto restored = restored_nodes.GetResvMetaPtr("r");
  EXPECT_EQ(restored->craned_ids, (absl::flat_hash_set<CranedId>{"n2"}));
  EXPECT_EQ(restored->res_total.View().CpuCountDouble(), 8);
}

TEST_F(ReservationUpdateTest, FlexNodeAdditionChecksPhysicalConflicts) {
  RecoverRunning(Reservation(true, 3600, 7200, "n1"), "n2");
  auto request = Request();
  request.set_craned_regex("n[1-2]");
  request.set_start_time_unix_seconds(m_now_ + 60);
  auto conflict = g_job_scheduler->UpdateResv(request);
  ASSERT_FALSE(conflict);
  EXPECT_NE(conflict.error().description().find(
                fmt::format("running job {} on node n2", m_running_id_)),
            std::string::npos);
  EXPECT_EQ(Stored().craned_regex(), "n1");
  EXPECT_EQ(Stored().start_time_unix_seconds(), m_now_ + 3600);
  request.clear_start_time_unix_seconds();
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  auto meta = g_meta_container->GetResvMetaPtr("r");
  EXPECT_EQ(meta->res_avail.View().CpuCountDouble(), 11);
  EXPECT_EQ(meta->rn_job_res_map.at(m_running_id_).View().CpuCountDouble(), 1);
}

TEST_F(ReservationUpdateTest, FlexNodeRemovalPreservesPhysicalAllocation) {
  RecoverRunning(Reservation(true, -120, 7200, "n[1-2]"), "n2");
  const auto physical = g_meta_container->GetCranedMetaPtr("n2")->res_avail;
  auto request = Request();
  request.set_craned_regex("n1");
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
  const auto after_removal = Stored();
  {
    auto meta = g_meta_container->GetResvMetaPtr("r");
    EXPECT_EQ(meta->res_avail.View().CpuCountDouble(), 4);
    EXPECT_TRUE(
        meta->rn_job_res_map.at(m_running_id_).EachNodeResMap().empty());
  }
  request.clear_craned_regex();
  request.set_flex(false);
  auto conflict = g_job_scheduler->UpdateResv(request);
  ASSERT_FALSE(conflict);
  EXPECT_NE(conflict.error().description().find(
                fmt::format("Running job {} uses node n2", m_running_id_)),
            std::string::npos);
  EXPECT_EQ(Stored().SerializeAsString(), after_removal.SerializeAsString());
  request.set_craned_regex("n[1-2]");
  for (bool flex : {false, true}) {
    request.set_flex(flex);
    conflict = g_job_scheduler->UpdateResv(request);
    ASSERT_FALSE(conflict);
    EXPECT_NE(conflict.error().description().find(
                  fmt::format("running job {} on node n2", m_running_id_)),
              std::string::npos);
    EXPECT_EQ(Stored().SerializeAsString(), after_removal.SerializeAsString());
  }
  {
    auto node = g_meta_container->GetCranedMetaPtr("n2");
    EXPECT_TRUE(node->res_avail <= physical);
    EXPECT_TRUE(physical <= node->res_avail);
    EXPECT_TRUE(node->rn_job_res_map.contains(m_running_id_));
  }
}

TEST_F(ReservationUpdateTest, OtherInstancesCannotBypassPhysicalConflictCheck) {
  RecoverRunning(Reservation(true, 3600, 7200, "n1"), "n1", 6);
  auto request = Request();
  request.set_start_time_unix_seconds(m_now_ + 600);
  EXPECT_FALSE(g_job_scheduler->UpdateResv(request));
  EXPECT_EQ(Stored().start_time_unix_seconds(), m_now_ + 3600);
  request.clear_start_time_unix_seconds();
  request.set_flex(false);
  ASSERT_TRUE(g_job_scheduler->UpdateResv(request));
}
}  // namespace Ctld
