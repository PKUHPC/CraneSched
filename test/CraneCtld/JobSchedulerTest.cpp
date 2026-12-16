// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "Accounting/AccountMetaContainer.h"
#include "Array.h"
#include "Database/DbClient.h"
#include "Database/EmbeddedDbClient.h"
#include "Database/RocksDbEmbeddedStore.h"
#include "JobScheduler.h"
#include "Node/CranedMetaContainer.h"
#include "RpcService/CranedKeeper.h"
#include "crane/Logger.h"

namespace {
struct ArchivedJobRecord {
  crane::grpc::JobStatus status{crane::grpc::Invalid};
  uint32_t exit_code{0};
  int64_t end_time_sec{0};
};

struct ArchivedStepRecord {
  step_id_t step_id{0};
  int64_t end_time_sec{0};
};

struct TestArchiveCapture {
  std::unordered_map<job_id_t, ArchivedJobRecord> jobs;
  std::vector<ArchivedStepRecord> steps;
};

TestArchiveCapture* g_test_archive_capture = nullptr;
}  // namespace

extern "C" bool
__real__ZN4Ctld13MongodbClient10InsertJobsERKSt13unordered_setIPNS_9JobInCtldESt4hashIS3_ESt8equal_toIS3_ESaIS3_EE(
    Ctld::MongodbClient* self,
    const std::unordered_set<Ctld::JobInCtld*>& jobs);

extern "C" bool
__wrap__ZN4Ctld13MongodbClient10InsertJobsERKSt13unordered_setIPNS_9JobInCtldESt4hashIS3_ESt8equal_toIS3_ESaIS3_EE(
    Ctld::MongodbClient* self,
    const std::unordered_set<Ctld::JobInCtld*>& jobs) {
  if (g_test_archive_capture == nullptr) {
    return __real__ZN4Ctld13MongodbClient10InsertJobsERKSt13unordered_setIPNS_9JobInCtldESt4hashIS3_ESt8equal_toIS3_ESaIS3_EE(
        self, jobs);
  }
  for (const Ctld::JobInCtld* job : jobs) {
    g_test_archive_capture->jobs[job->JobId()] = {
        .status = job->Status(),
        .exit_code = job->ExitCode(),
        .end_time_sec = job->EndTimeInUnixSecond()};
  }
  return true;
}

extern "C" bool
__real__ZN4Ctld13MongodbClient11InsertStepsERKSt13unordered_setIPNS_10StepInCtldESt4hashIS3_ESt8equal_toIS3_ESaIS3_EE(
    Ctld::MongodbClient* self,
    const std::unordered_set<Ctld::StepInCtld*>& steps);

extern "C" bool
__wrap__ZN4Ctld13MongodbClient11InsertStepsERKSt13unordered_setIPNS_10StepInCtldESt4hashIS3_ESt8equal_toIS3_ESaIS3_EE(
    Ctld::MongodbClient* self,
    const std::unordered_set<Ctld::StepInCtld*>& steps) {
  if (g_test_archive_capture == nullptr) {
    return __real__ZN4Ctld13MongodbClient11InsertStepsERKSt13unordered_setIPNS_10StepInCtldESt4hashIS3_ESt8equal_toIS3_ESaIS3_EE(
        self, steps);
  }
  for (const Ctld::StepInCtld* step : steps) {
    g_test_archive_capture->steps.push_back(
        {.step_id = step->StepId(),
         .end_time_sec = step->RuntimeAttr().end_time().seconds()});
  }
  return true;
}

namespace Ctld {

namespace {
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
    storage = std::make_unique<MongodbClient>();
  }
  return std::move(storage);
}

void ReturnSharedTestMongodbClient(std::unique_ptr<MongodbClient> client) {
  SharedTestMongodbClientStorage() = std::move(client);
}

TEST(SchedulerAlgoTest, PreemptionTrialMatchesCommittedNumaRelease) {
  const auto at = [](int seconds) { return absl::FromUnixSeconds(seconds); };
  ResourceInNodeV3 total;
  total.GetCpuSet().cpu_count = cpu_t{4};
  total.GetCpuSet().core_ids = {0, 1, 2, 3};
  total.SetMemoryBytes(8192);
  total.SetMemorySwBytes(8192);
  ResourceInNodeV3 used;
  used.GetCpuSet().cpu_count = cpu_t{2};
  used.GetCpuSet().core_ids = {0, 2};
  ResourceV3 allocation;
  allocation.AddResourceInNode("n1", used);
  JobInCtld source{};
  source.SetJobId(100);
  source.qos = "low";
  source.SetStartTime(at(90));
  source.SetEndTime(at(200));
  source.SetAllocatedRes(std::move(allocation));
  RnJobInScheduler victim(&source);

  absl::flat_hash_map<CranedId, SchedulerAlgo::NodeState> nodes;
  auto& node = nodes.try_emplace("n1", "n1", total, true).first->second;
  node.AddAllocatedRes(victim.end_time, victim.allocated_res.At("n1"));
  node.InitTimeAvailResMap(at(100));
  std::vector<NumaNodeInfo> topology(2);
  topology[0].numa_id = 0;
  topology[0].cpu_ids = {0, 2};
  topology[1].numa_id = 1;
  topology[1].cpu_ids = {1, 3};
  node.affinity_manager =
      AffinityManager(AffinityManager::BuildCpuNumaMap(topology),
                      node.res_avail_v3.GetCpuSet().core_ids);
  node.qos_job_map["low"].insert(&victim);
  SchedulerAlgo::LocalScheduler scheduler;
  scheduler.InitializeNodeSelector<MinCpuTimeRatioFirst>(at(100), {&node},
                                                         nodes);
  JobInCtld request{};
  request.SetJobId(101);
  request.qos = "high";
  request.time_limit = absl::Seconds(10);
  request.node_num = 1;
  request.ntasks = 1;
  request.ntasks_per_node_min = 1;
  request.ntasks_per_node_max = 1;
  request.req_task_res_view.SetCpuCount(cpu_t{3});
  request.req_total_res_view = request.req_task_res_view;
  PdJobInScheduler pending(&request);
  std::vector<SchedulerAlgo::NodeState*> candidates;
  EXPECT_FALSE(
      scheduler.GetNodesAndTrySchedule_(at(100), &pending, &candidates));
  ASSERT_EQ(candidates.size(), 1);
  ASSERT_TRUE(scheduler.TryPreempt_(at(100), &pending, candidates,
                                    {{"high", {"low"}}}, {}));
  ASSERT_EQ(pending.preempted_jobs.size(), 1);
  EXPECT_EQ(pending.allocated_res.At("n1").GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 1, 2}));
  EXPECT_EQ(node.affinity_manager.SelectCpus(2), (std::set<uint32_t>{1, 3}));
  EXPECT_EQ(node.res_avail_v3.GetCpuSet().core_ids, (std::set<uint32_t>{1, 3}));

  scheduler.UpdateNodeSelectorWithPreemptedJob(at(100), &victim);
  EXPECT_EQ(node.affinity_manager.SelectCpus(3),
            pending.allocated_res.At("n1").GetCpuSet().core_ids);
  pending.end_time = at(110);
  scheduler.UpdateNodeSelectorWithScheduledJob(at(100), &pending);
  EXPECT_EQ(node.affinity_manager.SelectCpus(1), (std::set<uint32_t>{3}));
  EXPECT_EQ(node.res_avail_v3.GetCpuSet().core_ids, (std::set<uint32_t>{3}));

  ASSERT_TRUE(pending.node_affinities.contains("n1"));
  const auto* prepared = pending.node_affinities.at("n1").get();
  EXPECT_EQ(prepared->GetCpuNumaMap(), node.affinity_manager.GetCpuNumaMap());
  JobInCtld launched;
  launched.SetStepResAvail(pending.allocated_res);
  launched.SetAllocatedRes(ResourceV3(pending.allocated_res));
  launched.SetAffinityManagers(std::move(pending.node_affinities));
  EXPECT_EQ(launched.GetAffinityManager("n1"), prepared);
  EXPECT_EQ(prepared->SelectCpus(3),
            launched.AllocatedRes().At("n1").GetCpuSet().core_ids);
  EXPECT_EQ(prepared->SelectCpus(2), (std::set<uint32_t>{0, 2}));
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

TEST(ContainerSubmitCheckTest,
     PreJobSubmitCheckRejectsHostNetworkWithUsernsAndMultiTaskContainers) {
  auto make_container_job =
      [](bool batch_pod, bool userns,
         crane::grpc::PodJobAdditionalMeta::NamespaceMode net_mode,
         uint32_t nodes, uint32_t ntasks, uint32_t ntasks_per_node) {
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
        auto job = std::make_unique<Ctld::JobInCtld>();
        job->SetFieldsByJobToCtld(req);
        return job;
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
    bool failed{false};

    bool ResetJobStepIdCounter(job_id_t job_id) override {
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
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfJob(txn, id, attr);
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

  JobInCtld* MakeParent(JobScheduler& scheduler, uint32_t concurrency = 1) {
    auto parent = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld submission;
    submission.set_uid(::getuid());
    submission.set_type(crane::grpc::Batch);
    submission.mutable_time_limit()->set_seconds(300);
    submission.mutable_array_spec()->set_start(1);
    submission.mutable_array_spec()->set_end(2);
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
    TestArchiveCapture capture;
    std::string old_log_level;

    ScopedArchiveClient()
        : old_log_level(std::exchange(g_config.CraneCtldDebugLevel, "off")) {
      g_test_archive_capture = &capture;
      g_db_client = TakeSharedTestMongodbClient();
      g_meta_container = std::make_unique<CranedMetaContainer>();
      g_craned_keeper = std::make_unique<CranedKeeper>(1);
    }
    ~ScopedArchiveClient() {
      if (g_job_scheduler && g_job_scheduler->m_rpc_worker_pool_) {
        g_job_scheduler->m_rpc_worker_pool_->wait();
      }
      g_test_archive_capture = nullptr;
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

  void ExpectArchivedJob(const TestArchiveCapture& capture, job_id_t job_id,
                         crane::grpc::JobStatus status, uint32_t exit_code,
                         int64_t end_sec) {
    ASSERT_TRUE(capture.jobs.contains(job_id));
    const auto& archived = capture.jobs.at(job_id);
    EXPECT_EQ(archived.status, status);
    EXPECT_EQ(archived.exit_code, exit_code);
    EXPECT_EQ(archived.end_time_sec, end_sec);

    JobScheduler::DependencyEvent event;
    ASSERT_TRUE(g_job_scheduler->m_dependency_event_queue_.try_dequeue(event));
    EXPECT_EQ(event.dependent_job_id, 901U);
    EXPECT_EQ(event.dependee_job_id, job_id);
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
    const auto expect_archived = [&](job_id_t job_id,
                                     crane::grpc::JobStatus status,
                                     uint32_t exit_code, int64_t end_sec) {
      ExpectArchivedJob(archive.capture, job_id, status, exit_code, end_sec);
      ASSERT_EQ(archive.capture.steps.size(), 1U);
      EXPECT_EQ(archive.capture.steps.back().step_id, kDaemonStepId);
      EXPECT_EQ(archive.capture.steps.back().end_time_sec, end_sec);
      archive.capture = {};
    };

    const auto timeout = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::ExceedTimeLimit, 325, crane::grpc::Completing);
    google::protobuf::Timestamp exit_ts;
    exit_ts.set_seconds(1090);
    scheduler.StepStatusChangeAsync(timeout.job_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", exit_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    expect_archived(timeout.job_id, crane::grpc::ExceedTimeLimit, 325U, 1090);
    crane::grpc::JobInEmbeddedDb saved;
    EXPECT_FALSE(
        g_embedded_db_client->FetchJobDataInDb(0, timeout.job_db_id, &saved));

    const auto lost = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::Invalid, 0, crane::grpc::Running);
    report_lost_daemon(lost.job_id, 7200);
    expect_archived(lost.job_id, crane::grpc::Failed, ExitCode::EC_CRANED_DOWN,
                    1060);

    const auto deadline = absl::FromUnixSeconds(1300);
    const auto lost_after_deadline = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::Invalid, 0, crane::grpc::Running,
        /*add_peer_step=*/false, /*time_limit_sec=*/3600, deadline);
    report_lost_daemon(lost_after_deadline.job_id, 3700);
    expect_archived(lost_after_deadline.job_id, crane::grpc::Failed,
                    ExitCode::EC_CRANED_DOWN, 1300);

    const auto real_exit = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::Deadline, ExitCode::EC_REACHED_DEADLINE,
        crane::grpc::Completing, /*add_peer_step=*/false,
        /*time_limit_sec=*/3600, deadline);
    exit_ts.set_seconds(1330);
    scheduler.StepStatusChangeAsync(real_exit.job_id, kDaemonStepId, "n1",
                                    crane::grpc::Completed, 0, "", exit_ts);
    scheduler.CleanJobStatusChangeQueueCb_();
    expect_archived(real_exit.job_id, crane::grpc::Deadline,
                    ExitCode::EC_REACHED_DEADLINE, 1330);

    // A live peer keeps the daemon checkpoint available for recovery.
    const auto active = InstallRunningJobWithDaemon(
        scheduler, crane::grpc::ExceedTimeLimit, 325, crane::grpc::Running,
        /*add_peer_step=*/true);
    report_lost_daemon(active.job_id, 7200);
    EXPECT_TRUE(archive.capture.jobs.empty());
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
    EXPECT_TRUE(archive.capture.jobs.empty());

    // A late peer report with an earlier timestamp must not move job end_time
    // backward from the daemon's confirmed exit at 1090.
    google::protobuf::Timestamp peer_ts;
    peer_ts.set_seconds(1080);
    scheduler.StepStatusChangeAsync(fixture.job_id, fixture.peer_step_id, "n1",
                                    crane::grpc::Completed, 0, "", peer_ts);
    scheduler.CleanJobStatusChangeQueueCb_();

    ExpectArchivedJob(archive.capture, fixture.job_id,
                      crane::grpc::ExceedTimeLimit, 325U, 1090);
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

  static CraneExpectedRich<CranedId> ResolveExecTarget(
      const crane::grpc::ExecInContainerStepRequest& req,
      const std::function<bool(uint32_t, const std::string&)>& has_perm) {
    return g_job_scheduler->ResolveContainerStepTarget_(
        {.job_id = req.job_id(),
         .step_id = req.step_id(),
         .uid = req.uid(),
         .node_name = req.node_name(),
         .is_exec = true,
         .has_command = req.command_size() > 0},
        has_perm);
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

TEST_F(AccountMetaWallTimeTest,
       ExecInContainerStepAllowsStdinAndTtyOnDetachedContainer) {
  auto job = MakeJob(10, absl::Hours(1), cpu_t{2}, 1024);
  job->type = crane::grpc::JobType::Container;
  job->SetStatus(crane::grpc::Running);

  auto step = std::make_unique<CommonStepInCtld>();
  step->SetStepId(1);
  step->job = job.get();
  step->job_id = 10;
  step->type = crane::grpc::JobType::Container;
  step->SetStatus(crane::grpc::Running);
  step->SetExecutionNodes({"node0"});
  auto* ca = step->MutableStepToCtld()->mutable_container_meta();
  ca->set_detached(true);
  ca->set_stdin(false);
  ca->set_tty(false);
  step->container_meta = ContainerMetaInJob(*ca);
  auto* step_ptr = step.get();
  job->SetPrimaryStep(std::move(step));

  InsertRunningJob(10, std::move(job));

  // Attach still rejects stdin/tty when the main container was created without
  // them.
  crane::grpc::AttachContainerStepRequest attach_req;
  attach_req.set_uid(1000);
  attach_req.set_job_id(10);
  attach_req.set_step_id(1);
  attach_req.set_stdin(true);
  attach_req.set_tty(true);
  auto attach_reply = g_job_scheduler->AttachContainerStep(attach_req);
  EXPECT_FALSE(attach_reply.ok());
  EXPECT_EQ(attach_reply.status().code(), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_NE(attach_reply.status().description().find("TTY not enabled"),
            std::string::npos);

  // Exec spawns a new process whose stdin/tty are independent of the main
  // container's creation flags, so full validation + node resolution succeeds.
  crane::grpc::ExecInContainerStepRequest exec_req;
  exec_req.set_uid(1000);
  exec_req.set_job_id(10);
  exec_req.set_step_id(1);
  exec_req.add_command("sh");
  exec_req.add_command("-c");
  exec_req.add_command("echo ok");
  exec_req.set_stdin(true);
  exec_req.set_tty(true);
  exec_req.set_stdout(true);
  exec_req.set_stderr(false);
  auto allow_perm = [](uint32_t, const std::string&) { return true; };
  auto deny_perm = [](uint32_t, const std::string&) { return false; };

  auto resolved = ResolveExecTarget(exec_req, allow_perm);
  ASSERT_TRUE(resolved.has_value());
  EXPECT_EQ(resolved.value(), "node0");

  auto denied = ResolveExecTarget(exec_req, deny_perm);
  ASSERT_FALSE(denied.has_value());
  EXPECT_EQ(denied.error().code(), CraneErrCode::ERR_PERMISSION_USER);

  // Multi-node exec without an explicit target node reports the exec-specific
  // error message instead of the attach wording.
  step_ptr->SetExecutionNodes({"node0", "node1"});
  auto multi_node = ResolveExecTarget(exec_req, allow_perm);
  ASSERT_FALSE(multi_node.has_value());
  EXPECT_EQ(multi_node.error().code(), CraneErrCode::ERR_CRI_MULTIPLE_NODES);
  EXPECT_NE(multi_node.error().description().find(
                "Cannot exec in container running on multiple nodes"),
            std::string::npos);
}

TEST_F(ArrayRequeueCancellationTest,
       CleanJobStatusChangePreservesActualExitTime) {
  ExerciseCleanJobStatusChangePreservesActualExitTime();
}

TEST_F(ArrayRequeueCancellationTest,
       OnlineFinalizationUsesLatestConfirmedStepExit) {
  ExerciseOnlineFinalizationUsesLatestConfirmedStepExit();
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
      requests_.push_back(*request);
      if (fail_next_change_) {
        fail_next_change_ = false;
        reply->set_ok(false);
        return grpc::Status::OK;
      }
      reply->set_ok(true);
      return grpc::Status::OK;
    }

    grpc::Status ResumeJobs(grpc::ServerContext*,
                            const crane::grpc::ResumeJobsRequest*,
                            crane::grpc::ResumeJobsReply* reply) override {
      reply->set_ok(true);
      return grpc::Status::OK;
    }

    void FailNextChange() {
      absl::MutexLock lock(&mu_);
      fail_next_change_ = true;
    }

    std::vector<crane::grpc::ChangeJobTimeConstraintRequest> Requests() const {
      absl::MutexLock lock(&mu_);
      return requests_;
    }

    void ClearRequests() {
      absl::MutexLock lock(&mu_);
      requests_.clear();
    }

   private:
    mutable absl::Mutex mu_;
    bool fail_next_change_{false};
    std::vector<crane::grpc::ChangeJobTimeConstraintRequest> requests_;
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
  auto saved_nodes = std::move(g_config.Nodes);
  auto saved_node_order = std::move(g_config.NodeOrder);
  auto saved_aliases = std::move(g_config.CranedIdByAlias);
  auto saved_parts = std::move(g_config.Partitions);
  auto saved_part_order = std::move(g_config.PartitionOrder);
  struct RestoreConfig {
    decltype(saved_nodes)& nodes;
    decltype(saved_node_order)& order;
    decltype(saved_aliases)& aliases;
    decltype(saved_parts)& parts;
    decltype(saved_part_order)& part_order;
    ~RestoreConfig() {
      g_config.Nodes = std::move(nodes);
      g_config.NodeOrder = std::move(order);
      g_config.CranedIdByAlias = std::move(aliases);
      g_config.Partitions = std::move(parts);
      g_config.PartitionOrder = std::move(part_order);
    }
  } restore{saved_nodes, saved_node_order, saved_aliases, saved_parts,
            saved_part_order};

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
  g_meta_container->CranedUp("n1", {});

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  const absl::Time initial_deadline = start + absl::Seconds(20);
  JobInCtld* job = InstallRunningJob(start, 30, initial_deadline);
  ResourceV3 allocation;
  allocation.AddResourceInNode(
      "n1", g_meta_container->GetCranedMetaPtr("n1")->res_total);
  job->SetAllocatedRes(std::move(allocation));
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
  auto saved_nodes = std::move(g_config.Nodes);
  auto saved_node_order = std::move(g_config.NodeOrder);
  auto saved_aliases = std::move(g_config.CranedIdByAlias);
  auto saved_parts = std::move(g_config.Partitions);
  auto saved_part_order = std::move(g_config.PartitionOrder);
  struct RestoreConfig {
    decltype(saved_nodes)& nodes;
    decltype(saved_node_order)& order;
    decltype(saved_aliases)& aliases;
    decltype(saved_parts)& parts;
    decltype(saved_part_order)& part_order;
    ~RestoreConfig() {
      g_config.Nodes = std::move(nodes);
      g_config.NodeOrder = std::move(order);
      g_config.CranedIdByAlias = std::move(aliases);
      g_config.Partitions = std::move(parts);
      g_config.PartitionOrder = std::move(part_order);
    }
  } restore{saved_nodes, saved_node_order, saved_aliases, saved_parts,
            saved_part_order};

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
  g_meta_container->CranedUp("n1", {});

  const absl::Time start =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));

  // Build a legacy persisted RuntimeAttr without accumulated_suspended_duration
  // representing a 30s job with 8s already suspended (end_time = start + 38s).
  JobInCtld* job = InstallRunningJob(start, 30, std::nullopt);
  ResourceV3 allocation;
  allocation.AddResourceInNode(
      "n1", g_meta_container->GetCranedMetaPtr("n1")->res_total);
  job->SetAllocatedRes(std::move(allocation));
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
    EXPECT_EQ(failed_reqs.front().time_limit_seconds(), 38);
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
  // First successful sync after recovery carries both time_limit=38 and
  // deadline.
  ASSERT_TRUE(requests[0].has_time_limit_seconds());
  EXPECT_EQ(requests[0].time_limit_seconds(), 38);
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

class NodeReconnectReconcileTest : public ::testing::Test {
 protected:
  void SetUp() override {
    saved_config_ = std::move(g_config);
    saved_meta_ = std::move(g_meta_container);
    saved_keeper_ = std::move(g_craned_keeper);
    saved_scheduler_ = std::move(g_job_scheduler);
    saved_account_meta_ = std::move(g_account_meta_container);
    saved_db_ = std::move(g_embedded_db_client);
    saved_conn_logger_ = g_runtime_status.conn_logger;

    g_config = Config{};
    g_config.CraneCtldDebugLevel = "off";
    g_config.DefaultPartition = "batch";
    g_config.CtldConf.CranedTimeout = 30;
    g_config.CtldConf.StatusChangeMaxDrainPerTick = 100;
    for (const auto& id : {"node1", "node2"}) {
      auto node = std::make_shared<Config::Node>();
      node->cpu = 4;
      node->memory_bytes = 8192;
      g_config.Nodes.emplace(id, node);
      g_config.NodeOrder.push_back(id);
      g_config.CranedIdByAlias.emplace(id, id);
      g_config.Partitions["batch"].nodes.emplace(id);
    }
    g_config.PartitionOrder = {"batch"};

    char path[] = "/tmp/crane-node-reconnect-XXXXXX";
    ASSERT_NE(::mkdtemp(path), nullptr);
    db_dir_ = path;
    g_embedded_db_client = MakeEmbeddedDbClient();
    ASSERT_NE(g_embedded_db_client, nullptr);
    ASSERT_TRUE(g_embedded_db_client->Init((db_dir_ / "jobs").string()));

    g_meta_container = std::make_unique<CranedMetaContainer>();
    g_meta_container->InitFromConfig(g_config);
    g_account_meta_container = std::make_unique<AccountMetaContainer>();
    g_job_scheduler = std::make_unique<JobScheduler>();
    loop_ = uvw::loop::create();
    g_job_scheduler->m_job_status_change_async_handle_ =
        loop_->resource<uvw::async_handle>();
    g_job_scheduler->m_clean_job_status_change_handle_ =
        loop_->resource<uvw::async_handle>();
  }

  void TearDown() override {
    if (g_job_scheduler) {
      g_job_scheduler->m_job_status_change_async_handle_->close();
      g_job_scheduler->m_clean_job_status_change_handle_->close();
      loop_->run();
    }
    g_job_scheduler = std::move(saved_scheduler_);
    if (g_craned_keeper) {
      g_craned_keeper.reset();
      spdlog::drop("conn");
    }
    g_craned_keeper = std::move(saved_keeper_);
    g_meta_container = std::move(saved_meta_);
    g_account_meta_container = std::move(saved_account_meta_);
    g_embedded_db_client = std::move(saved_db_);
    g_runtime_status.conn_logger = saved_conn_logger_;
    g_config = std::move(saved_config_);
    if (!db_dir_.empty()) std::filesystem::remove_all(db_dir_);
  }

  JobInCtld* AddRunningJob(
      job_id_t job_id, const std::vector<CranedId>& nodes,
      crane::grpc::JobStatus daemon_status,
      std::optional<crane::grpc::JobStatus> primary_status = std::nullopt) {
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld req;
    req.set_type(crane::grpc::Batch);
    req.set_uid(1001);
    req.add_gids(1001);
    req.set_partition_name("batch");
    req.set_node_num_min(nodes.size());
    req.set_node_num_max(nodes.size());
    req.set_ntasks_per_node(1);
    req.set_ntasks(nodes.size());
    req.set_cpus_per_task(1);
    req.mutable_time_limit()->set_seconds(3600);
    job->SetFieldsByJobToCtld(req);
    job->SetJobId(job_id);
    job->SetJobDbId(job_id);
    job->SetStatus(crane::grpc::JobStatus::Running);
    job->SetCranedIds(std::vector<CranedId>(nodes));
    job->executing_craned_ids = nodes;

    ResourceV3 alloc;
    for (const auto& node : nodes) {
      ResourceInNodeV3 res;
      res.GetCpuSet().cpu_count = cpu_t{1};
      res.GetCpuSet().core_ids = {0};
      alloc.AddResourceInNode(node, res);
    }
    job->SetAllocatedRes(ResourceV3(alloc));
    job->SetStepResAvail(alloc);

    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->InitFromJob(*job);
    daemon->SetStepId(kDaemonStepId);
    daemon->SetStatus(daemon_status);
    job->SetDaemonStep(std::move(daemon));

    if (primary_status.has_value()) {
      auto primary = std::make_unique<CommonStepInCtld>();
      primary->InitPrimaryStepFromJob(*job);
      primary->SetStepId(kPrimaryStepId);
      primary->SetStatus(*primary_status);
      job->SetPrimaryStep(std::move(primary));
    }

    JobInCtld* raw = job.get();
    {
      absl::MutexLock running_lk(&g_job_scheduler->m_running_job_map_mtx_);
      absl::MutexLock idx_lk(&g_job_scheduler->m_job_indexes_mtx_);
      for (const auto& node : nodes) {
        g_job_scheduler->m_node_to_jobs_map_[node].insert(job_id);
      }
      g_job_scheduler->m_running_job_map_.emplace(job_id, std::move(job));
    }
    return raw;
  }

  bool SynthesizeDown(
      const CranedId& craned_id,
      const std::unordered_map<job_id_t, std::set<step_id_t>>& steps,
      crane::grpc::JobStatus status) {
    return g_job_scheduler->SynthesizeStepStatusIfCranedDown_(
               craned_id, steps, status, 0, "TestCranedDown") ==
           JobScheduler::OfflineSynthesisState::Synthesized;
  }

  std::shared_ptr<CranedStub> InstallStub(const CranedId& craned_id,
                                          bool disconnected = false) {
    auto stub = std::make_shared<CranedStub>(g_craned_keeper.get());
    stub->m_craned_id_ = craned_id;
    stub->m_disconnected_.store(disconnected, std::memory_order_release);
    absl::WriterMutexLock lock(&g_craned_keeper->m_connect_craned_mtx_);
    g_craned_keeper->m_connected_craned_id_stub_map_[craned_id] = stub;
    return stub;
  }

  void ExpireStubHandshake(const std::shared_ptr<CranedStub>& stub) {
    absl::MutexLock lock(&stub->m_lock_);
    stub->m_handshake_start_time_ =
        std::chrono::steady_clock::now() -
        std::chrono::seconds(g_config.CtldConf.CranedTimeout + 5);
  }

  void DrainIncomingStatusQueue() {
    g_job_scheduler->CleanJobStatusChangeQueueCb_();
  }

  size_t IncomingQueueSize() {
    absl::MutexLock lock(&g_job_scheduler->m_job_status_change_queue_mtx_);
    return g_job_scheduler->m_job_status_change_incoming_.size();
  }

  void HandleExecFailure(
      const CranedId& failed_craned_id,
      const std::unordered_map<job_id_t, std::set<step_id_t>>& steps) {
    g_job_scheduler->HandleExecuteStepsFailure_(failed_craned_id, steps);
  }

  void RetryCleanupSteps() { g_job_scheduler->RetryCompletingSteps_(); }

  void IndexCleanupStep(job_id_t job_id, step_id_t step_id) {
    absl::MutexLock lk(&g_job_scheduler->m_running_job_map_mtx_);
    g_job_scheduler->m_completing_step_ids_[job_id].insert(step_id);
  }

  void WaitRpcPool() { g_job_scheduler->m_rpc_worker_pool_->wait(); }

  void SimulateScheduleLockOrder(const CranedId& craned_id) {
    (void)g_meta_container->LockAndGetResReduceEvents();
    {
      absl::MutexLock pending_lk(&g_job_scheduler->m_pending_job_map_mtx_);
      absl::MutexLock running_lk(&g_job_scheduler->m_running_job_map_mtx_);
      absl::MutexLock idx_lk(&g_job_scheduler->m_job_indexes_mtx_);
      (void)g_meta_container->CheckCranedOnline(craned_id);
    }
    g_meta_container->StopLoggingAndUnlock();
  }

  Config saved_config_;
  std::unique_ptr<CranedMetaContainer> saved_meta_;
  std::unique_ptr<CranedKeeper> saved_keeper_;
  std::unique_ptr<JobScheduler> saved_scheduler_;
  std::unique_ptr<AccountMetaContainer> saved_account_meta_;
  std::unique_ptr<EmbeddedDbClient> saved_db_;
  std::shared_ptr<spdlog::async_logger> saved_conn_logger_;
  std::filesystem::path db_dir_;
  std::shared_ptr<uvw::loop> loop_;
};

TEST_F(NodeReconnectReconcileTest, ReconcileRejectsStaleJobOnCraned) {
  crane::grpc::CranedRegisterRequest req;
  req.set_craned_id("node1");
  auto* reported_job = req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(401);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;

  bool committed = false;
  auto result =
      g_job_scheduler->ReconcileAndCommitCranedRegister("node1", req, {}, [&] {
        committed = true;
        g_meta_container->CranedUp("node1", req.remote_meta());
        return true;
      });

  EXPECT_FALSE(result.accepted);
  EXPECT_FALSE(committed);
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
}

TEST_F(NodeReconnectReconcileTest, ReconcileRejectsStaleStepFinishedOnNode) {
  JobInCtld* job = AddRunningJob(500, {"node1", "node2"},
                                 crane::grpc::JobStatus::Completing);
  // Node node1 already finished its daemon step on Ctld while node2 is still
  // completing.
  job->DaemonStep()->StepOnNodeFinish("node1");

  crane::grpc::ConfigureCranedRequest cfg;
  g_job_scheduler->QueryRnJobOnCtldForNodeConfig("node1", &cfg);
  EXPECT_FALSE(cfg.job_steps().contains(500));

  crane::grpc::CranedRegisterRequest req;
  req.set_craned_id("node1");
  auto* reported_job = req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(500);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;

  bool committed = false;
  auto result =
      g_job_scheduler->ReconcileAndCommitCranedRegister("node1", req, {}, [&] {
        committed = true;
        return true;
      });
  EXPECT_FALSE(result.accepted);
  EXPECT_FALSE(committed);
}

TEST_F(NodeReconnectReconcileTest,
       ReconcileRejectsUnaccountedCtldStepAndAcceptsPendingOrLost) {
  AddRunningJob(600, {"node1"}, crane::grpc::JobStatus::Running,
                crane::grpc::JobStatus::Running);

  // Neither reported live, nor pending status change, nor lost -> reject.
  crane::grpc::CranedRegisterRequest missing_req;
  missing_req.set_craned_id("node1");
  auto* reported_job = missing_req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(600);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;

  bool committed = false;
  auto reject_res = g_job_scheduler->ReconcileAndCommitCranedRegister(
      "node1", missing_req, {}, [&] {
        committed = true;
        return true;
      });
  EXPECT_FALSE(reject_res.accepted);
  EXPECT_FALSE(committed);

  // Primary step finished locally and is queued in pending_status_change_steps
  // -> accepted! Also verify a stale pending status change for an already
  // finalized job #999 does NOT cause rejection.
  (*missing_req.mutable_reported_jobs()
        ->mutable_pending_status_change_steps())[600]
      .add_steps(kPrimaryStepId);
  (*missing_req.mutable_reported_jobs()
        ->mutable_pending_status_change_steps())[999]
      .add_steps(kDaemonStepId);

  auto accept_res = g_job_scheduler->ReconcileAndCommitCranedRegister(
      "node1", missing_req, {}, [&] {
        committed = true;
        g_meta_container->CranedUp("node1", missing_req.remote_meta());
        return true;
      });
  EXPECT_TRUE(accept_res.accepted);
  EXPECT_TRUE(committed);
  EXPECT_TRUE(g_meta_container->CheckCranedOnline("node1"));
}

TEST_F(NodeReconnectReconcileTest,
       ReconcileAcceptsCompletingStepsAndSchedulesImmediateDispatch) {
  AddRunningJob(700, {"node1"}, crane::grpc::JobStatus::Completing,
                crane::grpc::JobStatus::Completing);

  crane::grpc::CranedRegisterRequest req;
  req.set_craned_id("node1");
  auto* reported_job = req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(700);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;
  (*reported_job->mutable_step_status())[kPrimaryStepId] =
      crane::grpc::JobStatus::Running;

  bool committed = false;
  auto result =
      g_job_scheduler->ReconcileAndCommitCranedRegister("node1", req, {}, [&] {
        committed = true;
        g_meta_container->CranedUp("node1", req.remote_meta());
        return true;
      });

  EXPECT_TRUE(result.accepted);
  EXPECT_TRUE(committed);
  EXPECT_TRUE(result.steps_to_free.contains(700));
  EXPECT_TRUE(result.steps_to_free.at(700).contains(kDaemonStepId));
  // Non-daemon Completing while Craned is Running dispatches TerminateSteps
  // instead of rejecting in a handshake loop.
  const auto default_source = crane::grpc::TERMINATE_SOURCE_USER_CANCEL;
  ASSERT_TRUE(result.steps_to_terminate.contains(default_source));
  EXPECT_TRUE(result.steps_to_terminate.at(default_source).contains(700));
  EXPECT_TRUE(result.steps_to_terminate.at(default_source)
                  .at(700)
                  .contains(kPrimaryStepId));
}

TEST_F(NodeReconnectReconcileTest,
       ReconcileLegacyCranedWithoutReportedJobsSucceeds) {
  AddRunningJob(701, {"node1"}, crane::grpc::JobStatus::Completing);

  crane::grpc::CranedRegisterRequest legacy_req;
  legacy_req.set_craned_id("node1");
  ASSERT_FALSE(legacy_req.has_reported_jobs());

  bool committed = false;
  auto result = g_job_scheduler->ReconcileAndCommitCranedRegister(
      "node1", legacy_req, {}, [&] {
        committed = true;
        g_meta_container->CranedUp("node1", legacy_req.remote_meta());
        return true;
      });
  EXPECT_TRUE(result.accepted);
  EXPECT_TRUE(committed);
  EXPECT_TRUE(result.steps_to_free.contains(701));
  EXPECT_TRUE(result.steps_to_free.at(701).contains(kDaemonStepId));
}

TEST_F(NodeReconnectReconcileTest,
       SynthesizeDeferredWhileReconfiguringAndRunsAfterHandshakeExpires) {
  g_craned_keeper = std::make_unique<CranedKeeper>(2);
  auto stub = InstallStub("node1", /*disconnected=*/false);
  stub->SetSession(google::protobuf::util::TimeUtil::GetCurrentTime(),
                   "session");

  const std::unordered_map<job_id_t, std::set<step_id_t>> steps{
      {800, {kDaemonStepId}}};
  EXPECT_TRUE(g_craned_keeper->IsCranedReconfiguring("node1"));
  EXPECT_FALSE(
      SynthesizeDown("node1", steps, crane::grpc::JobStatus::Completed));
  EXPECT_EQ(IncomingQueueSize(), 0U);

  ExpireStubHandshake(stub);
  // Repeated registration token retries must not extend the grace window.
  stub->SetSession(google::protobuf::util::TimeUtil::GetCurrentTime(),
                   "session");
  EXPECT_FALSE(g_craned_keeper->IsCranedReconfiguring("node1"));
  EXPECT_TRUE(
      SynthesizeDown("node1", steps, crane::grpc::JobStatus::Completed));
  EXPECT_EQ(IncomingQueueSize(), 1U);
}

TEST_F(NodeReconnectReconcileTest,
       ReconcileRejectsContradictoryLiveAndLostStepAndCommitFailure) {
  AddRunningJob(801, {"node1"}, crane::grpc::JobStatus::Running,
                crane::grpc::JobStatus::Running);

  crane::grpc::CranedRegisterRequest req;
  req.set_craned_id("node1");
  auto* reported_job = req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(801);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;
  (*reported_job->mutable_step_status())[kPrimaryStepId] =
      crane::grpc::JobStatus::Completing;

  // Step 801.0 reported both live and lost -> reject without committing.
  bool committed = false;
  auto contradictory = g_job_scheduler->ReconcileAndCommitCranedRegister(
      "node1", req, {{801, {kPrimaryStepId}}}, [&] {
        committed = true;
        return true;
      });
  EXPECT_FALSE(contradictory.accepted);
  EXPECT_FALSE(committed);

  // Step 801.0 reported both pending_status_change and lost -> reject.
  crane::grpc::CranedRegisterRequest pending_and_lost_req;
  pending_and_lost_req.set_craned_id("node1");
  auto* pending_job = pending_and_lost_req.mutable_reported_jobs()->add_jobs();
  pending_job->set_job_id(801);
  (*pending_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;
  (*pending_and_lost_req.mutable_reported_jobs()
        ->mutable_pending_status_change_steps())[801]
      .add_steps(kPrimaryStepId);
  auto contradictory_pending =
      g_job_scheduler->ReconcileAndCommitCranedRegister(
          "node1", pending_and_lost_req, {{801, {kPrimaryStepId}}}, [&] {
            committed = true;
            return true;
          });
  EXPECT_FALSE(contradictory_pending.accepted);
  EXPECT_FALSE(committed);

  // Valid snapshot rejected when on_commit fails (e.g. token/disconnect race).
  auto commit_failed = g_job_scheduler->ReconcileAndCommitCranedRegister(
      "node1", req, {}, [&] { return false; });
  EXPECT_FALSE(commit_failed.accepted);
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
}

TEST_F(NodeReconnectReconcileTest,
       CompletingStepWithEmptyRunningNodesRemainsActiveAndRetried) {
  JobInCtld* job =
      AddRunningJob(802, {"node1"}, crane::grpc::JobStatus::Completing,
                    crane::grpc::JobStatus::Completing);
  auto* primary = job->PrimaryStep();
  ASSERT_NE(primary, nullptr);
  // Simulate a step that entered Completing with empty RunningNodes() (e.g.
  // terminal reported during Configuring or directly from Running).
  primary->SetRunningNodes({});
  primary->StepOnNodeCompleting("node1");
  primary->RequestTermination(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  IndexCleanupStep(802, kPrimaryStepId);

  crane::grpc::ConfigureCranedRequest cfg;
  g_job_scheduler->QueryRnJobOnCtldForNodeConfig("node1", &cfg);
  ASSERT_TRUE(cfg.job_steps().contains(802));
  EXPECT_TRUE(cfg.job_steps().at(802).step_status().contains(kPrimaryStepId));

  // Locally terminal Craned step in Completing schedules FreeSteps, not
  // TerminateSteps.
  crane::grpc::CranedRegisterRequest req;
  req.set_craned_id("node1");
  auto* reported_job = req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(802);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Completing;
  (*reported_job->mutable_step_status())[kPrimaryStepId] =
      crane::grpc::JobStatus::Completed;
  auto res = g_job_scheduler->ReconcileAndCommitCranedRegister(
      "node1", req, {}, [&] { return true; });
  EXPECT_TRUE(res.accepted);
  ASSERT_TRUE(res.steps_to_free.contains(802));
  EXPECT_TRUE(res.steps_to_free.at(802).contains(kPrimaryStepId));
  EXPECT_TRUE(res.steps_to_terminate.empty());

  // RetryCompletingSteps_ persists pending termination intent and synthesizes
  // offline cleanup for the empty-RunningNodes Completing step.
  ASSERT_TRUE(primary->NeedsTerminationPersistence());
  RetryCleanupSteps();
  WaitRpcPool();
  EXPECT_FALSE(primary->NeedsTerminationPersistence());
  EXPECT_EQ(IncomingQueueSize(), 1U);
}

TEST_F(NodeReconnectReconcileTest,
       OfflineFreeStepsSynthesisPreservesCancelledStatus) {
  JobInCtld* job =
      AddRunningJob(803, {"node1", "node2"}, crane::grpc::JobStatus::Running,
                    crane::grpc::JobStatus::Completing);
  auto* primary = job->PrimaryStep();
  ASSERT_NE(primary, nullptr);
  primary->StepOnNodeCompleting("node1");
  primary->StepOnNodeCompleting("node2");
  primary->RequestTermination(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  ASSERT_TRUE(SynthesizeDown("node2", {{803, {kPrimaryStepId}}},
                             crane::grpc::JobStatus::Completed));
  DrainIncomingStatusQueue();
  EXPECT_EQ(primary->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(primary->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  EXPECT_FALSE(primary->RunningNodes().contains("node2"));
  EXPECT_TRUE(primary->RunningNodes().contains("node1"));
}

TEST_F(NodeReconnectReconcileTest,
       StaleSyntheticDownEventDroppedAfterCranedUpWhileRealStatusChangeKept) {
  JobInCtld* job = AddRunningJob(900, {"node1", "node2"},
                                 crane::grpc::JobStatus::Completing);
  // Also verify that starting reconfiguration while still offline at the same
  // epoch drops a previously queued synthetic event.
  g_craned_keeper = std::make_unique<CranedKeeper>(2);
  auto stub1 = InstallStub("node1", /*disconnected=*/false);
  const std::unordered_map<job_id_t, std::set<step_id_t>> steps{
      {900, {kDaemonStepId}}};
  ASSERT_TRUE(
      SynthesizeDown("node1", steps, crane::grpc::JobStatus::Completed));
  ASSERT_EQ(IncomingQueueSize(), 1U);
  stub1->SetSession(google::protobuf::util::TimeUtil::GetCurrentTime(),
                    "session1");
  ASSERT_TRUE(g_craned_keeper->IsCranedReconfiguring("node1"));
  DrainIncomingStatusQueue();
  EXPECT_TRUE(job->DaemonStep()->RunningNodes().contains("node1"));

  // Re-synthesize after handshake expires, then bring node1 online before
  // draining (bumping online_epoch).
  ExpireStubHandshake(stub1);
  ASSERT_TRUE(
      SynthesizeDown("node1", steps, crane::grpc::JobStatus::Completed));
  ASSERT_EQ(IncomingQueueSize(), 1U);
  g_meta_container->CranedUp("node1", {});
  EXPECT_TRUE(g_meta_container->CheckCranedOnline("node1"));

  // Drain: the stale synthetic Completed for node1 must be dropped so node1
  // remains in RunningNodes() waiting for real FreeSteps cleanup.
  DrainIncomingStatusQueue();
  EXPECT_TRUE(job->DaemonStep()->RunningNodes().contains("node1"));
  EXPECT_EQ(job->DaemonStep()->Status(), crane::grpc::JobStatus::Completing);

  // A real StepStatusChangeAsync (no synthetic_down_epoch) for node1 IS
  // processed normally.
  g_job_scheduler->StepStatusChangeAsync(
      900, kDaemonStepId, "node1", crane::grpc::JobStatus::Completed, 0,
      "RealCleanupDone", google::protobuf::util::TimeUtil::GetCurrentTime());
  DrainIncomingStatusQueue();
  EXPECT_FALSE(job->DaemonStep()->RunningNodes().contains("node1"));
}

TEST_F(NodeReconnectReconcileTest,
       ReconcileReplaysTerminationForRunningStepAfterExecuteStepsFailure) {
  g_craned_keeper = std::make_unique<CranedKeeper>(2);
  g_meta_container->CranedUp("node1", {});
  auto stub2 = InstallStub("node2", /*disconnected=*/false);
  const auto token2 = google::protobuf::util::TimeUtil::GetCurrentTime();
  stub2->SetSession(token2, "session2");
  ASSERT_TRUE(g_craned_keeper->IsCranedReconfiguring("node2"));

  JobInCtld* job =
      AddRunningJob(901, {"node1", "node2"}, crane::grpc::JobStatus::Running,
                    crane::grpc::JobStatus::Running);
  auto* primary = job->PrimaryStep();
  ASSERT_NE(primary, nullptr);

  // node1 fails ExecuteSteps while node2 is reconfiguring.
  HandleExecFailure("node1", {{901, {kPrimaryStepId}}});
  WaitRpcPool();
  DrainIncomingStatusQueue();

  // Global primary step stays Running because only node1 reached Completing,
  // but termination intent is recorded durably on the step.
  EXPECT_EQ(primary->Status(), crane::grpc::JobStatus::Running);
  EXPECT_TRUE(primary->TerminationRequested());
  EXPECT_TRUE(primary->CompletingNodes().contains("node1"));
  EXPECT_FALSE(primary->CompletingNodes().contains("node2"));

  // node2 finishes registration reporting the step still live (even if a
  // Starting status change is queued in pending_status_change_steps).
  crane::grpc::CranedRegisterRequest req;
  req.set_craned_id("node2");
  auto* reported_job = req.mutable_reported_jobs()->add_jobs();
  reported_job->set_job_id(901);
  (*reported_job->mutable_step_status())[kDaemonStepId] =
      crane::grpc::JobStatus::Running;
  (*reported_job->mutable_step_status())[kPrimaryStepId] =
      crane::grpc::JobStatus::Running;
  (*req.mutable_reported_jobs()->mutable_pending_status_change_steps())[901]
      .add_steps(kPrimaryStepId);

  bool committed = false;
  auto result =
      g_job_scheduler->ReconcileAndCommitCranedRegister("node2", req, {}, [&] {
        auto numa =
            g_meta_container->TryCranedUp("node2", req.remote_meta(), [&] {
              return g_craned_keeper->GetCranedStub("node2") == stub2 &&
                     stub2->TrySetReady(token2);
            });
        if (!numa.has_value()) return false;
        committed = true;
        return true;
      });
  EXPECT_TRUE(result.accepted);
  EXPECT_TRUE(committed);
  const auto source = crane::grpc::TERMINATE_SOURCE_USER_CANCEL;
  ASSERT_TRUE(result.steps_to_terminate.contains(source));
  ASSERT_TRUE(result.steps_to_terminate.at(source).contains(901));
  EXPECT_TRUE(
      result.steps_to_terminate.at(source).at(901).contains(kPrimaryStepId));
  // Level-triggered intent remains set until node2 actually reports Completing.
  EXPECT_TRUE(primary->TerminationRequested());
}

TEST_F(
    NodeReconnectReconcileTest,
    TerminationIntentPersistsAcrossRecoveryAndSuppressesConfiguringExecution) {
  JobInCtld* job =
      AddRunningJob(902, {"node1"}, crane::grpc::JobStatus::Running,
                    crane::grpc::JobStatus::Configuring);
  auto* primary = job->PrimaryStep();
  ASSERT_NE(primary, nullptr);
  ASSERT_FALSE(job->CancelRequested());

  EXPECT_TRUE(
      primary->RequestTermination(crane::grpc::TERMINATE_SOURCE_PREEMPT));
  EXPECT_FALSE(
      primary->RequestTermination(crane::grpc::TERMINATE_SOURCE_USER_CANCEL));
  EXPECT_EQ(primary->TerminateSource(), crane::grpc::TERMINATE_SOURCE_PREEMPT);
  EXPECT_TRUE(primary->RuntimeAttr().has_terminate_source());
  EXPECT_EQ(primary->RuntimeAttr().terminate_source(),
            crane::grpc::TERMINATE_SOURCE_PREEMPT);

  // Verify RecoverFromDb restores termination intent.
  crane::grpc::StepInEmbeddedDb step_in_db;
  *step_in_db.mutable_runtime_attr() = primary->RuntimeAttr();
  *step_in_db.mutable_step_to_ctld() = primary->StepToCtld();
  CommonStepInCtld recovered;
  recovered.RecoverFromDb(*job, step_in_db);
  EXPECT_TRUE(recovered.TerminationRequested());
  EXPECT_EQ(recovered.TerminateSource(), crane::grpc::TERMINATE_SOURCE_PREEMPT);

  // Completing configuration on a step with TerminationRequested() must emit
  // craned_cancel_steps instead of craned_step_exec_map even when
  // job->CancelRequested() is false.
  StepStatusChangeContext ctx;
  auto finished = primary->StepStatusChange(
      crane::grpc::JobStatus::Starting, 0, "Configured", "node1",
      google::protobuf::util::TimeUtil::GetCurrentTime(), &ctx);
  EXPECT_FALSE(finished.has_value());
  EXPECT_TRUE(ctx.craned_step_exec_map.empty());
  ASSERT_TRUE(ctx.craned_cancel_steps.contains("node1"));
  EXPECT_TRUE(
      ctx.craned_cancel_steps.at("node1").at(902).contains(kPrimaryStepId));
}

TEST_F(
    NodeReconnectReconcileTest,
    RetryCompletingStepsSynthesizesForTerminatingRunningStepAfterHandshakeExpires) {
  g_craned_keeper = std::make_unique<CranedKeeper>(2);
  g_meta_container->CranedUp("node1", {});
  auto stub2 = InstallStub("node2", /*disconnected=*/false);
  stub2->SetSession(google::protobuf::util::TimeUtil::GetCurrentTime(),
                    "session2");

  JobInCtld* job =
      AddRunningJob(903, {"node1", "node2"}, crane::grpc::JobStatus::Running,
                    crane::grpc::JobStatus::Running);
  auto* primary = job->PrimaryStep();
  ASSERT_NE(primary, nullptr);
  primary->StepOnNodeCompleting("node1");
  primary->RequestTermination(crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  IndexCleanupStep(903, kPrimaryStepId);

  // While node2 is reconfiguring, RetryCompletingSteps_ defers synthesis.
  RetryCleanupSteps();
  WaitRpcPool();
  EXPECT_EQ(IncomingQueueSize(), 0U);

  // Once handshake expires, RetryCompletingSteps_ synthesizes Completing +
  // Cancelled(EC_TERMINATED) for offline node2 (not Completed(0)), and does not
  // re-dispatch to already-completing node1.
  ExpireStubHandshake(stub2);
  RetryCleanupSteps();
  WaitRpcPool();
  EXPECT_EQ(IncomingQueueSize(), 2U);

  DrainIncomingStatusQueue();
  WaitRpcPool();
  EXPECT_EQ(primary->Status(), crane::grpc::JobStatus::Completing);
  EXPECT_EQ(primary->PendingFinalStatus(), crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(primary->PendingFinalExitCode(), ExitCode::EC_TERMINATED);
  EXPECT_FALSE(primary->RunningNodes().contains("node2"));
  EXPECT_TRUE(primary->RunningNodes().contains("node1"));

  // Once online node1 finishes FreeSteps cleanup with Completed(0), the step
  // must finalize as Cancelled(EC_TERMINATED), not Completed(0).
  StepStatusChangeContext ctx;
  primary->StepStatusChange(
      crane::grpc::JobStatus::Completed, 0, "CleanupDone", "node1",
      google::protobuf::util::TimeUtil::GetCurrentTime(), &ctx);
  EXPECT_EQ(job->PrimaryStepStatus(), crane::grpc::JobStatus::Cancelled);
  EXPECT_EQ(job->PrimaryStepExitCode(), ExitCode::EC_TERMINATED);
}

TEST_F(NodeReconnectReconcileTest,
       ReconnectReverseConnAndScheduleHaveNoLockOrderCycle) {
  g_craned_keeper = std::make_unique<CranedKeeper>(2);
  auto stub1 = InstallStub("node1", /*disconnected=*/false);

  auto make_token = [](int64_t sec) {
    RegToken t;
    t.set_seconds(sec);
    t.set_nanos(0);
    return t;
  };
  auto commit_register = [&](const RegToken& token) {
    auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
    crane::grpc::CranedRegisterRequest req;
    req.set_craned_id("node1");
    (void)req.mutable_reported_jobs();
    return g_job_scheduler->ReconcileAndCommitCranedRegister(
        "node1", req, {}, [&]() -> bool {
          return g_meta_container
              ->TryCranedUp("node1", req.remote_meta(),
                            [&]() -> bool {
                              return g_craned_keeper->GetCranedStub("node1") ==
                                         stub1 &&
                                     stub1->TrySetReady(token);
                            })
              .has_value();
        });
  };
  auto trigger_reverse_conn = [&](const RegToken& token) {
    auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
    g_meta_container->CranedDown("node1", [&] {
      auto stub = g_craned_keeper->GetCranedStub("node1");
      if (stub != nullptr) {
        stub->SetSession(token, "session1");
      } else {
        g_craned_keeper->PutNodeIntoUnavailSet("node1", token);
      }
    });
  };

  // Exercise all three lock-order paths sequentially first so Abseil's
  // DebugOnlyDeadlockCheck observes every edge in the global lock graph:
  //   1. Schedule: ResReduceEvents -> Pending -> Running -> Indexes -> NodeMeta
  //   2. ReverseConn: ResReduceEvents -> Partition -> NodeMeta -> Keeper ->
  //   Stub
  //   3. Register: Running -> Indexes -> Partition -> NodeMeta -> Keeper ->
  //   Stub
  SimulateScheduleLockOrder("node1");

  const auto token1 = make_token(100);
  trigger_reverse_conn(token1);
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
  EXPECT_TRUE(g_craned_keeper->IsCranedReconfiguring("node1"));
  EXPECT_TRUE(commit_register(token1).accepted);
  EXPECT_TRUE(g_meta_container->CheckCranedOnline("node1"));
  EXPECT_FALSE(g_craned_keeper->IsCranedReconfiguring("node1"));

  // Installing a newer token via CranedDown while node1 is online must take
  // node1 offline atomically and cause a stale token1 register commit to fail
  // without flipping node1 online.
  const auto token2 = make_token(200);
  trigger_reverse_conn(token2);
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
  EXPECT_TRUE(g_craned_keeper->IsCranedReconfiguring("node1"));
  EXPECT_FALSE(commit_register(token1).accepted);
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
  EXPECT_TRUE(stub1->CheckToken(token2));

  // Stress all three paths concurrently to catch any real deadlock or
  // lock-order inversion between reconnects and scheduling.
  constexpr int kIterations = 100;
  std::atomic<int64_t> latest_token_sec{300};
  std::atomic<bool> stop{false};

  std::thread sched_thread([&] {
    while (!stop.load(std::memory_order_acquire)) {
      SimulateScheduleLockOrder("node1");
    }
  });
  std::thread reverse_conn_thread([&] {
    for (int i = 0; i < kIterations; ++i) {
      const int64_t sec =
          latest_token_sec.fetch_add(1, std::memory_order_acq_rel) + 1;
      trigger_reverse_conn(make_token(sec));
    }
  });
  std::thread register_thread([&] {
    for (int i = 0; i < kIterations; ++i) {
      const int64_t sec = latest_token_sec.load(std::memory_order_acquire);
      (void)commit_register(make_token(sec));
    }
  });

  reverse_conn_thread.join();
  register_thread.join();
  stop.store(true, std::memory_order_release);
  sched_thread.join();

  // Final fresh handshake after concurrent churn must converge cleanly online.
  const auto final_token =
      make_token(latest_token_sec.load(std::memory_order_acquire) + 100);
  trigger_reverse_conn(final_token);
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
  EXPECT_TRUE(commit_register(final_token).accepted);
  EXPECT_TRUE(g_meta_container->CheckCranedOnline("node1"));

  // Also verify PutNodeIntoUnavailSet atomically marks node1 reconfiguring
  // before flipping alive=false without violating the lock order.
  const auto unavail_token =
      make_token(latest_token_sec.load(std::memory_order_acquire) + 200);
  EXPECT_TRUE(g_craned_keeper->PutNodeIntoUnavailSet("node1", unavail_token));
  EXPECT_FALSE(g_meta_container->CheckCranedOnline("node1"));
  EXPECT_TRUE(g_craned_keeper->IsCranedReconfiguring("node1"));
}

}  // namespace Ctld
