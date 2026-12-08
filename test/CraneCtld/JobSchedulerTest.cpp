// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <memory>
#include <utility>
#include <vector>

#include "Accounting/AccountMetaContainer.h"
#include "Array.h"
#include "Database/EmbeddedDbClient.h"
#include "Database/RocksDbEmbeddedStore.h"
#include "JobScheduler.h"
#include "Node/CranedMetaContainer.h"
#include "RpcService/CranedKeeper.h"

namespace Ctld {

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
    job_.SetCranedIds(std::move(craned_ids));
    job_.SetStepResAvail(allocation);
    job_.SetAllocatedRes(std::move(allocation));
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
      const crane::grpc::StepToCtld& request, step_id_t step_id = 1) {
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
  for (step_id_t id = 1; id <= 3; ++id) {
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

  auto released = job_.EraseStep(1);
  ASSERT_NE(released, nullptr);
  scheduled.clear();
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  EXPECT_EQ(scheduled.front()->StepId(), 3);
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
    conflicting.mutable_runtime_attr()->set_step_id(3);
    conflicting.mutable_runtime_attr()->set_step_db_id(43);
    std::vector<crane::grpc::StepInEmbeddedDb> records{
        SaveStep(*scheduled.front()), conflicting};
    Ctld::JobInCtld recovered;
    recovered.SetFieldsByJobToCtld(job_.JobToCtld());
    recovered.SetFieldsByRuntimeAttrOfJob(job_.RuntimeAttr());
    recovered.SetReqTotalResView(job_.req_total_res_view);
    std::vector<Ctld::step_db_id_t> rejected;
    Ctld::JobScheduler::RecoverJobSteps(recovered, records, rejected);
    EXPECT_EQ(recovered.GetAffinityManager("node0"), nullptr);
    recovered.InitAffinityManager("node0", NumaTopology());
    EXPECT_EQ(rejected, (std::vector<Ctld::step_db_id_t>{43}));
    EXPECT_EQ(recovered.GetStep(3), nullptr);
    ASSERT_NE(recovered.GetStep(1), nullptr);
    EXPECT_EQ(recovered.GetStep(1)->Status(), status);
    EXPECT_EQ(
        recovered.GetStep(1)->AllocatedRes().At("node0").GetCpuSet().core_ids,
        (std::set<uint32_t>{0, 2}));
    EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().core_ids,
              (std::set<uint32_t>{1, 3}));
    EXPECT_EQ(recovered.StepResAvail().At("node0").GetMemoryBytes(),
              2 * kMemPerCpu);

    auto next = MakeStep(CpuStepRequest(), 2);
    next->job = &recovered;
    ASSERT_TRUE(Admit(next.get()).has_value());
    recovered.AddStep(std::move(next));
    std::vector<Ctld::CommonStepInCtld*> new_steps;
    ASSERT_EQ(recovered.SchedulePendingSteps(&new_steps), 1);
    ASSERT_EQ(new_steps.size(), 1);
    EXPECT_EQ(new_steps.front()->StepId(), 2);
    EXPECT_EQ(new_steps.front()->task_res_map.at(0).GetCpuSet().core_ids,
              (std::set<uint32_t>{1, 3}));
    recovered.EraseStep(1);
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
  auto launcher = MakeStep(launcher_request, 1);
  ASSERT_TRUE(Admit(launcher.get()).has_value());
  job_.AddStep(std::move(launcher));
  std::vector<Ctld::CommonStepInCtld*> scheduled;
  ASSERT_EQ(job_.SchedulePendingSteps(&scheduled), 1);
  ASSERT_EQ(scheduled.size(), 1);
  auto terminal = SaveStep(*scheduled.front());
  terminal.mutable_step_to_ctld()->set_external_launcher(false);
  terminal.mutable_runtime_attr()->set_step_id(2);
  terminal.mutable_runtime_attr()->set_status(crane::grpc::Completed);
  auto pending = terminal;
  pending.mutable_runtime_attr()->set_step_id(3);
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
  ASSERT_NE(recovered.GetStep(1), nullptr);
  EXPECT_EQ(recovered.StepResAvail().At("node0").GetCpuSet().core_ids,
            (std::set<uint32_t>{0, 1, 2, 3}));
  EXPECT_EQ(recovered.StepResAvail().At("node0").GetMemoryBytes(),
            kJobMemPerNode);
  recovered.EraseStep(1);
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
      EXPECT_EQ(job_.GetStep(1), nullptr);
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
  }
  void TearDown() override {
    if (g_job_scheduler) {
      g_job_scheduler->m_cancel_job_async_handle_->close();
      loop_->run();
    }
    g_job_scheduler.reset();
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
  stub->SetRegToken(google::protobuf::util::TimeUtil::GetCurrentTime());

  const std::unordered_map<job_id_t, std::set<step_id_t>> steps{
      {800, {kDaemonStepId}}};
  EXPECT_TRUE(g_craned_keeper->IsCranedReconfiguring("node1"));
  EXPECT_FALSE(
      SynthesizeDown("node1", steps, crane::grpc::JobStatus::Completed));
  EXPECT_EQ(IncomingQueueSize(), 0U);

  ExpireStubHandshake(stub);
  // Repeated registration token retries must not extend the grace window.
  stub->SetRegToken(google::protobuf::util::TimeUtil::GetCurrentTime());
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
  stub1->SetRegToken(google::protobuf::util::TimeUtil::GetCurrentTime());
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
  stub2->SetRegToken(token2);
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
        if (!stub2->TrySetReady(token2)) return false;
        committed = true;
        g_meta_container->CranedUp("node2", req.remote_meta());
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
  stub2->SetRegToken(google::protobuf::util::TimeUtil::GetCurrentTime());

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

}  // namespace Ctld
