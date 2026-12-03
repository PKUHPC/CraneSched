// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>

#include <algorithm>
#include <filesystem>
#include <future>
#include <memory>
#include <utility>
#include <vector>

#include "Accounting/AccountMetaContainer.h"
#include "Array.h"
#include "Database/EmbeddedDbClient.h"
#include "Database/RocksDbEmbeddedStore.h"
#include "JobScheduler.h"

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

  Ctld::JobInCtld job_;

 private:
  decltype(g_config.Partitions) original_partitions_;
  decltype(g_config.Nodes) original_nodes_;
};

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
    bool fail_commit{false};
    std::function<void()> before_commit;
    std::function<bool()> before_job_update;
    bool UpdateRuntimeAttrOfJobIfExists(
        txn_id_t txn, db_id_t id,
        const crane::grpc::RuntimeAttrOfJob& attr) override {
      if (before_job_update && !before_job_update()) return false;
      return RocksDbEmbeddedStore::UpdateRuntimeAttrOfJobIfExists(txn, id,
                                                                  attr);
    }
    bool CommitTerminal(const TerminalBatch& batch) override {
      if (auto hook = std::exchange(before_commit, {})) hook();
      if (std::exchange(fail_commit, false)) return false;
      return RocksDbEmbeddedStore::CommitTerminal(batch);
    }
  };

  void CheckFailedAllocationRetry() {
    auto& scheduler = *g_job_scheduler;
    auto& accounts = *g_account_meta_container;
    auto& store = static_cast<FailingStore&>(*g_embedded_db_client);
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld request;
    request.set_type(crane::grpc::Batch);
    request.set_uid(::getuid());
    request.mutable_time_limit()->set_seconds(120);
    job->SetFieldsByJobToCtld(request);
    job->account_chain.emplace_back("test-account");
    job->SetStatus(crane::grpc::Configuring);
    ASSERT_TRUE(store.AppendJobsToPendingAndAdvanceJobIds({job.get()}, {}));
    const auto db_id = job->JobDbId();
    const auto id = job->JobId();
    const auto qos = job->qos;
    const auto username = job->Username();
    accounts.UserAddJob(username, 1);
    accounts.DoMallocResource_(id, username, job->account_chain, qos,
                               job->partition_id,
                               MetaResource{.resource = job->allocated_res_view,
                                            .jobs_count = 1,
                                            .submit_jobs_count = 1,
                                            .wall_time = job->time_limit});
    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->job = job.get();
    daemon->job_id = id;
    daemon->MutableStepToCtld()->set_job_id(id);
    daemon->SetJobDbId(db_id);
    daemon->SetStepType(crane::grpc::DAEMON);
    daemon->SetStatus(crane::grpc::Configuring);
    ASSERT_TRUE(store.AppendSteps({daemon.get()}));
    const auto step_db_id = daemon->StepDbId();
    job->SetDaemonStep(std::move(daemon));
    job->SetStatus(crane::grpc::Failed);
    job->SetExitCode(ExitCode::EC_CGROUP_ERR);
    job->SetEndTime(absl::Now());
    scheduler.m_failed_allocations_.push_back(std::move(job));

    std::chrono::steady_clock::time_point failed_at;
    store.fail_commit = true;
    store.before_commit = [&] {
      failed_at = std::chrono::steady_clock::now();
      store.before_commit = [&] {
        scheduler.m_thread_stop_ = true;
        EXPECT_GE(std::chrono::steady_clock::now() - failed_at,
                  std::chrono::milliseconds(kJobScheduleIntervalMs));
        ASSERT_EQ(scheduler.m_failed_allocations_.size(), 1U);
        ExpectSubmitSlots(scheduler.m_failed_allocations_.front()->qos, 1);
        EXPECT_TRUE(accounts.UserHasJob(username));
        crane::grpc::JobInEmbeddedDb active;
        ASSERT_TRUE(store.FetchJobDataInDb(0, db_id, &active));
        EXPECT_EQ(active.runtime_attr().status(), crane::grpc::Configuring);
        EXPECT_EQ(store.GetOutboxStats().value().records, 0U);
      };
    };
    scheduler.ScheduleThread_();
    EXPECT_TRUE(scheduler.m_failed_allocations_.empty());
    EXPECT_FALSE(accounts.UserHasJob(username));
    accounts.m_qos_meta_map_.if_contains(qos, [](const auto& entry) {
      EXPECT_EQ(entry.second.submit_jobs_count, 0U);
      EXPECT_EQ(entry.second.jobs_count, 0U);
    });
    std::vector<EmbeddedDbClient::OutboxEntry> entries;
    ASSERT_TRUE(store.ReadOutbox("", 3, &entries));
    ASSERT_EQ(entries.size(), 2U);
    crane::grpc::JobInEmbeddedDb archived_job;
    crane::grpc::StepInEmbeddedDb archived_step;
    ASSERT_TRUE(archived_job.ParseFromString(entries[0].value));
    ASSERT_TRUE(archived_step.ParseFromString(entries[1].value));
    EXPECT_EQ(archived_job.runtime_attr().job_db_id(), db_id);
    EXPECT_EQ(archived_job.runtime_attr().status(), crane::grpc::Failed);
    EXPECT_EQ(archived_job.runtime_attr().exit_code(), ExitCode::EC_CGROUP_ERR);
    EXPECT_EQ(archived_step.runtime_attr().job_db_id(), db_id);
    EXPECT_EQ(archived_step.runtime_attr().step_db_id(), step_db_id);
    EXPECT_EQ(archived_step.runtime_attr().status(), crane::grpc::Failed);
    EXPECT_EQ(archived_step.runtime_attr().exit_code(),
              ExitCode::EC_CGROUP_ERR);
  }

  void CheckCancellationPurgeOrdering() {
    using namespace std::chrono_literals;
    auto& scheduler = *g_job_scheduler;
    auto* store = static_cast<FailingStore*>(g_embedded_db_client.get());
    auto job = std::make_unique<JobInCtld>();
    crane::grpc::JobToCtld request;
    request.set_type(crane::grpc::Batch);
    request.set_uid(::getuid());
    request.mutable_time_limit()->set_seconds(120);
    job->SetFieldsByJobToCtld(request);
    job->SetStatus(crane::grpc::Pending);
    job->account_chain.emplace_back("test-account");
    ASSERT_TRUE(store->AppendJobsToPendingAndAdvanceJobIds({job.get()}, {}));
    g_account_meta_container->MallocMetaSubmitResource(*job, 1);
    const auto db_id = job->JobDbId();
    const auto id = job->JobId();
    job->AddDependent(crane::grpc::AFTER_ANY, 910);
    scheduler.m_cancel_job_queue_.enqueue(
        JobScheduler::CancelPendingJobQueueElem{.job = std::move(job)});
    ASSERT_TRUE(scheduler.m_pending_job_map_.empty());
    EXPECT_FALSE(scheduler.PurgeJobHistory());
    std::promise<void> entered, release, purge_started;
    auto gate = release.get_future();
    store->before_commit = [&] {
      entered.set_value();
      gate.wait();
    };
    store->fail_commit = true;
    auto cancel = std::async(std::launch::async,
                             [&] { scheduler.CleanCancelJobQueueCb_(); });
    const auto reached = entered.get_future().wait_for(3s);
    if (reached != std::future_status::ready) {
      release.set_value();
      cancel.get();
      FAIL() << "cancellation did not reach durable commit";
    }
    auto purge = std::async(std::launch::async, [&] {
      purge_started.set_value();
      return scheduler.PurgeJobHistory();
    });
    purge_started.get_future().wait();
    EXPECT_EQ(purge.wait_for(75ms), std::future_status::timeout);
    release.set_value();
    cancel.get();
    EXPECT_FALSE(purge.get());
    ASSERT_EQ(scheduler.m_cancel_retry_.size(), 1U);
    auto& retained = std::get<JobScheduler::CancelPendingJobQueueElem>(
        scheduler.m_cancel_retry_.front());
    ASSERT_TRUE(retained.job);
    ExpectSubmitSlots(retained.job->qos, 1);
    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(store->FetchJobDataInDb(0, db_id, &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Pending);
    JobScheduler::DependencyEvent ev;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(ev));
    scheduler.m_cancel_retry_after_ = {};
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_TRUE(scheduler.m_cancel_retry_.empty());
    std::vector<EmbeddedDbClient::OutboxEntry> history;
    ASSERT_TRUE(store->ReadOutbox("", 8, &history));
    ASSERT_EQ(history.size(), 1U);
    ASSERT_TRUE(stored.ParseFromString(history.front().value));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Cancelled);
    EXPECT_EQ(stored.runtime_attr().job_id(), id);
    ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(ev));
    EXPECT_EQ(ev.dependent_job_id, 910U);
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(ev));
    g_account_meta_container->m_qos_meta_map_.if_contains(
        request.qos(), [](const auto& entry) {
          EXPECT_EQ(entry.second.submit_jobs_count, 0U);
        });
  }

  void CheckHoldSerialization() {
    using namespace std::chrono_literals;
    auto& scheduler = *g_job_scheduler;
    auto* job = MakeParent(scheduler);
    auto* store = static_cast<FailingStore*>(g_embedded_db_client.get());
    const auto id = job->JobId();
    const auto db_id = job->JobDbId();
    ASSERT_EQ(scheduler.SetHoldForJobInRamAndDb_(id, true, true),
              CraneErrCode::SUCCESS);
    std::promise<void> entered, release;
    auto gate = release.get_future();
    store->before_job_update = [&] {
      entered.set_value();
      gate.wait();
      return false;
    };
    auto clear = std::async(std::launch::async, [&] {
      return scheduler.SetHoldForJobInRamAndDb_(id, false, true);
    });
    auto reached = entered.get_future().wait_for(3s);
    if (reached != std::future_status::ready) {
      release.set_value();
      clear.get();
      FAIL() << "release did not reach store";
    }
    const bool unlocked = scheduler.m_pending_job_map_mtx_.TryLock();
    if (unlocked) scheduler.m_pending_job_map_mtx_.Unlock();
    EXPECT_FALSE(unlocked);
    release.set_value();
    EXPECT_EQ(clear.get(), CraneErrCode::ERR_UPDATE_DATABASE);
    EXPECT_TRUE(job->Held());
    EXPECT_TRUE(job->RuntimeAttr().held_by_admin());
    store->before_job_update = {};
    ASSERT_EQ(scheduler.SetHoldForJobInRamAndDb_(id, false, true),
              CraneErrCode::SUCCESS);
    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(store->FetchJobDataInDb(0, db_id, &stored));
    EXPECT_FALSE(stored.runtime_attr().held());
    EXPECT_FALSE(stored.runtime_attr().held_by_admin());
    ASSERT_TRUE(store->PurgeEndedJobs({{id, db_id}}));
    EXPECT_EQ(scheduler.SetHoldForJobInRamAndDb_(id, true, true),
              CraneErrCode::ERR_UPDATE_DATABASE);
    EXPECT_FALSE(job->Held());
    EXPECT_FALSE(job->RuntimeAttr().held_by_admin());
  }

  void ExerciseFailedRequeue(bool parent_deadline) {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    auto& arrays = *scheduler.m_array_manager_;
    auto child = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_TRUE(child);
    child->SetCranedIds({"node0"});
    child->SetStatus(crane::grpc::Running);
    ASSERT_TRUE(g_embedded_db_client->UpdateRuntimeAttrOfJob(
        0, child->JobDbId(), child->RuntimeAttr()));
    child->SetStatus(crane::grpc::Failed);
    child->SetExitCode(17);
    if (parent_deadline)
      arrays.RecordParentTerminalResult(parent->JobId(), crane::grpc::Deadline,
                                        ExitCode::EC_REACHED_DEADLINE);
    EmbeddedDbClient::TerminalBatch batch;
    crane::grpc::JobInEmbeddedDb snapshot;
    *snapshot.mutable_job_to_ctld() = child->JobToCtld();
    *snapshot.mutable_runtime_attr() = child->RuntimeAttr();
    batch.jobs.push_back(snapshot);
    batch.successors.emplace(child->JobDbId(),
                             child->RequeueSuccessor(absl::Now()));
    std::vector<ArrayManager::FinalizedArrayParent> finalized;
    static_cast<FailingStore*>(g_embedded_db_client.get())->fail_commit = true;
    EXPECT_FALSE(arrays.CommitTerminal(batch, {}, {}, &finalized));
    crane::grpc::JobInEmbeddedDb stored;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child->JobDbId(), &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Running);
    EXPECT_TRUE(finalized.empty());
    std::vector<EmbeddedDbClient::OutboxEntry> outbox;
    ASSERT_TRUE(g_embedded_db_client->ReadOutbox("", 10, &outbox));
    EXPECT_TRUE(outbox.empty());
    ASSERT_TRUE(arrays.CommitTerminal(batch, {}, {}, &finalized));
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, child->JobDbId(), &stored));
    EXPECT_EQ(stored.runtime_attr().status(), crane::grpc::Pending);
    EXPECT_EQ(stored.runtime_attr().requeue_count(), 1);
    ASSERT_TRUE(g_embedded_db_client->ReadOutbox("", 10, &outbox));
    EXPECT_EQ(outbox.size(), 1);
    EXPECT_TRUE(finalized.empty());
    EXPECT_EQ(arrays.UnfinishedChildJobIdsForParent(parent->JobId()).size(), 1);
    ExpectSubmitSlots(parent->qos, 1);
  }

  void ExercisePendingChildCancellation() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    const auto parent_identity = parent->RuntimeAttr();
    const auto qos = parent->qos;
    AddParentDependents(parent);
    auto child = scheduler.m_array_manager_->MaterializeChildForAllocation(
        parent, absl::Now());
    ASSERT_NE(child, nullptr);
    child->ResetForRequeue();
    const auto child_identity = child->RuntimeAttr();
    scheduler.RequeueRecoveredJobIntoPendingQueueLock_(std::move(child));
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      auto ids = scheduler.CancelArrayParentNoLock_(
          parent->JobId(), crane::grpc::Cancelled, ExitCode::EC_TERMINATED,
          true);
      ASSERT_EQ(ids, std::vector<job_id_t>{child_identity.job_id()});
      scheduler.CancelArrayParentNoLock_(parent->JobId(),
                                         crane::grpc::Cancelled,
                                         ExitCode::EC_TERMINATED, true);
    }
    EXPECT_FALSE(
        scheduler.m_pending_job_map_.contains(child_identity.job_id()));
    ExpectSubmitSlots(qos, 1);
    auto& store = static_cast<FailingStore&>(*g_embedded_db_client);
    store.fail_commit = true;
    scheduler.CleanCancelJobQueueCb_();
    crane::grpc::JobInEmbeddedDb active;
    ASSERT_TRUE(
        store.FetchJobDataInDb(0, parent_identity.job_db_id(), &active));
    EXPECT_EQ(active.runtime_attr().status(), crane::grpc::Pending);
    ASSERT_TRUE(store.FetchJobDataInDb(0, child_identity.job_db_id(), &active));
    EXPECT_EQ(active.runtime_attr().status(), crane::grpc::Pending);
    std::vector<EmbeddedDbClient::OutboxEntry> entries;
    ASSERT_TRUE(store.ReadOutbox("", 8, &entries));
    EXPECT_TRUE(entries.empty());
    ExpectSubmitSlots(qos, 1);
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));

    scheduler.m_cancel_retry_after_ = {};
    scheduler.CleanCancelJobQueueCb_();
    crane::grpc::RuntimeAttrOfJob archived_child;
    ASSERT_NO_FATAL_FAILURE(ReadArchivedJob(child_identity, &archived_child));
    EXPECT_EQ(archived_child.status(), crane::grpc::Cancelled);
    ASSERT_TRUE(store.ReadOutbox("", 8, &entries));
    EXPECT_EQ(entries.size(), 2U);
    ExpectSettledParent(parent_identity, qos, crane::grpc::Cancelled,
                        ExitCode::EC_TERMINATED);
  }

  void ExerciseTerminationBeforeChildCompletion(crane::grpc::JobStatus status) {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    const auto parent_identity = parent->RuntimeAttr();
    const auto qos = parent->qos;
    auto child = scheduler.m_array_manager_->MaterializeChildForAllocation(
        parent, absl::Now());
    ASSERT_NE(child, nullptr);
    const auto child_identity = child->RuntimeAttr();
    ASSERT_NO_FATAL_FAILURE(RegisterConfiguringChild(std::move(child)));
    AddParentDependents(parent);
    const auto code = status == crane::grpc::Deadline
                          ? ExitCode::EC_REACHED_DEADLINE
                          : ExitCode::EC_TERMINATED;
    if (status == crane::grpc::Deadline) {
      scheduler.m_job_deadline_timer_queue_.enqueue(parent->JobId());
      scheduler.CancelDeadlineJobCb_();
    } else {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent->JobId(), status, code, false);
    }
    EXPECT_EQ(parent->Status(), crane::grpc::Pending);
    EXPECT_EQ(parent->StartTime(), absl::UnixEpoch());
    EXPECT_EQ(parent->EndTime(), absl::UnixEpoch());
    EXPECT_EQ(scheduler.m_array_manager_->MaterializeChildForAllocation(
                  parent, absl::Now()),
              nullptr);
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));

    // The last child finishes before the cancellation queue consumes the
    // parent.
    ASSERT_NO_FATAL_FAILURE(ReportChildTermination(child_identity.job_id(),
                                                   crane::grpc::Failed, 17));
    crane::grpc::RuntimeAttrOfJob archived_child;
    ASSERT_NO_FATAL_FAILURE(ReadArchivedJob(child_identity, &archived_child));
    EXPECT_EQ(archived_child.status(), crane::grpc::Failed);
    EXPECT_EQ(archived_child.exit_code(), 17U);
    ASSERT_NO_FATAL_FAILURE(
        ExpectSettledParent(parent_identity, qos, status, code));
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    ExpectSubmitSlots(qos, 0);
  }

  void ExerciseParentWithoutChildren() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler);
    const auto identity = parent->RuntimeAttr();
    const auto qos = parent->qos;
    AddParentDependents(parent);
    scheduler.m_job_deadline_timer_queue_.enqueue(parent->JobId());
    scheduler.CancelDeadlineJobCb_();
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent->JobId(),
                                         crane::grpc::Cancelled,
                                         ExitCode::EC_TERMINATED, true);
    }
    EXPECT_EQ(parent->Status(), crane::grpc::Pending);
    EXPECT_EQ(parent->EndTime(), absl::UnixEpoch());
    JobScheduler::DependencyEvent event;
    EXPECT_FALSE(scheduler.m_dependency_event_queue_.try_dequeue(event));
    scheduler.CleanCancelJobQueueCb_();
    ExpectSettledParent(identity, qos, crane::grpc::Deadline,
                        ExitCode::EC_REACHED_DEADLINE);
  }

  void ExerciseDeadlineBeforeCancel() {
    auto& scheduler = *g_job_scheduler;
    auto* parent = MakeParent(scheduler, 2);
    const auto parent_identity = parent->RuntimeAttr();
    const auto qos = parent->qos;
    auto& arrays = *scheduler.m_array_manager_;
    auto pending = arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(pending, nullptr);
    auto configuring =
        arrays.MaterializeChildForAllocation(parent, absl::Now());
    ASSERT_NE(configuring, nullptr);
    pending->ResetForRequeue();
    const auto pending_identity = pending->RuntimeAttr();
    const auto configuring_identity = configuring->RuntimeAttr();
    scheduler.RequeueRecoveredJobIntoPendingQueueLock_(std::move(pending));
    ASSERT_NO_FATAL_FAILURE(RegisterConfiguringChild(std::move(configuring)));
    AddParentDependents(parent);
    scheduler.m_job_deadline_timer_queue_.enqueue(parent->JobId());
    scheduler.CancelDeadlineJobCb_();
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_EQ(parent->Status(), crane::grpc::Deadline);
    EXPECT_TRUE(
        scheduler.m_pending_job_map_.contains(pending_identity.job_id()));
    auto& running =
        scheduler.m_running_job_map_.at(configuring_identity.job_id());
    EXPECT_FALSE(running->CancelRequested());
    const auto first_end = parent->EndTime();
    crane::grpc::JobInEmbeddedDb active;
    ASSERT_TRUE(
        g_embedded_db_client->FetchJobDataInDb(0, parent->JobDbId(), &active));
    EXPECT_EQ(active.runtime_attr().status(), crane::grpc::Deadline);
    EXPECT_EQ(active.runtime_attr().exit_code(), ExitCode::EC_REACHED_DEADLINE);
    {
      absl::MutexLock guard(&scheduler.m_pending_job_map_mtx_);
      scheduler.CancelArrayParentNoLock_(parent->JobId(),
                                         crane::grpc::Cancelled,
                                         ExitCode::EC_TERMINATED, true);
    }
    scheduler.CleanCancelJobQueueCb_();
    EXPECT_TRUE(running->CancelRequested());
    EXPECT_EQ(parent->EndTime(), first_end);
    EXPECT_TRUE(arrays.IsRegisteredParent(parent->JobId()));
    const auto remaining =
        arrays.UnfinishedChildJobIdsForParent(parent->JobId());
    ASSERT_EQ(remaining.size(), 1U);
    EXPECT_EQ(*remaining.begin(), configuring_identity.job_id());
    ExpectSubmitSlots(qos, 2);
    EXPECT_TRUE(g_account_meta_container->UserHasJob(parent->Username()));
    crane::grpc::RuntimeAttrOfJob archived_child;
    ASSERT_NO_FATAL_FAILURE(ReadArchivedJob(pending_identity, &archived_child));
    EXPECT_EQ(archived_child.status(), crane::grpc::Cancelled);
    std::vector<EmbeddedDbClient::ArrayChildResult> results;
    ASSERT_TRUE(g_embedded_db_client->ReadArrayResults(&results));
    ASSERT_EQ(results.size(), 1U);
    EXPECT_EQ(results.front().parent_db_id, parent_identity.job_db_id());
    EXPECT_EQ(results.front().child_id, pending_identity.job_id());
    EXPECT_EQ(results.front().status, crane::grpc::Cancelled);

    ASSERT_NO_FATAL_FAILURE(ReportChildTermination(
        configuring_identity.job_id(), crane::grpc::Cancelled,
        ExitCode::EC_TERMINATED));
    ASSERT_NO_FATAL_FAILURE(
        ReadArchivedJob(configuring_identity, &archived_child));
    EXPECT_EQ(archived_child.status(), crane::grpc::Cancelled);
    EXPECT_EQ(archived_child.exit_code(), ExitCode::EC_TERMINATED);
    ASSERT_NO_FATAL_FAILURE(ExpectSettledParent(parent_identity, qos,
                                                crane::grpc::Deadline,
                                                ExitCode::EC_REACHED_DEADLINE));
    crane::grpc::RuntimeAttrOfJob archived_parent;
    ASSERT_NO_FATAL_FAILURE(ReadArchivedJob(parent_identity, &archived_parent));
    EXPECT_EQ(archived_parent.end_time().seconds(),
              absl::ToUnixSeconds(first_end));
  }

  void RegisterConfiguringChild(std::unique_ptr<JobInCtld> child) {
    child->SetStatus(crane::grpc::Configuring);
    child->SetPrimaryStepStatus(crane::grpc::Invalid);
    auto daemon = std::make_unique<DaemonStepInCtld>();
    daemon->job = child.get();
    daemon->job_id = child->JobId();
    daemon->type = crane::grpc::Batch;
    daemon->MutableStepToCtld()->set_job_id(child->JobId());
    daemon->SetJobDbId(child->JobDbId());
    daemon->SetStepType(crane::grpc::DAEMON);
    daemon->SetStepId(kDaemonStepId);
    daemon->SetStatus(crane::grpc::Completing);
    daemon->SetExecutionNodes({"node-a"});
    daemon->SetRunningNodes({"node-a"});
    ASSERT_TRUE(g_embedded_db_client->AppendSteps({daemon.get()}));
    child->SetDaemonStep(std::move(daemon));
    g_account_meta_container->DoMallocResource_(
        child->JobId(), child->Username(), child->account_chain, child->qos,
        child->partition_id,
        MetaResource{.resource = child->allocated_res_view,
                     .jobs_count = 1,
                     .submit_jobs_count = 0,
                     .wall_time = child->time_limit});
    const auto id = child->JobId();
    g_job_scheduler->m_running_job_map_.emplace(id, std::move(child));
  }

  void ReportChildTermination(job_id_t id, crane::grpc::JobStatus status,
                              uint32_t code) {
    auto& scheduler = *g_job_scheduler;
    scheduler.StepStatusChangeAsync(
        id, kDaemonStepId, "node-a", status, code, "",
        google::protobuf::util::TimeUtil::GetCurrentTime());
    scheduler.CleanJobStatusChangeQueueCb_();
    EXPECT_FALSE(scheduler.m_running_job_map_.contains(id));
  }

  void ReadArchivedJob(const crane::grpc::RuntimeAttrOfJob& identity,
                       crane::grpc::RuntimeAttrOfJob* archived) {
    std::vector<EmbeddedDbClient::OutboxEntry> entries;
    ASSERT_TRUE(g_embedded_db_client->ReadOutbox("", 16, &entries));
    const auto key =
        fmt::format("J/{}/{}", identity.job_db_id(), identity.requeue_count());
    auto it =
        std::ranges::find(entries, key, &EmbeddedDbClient::OutboxEntry::key);
    ASSERT_NE(it, entries.end()) << key;
    crane::grpc::JobInEmbeddedDb job;
    ASSERT_TRUE(job.ParseFromString(it->value));
    *archived = job.runtime_attr();
    EXPECT_EQ(archived->job_id(), identity.job_id());
    EXPECT_EQ(archived->job_db_id(), identity.job_db_id());
    EXPECT_EQ(archived->requeue_count(), identity.requeue_count());
  }

  void ExpectSettledParent(const crane::grpc::RuntimeAttrOfJob& identity,
                           const std::string& qos,
                           crane::grpc::JobStatus status, uint32_t code) {
    crane::grpc::RuntimeAttrOfJob archived;
    ASSERT_NO_FATAL_FAILURE(ReadArchivedJob(identity, &archived));
    EXPECT_EQ(archived.status(), status);
    EXPECT_EQ(archived.exit_code(), code);
    EXPECT_GT(archived.end_time().seconds(), 0);
    EXPECT_EQ(archived.start_time().seconds(), archived.end_time().seconds());
    auto& scheduler = *g_job_scheduler;
    EXPECT_FALSE(scheduler.m_pending_job_map_.contains(identity.job_id()));
    EXPECT_FALSE(
        scheduler.m_array_manager_->IsRegisteredParent(identity.job_id()));
    crane::grpc::JobInEmbeddedDb active;
    EXPECT_FALSE(g_embedded_db_client->FetchJobDataInDb(0, identity.job_db_id(),
                                                        &active));
    std::vector<EmbeddedDbClient::ArrayChildResult> results;
    ASSERT_TRUE(g_embedded_db_client->ReadArrayResults(&results));
    EXPECT_TRUE(results.empty());
    ExpectSubmitSlots(qos, 0);
    EXPECT_FALSE(g_account_meta_container->UserHasJob(identity.username()));
    ExpectParentEvents(scheduler, archived);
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

  void ExpectSubmitSlots(const std::string& qos, uint32_t expected) {
    uint32_t reserved = 0;
    g_account_meta_container->m_qos_meta_map_.if_contains(
        qos,
        [&](const auto& entry) { reserved = entry.second.submit_jobs_count; });
    EXPECT_EQ(reserved, expected);
  }

  void AddParentDependents(JobInCtld* parent) {
    parent->AddDependent(crane::grpc::AFTER, 900);
    parent->AddDependent(crane::grpc::AFTER_ANY, 901);
    parent->AddDependent(crane::grpc::AFTER_OK, 902);
    parent->AddDependent(crane::grpc::AFTER_NOT_OK, 903);
  }

  void ExpectParentEvents(JobScheduler& scheduler,
                          const crane::grpc::RuntimeAttrOfJob& parent) {
    const auto start = absl::FromUnixSeconds(parent.start_time().seconds());
    const auto end = absl::FromUnixSeconds(parent.end_time().seconds());
    for (auto [dependent, time] : {std::pair{900U, start},
                                   {901U, end},
                                   {902U, absl::InfiniteFuture()},
                                   {903U, end}}) {
      JobScheduler::DependencyEvent event;
      ASSERT_TRUE(scheduler.m_dependency_event_queue_.try_dequeue(event));
      EXPECT_EQ(event.dependent_job_id, dependent);
      EXPECT_EQ(event.dependee_job_id, parent.job_id());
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
    g_job_scheduler->m_job_status_change_async_handle_ =
        loop_->resource<uvw::async_handle>();
    g_job_scheduler->m_cancel_job_async_handle_ =
        loop_->resource<uvw::async_handle>();
  }
  void TearDown() override {
    if (g_job_scheduler) {
      g_job_scheduler->m_job_status_change_async_handle_->close();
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

TEST_F(ArrayRequeueCancellationTest,
       FailedAllocationRetriesAndReleasesQuotaAfterCommit) {
  CheckFailedAllocationRetry();
}

TEST_F(ArrayRequeueCancellationTest,
       PurgeWaitsForDequeuedCancellationAndRefusesRetainedRetry) {
  CheckCancellationPurgeOrdering();
}
TEST_F(ArrayRequeueCancellationTest,
       HoldReleaseSerializesWithPendingMapAndRestoresBothFlags) {
  CheckHoldSerialization();
}
TEST_F(ArrayRequeueCancellationTest, FailedRequeueKeepsArrayChildUnfinished) {
  ExerciseFailedRequeue(true);
}
TEST_F(ArrayRequeueCancellationTest,
       FailedRequeueKeepsDeadlineParentUntilChildSettles) {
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
}  // namespace Ctld
