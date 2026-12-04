// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "CranedPublicDefs.h"
// Precompiled header comes first.

#include <absl/cleanup/cleanup.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <fstream>

#include "CtldClient.h"
#include "JobManager.h"
#include "SupervisorStub.h"
#include "protos/Supervisor.grpc.pb.h"

namespace Craned {
void ExpectCascadeResultInCtld(
    job_id_t job_id,
    const std::vector<crane::grpc::StepStatusChangeRequest>& changes,
    crane::grpc::JobStatus expected_status, uint32_t expected_exit_code);
namespace {
using namespace std::chrono_literals;

// Replace the controller transport and cgroup operations. Tests run the real
// JobManager queues, initialization worker, Prolog runner and cleanup path.
std::mutex reported_statuses_mutex;
std::vector<StepStatusChangeQueueElem> reported_statuses;

std::vector<StepStatusChangeQueueElem> ReportedStatuses() {
  std::lock_guard lock(reported_statuses_mutex);
  return reported_statuses;
}

class TestSupervisor final
    : public crane::grpc::supervisor::Supervisor::Service {
 public:
  std::atomic_int executions{0};
  std::atomic_int terminations{0};
  std::atomic<crane::grpc::TerminateSource> source{
      crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION};
  std::mutex sources_mtx;
  std::vector<crane::grpc::TerminateSource> sources;

  std::vector<crane::grpc::TerminateSource> RecordedSources() {
    std::lock_guard<std::mutex> lk(sources_mtx);
    return sources;
  }

  grpc::Status ExecuteStep(
      grpc::ServerContext*,
      const crane::grpc::supervisor::StepExecutionRequest*,
      crane::grpc::supervisor::StepExecutionReply* reply) override {
    ++executions;
    reply->set_code(CraneErrCode::SUCCESS);
    return grpc::Status::OK;
  }
  grpc::Status TerminateStep(
      grpc::ServerContext*,
      const crane::grpc::supervisor::TerminateStepRequest* request,
      crane::grpc::supervisor::TerminateStepReply* reply) override {
    {
      std::lock_guard<std::mutex> lk(sources_mtx);
      sources.push_back(request->terminate_source());
    }
    source = request->terminate_source();
    ++terminations;
    reply->set_ok(true);
    return grpc::Status::OK;
  }
};

class TestCgroup final : public CgroupInterface {
 public:
  explicit TestCgroup(std::function<void()> destroy = {})
      : CgroupInterface("crane_lifecycle_test_nonexistent", nullptr),
        m_destroy_(std::move(destroy)) {}
  bool SetCpuCoreLimit(double) override { return true; }
  bool SetCpuShares(uint64_t) override { return true; }
  bool SetCpuSet(const std::unordered_set<uint32_t>&) override { return true; }
  bool SetCpusetMems(const std::string&) override { return true; }
  bool SetMemoryLimitBytes(uint64_t) override { return true; }
  bool SetMemorySwLimitBytes(uint64_t) override { return true; }
  bool SetMemorySoftLimitBytes(uint64_t) override { return true; }
  bool SetBlockioWeight(uint64_t) override { return true; }
  bool SetDeviceAccess(const std::unordered_set<SlotId>&, bool, bool,
                       bool) override {
    return true;
  }
  bool KillAllProcesses(int) override { return true; }
  bool Empty() override { return true; }
  void Destroy() override {
    if (m_destroy_) m_destroy_();
  }

 private:
  std::function<void()> m_destroy_;
};
}  // namespace

// No network threads are started by this test transport.
CtldClient::CtldClient() = default;
CtldClient::~CtldClient() = default;
CtldClientStateMachine::~CtldClientStateMachine() = default;
void CtldClient::StepStatusChangeAsync(StepStatusChangeQueueElem&& change) {
  std::lock_guard lock(reported_statuses_mutex);
  reported_statuses.push_back(std::move(change));
}
void CtldClient::UpdateNodeDrainState(bool, const std::string&) {}

class JobManagerLifecycleTest : public testing::Test {
 protected:
  static constexpr job_id_t kJob = 123;
  std::unique_ptr<JobManager> manager;
  std::filesystem::path temp_dir;
  TestSupervisor supervisor;
  TestSupervisor daemon_supervisor;
  std::unique_ptr<grpc::Server> supervisor_server;
  std::unique_ptr<grpc::Server> daemon_supervisor_server;
  int started_fd{-1};
  int release_fd{-1};
  int supervisor_exit_fd{-1};
  pid_t supervisor_pid{-1};
  std::atomic_int job_destroyed{0};

  void SetUp() override {
    g_config = Config{};
    g_config.CranedIdOfThisNode = "test-node";
    reported_statuses.clear();
    g_thread_pool = std::make_unique<BS::thread_pool>(2);
    g_ctld_client = std::make_unique<CtldClient>();
    // Drive the real callbacks explicitly, so queue ordering is deterministic.
    manager = std::make_unique<JobManager>();
    manager->m_sigchld_reaper_active_ = true;
    char path[] = "/tmp/crane-step-lifecycle-XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    temp_dir = path;
  }

  void TearDown() override {
    ReleaseProlog();
    ReleaseSupervisor();
    EXPECT_TRUE(
        DriveUntil([] { return g_thread_pool->get_tasks_total() == 0; }));
    g_thread_pool->wait();
    manager.reset();
    if (supervisor_server) supervisor_server->Shutdown();
    supervisor_server.reset();
    if (daemon_supervisor_server) daemon_supervisor_server->Shutdown();
    daemon_supervisor_server.reset();
    g_ctld_client.reset();
    g_thread_pool.reset();
    if (started_fd >= 0) close(started_fd);
    if (release_fd >= 0) close(release_fd);
    std::filesystem::remove_all(temp_dir);
  }

  StepToD Spec(step_id_t id) {
    StepToD step;
    step.set_job_id(kJob);
    step.set_step_id(id);
    step.set_step_type(id == kDaemonStepId ? crane::grpc::DAEMON
                                           : crane::grpc::COMMON);
    step.set_uid(getuid());
    step.add_gids(getgid());
    step.add_nodelist("test-node");
    step.set_node_num(1);
    step.set_ntasks(1);
    step.set_ntasks_per_node(1);
    step.set_cpus_per_task(1);
    step.set_cwd(temp_dir.string());
    step.set_submit_dir(temp_dir.string());
    return step;
  }

  void AddJob(bool with_daemon = true) {
    crane::grpc::JobToD spec;
    spec.set_job_id(kJob);
    spec.set_uid(getuid());
    JobInD job(spec);
    job.cgroup = std::make_unique<TestCgroup>([this] { ++job_destroyed; });
    if (with_daemon) {
      auto daemon = std::make_unique<StepInstance>(
          Spec(kDaemonStepId), /*supv_pid=*/0, StepStatus::Running, nullptr);
      job.step_map.emplace(kDaemonStepId, std::move(daemon));
    }
    std::vector<JobInD> jobs;
    jobs.push_back(std::move(job));
    crane::grpc::AllocJobsReply reply;
    manager->AllocJobs(std::move(jobs), &reply);
    ASSERT_TRUE(reply.failed_job_ids().empty());
  }

  bool Allocate(step_id_t id, bool container = false) {
    std::vector<StepToD> steps{Spec(id)};
    if (container) steps.front().mutable_container_meta();
    crane::grpc::AllocStepsReply reply;
    manager->AllocSteps(std::move(steps), &reply);
    return reply.failed_job_step_ids_map().empty();
  }

  std::future<CraneErrCode> Free(step_id_t id) {
    auto futures = manager->FreeSteps({{kJob, {id}}});
    return std::move(futures.at(kJob).at(id));
  }

  bool HasStep(step_id_t id) {
    auto job = manager->QueryJob(kJob);
    return job && job->step_map.contains(id);
  }

  void Pump() {
    manager->EvSigchldCb_();
    manager->EvCleanStepStatusChangeQueueCb_();
    manager->EvCleanStepInitializationFinishedQueueCb_();
    manager->EvCleanFreeStepsQueueCb_();
    manager->EvCheckSupervisorRunning_();
  }

  bool DriveUntil(const std::function<bool()>& ready) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    do {
      Pump();
      if (ready()) return true;
      std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
  }

  testing::AssertionResult AwaitSuccessfulCleanup(
      std::future<CraneErrCode>& freed) {
    if (!DriveUntil(
            [&] { return freed.wait_for(0s) == std::future_status::ready; })) {
      return testing::AssertionFailure()
             << "timed out waiting for step cleanup future";
    }
    const CraneErrCode code = freed.get();
    if (code != CraneErrCode::SUCCESS) {
      return testing::AssertionFailure()
             << "cleanup returned " << static_cast<int>(code);
    }
    return testing::AssertionSuccess();
  }

  void StartInitialization() { manager->EvCleanGrpcAllocStepsQueueCb_(); }
  void ProcessFree() { manager->EvCleanFreeStepsQueueCb_(); }
  void ProcessCancel() { manager->EvCleanTerminateStepQueueCb_(); }
  void ProcessExecute() { manager->EvCleanGrpcExecuteStepQueueCb_(); }
  void ProcessStatus() { manager->EvCleanStepStatusChangeQueueCb_(); }
  void PollSupervisor() { manager->EvCheckSupervisorRunning_(); }
  bool InitializationPending(step_id_t id) {
    auto job = manager->QueryJob(kJob);
    return job->step_map.at(id)->IsInitializing();
  }
  void SetStatus(step_id_t id, StepStatus status) {
    auto job = manager->QueryJob(kJob);
    job->step_map.at(id)->ApplyStatusUpdate(status);
  }
  EnvMap QueuedEnvironment() {
    JobManager::EvQueueAllocateStepElem elem;
    if (!manager->m_grpc_alloc_step_queue_.try_dequeue(elem)) return {};
    auto env = elem.job_env;
    manager->m_grpc_alloc_step_queue_.enqueue(std::move(elem));
    return env;
  }
  std::future<CraneErrCode> QueueExecute(step_id_t id) {
    JobManager::EvQueueExecuteStepElem elem{.job_id = kJob, .step_id = id};
    auto future = elem.ok_prom.get_future();
    manager->m_grpc_execute_step_queue_.enqueue(std::move(elem));
    return future;
  }
  size_t PendingCancels() {
    return manager->m_step_terminate_queue_.size_approx();
  }
  bool HasCancelRecorded(step_id_t id) {
    auto job = manager->QueryJob(kJob);
    if (!job) return false;
    absl::MutexLock lk(job->step_map_mtx.get());
    auto it = job->step_map.find(id);
    return it != job->step_map.end() && it->second->CancelSource().has_value();
  }
  bool IsStepInRetryMap(step_id_t id) {
    absl::MutexLock lk(&manager->m_free_job_step_mtx_);
    return manager->m_completing_step_retry_map_.contains({kJob, id});
  }
  void SimulateDaemonCleanupInFlight() {
    {
      absl::MutexLock lk(&manager->m_free_job_step_mtx_);
      ASSERT_EQ(
          manager->m_completing_step_retry_map_.erase({kJob, kDaemonStepId}),
          1u);
    }
    auto job = manager->QueryJob(kJob);
    ASSERT_NE(job.get(), nullptr);
    absl::MutexLock lk(job->step_map_mtx.get());
    auto ctx = job->step_map.at(kDaemonStepId)->TakeDaemonJobCleanup();
    ASSERT_TRUE(ctx.has_value());
  }
  void FinishSimulatedDaemonCleanup() {
    {
      auto job = manager->QueryJob(kJob);
      ASSERT_NE(job.get(), nullptr);
      absl::MutexLock lk(job->step_map_mtx.get());
      job->step_map.erase(kDaemonStepId);
    }
    manager->ResolveStepCleanupWaiters_({kJob, kDaemonStepId},
                                        CraneErrCode::SUCCESS);
  }

  void AttachSupervisor(step_id_t id, TestSupervisor& service,
                        std::unique_ptr<grpc::Server>& server) {
    const auto endpoint =
        "unix://" + (temp_dir / (std::to_string(id) + ".sock")).string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);
    auto job = manager->QueryJob(kJob);
    job->step_map.at(id)->supervisor_stub =
        std::make_shared<SupervisorStub>(endpoint);
  }

  void ExpectControllerResult(StepStatus status, uint32_t exit_code) {
    std::vector<crane::grpc::StepStatusChangeRequest> changes;
    for (const auto& change : ReportedStatuses()) {
      auto& request = changes.emplace_back();
      request.set_step_id(change.step_id);
      request.set_new_status(change.new_status);
      request.set_exit_code(change.exit_code);
      request.set_reason(change.reason.value_or(""));
      *request.mutable_timestamp() = change.timestamp;
    }
    ExpectCascadeResultInCtld(kJob, changes, status, exit_code);
  }

  void ReportDaemonFailure() {
    manager->StepStatusChangeAsync(
        kJob, kDaemonStepId, StepStatus::Completing, 42, "daemon exited",
        StepStatus::Failed, google::protobuf::util::TimeUtil::GetCurrentTime());
    ProcessStatus();
  }

  void PrepareSupervisorResult(step_id_t id, bool mark_starting = true) {
    // Substitute only cgroup/fork/startup. Keep the pending flag until the
    // production completion event is processed by libuv.
    std::vector<JobManager::EvQueueAllocateStepElem> skipped;
    JobManager::EvQueueAllocateStepElem allocation;
    bool found = false;
    while (manager->m_grpc_alloc_step_queue_.try_dequeue(allocation)) {
      if (allocation.step_id == id) {
        found = true;
        break;
      }
      skipped.push_back(std::move(allocation));
    }
    for (auto& elem : skipped) {
      manager->m_grpc_alloc_step_queue_.enqueue(std::move(elem));
    }
    ASSERT_TRUE(found);
    ASSERT_EQ(allocation.step_id, id);
    allocation.ok_prom.set_value(CraneErrCode::SUCCESS);
    AttachSupervisor(id, supervisor, supervisor_server);
    auto job = manager->QueryJob(kJob);
    auto& step = *job->step_map.at(id);
    step.supv_pid = getpid();
    if (mark_starting) {
      step.ApplyStatusUpdate(StepStatus::Starting);
    }
    // Disable the periodic fallback: these tests must exercise the completion
    // event's wakeup, not accidentally pass on the Cancel retry timer.
    manager->m_terminate_step_timer_handle_->stop();
  }

  void FinishInitialization(step_id_t id) {
    manager->m_step_initialization_finished_queue_.enqueue({kJob, id});
    manager->m_free_steps_async_handle_->send();
  }

  void PrepareStartedPrimary(step_id_t id = kPrimaryStepId) {
    // Keep a real, controlled PID alive until the fake supervisor has reported
    // its result. The cleanup poller must never target the test process.
    int pipe_fds[2];
    ASSERT_EQ(pipe2(pipe_fds, O_CLOEXEC), 0);
    supervisor_exit_fd = pipe_fds[1];
    supervisor_pid = fork();
    if (supervisor_pid == 0) {
      close(pipe_fds[1]);
      char byte;
      while (read(pipe_fds[0], &byte, 1) < 0 && errno == EINTR) {}
      _exit(0);
    }
    close(pipe_fds[0]);
    ASSERT_GT(supervisor_pid, 0);
    PrepareSupervisorResult(id);
    {
      auto job = manager->QueryJob(kJob);
      job->step_map.at(id)->supv_pid = supervisor_pid;
    }
    manager->StepStatusChangeAsync(
        kJob, id, StepStatus::Starting, 0, std::nullopt, std::nullopt,
        google::protobuf::util::TimeUtil::GetCurrentTime());
    ProcessStatus();
  }

  void JoinPrimaryInitialization(step_id_t id = kPrimaryStepId) {
    FinishInitialization(id);
    manager->EvCleanStepInitializationFinishedQueueCb_();
  }

  void ReportPrimaryCompletion(StepStatus status, uint32_t exit_code = 0,
                               std::string reason = "") {
    manager->StepStatusChangeAsync(
        kJob, kPrimaryStepId, StepStatus::Completing, exit_code,
        std::move(reason), status,
        google::protobuf::util::TimeUtil::GetCurrentTime());
    ProcessStatus();
  }

  void ReportInferredFailure(step_id_t id, StepStatus status,
                             uint32_t exit_code, std::string reason) {
    manager->SendCompletingAndTerminal_(kJob, id, status, exit_code,
                                        std::move(reason));
    ProcessStatus();
  }

  void ReleaseSupervisor() {
    if (supervisor_exit_fd >= 0) {
      close(supervisor_exit_fd);
      supervisor_exit_fd = -1;
    }
    if (supervisor_pid > 0) {
      int status;
      pid_t reaped;
      do {
        reaped = waitpid(supervisor_pid, &status, 0);
      } while (reaped < 0 && errno == EINTR);
      EXPECT_EQ(reaped, supervisor_pid);
      supervisor_pid = -1;
    }
  }

  bool RunLoopUntil(const std::function<bool()>& ready) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    do {
      manager->m_uvw_loop_->run(uvw::loop::run_mode::NOWAIT);
      if (ready()) return true;
      std::this_thread::yield();
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
  }

  void BlockProlog(int exit_code = 0) {
    const auto started = temp_dir / "started";
    const auto release = temp_dir / "release";
    ASSERT_EQ(mkfifo(started.c_str(), 0600), 0);
    ASSERT_EQ(mkfifo(release.c_str(), 0600), 0);
    started_fd = open(started.c_str(), O_RDWR | O_NONBLOCK | O_CLOEXEC);
    release_fd = open(release.c_str(), O_RDWR | O_NONBLOCK | O_CLOEXEC);
    ASSERT_GE(started_fd, 0);
    ASSERT_GE(release_fd, 0);
    const auto script = temp_dir / "prolog.sh";
    std::ofstream(script) << "#!/bin/sh\nprintf x > '" << started.string()
                          << "'\nread line < '" << release.string()
                          << "'\nexit " << exit_code << "\n";
    ASSERT_EQ(chmod(script.c_str(), 0700), 0);
    g_config.JobLifecycleHook.Prologs = {script.string()};
    g_config.JobLifecycleHook.PrologTimeout = 10;
  }

  bool PrologEntered() {
    pollfd fd{.fd = started_fd, .events = POLLIN};
    return poll(&fd, 1, 5000) == 1 && (fd.revents & POLLIN);
  }
  void ReleaseProlog() {
    if (release_fd >= 0) EXPECT_EQ(write(release_fd, "go\n", 3), 3);
  }
};

TEST_F(JobManagerLifecycleTest, AcceptedAllocationIsVisibleBeforeWorkerStarts) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);
  EXPECT_FALSE(Allocate(1));
  auto freed = Free(1);
  ProcessFree();
  EXPECT_TRUE(HasStep(1));
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_FALSE(HasStep(1));
  auto repeated = Free(1);
  ProcessFree();
  ASSERT_EQ(repeated.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(repeated.get(), CraneErrCode::SUCCESS);
  ASSERT_EQ(ReportedStatuses().size(), 2);
  EXPECT_EQ(ReportedStatuses().front().new_status, StepStatus::Completing);
  EXPECT_EQ(ReportedStatuses().back().new_status, StepStatus::Completed);
}

TEST_F(JobManagerLifecycleTest, FreeDuringPrologWaitsAndPreventsLaunch) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  StartInitialization();
  ASSERT_TRUE(PrologEntered());
  auto first = Free(1);
  auto second = Free(1);
  ProcessFree();
  EXPECT_TRUE(HasStep(1));
  EXPECT_EQ(first.wait_for(0s), std::future_status::timeout);
  EXPECT_EQ(second.wait_for(0s), std::future_status::timeout);
  EXPECT_TRUE(ReportedStatuses().empty());
  EXPECT_EQ(job_destroyed, 0);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(first));
  ASSERT_TRUE(AwaitSuccessfulCleanup(second));
  EXPECT_FALSE(HasStep(1));
  EXPECT_TRUE(HasStep(kDaemonStepId));
  ASSERT_EQ(ReportedStatuses().size(), 2);
  EXPECT_EQ(ReportedStatuses().front().new_status, StepStatus::Completing);
  EXPECT_EQ(ReportedStatuses().back().new_status, StepStatus::Completed);
}

TEST_F(JobManagerLifecycleTest, PrologFailureJoinsAndPreservesFailure) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog(3);
  ASSERT_TRUE(Allocate(1));
  StartInitialization();
  ASSERT_TRUE(PrologEntered());
  auto freed = Free(1);
  ProcessFree();
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_FALSE(HasStep(1));
  ASSERT_FALSE(ReportedStatuses().empty());
  EXPECT_EQ(ReportedStatuses().back().new_status, StepStatus::Failed);
  EXPECT_EQ(ReportedStatuses().back().exit_code, ExitCode::EC_PROLOG_ERR);
}

TEST_F(JobManagerLifecycleTest, DaemonFreeWaitsForChildAndClosesAdmission) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  StartInitialization();
  ASSERT_TRUE(PrologEntered());
  auto daemon_freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_FALSE(Allocate(2));
  EXPECT_TRUE(HasStep(kDaemonStepId));
  EXPECT_TRUE(HasStep(1));
  EXPECT_EQ(job_destroyed, 0);
  EXPECT_EQ(daemon_freed.wait_for(0s), std::future_status::timeout);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(daemon_freed));
  EXPECT_FALSE(HasStep(1));
  EXPECT_FALSE(HasStep(kDaemonStepId));
  EXPECT_EQ(job_destroyed, 1);
  EXPECT_TRUE(manager->FreeJobs({kJob}));
  EXPECT_FALSE(manager->QueryJob(kJob));
}

TEST_F(JobManagerLifecycleTest, WholeJobCancelDefersUninitializedChildren) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  ProcessStatus();
  EXPECT_EQ(PendingCancels(), 1);
  EXPECT_TRUE(ReportedStatuses().empty());
  auto freed = Free(1);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 2u);
  EXPECT_EQ(changes[0].step_id, 1);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
  EXPECT_EQ(changes[1].step_id, 1);
  EXPECT_EQ(changes[1].new_status, StepStatus::Cancelled);
  EXPECT_EQ(changes[1].exit_code, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest, MissingDaemonRejectsAllocationWithoutThrowing) {
  AddJob(false);
  EXPECT_FALSE(Allocate(1));
  EXPECT_FALSE(HasStep(1));
}
TEST_F(JobManagerLifecycleTest, DaemonEnvironmentIsCapturedAtAdmission) {
  AddJob(false);
  ASSERT_TRUE(Allocate(kDaemonStepId));
  auto env = QueuedEnvironment();
  EXPECT_EQ(env.at("CRANE_JOB_ID"), std::to_string(kJob));
  EXPECT_EQ(env.at("CRANE_JOB_NODELIST"), "test-node");
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_EQ(job_destroyed, 1);
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 2);
  EXPECT_EQ(changes.front().new_status, StepStatus::Completing);
  EXPECT_EQ(changes.back().new_status, StepStatus::Completed);
}

TEST_F(JobManagerLifecycleTest, ExecuteWaitsForInitializationAndYieldsToFree) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  auto executed = QueueExecute(1);
  ProcessExecute();
  EXPECT_EQ(executed.wait_for(0s), std::future_status::timeout);
  auto freed = Free(1);
  ProcessFree();
  ProcessExecute();
  ASSERT_EQ(executed.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(executed.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);
  StartInitialization();
  ASSERT_TRUE(DriveUntil(
      [&] { return freed.wait_for(0s) == std::future_status::ready; }));
}

TEST_F(JobManagerLifecycleTest, LaunchFailureJoinsWithoutPollingSupervisor) {
  AddJob();
  ASSERT_TRUE(Allocate(1, true));
  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] { return !InitializationPending(1); }));
  ASSERT_FALSE(ReportedStatuses().empty());
  EXPECT_EQ(ReportedStatuses().back().new_status, StepStatus::Completing);
  auto freed = Free(1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_EQ(ReportedStatuses().back().new_status, StepStatus::Failed);
  EXPECT_EQ(ReportedStatuses().back().exit_code, ExitCode::EC_SPAWN_FAILED);
}

TEST_F(JobManagerLifecycleTest, StartingStatusDoesNotEndInitialization) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  // A supervisor status can reach the event loop before the worker joins.
  SetStatus(1, StepStatus::Starting);
  auto executed = QueueExecute(1);
  ProcessExecute();
  EXPECT_EQ(executed.wait_for(0s), std::future_status::timeout);
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  ProcessStatus();
  EXPECT_EQ(PendingCancels(), 1);
  EXPECT_TRUE(ReportedStatuses().empty());
  // Once cancel is recorded, Execute yields instead of launching the step.
  ProcessExecute();
  EXPECT_EQ(executed.wait_for(0s), std::future_status::ready);
  auto freed = Free(1);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  // Draining the deferred cancel after Free cleanup must not synthesize a
  // duplicate "non-existent step" Completing/Cancelled report.
  ProcessCancel();
  ProcessStatus();
  EXPECT_EQ(PendingCancels(), 0);
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 2u);
  EXPECT_EQ(changes[0].step_id, 1);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
  EXPECT_EQ(changes[1].step_id, 1);
  EXPECT_EQ(changes[1].new_status, StepStatus::Cancelled);
  EXPECT_EQ(changes[1].exit_code, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest, RpcBeforeSupervisorExistsDoesNotFailStep) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  EXPECT_FALSE(manager->QuerySshStepEnvVariables(kJob, 1));
  EXPECT_FALSE(manager->ChangeStepTimeConstraint(kJob, 1, 60, std::nullopt));
  ProcessStatus();
  EXPECT_TRUE(ReportedStatuses().empty());
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);
  auto freed = Free(1);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(DriveUntil(
      [&] { return freed.wait_for(0s) == std::future_status::ready; }));
}

TEST_F(JobManagerLifecycleTest,
       RepeatedDaemonFreeJoinsAllInitializingChildren) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(Allocate(2));
  auto first = Free(kDaemonStepId);
  auto second = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(first.wait_for(0s), std::future_status::timeout);
  EXPECT_EQ(second.wait_for(0s), std::future_status::timeout);
  // FreeJobs acknowledges the request even when its existing guard retains it.
  EXPECT_TRUE(manager->FreeJobs({kJob}));
  EXPECT_TRUE(static_cast<bool>(manager->QueryJob(kJob)));
  EXPECT_EQ(job_destroyed, 0);
  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] {
    return first.wait_for(0s) == std::future_status::ready &&
           second.wait_for(0s) == std::future_status::ready;
  }));
  EXPECT_EQ(first.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(second.get(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(manager->GetAllocatedJobSteps(kJob).empty());
  EXPECT_EQ(job_destroyed, 1);
}

TEST_F(JobManagerLifecycleTest, DaemonCascadeReleasesConfiguringPrimaryInCtld) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));

  // An unexpected daemon exit asks Ctld to free only the daemon. The new
  // Craned cascade must drive the still-Configuring primary to release too.
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(DriveUntil(
      [&] { return freed.wait_for(0s) == std::future_status::ready; }));
  ASSERT_EQ(freed.get(), CraneErrCode::SUCCESS);

  ExpectControllerResult(StepStatus::Failed, 42);
  const auto changes = ReportedStatuses();
  auto terminal = std::ranges::find_if(changes, [](const auto& change) {
    return change.step_id == kPrimaryStepId &&
           IsFinishedStepStatus(change.new_status);
  });
  ASSERT_NE(terminal, changes.end());
  EXPECT_EQ(terminal->reason, "daemon exited");
}

TEST_F(JobManagerLifecycleTest, DaemonCascadePreservesChildPrologFailure) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog(3);
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  StartInitialization();
  ASSERT_TRUE(PrologEntered());
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Failed, ExitCode::EC_PROLOG_ERR);
}

TEST_F(JobManagerLifecycleTest, DaemonFailureSurvivesStartedSupervisorCleanup) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  auto executed = QueueExecute(kPrimaryStepId);
  ProcessExecute();
  ASSERT_EQ(executed.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(executed.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(supervisor.executions, 0);
  JoinPrimaryInitialization();
  ProcessFree();
  EXPECT_EQ(supervisor.terminations, 1);
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);

  // A process exit can be observed before its status RPC. The daemon fallback
  // must not make the poller treat the missing completion report as received.
  ReleaseSupervisor();
  PollSupervisor();
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);
  const auto before_completion = ReportedStatuses();
  EXPECT_EQ(
      std::ranges::find_if(before_completion,
                           [](const auto& change) {
                             return change.step_id == kPrimaryStepId &&
                                    IsFinishedStepStatus(change.new_status);
                           }),
      before_completion.end());
  // This is the result emitted by TaskManager for NORMAL while Starting.
  ReportPrimaryCompletion(StepStatus::Completed);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Failed, 42);
  for (const auto& change : ReportedStatuses()) {
    if (change.step_id == kPrimaryStepId &&
        IsFinishedStepStatus(change.new_status))
      EXPECT_EQ(change.reason, "daemon exited");
  }
}

TEST_F(JobManagerLifecycleTest, DaemonCascadeKeepsStartedChildFailure) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  ReportPrimaryCompletion(StepStatus::Failed, 17, "child failed");
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(supervisor.terminations, 0);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Failed, 17);
}

TEST_F(JobManagerLifecycleTest, ChildFailureAfterFreeOverridesDaemonFailure) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  ReportPrimaryCompletion(StepStatus::Failed, 17, "child failed");
  // A later non-success report must not replace the child's original result.
  ReportPrimaryCompletion(StepStatus::Cancelled, 18, "late cancellation");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Failed, 17);
  const auto changes = ReportedStatuses();
  auto terminal = std::ranges::find_if(changes, [](const auto& change) {
    return change.step_id == kPrimaryStepId &&
           IsFinishedStepStatus(change.new_status);
  });
  ASSERT_NE(terminal, changes.end());
  EXPECT_EQ(terminal->reason, "child failed");
}

TEST_F(JobManagerLifecycleTest, NormalDaemonCascadeReleasesStartedPrimary) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(supervisor.terminations, 1);
  ReportPrimaryCompletion(StepStatus::Completed);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Completed, 0);
}

TEST_F(JobManagerLifecycleTest, DaemonFailureKeepsAlreadyCompletedChildResult) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  ReportPrimaryCompletion(StepStatus::Completed);
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(supervisor.terminations, 0);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Completed, 0);
}

TEST_F(JobManagerLifecycleTest, NormalDaemonCascadeKeepsSuccessfulCleanup) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectControllerResult(StepStatus::Completed, 0);
}

TEST_F(JobManagerLifecycleTest, SilentDaemonCascadeDoesNotReportStatus) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  manager->MarkStepSilentCleanup(kJob, kDaemonStepId);
  ReportDaemonFailure();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_TRUE(ReportedStatuses().empty());
}

TEST_F(JobManagerLifecycleTest, InitializationCompletionWakesDeferredExecute) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  PrepareSupervisorResult(1);
  auto executed = QueueExecute(1);
  ProcessExecute();
  EXPECT_EQ(executed.wait_for(0s), std::future_status::timeout);
  EXPECT_EQ(supervisor.executions, 0);
  FinishInitialization(1);
  ASSERT_TRUE(RunLoopUntil([&] { return supervisor.executions == 1; }));
  ASSERT_EQ(executed.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(executed.get(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(InitializationPending(1));
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Running);
}

TEST_F(JobManagerLifecycleTest, InitializationCompletionWakesDeferredCancel) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  PrepareSupervisorResult(1);
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  // Consume the initial wakeup while initialization is pending.
  ASSERT_TRUE(RunLoopUntil(
      [&] { return PendingCancels() == 1 && HasCancelRecorded(1); }));
  EXPECT_EQ(supervisor.terminations, 0);
  FinishInitialization(1);
  ASSERT_TRUE(RunLoopUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_EQ(PendingCancels(), 0);
  EXPECT_TRUE(ReportedStatuses().empty());
}

TEST_F(JobManagerLifecycleTest, WholeJobCancelResumesAfterChildInitialization) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  PrepareSupervisorResult(1);
  AttachSupervisor(kDaemonStepId, daemon_supervisor, daemon_supervisor_server);
  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ASSERT_TRUE(RunLoopUntil([&] {
    return PendingCancels() == 1 && HasCancelRecorded(1) &&
           HasCancelRecorded(kDaemonStepId);
  }));
  EXPECT_EQ(supervisor.terminations, 0);
  EXPECT_EQ(daemon_supervisor.terminations, 0);
  FinishInitialization(1);
  ASSERT_TRUE(RunLoopUntil([&] {
    return supervisor.terminations == 1 && daemon_supervisor.terminations == 1;
  }));
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_EQ(daemon_supervisor.source,
            crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_EQ(PendingCancels(), 0);
  EXPECT_TRUE(ReportedStatuses().empty());
}

TEST_F(JobManagerLifecycleTest,
       CancelDuringInitPreservesCancelledOnNormalDaemonFree) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  manager->TerminateStepAsync(kJob, kPrimaryStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 1);
  // Daemon finishes normally and cascades Free while primary is initializing.
  manager->StepStatusChangeAsync(
      kJob, kDaemonStepId, StepStatus::Completing, 0, "", StepStatus::Completed,
      google::protobuf::util::TimeUtil::GetCurrentTime());
  ProcessStatus();
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(DriveUntil(
      [&] { return freed.wait_for(0s) == std::future_status::ready; }));
  ASSERT_EQ(freed.get(), CraneErrCode::SUCCESS);
  // Deferred cancel drained after daemon Free cleanup must be idempotent.
  ProcessCancel();
  ProcessStatus();
  EXPECT_EQ(PendingCancels(), 0);
  ExpectControllerResult(StepStatus::Cancelled, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest, ExecuteYieldsToCancelRecordedDuringInit) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  PrepareSupervisorResult(1);
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  auto executed = QueueExecute(1);
  ProcessExecute();
  ASSERT_EQ(executed.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(executed.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(supervisor.executions, 0);
  FinishInitialization(1);
  ASSERT_TRUE(RunLoopUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.executions, 0);
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
}

TEST_F(JobManagerLifecycleTest, CancelDuringInitWithoutFreeReportsCancelled) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 1);
  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] { return !InitializationPending(1); }));
  ProcessCancel();
  ProcessStatus();
  EXPECT_EQ(PendingCancels(), 0);
  auto changes = ReportedStatuses();
  ASSERT_FALSE(changes.empty());
  EXPECT_EQ(changes.back().step_id, 1);
  EXPECT_EQ(changes.back().new_status, StepStatus::Completing);
  auto freed = Free(1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  changes = ReportedStatuses();
  ASSERT_GE(changes.size(), 2u);
  EXPECT_EQ(changes.back().step_id, 1);
  EXPECT_EQ(changes.back().new_status, StepStatus::Cancelled);
  EXPECT_EQ(changes.back().exit_code, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest,
       SingleStepCancelDoesNotBlockSiblingButJobCancelClosesAdmission) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  // Sibling allocation remains open after single-step cancel.
  ASSERT_TRUE(Allocate(2));
  // Whole-job cancel closes admission for subsequent steps.
  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_FALSE(Allocate(3));
  auto freed = Free(kDaemonStepId);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
}

TEST_F(JobManagerLifecycleTest,
       NormalTerminateDuringInitReportsCompletedAndCanUpgradeToCancel) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  ProcessCancel();
  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] { return !InitializationPending(1); }));
  ProcessCancel();
  auto freed = Free(1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 2u);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
  EXPECT_EQ(changes[1].new_status, StepStatus::Completed);
  EXPECT_EQ(changes[1].exit_code, 0U);

  // A subsequent real user cancel upgrades an earlier NORMAL_COMPLETION.
  ASSERT_TRUE(Allocate(2));
  manager->TerminateStepAsync(kJob, 2,
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  manager->TerminateStepAsync(kJob, 2,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  auto freed2 = Free(2);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed2));
  ProcessCancel();
  ProcessStatus();
  EXPECT_EQ(PendingCancels(), 0);
  changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 4u);
  EXPECT_EQ(changes[2].step_id, 2);
  EXPECT_EQ(changes[2].new_status, StepStatus::Completing);
  EXPECT_EQ(changes[3].step_id, 2);
  EXPECT_EQ(changes[3].new_status, StepStatus::Cancelled);
  EXPECT_EQ(changes[3].exit_code, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest,
       PreStartCancelRacedWithFreeEmitsCompletingOnceBeforeCancelled) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] { return !InitializationPending(1); }));
  ProcessCancel();
  // Free and cleanup complete before ProcessStatus() drains any status queue.
  auto freed = Free(1);
  ProcessFree();
  PollSupervisor();
  ASSERT_EQ(freed.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(freed.get(), CraneErrCode::SUCCESS);
  ProcessStatus();
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 2u);
  EXPECT_EQ(changes[0].step_id, 1);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
  EXPECT_EQ(changes[1].step_id, 1);
  EXPECT_EQ(changes[1].new_status, StepStatus::Cancelled);
  EXPECT_EQ(changes[1].exit_code, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest,
       WholeJobCancelRetryDoesNotRedeliverToRunningSibling) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(Allocate(2));
  PrepareSupervisorResult(1);
  // Step 2 stays initializing; Step 1 finishes initialization into Running.
  JoinPrimaryInitialization();
  SetStatus(1, StepStatus::Running);
  AttachSupervisor(kDaemonStepId, daemon_supervisor, daemon_supervisor_server);

  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 1);
  EXPECT_EQ(PendingCancels(), 1);
  // A second retry tick while Step 2 is still initializing must not
  // re-signal 1.
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 1);

  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] { return !InitializationPending(2); }));
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 1);
  EXPECT_EQ(daemon_supervisor.terminations, 1);
  EXPECT_EQ(PendingCancels(), 0);
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 1u);
  EXPECT_EQ(changes[0].step_id, 2);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
}

TEST_F(JobManagerLifecycleTest,
       FreeRacingDeferredCancelDeliversCancelSourceToSpawnedSupervisor) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  manager->TerminateStepAsync(kJob, kPrimaryStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 1);

  auto freed = Free(kPrimaryStepId);
  ProcessFree();
  EXPECT_EQ(freed.wait_for(0s), std::future_status::timeout);

  // Join initialization and run FreeSteps before ProcessCancel(), matching
  // m_free_steps_async_handle_ running ahead of m_terminate_step_async_handle_.
  JoinPrimaryInitialization();
  ProcessFree();
  EXPECT_EQ(supervisor.terminations, 1);
  const auto sources = supervisor.RecordedSources();
  ASSERT_EQ(sources.size(), 1u);
  EXPECT_EQ(sources.front(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  ReportPrimaryCompletion(StepStatus::Cancelled, ExitCode::EC_TERMINATED,
                          "cancelled");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 0);
}

TEST_F(JobManagerLifecycleTest,
       UpgradedCancelSourceDeliveredFirstToSpawnedSupervisor) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  manager->TerminateStepAsync(kJob, kPrimaryStepId,
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  manager->TerminateStepAsync(kJob, kPrimaryStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 2);

  JoinPrimaryInitialization();
  ProcessCancel();
  const auto sources = supervisor.RecordedSources();
  ASSERT_FALSE(sources.empty());
  EXPECT_EQ(sources.front(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_EQ(PendingCancels(), 0);

  auto freed = Free(kPrimaryStepId);
  ReportPrimaryCompletion(StepStatus::Cancelled, ExitCode::EC_TERMINATED,
                          "cancelled");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
}

TEST_F(JobManagerLifecycleTest,
       CancelledFirstStepLeavesPrologForAdmittedSibling) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  // Step 2 is admitted before Step 1's worker runs and skips Prolog.
  ASSERT_TRUE(Allocate(2));
  StartInitialization();
  ASSERT_TRUE(PrologEntered());
  auto freed2 = Free(2);
  auto freed1 = Free(1);
  ProcessFree();
  ReleaseProlog();
  ASSERT_TRUE(DriveUntil([&] {
    return freed1.wait_for(0s) == std::future_status::ready &&
           freed2.wait_for(0s) == std::future_status::ready;
  }));
  EXPECT_EQ(freed1.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(freed2.get(), CraneErrCode::SUCCESS);
}

TEST_F(JobManagerLifecycleTest,
       QuerySshEnvOnCompletingPreStartDaemonDoesNotEmitRpcError) {
  AddJob(/*with_daemon=*/false);
  ASSERT_TRUE(Allocate(kDaemonStepId));
  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  StartInitialization();
  ASSERT_TRUE(
      DriveUntil([&] { return !InitializationPending(kDaemonStepId); }));
  // Post-join pre-start daemon (before ProcessCancel) must not be corrupted by
  // time-constraint RPCs either.
  auto time_res =
      manager->ChangeStepTimeConstraint(kJob, kDaemonStepId, 60, std::nullopt);
  EXPECT_TRUE(time_res.has_value());
  ProcessStatus();
  EXPECT_TRUE(ReportedStatuses().empty());

  ProcessCancel();
  const auto before = ReportedStatuses();
  ASSERT_EQ(before.size(), 1u);
  EXPECT_EQ(before[0].step_id, kDaemonStepId);
  EXPECT_EQ(before[0].new_status, StepStatus::Completing);

  auto env = manager->QuerySshStepEnvVariables(kJob, kDaemonStepId);
  ASSERT_FALSE(env.has_value());
  EXPECT_EQ(env.error(), CraneErrCode::ERR_RPC_FAILURE);
  ProcessStatus();
  EXPECT_EQ(ReportedStatuses().size(), 1u);

  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  const auto after = ReportedStatuses();
  ASSERT_EQ(after.size(), 2u);
  EXPECT_EQ(after[1].new_status, StepStatus::Cancelled);
  EXPECT_EQ(after[1].exit_code, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest,
       WholeJobCancelWithPreStartDaemonStillTerminatesRunningChild) {
  AddJob(/*with_daemon=*/false);
  ASSERT_TRUE(Allocate(kDaemonStepId));
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareSupervisorResult(kPrimaryStepId);
  JoinPrimaryInitialization();
  SetStatus(kPrimaryStepId, StepStatus::Running);

  // Daemon is still initializing when whole-job cancel arrives.
  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 1);
  EXPECT_EQ(supervisor.terminations, 0);

  // Daemon worker observes cancel intent and exits without spawning.
  StartInitialization();
  ASSERT_TRUE(
      DriveUntil([&] { return !InitializationPending(kDaemonStepId); }));
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 1);
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_EQ(PendingCancels(), 0);
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 1u);
  EXPECT_EQ(changes[0].step_id, kDaemonStepId);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
}

TEST_F(JobManagerLifecycleTest,
       WholeJobCancelStillTerminatesChildWhenDaemonIsAlreadyCompleting) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  // Child 1 is initializing when whole-job cancel arrives and defers.
  manager->TerminateStepAsync(kJob, kDaemonStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 1);

  // Daemon fails into Completing before Child 1 finishes initialization.
  ReportDaemonFailure();
  StartInitialization();
  ASSERT_TRUE(
      DriveUntil([&] { return !InitializationPending(kPrimaryStepId); }));

  // Retrying whole-job cancel must still complete pre-start cancel for Child 1
  // instead of short-circuiting on the daemon's Completing status.
  ProcessCancel();
  EXPECT_EQ(PendingCancels(), 0);
  const auto changes = ReportedStatuses();
  ASSERT_EQ(changes.size(), 2u);
  EXPECT_EQ(changes[0].step_id, kDaemonStepId);
  EXPECT_EQ(changes[0].new_status, StepStatus::Completing);
  EXPECT_EQ(changes[1].step_id, kPrimaryStepId);
  EXPECT_EQ(changes[1].new_status, StepStatus::Completing);
}

TEST_F(JobManagerLifecycleTest,
       ChildFreedBeforeFailedDaemonPreservesDaemonFailure) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  ASSERT_TRUE(Allocate(2));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  // Step 2 has not started a supervisor; both are freed BEFORE kDaemonStepId
  // after the daemon has already failed.
  ReportDaemonFailure();
  auto freed_started = Free(kPrimaryStepId);
  auto freed_pre_start = Free(2);
  ProcessFree();
  StartInitialization();
  ASSERT_TRUE(DriveUntil([&] {
    return freed_pre_start.wait_for(0s) == std::future_status::ready;
  }));
  ReportPrimaryCompletion(StepStatus::Completed, 0, "freed before execute");
  ReleaseSupervisor();
  auto freed_daemon = Free(kDaemonStepId);
  ASSERT_TRUE(DriveUntil([&] {
    return freed_started.wait_for(0s) == std::future_status::ready &&
           freed_pre_start.wait_for(0s) == std::future_status::ready &&
           freed_daemon.wait_for(0s) == std::future_status::ready;
  }));
  EXPECT_EQ(freed_started.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(freed_pre_start.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(freed_daemon.get(), CraneErrCode::SUCCESS);

  bool saw_primary_failed = false;
  bool saw_pre_start_failed = false;
  for (const auto& change : ReportedStatuses()) {
    if (change.step_id == kPrimaryStepId &&
        change.new_status == StepStatus::Failed) {
      saw_primary_failed = (change.exit_code == 42U);
    }
    if (change.step_id == 2 && change.new_status == StepStatus::Failed) {
      saw_pre_start_failed = (change.exit_code == 42U);
    }
    if (change.step_id == kPrimaryStepId || change.step_id == 2) {
      EXPECT_NE(change.new_status, StepStatus::Completed);
    }
  }
  EXPECT_TRUE(saw_primary_failed);
  EXPECT_TRUE(saw_pre_start_failed);
}

TEST_F(JobManagerLifecycleTest,
       PrepareStepTerminationSucceedsForChildMovedToCleanupRetryMap) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  SetStatus(kPrimaryStepId, StepStatus::Running);

  auto freed = Free(kPrimaryStepId);
  ProcessFree();
  EXPECT_FALSE(HasStep(kPrimaryStepId));

  // Child supervisor still needs PrepareStepTermination() to succeed after
  // FreeSteps moves the step from step_map into m_completing_step_retry_map_.
  EXPECT_EQ(manager->PrepareStepTermination(kJob, kPrimaryStepId),
            CraneErrCode::SUCCESS);
  EXPECT_EQ(manager->SuspendJobByCgroup(kJob), CraneErrCode::ERR_INVALID_PARAM);

  ReportPrimaryCompletion(StepStatus::Cancelled, ExitCode::EC_TERMINATED,
                          "cancelled during cleanup");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
}

TEST_F(JobManagerLifecycleTest, StrongerCancelSupersedesFrontendDisconnect) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();
  SetStatus(kPrimaryStepId, StepStatus::Running);

  manager->TerminateStepAsync(
      kJob, kPrimaryStepId, crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 1);
  EXPECT_EQ(supervisor.source,
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);

  // Normal completion must not downgrade disconnect, while USER_CANCEL must
  // upgrade it so the supervisor escalates with SIGTERM/KillWait.
  manager->TerminateStepAsync(kJob, kPrimaryStepId,
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 2);
  EXPECT_EQ(supervisor.source,
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);

  manager->TerminateStepAsync(kJob, kPrimaryStepId,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ProcessCancel();
  EXPECT_EQ(supervisor.terminations, 3);
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  ReleaseSupervisor();
}

TEST_F(JobManagerLifecycleTest,
       ConcurrentStepsWaitForPrologAndPropagateFailure) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog(/*exit_code=*/1);
  // Allocate more concurrent steps than the 2-thread test pool to verify
  // waiting siblings do not occupy worker threads while Prolog runs.
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  ASSERT_TRUE(Allocate(2));
  ASSERT_TRUE(Allocate(3));

  StartInitialization();
  ASSERT_TRUE(PrologEntered());

  // Only the single Prolog runner should occupy g_thread_pool; the remaining
  // pool thread must stay free for unrelated work (e.g., FreeSteps shutdown).
  ASSERT_TRUE(DriveUntil([] { return g_thread_pool->get_tasks_total() == 1; }));
  auto pool_probe = std::make_shared<std::promise<void>>();
  auto pool_ready = pool_probe->get_future();
  g_thread_pool->detach_task([pool_probe] { pool_probe->set_value(); });
  EXPECT_EQ(pool_ready.wait_for(2s), std::future_status::ready);

  Pump();
  EXPECT_TRUE(InitializationPending(kPrimaryStepId));
  EXPECT_TRUE(InitializationPending(2));
  EXPECT_TRUE(InitializationPending(3));
  EXPECT_TRUE(ReportedStatuses().empty());

  // Free two of the three steps while Prolog is running so at least one
  // PrologSync waiter is guaranteed to be freed mid-Prolog and still retain
  // EC_PROLOG_ERR instead of synthesizing Completed/0.
  auto freed2 = Free(2);
  auto freed3 = Free(3);
  ProcessFree();
  EXPECT_EQ(freed2.wait_for(0s), std::future_status::timeout);
  EXPECT_EQ(freed3.wait_for(0s), std::future_status::timeout);

  ReleaseProlog();
  ASSERT_TRUE(DriveUntil([&] {
    return !InitializationPending(kPrimaryStepId) &&
           freed2.wait_for(0s) == std::future_status::ready &&
           freed3.wait_for(0s) == std::future_status::ready;
  }));
  EXPECT_EQ(freed2.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(freed3.get(), CraneErrCode::SUCCESS);

  auto freed1 = Free(kPrimaryStepId);
  ProcessFree();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed1));

  for (step_id_t id : {kPrimaryStepId, step_id_t{2}, step_id_t{3}}) {
    bool saw_completing = false;
    bool saw_failed = false;
    for (const auto& change : ReportedStatuses()) {
      if (change.step_id != id) continue;
      EXPECT_NE(change.new_status, StepStatus::Completed) << "step " << id;
      if (change.new_status == StepStatus::Completing &&
          change.exit_code == ExitCode::EC_PROLOG_ERR) {
        saw_completing = true;
      }
      if (change.new_status == StepStatus::Failed &&
          change.exit_code == ExitCode::EC_PROLOG_ERR) {
        saw_failed = true;
      }
    }
    EXPECT_TRUE(saw_completing) << "step " << id;
    EXPECT_TRUE(saw_failed) << "step " << id;
  }
}

TEST_F(JobManagerLifecycleTest, ConfiguringToStartingWakesDeferredCancel) {
  AddJob();
  ASSERT_TRUE(Allocate(1));
  // Simulate SpawnSupervisor finishing before SupervisorFinishInit(Starting).
  PrepareSupervisorResult(1, /*mark_starting=*/false);
  JoinPrimaryInitialization();
  EXPECT_FALSE(InitializationPending(1));
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);

  manager->TerminateStepAsync(kJob, 1,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ASSERT_TRUE(RunLoopUntil(
      [&] { return HasCancelRecorded(1) && PendingCancels() == 1; }));
  EXPECT_EQ(supervisor.terminations, 0);

  // Supervisor reports Starting, leaving Phase::Configuring and waking cancel.
  manager->StepStatusChangeAsync(
      kJob, 1, StepStatus::Starting, 0, std::nullopt, std::nullopt,
      google::protobuf::util::TimeUtil::GetCurrentTime());
  ASSERT_TRUE(RunLoopUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_EQ(PendingCancels(), 0);
}

TEST_F(JobManagerLifecycleTest,
       DuplicateFreeDuringInFlightDaemonCleanupDoesNotRequeueOrUaf) {
  AddJob();
  auto freed1 = Free(kDaemonStepId);
  ProcessFree();
  ASSERT_TRUE(IsStepInRetryMap(kDaemonStepId));

  // Simulate EvCheckSupervisorRunning_ erasing the daemon from the retry map
  // and the detached Epilog worker calling TakeDaemonJobCleanup() before
  // erasing the daemon StepInstance from job->step_map.
  SimulateDaemonCleanupInFlight();
  ASSERT_FALSE(IsStepInRetryMap(kDaemonStepId));

  auto freed2 = Free(kDaemonStepId);
  ProcessFree();
  // The duplicate FreeSteps must NOT re-insert the soon-to-be-destroyed raw
  // StepInstance* into m_completing_step_retry_map_.
  EXPECT_FALSE(IsStepInRetryMap(kDaemonStepId));
  {
    auto job = manager->QueryJob(kJob);
    ASSERT_NE(job.get(), nullptr);
    absl::MutexLock lk(job->step_map_mtx.get());
    EXPECT_TRUE(job->step_map.at(kDaemonStepId)->IsCleaning());
    EXPECT_FALSE(
        job->step_map.at(kDaemonStepId)->TakeDaemonJobCleanup().has_value());
  }
  EXPECT_EQ(freed2.wait_for(0s), std::future_status::timeout);

  // Completing the in-flight cleanup destroys the daemon StepInstance and
  // resolves both waiters; subsequent Poller ticks must be safe.
  FinishSimulatedDaemonCleanup();
  PollSupervisor();
  ASSERT_EQ(freed1.wait_for(0s), std::future_status::ready);
  ASSERT_EQ(freed2.wait_for(0s), std::future_status::ready);
  EXPECT_EQ(freed1.get(), CraneErrCode::SUCCESS);
  EXPECT_EQ(freed2.get(), CraneErrCode::SUCCESS);
}

TEST_F(JobManagerLifecycleTest,
       AuthoritativeSupervisorCompletionReplacesInferredExecuteRpcFailure) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  PrepareStartedPrimary();
  JoinPrimaryInitialization();

  // ExecuteStepAsync RPC failure reports an inferred Failed/EC_RPC_ERR
  // fallback. A subsequent authoritative Supervisor report must still win.
  ReportInferredFailure(kPrimaryStepId, StepStatus::Failed,
                        ExitCode::EC_RPC_ERR,
                        "Failed to execute step: rpc failed");
  ReportPrimaryCompletion(StepStatus::Completed, 0, "");

  auto freed = Free(kPrimaryStepId);
  ProcessFree();
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  bool saw_completed = false;
  for (const auto& change : ReportedStatuses()) {
    if (change.step_id == kPrimaryStepId &&
        change.new_status == StepStatus::Completed) {
      saw_completed = (change.exit_code == 0U);
    }
    if (change.step_id == kPrimaryStepId) {
      EXPECT_NE(change.new_status, StepStatus::Failed);
    }
  }
  EXPECT_TRUE(saw_completed);
}

TEST_F(JobManagerLifecycleTest,
       RecoveredFailedDaemonSyncsFailureNotCompleting) {
  crane::grpc::JobToD job_spec;
  job_spec.set_job_id(kJob);
  job_spec.set_uid(getuid());
  std::unordered_map<job_id_t, JobInD> jobs;
  jobs.emplace(kJob, JobInD(job_spec));
  absl::flat_hash_map<StepKey, std::unique_ptr<StepInstance>> steps;
  steps.emplace(
      StepKey{kJob, kDaemonStepId},
      std::make_unique<StepInstance>(Spec(kDaemonStepId), /*supv_pid=*/0,
                                     StepStatus::Failed, nullptr));
  steps.emplace(
      StepKey{kJob, kPrimaryStepId},
      std::make_unique<StepInstance>(Spec(kPrimaryStepId), /*supv_pid=*/0,
                                     StepStatus::Completing, nullptr));
  ASSERT_EQ(manager->Recover(std::move(jobs), std::move(steps)),
            CraneErrCode::SUCCESS);

  const auto synced = manager->GetAllocatedJobSteps();
  EXPECT_EQ(synced.at(kJob).at(kDaemonStepId), StepStatus::Failed);
  EXPECT_EQ(manager->GetStepExitCode(kJob, kDaemonStepId), 1U);
  EXPECT_EQ(synced.at(kJob).at(kPrimaryStepId), StepStatus::Completing);
}

TEST_F(JobManagerLifecycleTest,
       DaemonCleanupResolvesLateAuthoritativeCompletedBeforeErase) {
  AddJob();
  struct CleanupGate {
    std::promise<void> entered;
    std::promise<void> allow_finish;
    std::shared_future<void> allow_finish_future{allow_finish.get_future()};
    std::atomic_bool released{false};
    void Release() {
      if (!released.exchange(true)) allow_finish.set_value();
    }
  };
  auto gate = std::make_shared<CleanupGate>();
  absl::Cleanup ensure_released([gate] { gate->Release(); });

  {
    auto job = manager->QueryJob(kJob);
    ASSERT_NE(job.get(), nullptr);
    job->cgroup = std::make_unique<TestCgroup>([this, gate] {
      gate->entered.set_value();
      gate->allow_finish_future.wait();
      ++job_destroyed;
    });
  }

  // Record a synthetic Failed/EC_RPC_ERR fallback (same slot used by
  // CheckSupervisorCompletion_ on timeout) before freeing the daemon, so the
  // daemon enters cleanup with a fallback failure and no authoritative result.
  ReportInferredFailure(kDaemonStepId, StepStatus::Failed, ExitCode::EC_RPC_ERR,
                        "Timed out waiting for terminal status");

  auto freed = Free(kDaemonStepId);
  ProcessFree();
  ASSERT_TRUE(IsStepInRetryMap(kDaemonStepId));

  PollSupervisor();
  ASSERT_FALSE(IsStepInRetryMap(kDaemonStepId));
  ASSERT_EQ(gate->entered.get_future().wait_for(2s), std::future_status::ready);

  {
    auto job = manager->QueryJob(kJob);
    ASSERT_NE(job.get(), nullptr);
    absl::MutexLock lk(job->step_map_mtx.get());
    const auto& daemon = job->step_map.at(kDaemonStepId);
    EXPECT_FALSE(daemon->PendingTerminal().has_value());
    ASSERT_TRUE(daemon->TerminalStatus().has_value());
    EXPECT_EQ(daemon->TerminalStatus()->final_status, StepStatus::Failed);
    EXPECT_EQ(daemon->TerminalStatus()->exit_code, ExitCode::EC_RPC_ERR);
  }

  // Deliver the supervisor's late authoritative Completed/0 before the worker
  // erases the daemon step from job->step_map.
  manager->StepStatusChangeAsync(
      kJob, kDaemonStepId, StepStatus::Completing, 0U, "",
      StepStatus::Completed,
      google::protobuf::util::TimeUtil::GetCurrentTime());
  ProcessStatus();

  gate->Release();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_EQ(job_destroyed.load(), 1);

  bool saw_completed = false;
  for (const auto& change : ReportedStatuses()) {
    if (change.step_id != kDaemonStepId) continue;
    EXPECT_NE(change.new_status, StepStatus::Failed);
    if (change.new_status == StepStatus::Completed && change.exit_code == 0U) {
      saw_completed = true;
    }
  }
  EXPECT_TRUE(saw_completed);
}

TEST_F(JobManagerLifecycleTest,
       ChangeStepTimeConstraintTreatsDeferredCompletingDuringInitAsNoOp) {
  AddJob();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  ASSERT_TRUE(InitializationPending(kPrimaryStepId));

  // Before completion is reported, an initializing step without a supervisor
  // stub still returns ERR_RPC_FAILURE.
  auto before =
      manager->ChangeStepTimeConstraint(kJob, kPrimaryStepId, 60, std::nullopt);
  ASSERT_FALSE(before.has_value());
  EXPECT_EQ(before.error(), CraneErrCode::ERR_RPC_FAILURE);

  // Once Completing is applied during Phase::Initializing (e.g. Prolog failed
  // before spawn and status queue ran ahead of init join), time-constraint
  // updates succeed as a no-op.
  manager->StepStatusChangeAsync(
      kJob, kPrimaryStepId, StepStatus::Completing, ExitCode::EC_PROLOG_ERR,
      "Prolog failed", StepStatus::Failed,
      google::protobuf::util::TimeUtil::GetCurrentTime());
  ProcessStatus();
  ASSERT_TRUE(InitializationPending(kPrimaryStepId));

  auto after =
      manager->ChangeStepTimeConstraint(kJob, kPrimaryStepId, 60, std::nullopt);
  EXPECT_TRUE(after.has_value());
}

TEST_F(JobManagerLifecycleTest,
       DaemonCascadeCancelsUnfinishedSecondaryCommonStep) {
  AddJob();
  constexpr step_id_t kSecondaryStepId = 2;
  constexpr step_id_t kSkippedSecondaryStepId = 3;
  ASSERT_TRUE(Allocate(kSecondaryStepId));
  PrepareStartedPrimary(kSecondaryStepId);
  JoinPrimaryInitialization(kSecondaryStepId);

  // Also cover a secondary step that skipped supervisor startup and already
  // entered pre-start Phase::Completing before the daemon cascade runs.
  ASSERT_TRUE(Allocate(kSkippedSecondaryStepId));
  JoinPrimaryInitialization(kSkippedSecondaryStepId);

  auto freed = Free(kDaemonStepId);
  ProcessFree();
  EXPECT_EQ(supervisor.terminations, 1);
  EXPECT_EQ(supervisor.source, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  manager->StepStatusChangeAsync(
      kJob, kSecondaryStepId, StepStatus::Completing, ExitCode::EC_TERMINATED,
      "", StepStatus::Cancelled,
      google::protobuf::util::TimeUtil::GetCurrentTime());
  ProcessStatus();
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  for (step_id_t id : {kSecondaryStepId, kSkippedSecondaryStepId}) {
    bool saw_cancelled = false;
    for (const auto& change : ReportedStatuses()) {
      if (change.step_id != id) continue;
      EXPECT_NE(change.new_status, StepStatus::Completed) << "step " << id;
      if (change.new_status == StepStatus::Cancelled) saw_cancelled = true;
    }
    EXPECT_TRUE(saw_cancelled) << "step " << id;
  }
}
}  // namespace Craned
