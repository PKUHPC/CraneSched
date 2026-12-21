// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "CranedPublicDefs.h"
// Precompiled header comes first.

#include <absl/cleanup/cleanup.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <condition_variable>
#include <fstream>

#include "CtldClient.h"
#include "JobManager.h"
#include "SupervisorStub.h"
#include "protos/Supervisor.grpc.pb.h"

namespace Craned {
namespace {
using namespace std::chrono_literals;

// Replace the controller transport and cgroup operations. Tests drive
// JobManager exclusively through its public API and real libuv event loop.
std::mutex reported_statuses_mutex;
std::condition_variable reported_statuses_cv;
std::vector<StepStatusChangeQueueElem> reported_statuses;
std::atomic_int prolog_drain_requests{0};

std::vector<StepStatusChangeQueueElem> ReportedStatuses() {
  std::lock_guard lock(reported_statuses_mutex);
  return reported_statuses;
}

class TestSupervisor final
    : public crane::grpc::supervisor::Supervisor::Service {
 public:
  std::atomic_int executions{0};
  std::atomic_bool reject_execution{false};
  std::atomic_int terminations{0};
  std::promise<void> shutdown_started;
  std::shared_future<void> allow_shutdown;

  grpc::Status ShutdownSupervisor(
      grpc::ServerContext*,
      const crane::grpc::supervisor::ShutdownSupervisorRequest*,
      crane::grpc::supervisor::ShutdownSupervisorReply*) override {
    shutdown_started.set_value();
    if (allow_shutdown.valid()) allow_shutdown.wait_for(5s);
    return grpc::Status::OK;
  }

  std::mutex sources_mtx;
  std::vector<crane::grpc::TerminateSource> sources;

  crane::grpc::TerminateSource LastSource() {
    std::lock_guard<std::mutex> lk(sources_mtx);
    return sources.empty() ? crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION
                           : sources.back();
  }

  grpc::Status ExecuteStep(
      grpc::ServerContext*,
      const crane::grpc::supervisor::StepExecutionRequest*,
      crane::grpc::supervisor::StepExecutionReply* reply) override {
    ++executions;
    reply->set_code(reject_execution ? CraneErrCode::ERR_RPC_FAILURE
                                     : CraneErrCode::SUCCESS);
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
    ++terminations;
    reply->set_ok(true);
    return grpc::Status::OK;
  }
};

class TestCgroup final : public CgroupInterface {
 public:
  explicit TestCgroup(std::function<void()> destroy = {},
                      std::string path = "crane_lifecycle_test_nonexistent")
      : CgroupInterface(std::move(path), nullptr),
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
  {
    std::lock_guard lock(reported_statuses_mutex);
    reported_statuses.push_back(std::move(change));
  }
  reported_statuses_cv.notify_all();
}
bool CtldClient::UpdateNodeDrainState(bool is_drain,
                                      const std::string& reason) {
  if (is_drain && reason == "Prolog failed") ++prolog_drain_requests;
  return true;
}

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
  std::vector<int> prolog_fds;
  int supervisor_exit_fd{-1};
  pid_t supervisor_pid{-1};
  std::atomic_int job_destroyed{0};

  void SetUp() override {
    g_config = Config{};
    g_config.CranedIdOfThisNode = "test-node";
    {
      std::lock_guard lock(reported_statuses_mutex);
      reported_statuses.clear();
    }
    prolog_drain_requests = 0;
    g_thread_pool = std::make_unique<BS::thread_pool>(2);
    g_ctld_client = std::make_unique<CtldClient>();
    char path[] = "/tmp/crane-step-lifecycle-XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    temp_dir = path;
    manager = std::make_unique<JobManager>();
    manager->Start([] {});
  }

  void TearDown() override {
    ReleaseProlog();
    ReleaseSupervisor();
    EXPECT_TRUE(
        WaitUntil([] { return g_thread_pool->get_tasks_total() == 0; }));
    g_thread_pool->wait();
    manager.reset();
    g_thread_pool->wait();
    if (supervisor_server) supervisor_server->Shutdown();
    supervisor_server.reset();
    if (daemon_supervisor_server) daemon_supervisor_server->Shutdown();
    daemon_supervisor_server.reset();
    g_ctld_client.reset();
    g_thread_pool.reset();
    for (int fd : prolog_fds) close(fd);
    prolog_fds.clear();
    started_fd = -1;
    release_fd = -1;
    std::filesystem::remove_all(temp_dir);
  }

  static bool IsPending(const std::future<CraneErrCode>& f) {
    return f.wait_for(0s) == std::future_status::timeout;
  }

  static bool WaitUntil(const std::function<bool()>& ready,
                        std::chrono::milliseconds timeout = 5s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      if (ready()) return true;
      std::this_thread::sleep_for(5ms);
    }
    return ready();
  }

  static bool WaitForStatus(
      const std::function<bool(const std::vector<StepStatusChangeQueueElem>&)>&
          pred,
      std::chrono::milliseconds timeout = 5s) {
    std::unique_lock lock(reported_statuses_mutex);
    return reported_statuses_cv.wait_for(
        lock, timeout, [&] { return pred(reported_statuses); });
  }

  static testing::AssertionResult AwaitSuccessfulCleanup(
      std::future<CraneErrCode>& freed) {
    if (freed.wait_for(5s) != std::future_status::ready) {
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

  StepToD Spec(step_id_t id, job_id_t job_id = kJob) {
    StepToD step;
    step.set_job_id(job_id);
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

  JobInD MakeJob(bool with_daemon = true, job_id_t job_id = kJob,
                 std::string cg_path = "crane_lifecycle_test_nonexistent") {
    crane::grpc::JobToD spec;
    spec.set_job_id(job_id);
    spec.set_uid(getuid());
    JobInD job(spec);
    job.cgroup = std::make_unique<TestCgroup>(
        job_id == kJob ? std::function<void()>([this] { ++job_destroyed; })
                       : std::function<void()>{},
        std::move(cg_path));
    if (with_daemon) {
      auto daemon = std::make_unique<StepInstance>(
          Spec(kDaemonStepId, job_id), /*supv_pid=*/0, StepStatus::Running,
          nullptr);
      job.step_map.emplace(kDaemonStepId, std::move(daemon));
    }
    return job;
  }

  void AddJob(bool with_daemon = true, job_id_t job_id = kJob) {
    std::vector<JobInD> jobs;
    jobs.push_back(MakeJob(with_daemon, job_id));
    crane::grpc::AllocJobsReply reply;
    manager->AllocJobs(std::move(jobs), &reply);
    ASSERT_TRUE(reply.failed_job_ids().empty());
  }

  std::shared_ptr<SupervisorStub> StartTestSupervisor(
      step_id_t id, TestSupervisor& service,
      std::unique_ptr<grpc::Server>& server) {
    const auto endpoint =
        "unix://" + (temp_dir / (std::to_string(id) + ".sock")).string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    server = builder.BuildAndStart();
    EXPECT_NE(server, nullptr);
    return std::make_shared<SupervisorStub>(endpoint);
  }

  pid_t SpawnControlledSupervisorProcess() {
    int pipe_fds[2];
    EXPECT_EQ(pipe2(pipe_fds, O_CLOEXEC), 0);
    supervisor_exit_fd = pipe_fds[1];
    supervisor_pid = fork();
    if (supervisor_pid == 0) {
      close(pipe_fds[1]);
      char byte;
      while (read(pipe_fds[0], &byte, 1) < 0 && errno == EINTR) {}
      _exit(0);
    }
    close(pipe_fds[0]);
    EXPECT_GT(supervisor_pid, 0);
    return supervisor_pid;
  }

  void RecoverJobWithStep(
      step_id_t step_id, StepStatus step_status,
      StepStatus daemon_status = StepStatus::Running,
      bool attach_daemon_supervisor = false,
      std::string cg_path = "crane_lifecycle_test_nonexistent") {
    std::unordered_map<job_id_t, JobInD> jobs;
    jobs.emplace(kJob,
                 MakeJob(/*with_daemon=*/false, kJob, std::move(cg_path)));

    std::shared_ptr<SupervisorStub> daemon_stub;
    if (attach_daemon_supervisor) {
      daemon_stub = StartTestSupervisor(kDaemonStepId, daemon_supervisor,
                                        daemon_supervisor_server);
    }
    auto step_stub =
        StartTestSupervisor(step_id, supervisor, supervisor_server);
    const pid_t pid = SpawnControlledSupervisorProcess();

    absl::flat_hash_map<StepKey, std::unique_ptr<StepInstance>> steps;
    steps.emplace(
        StepKey{kJob, kDaemonStepId},
        std::make_unique<StepInstance>(Spec(kDaemonStepId), /*supv_pid=*/0,
                                       daemon_status, std::move(daemon_stub)));
    steps.emplace(StepKey{kJob, step_id},
                  std::make_unique<StepInstance>(
                      Spec(step_id), pid, step_status, std::move(step_stub)));
    ASSERT_EQ(manager->Recover(std::move(jobs), std::move(steps)),
              CraneErrCode::SUCCESS);
  }

  bool Allocate(step_id_t id, bool container = false, job_id_t job_id = kJob) {
    std::vector<StepToD> steps{Spec(id, job_id)};
    if (container) steps.front().mutable_container_meta();
    crane::grpc::AllocStepsReply reply;
    manager->AllocSteps(std::move(steps), &reply);
    return reply.failed_job_step_ids_map().empty();
  }

  std::future<CraneErrCode> Free(step_id_t id, job_id_t job_id = kJob) {
    auto futures = manager->FreeSteps({{job_id, {id}}});
    return std::move(futures.at(job_id).at(id));
  }

  bool HasStep(step_id_t id, job_id_t job_id = kJob) {
    auto job = manager->QueryJob(job_id);
    if (!job) return false;
    absl::MutexLock lk(job->step_map_mtx.get());
    return job->step_map.contains(id);
  }

  template <typename Pred>
  bool CheckStep(step_id_t id, Pred&& pred, job_id_t job_id = kJob) {
    auto job = manager->QueryJob(job_id);
    if (!job) return false;
    absl::MutexLock lk(job->step_map_mtx.get());
    auto it = job->step_map.find(id);
    return it != job->step_map.end() && pred(*it->second);
  }

  template <typename Pred>
  bool WaitForStep(step_id_t id, Pred&& pred, job_id_t job_id = kJob) {
    return WaitUntil([&, id, job_id] { return CheckStep(id, pred, job_id); });
  }

  bool WaitForStepStatus(step_id_t id, StepStatus status,
                         std::optional<StepStatus> final_status = std::nullopt,
                         job_id_t job_id = kJob) {
    return WaitForStatus([id, status, final_status,
                          job_id](const auto& changes) {
      return std::ranges::any_of(changes, [&](const auto& c) {
        return c.job_id == job_id && c.step_id == id &&
               c.new_status == status &&
               (!final_status.has_value() || c.final_status == final_status);
      });
    });
  }

  bool FlushStatusQueue() {
    static std::atomic<step_id_t> sentinel_seq{8000};
    const step_id_t sentinel_step = ++sentinel_seq;
    constexpr job_id_t kSentinelJob = kJob + 998;
    manager->StepStatusChangeAsync(
        kSentinelJob, sentinel_step, StepStatus::Completing, 0U, "",
        StepStatus::Completed,
        google::protobuf::util::TimeUtil::GetCurrentTime());
    return WaitForStepStatus(sentinel_step, StepStatus::Completing,
                             std::nullopt, kSentinelJob);
  }

  bool WaitForCleaning(step_id_t id) {
    return WaitForStep(id,
                       [](const StepInstance& s) { return s.IsCleaning(); });
  }

  bool IsStepInitializing(step_id_t id, job_id_t job_id = kJob) {
    return CheckStep(
        id, [](const StepInstance& s) { return s.IsInitializing(); }, job_id);
  }

  bool WaitForFreeRequested(step_id_t id, job_id_t job_id = kJob) {
    return WaitForStep(
        id, [](const StepInstance& s) { return s.IsFreeRequested(); }, job_id);
  }

  // Enqueue a sentinel on the FIFO terminate queue and wait until its
  // non-existent-step Cancelled status is processed, proving all prior
  // TerminateStepAsync entries (and any deferred retries) ran on the loop.
  bool FlushTerminateQueue() {
    static std::atomic<step_id_t> sentinel_seq{9000};
    const step_id_t sentinel_step = ++sentinel_seq;
    constexpr job_id_t kSentinelJob = kJob + 999;
    manager->TerminateStepAsync(kSentinelJob, sentinel_step,
                                crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
    return WaitForStepStatus(sentinel_step, StepStatus::Cancelled, std::nullopt,
                             kSentinelJob);
  }

  bool HasCancelRecorded(step_id_t id, job_id_t job_id = kJob) {
    return CheckStep(
        id, [](const StepInstance& s) { return s.CancelSource().has_value(); },
        job_id);
  }

  void Cancel(step_id_t id, crane::grpc::TerminateSource source =
                                crane::grpc::TERMINATE_SOURCE_USER_CANCEL) {
    manager->TerminateStepAsync(kJob, id, source);
  }

  void ReportStepStatus(step_id_t id, StepStatus new_status,
                        std::optional<StepStatus> final_status = std::nullopt,
                        uint32_t exit_code = 0,
                        std::optional<std::string> reason = std::nullopt) {
    manager->StepStatusChangeAsync(
        kJob, id, new_status, exit_code, std::move(reason), final_status,
        google::protobuf::util::TimeUtil::GetCurrentTime());
  }

  void ReportInferredFailure(step_id_t id, StepStatus status,
                             uint32_t exit_code, std::string reason) {
    manager->SendCompletingAndTerminal_(kJob, id, status, exit_code,
                                        std::move(reason),
                                        /*ignore_if_terminal_or_missing=*/true);
  }

  std::optional<StepStatusChangeQueueElem> FindTerminalStatus(step_id_t id) {
    std::optional<StepStatusChangeQueueElem> found;
    for (const auto& change : ReportedStatuses()) {
      if (change.step_id == id && IsFinishedStepStatus(change.new_status)) {
        EXPECT_FALSE(found.has_value())
            << "duplicate terminal status for step " << id;
        found = change;
      }
    }
    return found;
  }

  void ExpectReportedPair(step_id_t id, StepStatus terminal,
                          uint32_t exit_code = 0, job_id_t job_id = kJob) {
    std::vector<StepStatusChangeQueueElem> step_changes;
    for (const auto& change : ReportedStatuses()) {
      if (change.job_id == job_id && change.step_id == id)
        step_changes.push_back(change);
    }
    ASSERT_EQ(step_changes.size(), 2u) << "step " << id;
    EXPECT_EQ(step_changes[0].new_status, StepStatus::Completing);
    EXPECT_EQ(step_changes[1].new_status, terminal);
    EXPECT_EQ(step_changes[1].exit_code, exit_code);
  }

  struct CleanupGate {
    std::promise<void> entered;
    std::promise<void> allow_finish;
    std::shared_future<void> allow_finish_future{allow_finish.get_future()};
    std::atomic_bool released{false};
    void Release() {
      if (!released.exchange(true)) allow_finish.set_value();
    }
  };

  std::shared_ptr<CleanupGate> InstallDaemonCleanupGate(
      job_id_t job_id = kJob) {
    auto gate = std::make_shared<CleanupGate>();
    auto job = manager->QueryJob(job_id);
    EXPECT_NE(job.get(), nullptr);
    if (job) {
      job->cgroup = std::make_unique<TestCgroup>([this, gate] {
        gate->entered.set_value();
        gate->allow_finish_future.wait();
        ++job_destroyed;
      });
    }
    return gate;
  }

  void ReleaseSupervisor() {
    if (supervisor_exit_fd >= 0) {
      close(supervisor_exit_fd);
      supervisor_exit_fd = -1;
    }
    if (supervisor_pid > 0) {
      // JobManager's real SIGCHLD reaper may reap the child concurrently.
      const pid_t pid = supervisor_pid;
      EXPECT_TRUE(WaitUntil([pid] {
        int status = 0;
        const pid_t r = waitpid(pid, &status, WNOHANG);
        return r == pid || (r < 0 && errno == ECHILD) || kill(pid, 0) != 0;
      }));
      supervisor_pid = -1;
    }
  }

  void BlockProlog(int exit_code = 0) {
    static std::atomic_int fifo_seq{0};
    const int seq = ++fifo_seq;
    const auto started = temp_dir / ("started_" + std::to_string(seq));
    const auto release = temp_dir / ("release_" + std::to_string(seq));
    ASSERT_EQ(mkfifo(started.c_str(), 0600), 0);
    ASSERT_EQ(mkfifo(release.c_str(), 0600), 0);
    started_fd = open(started.c_str(), O_RDWR | O_NONBLOCK | O_CLOEXEC);
    release_fd = open(release.c_str(), O_RDWR | O_NONBLOCK | O_CLOEXEC);
    ASSERT_GE(started_fd, 0);
    ASSERT_GE(release_fd, 0);
    prolog_fds.push_back(started_fd);
    prolog_fds.push_back(release_fd);
    const auto script = temp_dir / ("prolog_" + std::to_string(seq) + ".sh");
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
    if (release_fd >= 0) {
      // Keep the FIFO fd open until TearDown so unread buffered bytes are not
      // discarded if prolog.sh opens the FIFO after write() returns.
      EXPECT_EQ(write(release_fd, "go\n", 3), 3);
      release_fd = -1;
    }
  }
};

TEST_F(JobManagerLifecycleTest, FreeDuringPrologWaitsAndPreventsLaunch) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);
  EXPECT_FALSE(Allocate(1));

  auto first = Free(1);
  auto second = Free(1);
  ASSERT_TRUE(WaitForFreeRequested(1));
  EXPECT_TRUE(HasStep(1));
  EXPECT_TRUE(IsPending(first));
  EXPECT_TRUE(IsPending(second));
  EXPECT_TRUE(ReportedStatuses().empty());
  EXPECT_EQ(job_destroyed.load(), 0);

  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(first));
  ASSERT_TRUE(AwaitSuccessfulCleanup(second));
  EXPECT_FALSE(HasStep(1));
  EXPECT_TRUE(HasStep(kDaemonStepId));
  auto repeated = Free(1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(repeated));
  ExpectReportedPair(1, StepStatus::Completed, 0U);
}

TEST_F(JobManagerLifecycleTest, DaemonFreeWaitsForChildAndClosesAdmission) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());

  auto daemon_freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForFreeRequested(kDaemonStepId));
  EXPECT_FALSE(Allocate(2));
  EXPECT_TRUE(HasStep(kDaemonStepId));
  EXPECT_TRUE(HasStep(1));
  EXPECT_EQ(job_destroyed.load(), 0);
  EXPECT_TRUE(IsPending(daemon_freed));

  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(daemon_freed));
  EXPECT_FALSE(HasStep(1));
  EXPECT_FALSE(HasStep(kDaemonStepId));
  EXPECT_EQ(job_destroyed.load(), 1);
  ExpectReportedPair(kPrimaryStepId, StepStatus::Completed, 0U);
  EXPECT_TRUE(manager->FreeJobs({kJob}));
  EXPECT_FALSE(manager->QueryJob(kJob));
}

TEST_F(JobManagerLifecycleTest, WholeJobCancelDefersUninitializedChildren) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());

  Cancel(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] {
    return HasCancelRecorded(kDaemonStepId) && HasCancelRecorded(1);
  }));
  EXPECT_TRUE(ReportedStatuses().empty());

  auto freed = Free(1);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(1, StepStatus::Cancelled, ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest, MissingDaemonRejectsAllocationWithoutThrowing) {
  AddJob(/*with_daemon=*/false);
  EXPECT_FALSE(Allocate(1));
  EXPECT_FALSE(HasStep(1));
}

TEST_F(JobManagerLifecycleTest, ExecuteWaitsForInitializationAndYieldsToFree) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());

  // ExecuteStepAsync during initialization is deferred and yields once Free
  // records stop intent before Prolog completes.
  EXPECT_EQ(manager->ExecuteStepAsync({{kJob, {1}}}), CraneErrCode::SUCCESS);
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);
  auto freed = Free(1);
  ASSERT_TRUE(WaitForFreeRequested(1));
  EXPECT_TRUE(IsPending(freed));

  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(1, StepStatus::Completed, 0U);
}

TEST_F(JobManagerLifecycleTest, ExecuteDispatchesOnceOnStartingStep) {
  std::unordered_map<job_id_t, JobInD> jobs;
  jobs.emplace(kJob, MakeJob(/*with_daemon=*/false));
  auto step1_stub = StartTestSupervisor(1, supervisor, supervisor_server);
  auto step2_stub =
      StartTestSupervisor(2, daemon_supervisor, daemon_supervisor_server);
  const pid_t pid = SpawnControlledSupervisorProcess();
  absl::flat_hash_map<StepKey, std::unique_ptr<StepInstance>> steps;
  steps.emplace(
      StepKey{kJob, kDaemonStepId},
      std::make_unique<StepInstance>(Spec(kDaemonStepId), /*supv_pid=*/0,
                                     StepStatus::Running, nullptr));
  steps.emplace(StepKey{kJob, 1},
                std::make_unique<StepInstance>(
                    Spec(1), pid, StepStatus::Starting, std::move(step1_stub)));
  steps.emplace(StepKey{kJob, 2},
                std::make_unique<StepInstance>(
                    Spec(2), pid, StepStatus::Starting, std::move(step2_stub)));
  ASSERT_EQ(manager->Recover(std::move(jobs), std::move(steps)),
            CraneErrCode::SUCCESS);

  EXPECT_EQ(manager->ExecuteStepAsync({{kJob, {1}}}), CraneErrCode::SUCCESS);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.executions == 1; }));
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Running);
  // A duplicate ExecuteStepAsync after transition to Running is ignored; a
  // FIFO sentinel on step 2 proves the duplicate was dequeued and processed.
  EXPECT_EQ(manager->ExecuteStepAsync({{kJob, {1}}}), CraneErrCode::SUCCESS);
  EXPECT_EQ(manager->ExecuteStepAsync({{kJob, {2}}}), CraneErrCode::SUCCESS);
  ASSERT_TRUE(WaitUntil([&] { return daemon_supervisor.executions == 1; }));
  EXPECT_EQ(supervisor.executions.load(), 1);
}

TEST_F(JobManagerLifecycleTest, PendingExecuteCannotReachReusedSocket) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Starting);
  supervisor_server->Shutdown();
  supervisor_server.reset();
  ASSERT_EQ(manager->ExecuteStepAsync({{kJob, {kPrimaryStepId}}}),
            CraneErrCode::SUCCESS);
  ASSERT_TRUE(WaitUntil([&] {
    return manager->GetAllocatedJobSteps().at(kJob).at(kPrimaryStepId) ==
               StepStatus::Running &&
           g_thread_pool->get_tasks_running() > 0;
  }));
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing, StepStatus::Failed,
                   42);
  ASSERT_TRUE(WaitForStepStatus(kPrimaryStepId, StepStatus::Completing,
                                StepStatus::Failed));
  auto freed = Free(kDaemonStepId);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ASSERT_TRUE(manager->FreeJobs({kJob}));

  // Rebind the same endpoint. Only the next scheduler request may start it.
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Starting);
  g_thread_pool->wait();
  EXPECT_EQ(supervisor.executions.load(), 0);
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(kPrimaryStepId),
            StepStatus::Starting);
  ASSERT_EQ(manager->ExecuteStepAsync({{kJob, {kPrimaryStepId}}}),
            CraneErrCode::SUCCESS);
  EXPECT_TRUE(WaitUntil([&] { return supervisor.executions == 1; }));
}

TEST_F(JobManagerLifecycleTest,
       RejectedExecuteForwardsFailureAndStaysConsistent) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Starting);
  supervisor.reject_execution = true;
  ASSERT_EQ(manager->ExecuteStepAsync({{kJob, {kPrimaryStepId}}}),
            CraneErrCode::SUCCESS);
  ASSERT_TRUE(WaitForStepStatus(kPrimaryStepId, StepStatus::Completing));
  ASSERT_TRUE(ReportedStatuses().front().final_status.has_value());
  EXPECT_EQ(*ReportedStatuses().front().final_status, StepStatus::Failed);
  EXPECT_EQ(ReportedStatuses().front().exit_code, ExitCode::EC_RPC_ERR);
  auto freed = Free(kPrimaryStepId);
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed);
  // Drain the FIFO status queue while the step is still alive so the rejected
  // late Completed/0 is exercised before CleanUpStep_ erases the step.
  ASSERT_TRUE(FlushStatusQueue());
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kPrimaryStepId, StepStatus::Failed, ExitCode::EC_RPC_ERR);
}

TEST_F(JobManagerLifecycleTest, LaunchFailureJoinsWithoutPollingSupervisor) {
  AddJob();
  ASSERT_TRUE(Allocate(1, /*container=*/true));
  ASSERT_TRUE(WaitUntil([&] { return !IsStepInitializing(1); }));
  // Deterministic Craned-side launch failures must preserve final_status and
  // exit_code on Completing so Ctld records the failure immediately.
  ASSERT_TRUE(WaitForStepStatus(1, StepStatus::Completing));
  {
    const auto changes = ReportedStatuses();
    ASSERT_EQ(changes.size(), 1u);
    EXPECT_EQ(changes.front().step_id, 1);
    EXPECT_EQ(changes.front().new_status, StepStatus::Completing);
    ASSERT_TRUE(changes.front().final_status.has_value());
    EXPECT_EQ(*changes.front().final_status, StepStatus::Failed);
    EXPECT_EQ(changes.front().exit_code, ExitCode::EC_EXEC_ERR);
  }
  auto freed = Free(1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(1, StepStatus::Failed, ExitCode::EC_EXEC_ERR);
}

TEST_F(JobManagerLifecycleTest, RpcBeforeSupervisorExistsDoesNotFailStep) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());

  EXPECT_FALSE(manager->QuerySshStepEnvVariables(kJob, 1));
  auto before = manager->ChangeStepTimeConstraint(kJob, 1, 60, std::nullopt);
  ASSERT_FALSE(before.has_value());
  EXPECT_EQ(before.error(), CraneErrCode::ERR_RPC_FAILURE);
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);
  EXPECT_TRUE(ReportedStatuses().empty());

  // Once Completing is applied during initialization, time-constraint updates
  // succeed as a no-op without failing the step.
  ReportStepStatus(1, StepStatus::Completing, StepStatus::Failed,
                   ExitCode::EC_PROLOG_ERR, "Prolog failed");
  ASSERT_TRUE(WaitForStepStatus(1, StepStatus::Completing));
  ASSERT_TRUE(IsStepInitializing(1));
  EXPECT_TRUE(
      manager->ChangeStepTimeConstraint(kJob, 1, 60, std::nullopt).has_value());

  auto freed = Free(1);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
}

TEST_F(JobManagerLifecycleTest,
       RepeatedDaemonFreeJoinsAllInitializingChildren) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(Allocate(2));
  ASSERT_TRUE(PrologEntered());

  auto first = Free(kDaemonStepId);
  auto second = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForFreeRequested(kDaemonStepId));
  EXPECT_TRUE(IsPending(first));
  EXPECT_TRUE(IsPending(second));
  EXPECT_TRUE(manager->FreeJobs({kJob}));
  EXPECT_TRUE(static_cast<bool>(manager->QueryJob(kJob)));
  EXPECT_EQ(job_destroyed.load(), 0);

  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(first));
  ASSERT_TRUE(AwaitSuccessfulCleanup(second));
  EXPECT_TRUE(manager->GetAllocatedJobSteps(kJob).empty());
  EXPECT_EQ(job_destroyed.load(), 1);
}

TEST_F(JobManagerLifecycleTest, NormalDaemonCascadeReleasesStartedPrimary) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Starting);
  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.LastSource(),
            crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed, 0U, "");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  auto terminal = FindTerminalStatus(kPrimaryStepId);
  ASSERT_TRUE(terminal.has_value());
  EXPECT_EQ(terminal->new_status, StepStatus::Completed);
  EXPECT_EQ(terminal->exit_code, 0U);
}

TEST_F(JobManagerLifecycleTest, SilentDaemonCascadeDoesNotReportStatus) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());

  manager->MarkStepSilentCleanup(kJob, kDaemonStepId);
  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForFreeRequested(kDaemonStepId));
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_TRUE(ReportedStatuses().empty());
}

TEST_F(JobManagerLifecycleTest,
       CancelDuringInitPreservesCancelledOnNormalDaemonFree) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  ASSERT_TRUE(PrologEntered());

  Cancel(kPrimaryStepId);
  ASSERT_TRUE(WaitUntil([&] { return HasCancelRecorded(kPrimaryStepId); }));
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Completed,
                   0U, "");
  auto freed = Free(kDaemonStepId);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kPrimaryStepId, StepStatus::Cancelled,
                     ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest, PreStartTerminateDuringInitOutcomes) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();

  // 1. USER_CANCEL during init without prior Free emits Completing once init
  //    joins, then Cancelled/EC_TERMINATED on Free.
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());
  Cancel(1);
  ASSERT_TRUE(WaitUntil([&] { return HasCancelRecorded(1); }));
  ReleaseProlog();
  ASSERT_TRUE(WaitForStepStatus(1, StepStatus::Completing));
  auto freed1 = Free(1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed1));
  ExpectReportedPair(1, StepStatus::Cancelled, ExitCode::EC_TERMINATED);

  // 2. NORMAL_COMPLETION during init reports Completed/0 on Free.
  AddJob(/*with_daemon=*/true, kJob + 1);
  BlockProlog();
  ASSERT_TRUE(Allocate(2, /*container=*/false, kJob + 1));
  ASSERT_TRUE(PrologEntered());
  manager->TerminateStepAsync(kJob + 1, 2,
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  ASSERT_TRUE(WaitUntil([&] { return HasCancelRecorded(2, kJob + 1); }));
  ReleaseProlog();
  ASSERT_TRUE(
      WaitForStepStatus(2, StepStatus::Completing, std::nullopt, kJob + 1));
  auto freed2 = Free(2, kJob + 1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed2));
  ExpectReportedPair(2, StepStatus::Completed, 0U, kJob + 1);

  // 3. USER_CANCEL upgrades an earlier NORMAL_COMPLETION during init.
  AddJob(/*with_daemon=*/true, kJob + 2);
  BlockProlog();
  ASSERT_TRUE(Allocate(3, /*container=*/false, kJob + 2));
  ASSERT_TRUE(PrologEntered());
  manager->TerminateStepAsync(kJob + 2, 3,
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  manager->TerminateStepAsync(kJob + 2, 3,
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ASSERT_TRUE(WaitForStep(
      3, [](const StepInstance& s) { return s.HasNonNormalCancel(); },
      kJob + 2));
  auto freed3 = Free(3, kJob + 2);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed3));
  ExpectReportedPair(3, StepStatus::Cancelled, ExitCode::EC_TERMINATED,
                     kJob + 2);
}

TEST_F(JobManagerLifecycleTest,
       SingleStepCancelDoesNotBlockSiblingButJobCancelClosesAdmission) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(1));
  ASSERT_TRUE(PrologEntered());

  Cancel(1);
  ASSERT_TRUE(WaitUntil([&] { return HasCancelRecorded(1); }));
  // Sibling allocation remains open after single-step cancel.
  ASSERT_TRUE(Allocate(2));
  // Whole-job cancel closes admission for subsequent steps.
  Cancel(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return HasCancelRecorded(kDaemonStepId); }));
  EXPECT_FALSE(Allocate(3));

  auto freed = Free(kDaemonStepId);
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
}

TEST_F(JobManagerLifecycleTest,
       WholeJobCancelRetryDoesNotRedeliverToRunningSibling) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  RecoverJobWithStep(1, StepStatus::Running, StepStatus::Running,
                     /*attach_daemon_supervisor=*/true);
  BlockProlog();
  ASSERT_TRUE(Allocate(2));
  ASSERT_TRUE(PrologEntered());

  Cancel(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  // Drive another EvCleanTerminateStepQueueCb_ pass while step 2 is still in
  // Prolog; step 1 must not be signaled a second time.
  ASSERT_TRUE(FlushTerminateQueue());
  EXPECT_EQ(supervisor.terminations.load(), 1);
  EXPECT_EQ(daemon_supervisor.terminations.load(), 0);

  ReleaseProlog();
  ASSERT_TRUE(WaitUntil([&] { return daemon_supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.terminations.load(), 1);
  ASSERT_TRUE(WaitForStepStatus(2, StepStatus::Completing));
}

TEST_F(JobManagerLifecycleTest,
       WholeJobCancelStillTerminatesChildWhenDaemonIsAlreadyCompleting) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running,
                     StepStatus::Completing);
  Cancel(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.LastSource(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
}

TEST_F(JobManagerLifecycleTest, StrongerCancelSupersedesFrontendDisconnect) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);

  Cancel(kPrimaryStepId, crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.LastSource(),
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);

  // Normal completion must not downgrade disconnect, while USER_CANCEL must
  // upgrade it so the supervisor escalates with SIGTERM/KillWait.
  Cancel(kPrimaryStepId, crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 2; }));
  EXPECT_EQ(supervisor.LastSource(),
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);

  Cancel(kPrimaryStepId, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 3; }));
  EXPECT_EQ(supervisor.LastSource(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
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
  ASSERT_TRUE(PrologEntered());

  // Only the single Prolog runner should occupy g_thread_pool; the remaining
  // pool thread must stay free for unrelated work (e.g., FreeSteps shutdown).
  ASSERT_TRUE(WaitUntil([] { return g_thread_pool->get_tasks_total() == 1; }));
  auto pool_probe = std::make_shared<std::promise<void>>();
  auto pool_ready = pool_probe->get_future();
  g_thread_pool->detach_task([pool_probe] { pool_probe->set_value(); });
  EXPECT_EQ(pool_ready.wait_for(2s), std::future_status::ready);

  EXPECT_TRUE(IsStepInitializing(kPrimaryStepId));
  EXPECT_TRUE(IsStepInitializing(2));
  EXPECT_TRUE(IsStepInitializing(3));
  EXPECT_TRUE(ReportedStatuses().empty());

  // Free two of the three steps while Prolog is running so at least one
  // PrologSync waiter is freed mid-Prolog and still retains EC_PROLOG_ERR.
  auto freed2 = Free(2);
  auto freed3 = Free(3);
  ASSERT_TRUE(WaitForFreeRequested(2));
  ASSERT_TRUE(WaitForFreeRequested(3));
  EXPECT_TRUE(IsPending(freed2));
  EXPECT_TRUE(IsPending(freed3));

  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed2));
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed3));
  ASSERT_TRUE(WaitUntil([&] { return !IsStepInitializing(kPrimaryStepId); }));

  auto freed1 = Free(kPrimaryStepId);
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed1));

  for (step_id_t id : {kPrimaryStepId, step_id_t{2}, step_id_t{3}}) {
    ExpectReportedPair(id, StepStatus::Failed, ExitCode::EC_PROLOG_ERR);
  }
}

TEST_F(JobManagerLifecycleTest, ConfiguringToStartingWakesDeferredCancel) {
  RecoverJobWithStep(1, StepStatus::Configuring);
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(1),
            StepStatus::Configuring);

  Cancel(1);
  ASSERT_TRUE(WaitUntil([&] { return HasCancelRecorded(1); }));
  EXPECT_EQ(supervisor.terminations.load(), 0);

  // Supervisor reports Starting, leaving Configuring and waking cancel.
  ReportStepStatus(1, StepStatus::Starting);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.LastSource(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
}

TEST_F(JobManagerLifecycleTest,
       DuplicateFreeDuringInFlightDaemonCleanupDoesNotRequeueOrUaf) {
  AddJob();
  auto gate = InstallDaemonCleanupGate();
  absl::Cleanup ensure_released([gate] { gate->Release(); });

  auto freed1 = Free(kDaemonStepId);
  ASSERT_EQ(gate->entered.get_future().wait_for(5s), std::future_status::ready);

  auto freed2 = Free(kDaemonStepId);
  {
    auto job = manager->QueryJob(kJob);
    ASSERT_NE(job.get(), nullptr);
    absl::MutexLock lk(job->step_map_mtx.get());
    EXPECT_TRUE(job->step_map.at(kDaemonStepId)->IsCleaning());
    EXPECT_EQ(job->cgroup, nullptr);
  }
  EXPECT_TRUE(IsPending(freed1));
  EXPECT_TRUE(IsPending(freed2));

  gate->Release();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed1));
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed2));
  EXPECT_EQ(job_destroyed.load(), 1);
}

TEST_F(JobManagerLifecycleTest, RejectedSecondFailedCompletingIsNotForwarded) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);

  ReportStepStatus(kPrimaryStepId, StepStatus::Completing, StepStatus::Failed,
                   42U, "first failure");
  ASSERT_TRUE(WaitForStepStatus(kPrimaryStepId, StepStatus::Completing));

  // A second Completing with the same Failed enum but a different exit code
  // and reason must be rejected locally and not forwarded to CraneCtld.
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing, StepStatus::Failed,
                   ExitCode::EC_RPC_ERR, "rejected second failure");
  ASSERT_TRUE(FlushStatusQueue());

  auto freed = Free(kPrimaryStepId);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  ExpectReportedPair(kPrimaryStepId, StepStatus::Failed, 42U);
}

TEST_F(JobManagerLifecycleTest,
       InferredRpcFailureDoesNotOverwriteEarlierCompleted) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);

  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed, 0U, "");
  ASSERT_TRUE(WaitForStep(kPrimaryStepId, [](const StepInstance& s) {
    return s.HasAuthoritativeTerminal();
  }));

  // A subsequent inferred RPC failure must neither overwrite Completed/0 nor
  // forward a contradictory failure to CraneCtld.
  ReportInferredFailure(kPrimaryStepId, StepStatus::Failed,
                        ExitCode::EC_RPC_ERR,
                        "Failed to terminate step: rpc failed");
  ASSERT_TRUE(FlushStatusQueue());

  auto freed = Free(kPrimaryStepId);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  ExpectReportedPair(kPrimaryStepId, StepStatus::Completed, 0U);
}

TEST_F(JobManagerLifecycleTest,
       RecoveredFailedDaemonSyncsFailureNotCompleting) {
  std::unordered_map<job_id_t, JobInD> jobs;
  jobs.emplace(kJob, MakeJob(/*with_daemon=*/false));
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
  std::unordered_map<job_id_t, JobInD> jobs;
  jobs.emplace(kJob, MakeJob(/*with_daemon=*/false));
  absl::flat_hash_map<StepKey, std::unique_ptr<StepInstance>> steps;
  steps.emplace(
      StepKey{kJob, kDaemonStepId},
      std::make_unique<StepInstance>(Spec(kDaemonStepId), /*supv_pid=*/0,
                                     StepStatus::Completing, nullptr));
  ASSERT_EQ(manager->Recover(std::move(jobs), std::move(steps)),
            CraneErrCode::SUCCESS);
  auto gate = InstallDaemonCleanupGate();
  absl::Cleanup ensure_released([gate] { gate->Release(); });

  auto freed = Free(kDaemonStepId);
  ASSERT_EQ(gate->entered.get_future().wait_for(5s), std::future_status::ready);

  EXPECT_TRUE(CheckStep(kDaemonStepId, [](const StepInstance& s) {
    return !s.HasAuthoritativeTerminal();
  }));

  // Deliver the supervisor's late authoritative Completed/0 before the worker
  // erases the daemon step from job->step_map.
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Completed,
                   0U, "");
  ASSERT_TRUE(WaitForStep(kDaemonStepId, [](const StepInstance& s) {
    return s.HasAuthoritativeTerminal();
  }));

  gate->Release();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  EXPECT_EQ(job_destroyed.load(), 1);

  auto terminal = FindTerminalStatus(kDaemonStepId);
  ASSERT_TRUE(terminal.has_value());
  EXPECT_EQ(terminal->new_status, StepStatus::Completed);
  EXPECT_EQ(terminal->exit_code, 0U);
}

TEST_F(JobManagerLifecycleTest,
       DaemonCascadeCancelsUnfinishedSecondaryCommonStep) {
  constexpr step_id_t kSecondaryStepId = 2;
  RecoverJobWithStep(kSecondaryStepId, StepStatus::Starting);

  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.LastSource(), crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  ReportStepStatus(kSecondaryStepId, StepStatus::Completing,
                   StepStatus::Cancelled, ExitCode::EC_TERMINATED, "");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  auto terminal = FindTerminalStatus(kSecondaryStepId);
  ASSERT_TRUE(terminal.has_value());
  EXPECT_EQ(terminal->new_status, StepStatus::Cancelled);
}

TEST_F(JobManagerLifecycleTest, CleaningStepReservesIdAndJoinsDuplicateFree) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed);
  ASSERT_TRUE(WaitForStepStatus(kPrimaryStepId, StepStatus::Completing,
                                StepStatus::Completed));
  auto first = Free(kPrimaryStepId);
  ASSERT_TRUE(WaitForCleaning(kPrimaryStepId));
  EXPECT_EQ(manager->GetAllocatedJobSteps().at(kJob).at(kPrimaryStepId),
            StepStatus::Completing);
  EXPECT_FALSE(Allocate(kPrimaryStepId));
  auto second = Free(kPrimaryStepId);
  auto daemon = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForFreeRequested(kDaemonStepId));
  EXPECT_TRUE(IsPending(first));
  EXPECT_TRUE(IsPending(second));
  EXPECT_TRUE(IsPending(daemon));
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(first));
  ASSERT_TRUE(AwaitSuccessfulCleanup(second));
  ASSERT_TRUE(AwaitSuccessfulCleanup(daemon));
  EXPECT_FALSE(HasStep(kPrimaryStepId));
  EXPECT_EQ(job_destroyed, 1);
  ExpectReportedPair(kPrimaryStepId, StepStatus::Completed);
}

TEST_F(JobManagerLifecycleTest, DaemonWaitsForChildCgroupCleanup) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);
  auto gate = std::make_shared<CleanupGate>();
  absl::Cleanup release([gate] { gate->Release(); });
  {
    auto job = manager->QueryJob(kJob);
    absl::MutexLock lk(job->step_map_mtx.get());
    auto& step = job->step_map.at(kPrimaryStepId);
    step->cg_str = "crane_lifecycle_test_nonexistent/step_1/system";
    step->crane_cgroup = std::make_unique<TestCgroup>([gate] {
      gate->entered.set_value();
      gate->allow_finish_future.wait();
    });
  }
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed);
  ASSERT_TRUE(WaitForStepStatus(kPrimaryStepId, StepStatus::Completing,
                                StepStatus::Completed));
  auto first = Free(kPrimaryStepId);
  ReleaseSupervisor();
  ASSERT_EQ(gate->entered.get_future().wait_for(5s), std::future_status::ready);

  auto second = Free(kPrimaryStepId);
  auto daemon = Free(kDaemonStepId);
  EXPECT_TRUE(IsPending(first));
  EXPECT_TRUE(IsPending(second));
  EXPECT_TRUE(IsPending(daemon));
  EXPECT_EQ(job_destroyed.load(), 0);
  EXPECT_FALSE(FindTerminalStatus(kPrimaryStepId));
  EXPECT_FALSE(manager->GetSupervisorStub(kJob, kPrimaryStepId));

  // Late reconciliation may still suppress delivery while cleanup runs.
  manager->MarkStepSilentCleanup(kJob, kPrimaryStepId);
  gate->Release();
  ASSERT_TRUE(AwaitSuccessfulCleanup(first));
  ASSERT_TRUE(AwaitSuccessfulCleanup(second));
  ASSERT_TRUE(AwaitSuccessfulCleanup(daemon));
  EXPECT_FALSE(FindTerminalStatus(kPrimaryStepId));
  EXPECT_EQ(job_destroyed.load(), 1);
}

TEST_F(JobManagerLifecycleTest, InvalidJobCleanupReservesOrphanedAllocation) {
  AddJob(/*with_daemon=*/false);
  auto gate = InstallDaemonCleanupGate();
  absl::Cleanup release([gate] { gate->Release(); });
  auto first = manager->FreeInvalidJobs({kJob});
  ASSERT_EQ(gate->entered.get_future().wait_for(5s), std::future_status::ready);
  auto second = manager->FreeInvalidJobs({kJob});
  EXPECT_TRUE(manager->FreeJobs({kJob}));
  EXPECT_TRUE(static_cast<bool>(manager->QueryJob(kJob)));
  EXPECT_TRUE(IsPending(first.at(kJob)));
  EXPECT_TRUE(IsPending(second.at(kJob)));

  std::vector<JobInD> jobs;
  jobs.push_back(MakeJob());
  crane::grpc::AllocJobsReply reply;
  manager->AllocJobs(std::move(jobs), &reply);
  EXPECT_EQ(reply.failed_job_ids_size(), 1);
  gate->Release();
  ASSERT_TRUE(AwaitSuccessfulCleanup(first.at(kJob)));
  ASSERT_TRUE(AwaitSuccessfulCleanup(second.at(kJob)));
  EXPECT_FALSE(manager->QueryJob(kJob));
  EXPECT_EQ(job_destroyed.load(), 1);
  AddJob();
  EXPECT_TRUE(HasStep(kDaemonStepId));
}

TEST_F(JobManagerLifecycleTest, InvalidJobJoinsStepCleanupWithoutBlockingPool) {
  g_thread_pool->wait();
  g_thread_pool = std::make_unique<BS::thread_pool>(1);
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);
  auto invalid = manager->FreeInvalidJobs({kJob});
  ASSERT_TRUE(WaitForCleaning(kPrimaryStepId));
  auto duplicate = manager->FreeInvalidJobs({kJob});
  auto step = Free(kPrimaryStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_TRUE(IsPending(invalid.at(kJob)));
  EXPECT_TRUE(IsPending(duplicate.at(kJob)));
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(step));
  ASSERT_TRUE(AwaitSuccessfulCleanup(invalid.at(kJob)));
  ASSERT_TRUE(AwaitSuccessfulCleanup(duplicate.at(kJob)));
  EXPECT_TRUE(ReportedStatuses().empty());
  EXPECT_FALSE(manager->QueryJob(kJob));
  EXPECT_EQ(job_destroyed.load(), 1);
}

TEST_F(JobManagerLifecycleTest, ExitedDaemonWaitsForOutstandingShutdown) {
  std::promise<void> release;
  daemon_supervisor.allow_shutdown = release.get_future().share();
  absl::Cleanup unblock([&] { release.set_value(); });
  auto stub = StartTestSupervisor(kDaemonStepId, daemon_supervisor,
                                  daemon_supervisor_server);
  auto job = MakeJob(false);
  job.step_map.emplace(
      kDaemonStepId,
      std::make_unique<StepInstance>(Spec(kDaemonStepId),
                                     SpawnControlledSupervisorProcess(),
                                     StepStatus::Running, std::move(stub)));
  std::vector<JobInD> jobs;
  jobs.push_back(std::move(job));
  crane::grpc::AllocJobsReply reply;
  manager->AllocJobs(std::move(jobs), &reply);
  ASSERT_TRUE(reply.failed_job_ids().empty());
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Failed,
                   42);
  ASSERT_TRUE(WaitForStepStatus(kDaemonStepId, StepStatus::Completing,
                                StepStatus::Failed));
  ReleaseSupervisor();
  auto freed = Free(kDaemonStepId);
  ASSERT_EQ(daemon_supervisor.shutdown_started.get_future().wait_for(3s),
            std::future_status::ready);

  // Another job can finish a polling cycle while this RPC is still pending.
  AddJob(true, kJob + 1);
  auto other = Free(kDaemonStepId, kJob + 1);
  ASSERT_TRUE(AwaitSuccessfulCleanup(other));
  EXPECT_TRUE(IsPending(freed));
  EXPECT_TRUE(HasStep(kDaemonStepId));
  std::move(unblock).Invoke();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kDaemonStepId, StepStatus::Failed, 42);
}

TEST_F(JobManagerLifecycleTest, DaemonFailureBeforePrimaryLaunchIsNotSuccess) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  ASSERT_TRUE(PrologEntered());
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Failed,
                   42, "daemon failed before primary");
  ASSERT_TRUE(WaitForStepStatus(kDaemonStepId, StepStatus::Completing,
                                StepStatus::Failed));
  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForFreeRequested(kPrimaryStepId));
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kPrimaryStepId, StepStatus::Failed, 42);
  ExpectReportedPair(kDaemonStepId, StepStatus::Failed, 42);
  const auto changes = ReportedStatuses();
  auto primary_completing = std::ranges::find_if(changes, [](const auto& c) {
    return c.step_id == kPrimaryStepId &&
           c.new_status == StepStatus::Completing;
  });
  ASSERT_NE(primary_completing, changes.end());
  ASSERT_TRUE(primary_completing->reason.has_value());
  EXPECT_EQ(*primary_completing->reason, "daemon failed before primary");
}

TEST_F(JobManagerLifecycleTest,
       TerminateDaemonWhileCompletingCancelsInitializingChildSynchronously) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  AddJob();
  BlockProlog();
  ASSERT_TRUE(Allocate(kPrimaryStepId));
  ASSERT_TRUE(PrologEntered());

  // Daemon reaches Completing first without non-normal cancel.
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Completed,
                   0U, "");
  ASSERT_TRUE(WaitForStepStatus(kDaemonStepId, StepStatus::Completing));

  // Whole-job cancel must synchronously mark both the Completing daemon and
  // the still-initializing child before FreeSteps or LaunchStepMt_ can win.
  Cancel(kDaemonStepId, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  EXPECT_TRUE(CheckStep(kDaemonStepId, [](const StepInstance& s) {
    return s.HasNonNormalCancel();
  }));
  EXPECT_TRUE(CheckStep(kPrimaryStepId, [](const StepInstance& s) {
    return s.HasNonNormalCancel();
  }));

  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForFreeRequested(kPrimaryStepId));
  ReleaseProlog();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kPrimaryStepId, StepStatus::Cancelled,
                     ExitCode::EC_TERMINATED);
}

TEST_F(JobManagerLifecycleTest, ShutdownBeforeExecutePreservesDaemonFailure) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Starting);
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Failed,
                   42);
  ASSERT_TRUE(WaitForStepStatus(kDaemonStepId, StepStatus::Completing,
                                StepStatus::Failed));
  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(supervisor.executions.load(), 0);
  // A normal shutdown before Execute reports Completed/0 from Supervisor.
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kPrimaryStepId, StepStatus::Failed, 42);
  ExpectReportedPair(kDaemonStepId, StepStatus::Failed, 42);
}

TEST_F(JobManagerLifecycleTest, DaemonFailureDoesNotRewriteExecutedPrimary) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);
  ReportStepStatus(kDaemonStepId, StepStatus::Completing, StepStatus::Failed,
                   42);
  ASSERT_TRUE(WaitForStepStatus(kDaemonStepId, StepStatus::Completing,
                                StepStatus::Failed));
  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
  ExpectReportedPair(kPrimaryStepId, StepStatus::Completed);
  ExpectReportedPair(kDaemonStepId, StepStatus::Failed, 42);
}

TEST_F(JobManagerLifecycleTest,
       CleaningStepRemainsVisibleToTerminationAndSuspend) {
  constexpr step_id_t kCommonStepId = 2;

  const auto saved_cg_version = CgroupManager::GetCgroupVersion();
  CgroupManager::SetCgroupVersion(Common::CgConstant::CgroupVersion::CGROUP_V2);
  absl::Cleanup restore_cg_version([saved_cg_version] {
    CgroupManager::SetCgroupVersion(saved_cg_version);
  });

  const auto job_cg_dir = temp_dir / "job_123_cg";
  const auto step_cg_dir = job_cg_dir / "step_2";
  ASSERT_TRUE(std::filesystem::create_directories(step_cg_dir));
  const auto job_freeze = job_cg_dir / "cgroup.freeze";
  const auto step_freeze = step_cg_dir / "cgroup.freeze";
  std::ofstream(job_freeze) << "0";
  std::ofstream(step_freeze) << "0";

  RecoverJobWithStep(kCommonStepId, StepStatus::Running, StepStatus::Running,
                     /*attach_daemon_supervisor=*/false, job_cg_dir.string());
  auto freed1 = Free(kCommonStepId);
  ASSERT_TRUE(WaitForCleaning(kCommonStepId));

  EXPECT_EQ(manager->PrepareStepTermination(kJob, kCommonStepId),
            CraneErrCode::SUCCESS);
  EXPECT_EQ(manager->SuspendJobByCgroup(kJob), CraneErrCode::ERR_INVALID_PARAM);
  {
    std::string job_val, step_val;
    std::ifstream(job_freeze) >> job_val;
    std::ifstream(step_freeze) >> step_val;
    EXPECT_EQ(job_val, "0");
    EXPECT_EQ(step_val, "0");
  }

  ReportStepStatus(kCommonStepId, StepStatus::Completing, StepStatus::Cancelled,
                   ExitCode::EC_TERMINATED, "cancelled during cleanup");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed1));
}

TEST_F(JobManagerLifecycleTest,
       SingleWorkerThreadCascadeDoesNotStarveOtherJobProlog) {
  if (geteuid() != 0) GTEST_SKIP() << "Craned Prolog runs as root";
  constexpr job_id_t kPrologJob = kJob + 1;
  constexpr step_id_t kCommonStepId = 2;

  // Use a single worker thread so any synchronous wait on the event loop would
  // deadlock against Prolog's SIGCHLD reaping.
  g_thread_pool->wait();
  g_thread_pool = std::make_unique<BS::thread_pool>(1);
  BlockProlog(/*exit_code=*/0);
  g_config.JobLifecycleHook.PrologTimeout = 2;

  RecoverJobWithStep(kCommonStepId, StepStatus::Starting);
  AddJob(/*with_daemon=*/true, kPrologJob);
  ASSERT_TRUE(Allocate(kPrimaryStepId, /*container=*/false, kPrologJob));
  ASSERT_TRUE(PrologEntered());

  // Trigger daemon cascade for kJob while kPrologJob holds the sole worker.
  // EvCleanFreeStepsQueueCb_ must return without blocking the event loop.
  auto freed = Free(kDaemonStepId);
  ASSERT_TRUE(WaitForCleaning(kCommonStepId));

  ReleaseProlog();
  ASSERT_TRUE(WaitUntil(
      [&] { return !IsStepInitializing(kPrimaryStepId, kPrologJob); }));
  ASSERT_TRUE(WaitUntil([&] { return supervisor.terminations == 1; }));
  EXPECT_EQ(prolog_drain_requests.load(), 0);
  for (const auto& change : ReportedStatuses()) {
    if (change.job_id == kPrologJob && change.step_id == kPrimaryStepId) {
      EXPECT_NE(change.exit_code, ExitCode::EC_PROLOG_ERR);
    }
  }

  ReportStepStatus(kCommonStepId, StepStatus::Completing, StepStatus::Cancelled,
                   ExitCode::EC_TERMINATED, "");
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));
}

TEST_F(JobManagerLifecycleTest,
       StaleInferredFailureAfterStepRemovalIsNotForwarded) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed, 0U, "");
  ASSERT_TRUE(WaitForStepStatus(kPrimaryStepId, StepStatus::Completing));

  auto freed = Free(kPrimaryStepId);
  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  // Enqueue a stale inferred RPC failure for the removed primary step followed
  // by a sentinel Completing update on the same FIFO status queue.
  ReportInferredFailure(kPrimaryStepId, StepStatus::Failed,
                        ExitCode::EC_RPC_ERR,
                        "Supervisor not responding when execute step");
  ASSERT_TRUE(FlushStatusQueue());
  ExpectReportedPair(kPrimaryStepId, StepStatus::Completed, 0U);
}

TEST_F(JobManagerLifecycleTest,
       TerminateDuringNonDaemonCleanupPreservesCompletedResult) {
  RecoverJobWithStep(kPrimaryStepId, StepStatus::Running);
  ReportStepStatus(kPrimaryStepId, StepStatus::Completing,
                   StepStatus::Completed, 0U, "");
  ASSERT_TRUE(WaitForStep(kPrimaryStepId, [](const StepInstance& s) {
    return s.HasAuthoritativeTerminal();
  }));

  auto freed = Free(kPrimaryStepId);
  ASSERT_TRUE(WaitForCleaning(kPrimaryStepId));

  // A late cancel must not overwrite the authoritative Completed/0.
  Cancel(kPrimaryStepId);
  ASSERT_TRUE(FlushTerminateQueue());

  ReleaseSupervisor();
  ASSERT_TRUE(AwaitSuccessfulCleanup(freed));

  auto terminal = FindTerminalStatus(kPrimaryStepId);
  ASSERT_TRUE(terminal.has_value());
  EXPECT_EQ(terminal->new_status, StepStatus::Completed);
  EXPECT_EQ(terminal->exit_code, 0U);
}

TEST_F(JobManagerLifecycleTest,
       ReapedOrRecoveredStepsDoNotSwallowReusedPidExit) {
  std::unordered_map<job_id_t, JobInD> jobs;
  jobs.emplace(kJob, MakeJob(/*with_daemon=*/false));
  const pid_t pid = SpawnControlledSupervisorProcess();

  absl::flat_hash_map<StepKey, std::unique_ptr<StepInstance>> steps;
  steps.emplace(
      StepKey{kJob, kDaemonStepId},
      std::make_unique<StepInstance>(Spec(kDaemonStepId), /*supv_pid=*/0,
                                     StepStatus::Running, nullptr));
  // Step 1: recovered step with the same PID (owned by PID 1, not this craned).
  steps.emplace(
      StepKey{kJob, kPrimaryStepId},
      std::make_unique<StepInstance>(Spec(kPrimaryStepId), pid,
                                     StepStatus::Completing, nullptr));
  // Step 3: previously reaped step still in step_map with the same PID.
  auto reaped = std::make_unique<StepInstance>(Spec(3));
  reaped->supv_pid = pid;
  reaped->CompleteInitialization();
  reaped->ApplyStatusUpdate(StepStatus::Completing);
  reaped->MarkSupervisorReaped();
  steps.emplace(StepKey{kJob, 3}, std::move(reaped));
  // Step 2: newly spawned active step reusing the same PID.
  auto active = std::make_unique<StepInstance>(Spec(2));
  active->supv_pid = pid;
  active->CompleteInitialization();
  ASSERT_TRUE(active->ApplyStatusUpdate(StepStatus::Starting));
  ASSERT_TRUE(active->ApplyStatusUpdate(StepStatus::Running));
  steps.emplace(StepKey{kJob, 2}, std::move(active));

  ASSERT_EQ(manager->Recover(std::move(jobs), std::move(steps)),
            CraneErrCode::SUCCESS);

  // Close the pipe without calling waitpid in the test thread so EvSigchldCb_
  // deterministically reaps the child and invokes
  // RecordUnexpectedSupervisorExit_.
  ASSERT_GE(supervisor_exit_fd, 0);
  close(std::exchange(supervisor_exit_fd, -1));
  ASSERT_TRUE(WaitForStep(
      2, [](const StepInstance& s) { return s.IsSupervisorReaped(); }));
  supervisor_pid = -1;
  EXPECT_TRUE(CheckStep(kPrimaryStepId, [](const StepInstance& s) {
    return !s.IsSupervisorReaped();
  }));
  ASSERT_TRUE(WaitForStepStatus(2, StepStatus::Completing, StepStatus::Failed));
}
}  // namespace Craned
