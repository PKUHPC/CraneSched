// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <spdlog/sinks/null_sink.h>
#include <sys/resource.h>

// Exercise the same polling path as JobManager without starting its event
// loop or requiring a controller, root privileges, or a writable cgroup.
#include "../../src/Craned/Core/JobManager.cpp"

namespace Craned {
namespace {

TEST(JobManagerLifecycleTest, ClosesSignalHandlesWithoutStart) {
  struct sigaction original{};
  ASSERT_EQ(sigaction(SIGTERM, nullptr, &original), 0);
  {
    JobManager manager;
    struct sigaction installed{};
    ASSERT_EQ(sigaction(SIGTERM, nullptr, &installed), 0);
    EXPECT_NE(installed.sa_handler, original.sa_handler);
  }
  struct sigaction restored{};
  ASSERT_EQ(sigaction(SIGTERM, nullptr, &restored), 0);
  EXPECT_EQ(restored.sa_handler, original.sa_handler);
}

TEST(JobManagerLifecycleTest, DeliversBufferedSignalToFirstStartCallback) {
  EXPECT_EXIT(
      {
        alarm(5);
        int calls = 0;
        JobManager manager;
        if (kill(getpid(), SIGTERM) != 0) _exit(1);
        manager.Start([&] { ++calls; });
        manager.Start([&] { calls += 10; });
        manager.Wait();
        _exit(calls == 1 ? 0 : 2);
      },
      ::testing::ExitedWithCode(0), "");
}

class JobManagerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_timeout_ = g_config.CranedConf.SupervisorCompletionTimeoutSec;
    g_config.CranedConf.SupervisorCompletionTimeoutSec = 30;
    int fds[2];
    ASSERT_EQ(pipe(fds), 0);
    pid_ = fork();
    if (pid_ == 0) {
      close(fds[1]);
      char byte;
      while (read(fds[0], &byte, 1) < 0 && errno == EINTR) {}
      _exit(0);
    }
    close(fds[0]);
    cleanup_fd_ = fds[1];
    ASSERT_GT(pid_, 0);

    crane::grpc::StepToD spec;
    spec.set_job_id(42);
    spec.set_step_id(1);
    spec.set_step_type(crane::grpc::PRIMARY);
    spec.set_type(crane::grpc::Batch);
    step_ = std::make_unique<StepInstance>(spec);
    step_->status = StepStatus::Completing;
    step_->supv_pid = pid_;
    state_ = CompletingStepState{.step = step_.get()};
  }

  void TearDown() override {
    if (cleanup_fd_ >= 0) close(cleanup_fd_);
    if (pid_ > 0) {
      kill(pid_, SIGKILL);
      ReapSupervisor();
    }
    g_config.CranedConf.SupervisorCompletionTimeoutSec = original_timeout_;
  }

  void ReportTerminal() {
    google::protobuf::Timestamp timestamp;
    timestamp.set_seconds(1700000000);
    timestamp.set_nanos(123456789);
    step_->pending_terminal_status = StepInstance::PendingTerminalStatus{
        .final_status = StepStatus::Completed,
        .exit_code = 0,
        .reason = "reported result",
        .timestamp = timestamp};
  }

  void ExpectReportedTerminal() {
    ASSERT_TRUE(step_->pending_terminal_status.has_value());
    const auto& terminal = *step_->pending_terminal_status;
    EXPECT_EQ(terminal.final_status, StepStatus::Completed);
    EXPECT_EQ(terminal.exit_code, 0U);
    EXPECT_EQ(terminal.reason, "reported result");
    EXPECT_EQ(terminal.timestamp.seconds(), 1700000000);
    EXPECT_EQ(terminal.timestamp.nanos(), 123456789);
  }

  bool PollAt(std::chrono::milliseconds elapsed) {
    return CheckSupervisorCompletion_(state_,
                                      state_.completion_started_at + elapsed);
  }

  void ReapSupervisor() {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    do {
      const pid_t result = waitpid(pid_, &wait_status_, WNOHANG);
      if (result == pid_) {
        pid_ = -1;
        return;
      }
      ASSERT_TRUE(result == 0 || (result < 0 && errno == EINTR));
      std::this_thread::sleep_for(10ms);
    } while (std::chrono::steady_clock::now() < deadline);
    FAIL() << "Supervisor child did not exit before the test deadline";
  }

  std::unique_ptr<StepInstance> step_;
  CompletingStepState state_;
  int wait_status_{};

 private:
  uint32_t original_timeout_{};
  pid_t pid_{-1};
  int cleanup_fd_{-1};
};

TEST_F(JobManagerTest, PreservesReportedResultAtConfiguredTimeout) {
  g_config.CranedConf.SupervisorCompletionTimeoutSec = 5;
  ReportTerminal();

  for (int i = 0; i < 20; ++i) ASSERT_FALSE(PollAt(1s));
  ASSERT_FALSE(PollAt(4999ms));
  ASSERT_FALSE(state_.sigkill_sent);

  ASSERT_FALSE(PollAt(5s));
  ASSERT_TRUE(state_.sigkill_sent);
  ASSERT_NO_FATAL_FAILURE(ReapSupervisor());
  ASSERT_TRUE(WIFSIGNALED(wait_status_));
  EXPECT_EQ(WTERMSIG(wait_status_), SIGKILL);
  EXPECT_TRUE(PollAt(5200ms));
  ExpectReportedTerminal();
}

TEST_F(JobManagerTest, UnreportedResultStillFailsOnSupervisorTimeout) {
  EXPECT_FALSE(PollAt(30s));
  ASSERT_TRUE(state_.sigkill_sent);
  ASSERT_NO_FATAL_FAILURE(ReapSupervisor());
  EXPECT_TRUE(PollAt(30200ms));
  ASSERT_TRUE(step_->pending_terminal_status.has_value());
  EXPECT_EQ(step_->pending_terminal_status->final_status, StepStatus::Failed);
  EXPECT_EQ(step_->pending_terminal_status->exit_code, ExitCode::EC_RPC_ERR);
}

// Regular files stand in for cgroup controls. Exercise the actual locking,
// RPC handshake and freezer writes without freezing the test process.
class TerminationSuspendTest : public ::testing::Test {
 protected:
  class SupervisorService
      : public crane::grpc::supervisor::Supervisor::Service {
   public:
    grpc::Status ChangeStepTimeConstraint(
        grpc::ServerContext*,
        const crane::grpc::supervisor::ChangeStepTimeConstraintRequest* request,
        crane::grpc::supervisor::ChangeStepTimeConstraintReply* reply)
        override {
      EXPECT_FALSE(request->has_time_limit_seconds());
      EXPECT_FALSE(request->has_deadline_time());
      suspended_timer = request->suspend_timer();
      if (request->suspend_timer() && before_suspend_ack) before_suspend_ack();
      reply->set_ok(true);
      return grpc::Status::OK;
    }
    grpc::Status CheckStatus(
        grpc::ServerContext*,
        const crane::grpc::supervisor::CheckStatusRequest*,
        crane::grpc::supervisor::CheckStatusReply* reply) override {
      reply->set_ok(true);
      reply->set_job_id(42);
      reply->set_step_id(2);
      reply->set_supervisor_pid(getpid());
      reply->set_status(StepStatus::Running);
      reply->set_termination_started(true);
      return grpc::Status::OK;
    }
    std::function<void()> before_suspend_ack;
    bool suspended_timer{false};
  } service_;

  void SetUp() override {
    old_version_ = CgroupManager::GetCgroupVersion();
    CgroupManager::SetCgroupVersion(
        Common::CgConstant::CgroupVersion::CGROUP_V2);
    std::string pattern = "/tmp/crane-suspend-test-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    directory_ = pattern;
    group_ = directory_ / "job";
    std::filesystem::create_directories(group_ / "step");
    std::ofstream(group_ / "cgroup.freeze") << "0";
    std::ofstream(group_ / "step/cgroup.freeze") << "0";
    grpc::ServerBuilder builder;
    const auto endpoint = "unix:" + (directory_ / "supv.sock").string();
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    stub_ = std::make_shared<SupervisorStub>(endpoint);
    manager_ = std::make_unique<JobManager>();
    crane::grpc::JobToD job_spec;
    job_spec.set_job_id(42);
    std::unordered_map<job_id_t, JobInD> jobs;
    jobs.emplace(42, JobInD(job_spec));
    jobs.at(42).cgroup =
        std::make_unique<Common::CgroupV2>(group_.string(), nullptr, 0);
    absl::flat_hash_map<StepKey, std::unique_ptr<StepInstance>> steps;
    for (step_id_t id : {1, 2}) {
      crane::grpc::StepToD spec;
      spec.set_job_id(42);
      spec.set_step_id(id);
      spec.set_step_type(id == 1 ? crane::grpc::PRIMARY : crane::grpc::COMMON);
      steps.emplace(StepKey{42, id}, std::make_unique<StepInstance>(
                                         spec, getpid(), StepStatus::Running,
                                         id == 1 ? stub_ : nullptr));
    }
    ASSERT_EQ(manager_->Recover(std::move(jobs), std::move(steps)),
              CraneErrCode::SUCCESS);
  }

  void TearDown() override {
    manager_.reset();
    if (pending_child_ > 0) {
      kill(pending_child_, SIGKILL);
      while (waitpid(pending_child_, nullptr, 0) < 0 && errno == EINTR) {}
    }
    if (server_) server_->Shutdown();
    stub_.reset();
    CgroupManager::SetCgroupVersion(old_version_);
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
  }

  std::string FreezeState(const std::filesystem::path& relative) {
    std::ifstream stream(group_ / relative / "cgroup.freeze");
    std::string value;
    stream >> value;
    return value;
  }

  void StartPendingSignalChild() {
    int ready[2];
    ASSERT_EQ(pipe(ready), 0);
    pending_child_ = fork();
    if (pending_child_ == 0) {
      close(ready[0]);
      sigset_t mask;
      sigemptyset(&mask);
      sigaddset(&mask, SIGCHLD);
      if (sigprocmask(SIG_BLOCK, &mask, nullptr) != 0) _exit(1);
      if (kill(getpid(), SIGCHLD) != 0) _exit(2);
      if (write(ready[1], "1", 1) != 1) _exit(3);
      close(ready[1]);
      for (;;) pause();
    }
    close(ready[1]);
    pollfd fd{.fd = ready[0], .events = POLLIN};
    const int result = poll(&fd, 1, 2000);
    char byte = 0;
    if (result > 0) EXPECT_EQ(read(ready[0], &byte, 1), 1);
    close(ready[0]);
    ASSERT_GT(pending_child_, 0);
    ASSERT_GT(result, 0);
    ASSERT_EQ(byte, '1');
  }

  pid_t pending_child_{-1};
  Common::CgConstant::CgroupVersion old_version_{};
  std::filesystem::path directory_, group_;
  std::unique_ptr<JobManager> manager_;
  std::unique_ptr<grpc::Server> server_;
  std::shared_ptr<SupervisorStub> stub_;
};

TEST_F(TerminationSuspendTest,
       RegistrationBetweenAckAndFreezeRestoresPrimaryTimer) {
  service_.before_suspend_ack = [this] {
    EXPECT_EQ(manager_->PrepareStepTermination(42, 2), CraneErrCode::SUCCESS);
  };
  EXPECT_EQ(manager_->SuspendJobByCgroup(42), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(FreezeState("."), "0");
  EXPECT_EQ(FreezeState("step"), "0");
  EXPECT_FALSE(service_.suspended_timer);
}

TEST_F(TerminationSuspendTest,
       CompletedSuspendDefersLocalTerminationUntilResume) {
  ASSERT_EQ(manager_->SuspendJobByCgroup(42), CraneErrCode::SUCCESS);
  EXPECT_EQ(FreezeState("."), "1");
  EXPECT_EQ(FreezeState("step"), "1");
  ASSERT_EQ(manager_->PrepareStepTermination(42, 2),
            CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(FreezeState("."), "1");
  EXPECT_EQ(FreezeState("step"), "1");
  ASSERT_EQ(manager_->ResumeJobByCgroup(42), CraneErrCode::SUCCESS);
  ASSERT_EQ(manager_->PrepareStepTermination(42, 2), CraneErrCode::SUCCESS);
  EXPECT_EQ(FreezeState("."), "0");
  EXPECT_EQ(FreezeState("step"), "0");
  EXPECT_EQ(manager_->SuspendJobByCgroup(42), CraneErrCode::ERR_INVALID_PARAM);
}

TEST_F(TerminationSuspendTest,
       FailedThawKeepsRegistrationUntilSuccessfulRetry) {
  std::filesystem::remove_all(group_);
  EXPECT_EQ(manager_->PrepareStepTermination(42, 2), CraneErrCode::ERR_CGROUP);
  EXPECT_EQ(manager_->SuspendJobByCgroup(42), CraneErrCode::ERR_INVALID_PARAM);
  std::filesystem::create_directories(group_ / "step");
  std::ofstream(group_ / "cgroup.freeze") << "1";
  std::ofstream(group_ / "step/cgroup.freeze") << "1";
  EXPECT_EQ(manager_->PrepareStepTermination(42, 2), CraneErrCode::SUCCESS);
  EXPECT_EQ(FreezeState("step"), "0");
}

TEST_F(TerminationSuspendTest, V1WithoutFreezerStillRegistersTermination) {
  CgroupManager::SetCgroupVersion(Common::CgConstant::CgroupVersion::CGROUP_V1);
  ASSERT_FALSE(CgroupManager::IsMounted(
      Common::CgConstant::Controller::FREEZE_CONTROLLER));
  EXPECT_EQ(manager_->PrepareStepTermination(42, 2), CraneErrCode::SUCCESS);
  EXPECT_EQ(manager_->SuspendJobByCgroup(42), CraneErrCode::ERR_INVALID_PARAM);
  auto job = manager_->QueryJob(42);
  absl::MutexLock lock(job->step_map_mtx.get());
  EXPECT_TRUE(job->step_map.at(2)->termination_started);
}

TEST_F(TerminationSuspendTest, AutomaticThawAllowsTerminationRegistration) {
  ASSERT_NO_FATAL_FAILURE(StartPendingSignalChild());
  ASSERT_EQ(manager_->SuspendJobByCgroup(42), CraneErrCode::SUCCESS);
  {
    auto job = manager_->QueryJob(42);
    absl::MutexLock lock(job->step_map_mtx.get());
    ASSERT_TRUE(job->suspended);
    std::ofstream(group_ / "step/cgroup.procs") << pending_child_;
    ThawFrozenJobWithPendingSigkill_(*job);
    EXPECT_FALSE(job->suspended);
    EXPECT_EQ(FreezeState("."), "0");
    EXPECT_EQ(FreezeState("step"), "0");
  }
  EXPECT_EQ(manager_->PrepareStepTermination(42, 2), CraneErrCode::SUCCESS);
}

TEST_F(TerminationSuspendTest, RecoveredTerminationStillBlocksSuspend) {
  const auto recovered = stub_->CheckStatus();
  ASSERT_TRUE(recovered.has_value());
  const auto [job_id, step_id, pid, status, terminating] = *recovered;
  EXPECT_TRUE(terminating);
  {
    auto job = manager_->QueryJob(job_id);
    absl::MutexLock lock(job->step_map_mtx.get());
    job->step_map.at(step_id)->termination_started = terminating;
  }
  EXPECT_EQ(manager_->SuspendJobByCgroup(job_id),
            CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(FreezeState("."), "0");
}

}  // namespace

class EpilogCleanupIntegrationTest : public ::testing::Test {
 protected:
  class MockController : public crane::grpc::CraneCtldForInternal::Service {
   public:
    grpc::Status UpdateNodeDrainState(
        grpc::ServerContext*,
        const crane::grpc::UpdateNodeDrainStateRequest* req,
        crane::grpc::UpdateNodeDrainStateReply* reply) override {
      std::lock_guard<std::mutex> lock(mu);
      requests.emplace_back(req->drain(), req->reason());
      reply->set_ok(!reject);
      return grpc::Status::OK;
    }
    grpc::Status StepStatusChange(
        grpc::ServerContext*, const crane::grpc::StepStatusChangeRequest* req,
        crane::grpc::StepStatusChangeReply* reply) override {
      std::lock_guard<std::mutex> lock(mu);
      status_changes.push_back(*req);
      reply->set_ok(true);
      return grpc::Status::OK;
    }
    std::vector<std::pair<bool, std::string>> TakeRequests() {
      std::lock_guard<std::mutex> lock(mu);
      auto out = std::move(requests);
      requests.clear();
      return out;
    }
    std::vector<crane::grpc::StepStatusChangeRequest> TakeStatusChanges() {
      std::lock_guard<std::mutex> lock(mu);
      auto out = std::move(status_changes);
      status_changes.clear();
      return out;
    }
    std::mutex mu;
    bool reject{false};
    std::vector<std::pair<bool, std::string>> requests;
    std::vector<crane::grpc::StepStatusChangeRequest> status_changes;
  };

  void SetUp() override {
    if (geteuid() != 0) GTEST_SKIP() << "Epilog runs as uid/gid 0";
    saved_hook_ = g_config.JobLifecycleHook;
    saved_port_ = g_config.CraneCtldForInternalListenPort;
    saved_id_ = g_config.CranedIdOfThisNode;
    saved_res_ = g_config.CranedRes;
    saved_timeout_ = g_config.CranedConf.CtldTimeoutSec;
    saved_logger_ = g_runtime_status.conn_logger;
    state_saved_ = true;
    std::string pattern = "/tmp/crane-epilog-jm-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    dir_ = pattern;

    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                             &port);
    builder.RegisterService(&controller_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    ASSERT_GT(port, 0);

    g_config.CraneCtldForInternalListenPort = std::to_string(port);
    g_config.CranedIdOfThisNode = "crnd-test";
    g_config.CranedRes["crnd-test"] = std::make_shared<ResourceInNodeV3>();
    g_config.CranedConf.CtldTimeoutSec = 30;
    g_config.JobLifecycleHook.PrologFlags = 0;
    g_config.JobLifecycleHook.EpilogTimeout = 5;
    g_config.JobLifecycleHook.PrologEpilogTimeout = 0;
    g_config.JobLifecycleHook.MaxOutputSize = 4096;
    log_pool_ = std::make_shared<spdlog::details::thread_pool>(32, 1);
    g_runtime_status.conn_logger = std::make_shared<spdlog::async_logger>(
        "epilog-cleanup-test", std::make_shared<spdlog::sinks::null_sink_mt>(),
        log_pool_);

    g_ctld_client_sm = std::make_unique<CtldClientStateMachine>();
    g_ctld_client = std::make_unique<CtldClient>();
    g_ctld_client->InitGrpcChannel("127.0.0.1", "127.0.0.1");
    manager_ = std::make_unique<JobManager>();
    manager_->Start([] {});
  }

  void TearDown() override {
    manager_.reset();
    if (g_ctld_client) {
      g_ctld_client->Shutdown();
      g_ctld_client->StartGrpcCtldConnection();
    }
    g_ctld_client.reset();
    g_ctld_client_sm.reset();
    if (server_) server_->Shutdown();
    if (state_saved_) {
      g_runtime_status.conn_logger = saved_logger_;
      log_pool_.reset();
      g_config.CranedConf.CtldTimeoutSec = saved_timeout_;
      g_config.CranedRes = std::move(saved_res_);
      g_config.JobLifecycleHook = saved_hook_;
      g_config.CraneCtldForInternalListenPort = saved_port_;
      g_config.CranedIdOfThisNode = saved_id_;
    }
    if (!dir_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(dir_, ec);
    }
  }

  std::string WriteScript(std::string_view name, std::string_view body) {
    auto path = dir_ / name;
    std::ofstream(path) << "#!/bin/sh\n" << body << '\n';
    std::filesystem::permissions(path, std::filesystem::perms::owner_all);
    return path.string();
  }

  std::string WritePidSleepScript(std::string_view name,
                                  const std::filesystem::path& pid_file,
                                  std::string_view prefix = "") {
    const auto tmp = pid_file.string() + ".tmp";
    return WriteScript(name, std::string(prefix) + "echo $$ > '" + tmp +
                                 "'\nmv '" + tmp + "' '" + pid_file.string() +
                                 "'\nexec /bin/sleep 30");
  }

  static pid_t WaitForPid(const std::filesystem::path& file,
                          std::chrono::milliseconds budget = 2000ms) {
    for (const auto end = std::chrono::steady_clock::now() + budget;
         std::chrono::steady_clock::now() < end;
         std::this_thread::sleep_for(5ms)) {
      std::ifstream in(file);
      pid_t pid = 0;
      if (in >> pid && pid > 0) return pid;
    }
    return -1;
  }

  static bool SignalSleepProcess(const std::filesystem::path& pid_file, int sig,
                                 std::chrono::milliseconds budget = 2000ms) {
    const pid_t pid = WaitForPid(pid_file, budget);
    if (pid <= 0) return false;
    for (const auto end = std::chrono::steady_clock::now() + budget;
         std::chrono::steady_clock::now() < end;
         std::this_thread::sleep_for(2ms)) {
      std::ifstream in("/proc/" + std::to_string(pid) + "/comm");
      std::string comm;
      if (std::getline(in, comm) && comm == "sleep") return kill(pid, sig) == 0;
    }
    return false;
  }

  static int CountLines(const std::filesystem::path& file) {
    std::ifstream in(file);
    std::string line;
    int count = 0;
    while (std::getline(in, line)) ++count;
    return count;
  }

  void RunCleanup(job_id_t job_id) {
    StepInstance::DaemonJobCleanupCtx ctx{};
    manager_->CleanUpJobEnvironment_(job_id, std::move(ctx), true);
  }

  static void LaunchStep(JobManager& jm, std::unique_ptr<StepInstance> step) {
    jm.LaunchStepMt_(std::move(step));
  }

  static void InstallJob(JobManager& jm, job_id_t job_id,
                         const std::filesystem::path& cg_dir) {
    crane::grpc::JobToD job_spec;
    job_spec.set_job_id(job_id);
    JobInD job(job_spec);
    std::filesystem::create_directories(cg_dir);
    job.cgroup =
        std::make_unique<Common::CgroupV2>(cg_dir.string(), nullptr, 0);
    auto map_ptr = jm.m_job_map_.GetMapExclusivePtr();
    map_ptr->emplace(job_id, std::move(job));
  }

  static void InstallJobWithoutCgroup(JobManager& jm, job_id_t job_id) {
    crane::grpc::JobToD job_spec;
    job_spec.set_job_id(job_id);
    JobInD job(job_spec);
    auto map_ptr = jm.m_job_map_.GetMapExclusivePtr();
    map_ptr->emplace(job_id, std::move(job));
  }

  static bool IsNodeNssLookupFailure(std::string_view reason) {
    return JobManager::IsNodeNssLookupFailure_(reason);
  }

  static bool RecordNssLookupResult(JobManager& jm, bool ok,
                                    std::string_view reason) {
    return jm.RecordNssLookupResult_(ok, reason);
  }

  static void DrainStepStatusQueue(JobManager& jm) {
    jm.EvCleanStepStatusChangeQueueCb_();
  }

  static void DrainFreeStepsQueue(JobManager& jm) {
    jm.EvCleanFreeStepsQueueCb_();
  }

  static void DrainTerminateStepQueue(JobManager& jm) {
    jm.EvCleanTerminateStepQueueCb_();
  }

  static void RecordUnexpectedExitInCompletingMap(JobManager& jm,
                                                  StepInstance* step, pid_t pid,
                                                  int status) {
    {
      absl::MutexLock lk(&jm.m_free_job_step_mtx_);
      jm.m_completing_step_retry_map_[{step->job_id, step->step_id}] =
          CompletingStepState{.step = step};
    }
    jm.RecordUnexpectedSupervisorExit_(pid, status);
    for (int i = 0; i < kUnexpectedSupervisorExitGraceRetryCount; ++i) {
      jm.HandleUnexpectedSupervisorExits_();
    }
    {
      absl::MutexLock lk(&jm.m_free_job_step_mtx_);
      jm.m_completing_step_retry_map_.clear();
    }
  }

  static StepInstance* InstallStepInJob(JobManager& jm,
                                        std::unique_ptr<StepInstance> step) {
    const job_id_t job_id = step->job_id;
    const step_id_t step_id = step->step_id;
    auto* raw = step.get();
    InstallJobWithoutCgroup(jm, job_id);
    auto job_ptr = jm.m_job_map_.GetValueExclusivePtr(job_id);
    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    job_ptr->step_map.emplace(step_id, std::move(step));
    return raw;
  }

  static void RecordUnexpectedExit(JobManager& jm, pid_t pid, int status) {
    jm.RecordUnexpectedSupervisorExit_(pid, status);
  }

  static bool HasNonZeroUnexpectedExit(JobManager& jm, job_id_t job_id,
                                       step_id_t step_id, StepInstance* step) {
    return jm
        .TryConsumeUnexpectedSupervisorExitForStep_(job_id, step_id, step,
                                                    /*non_zero_only=*/true)
        .has_value();
  }

  static bool CheckSupervisorRunning(JobManager& jm) {
    return jm.EvCheckSupervisorRunning_();
  }

  static void ExpectPendingStepFailure(
      JobManager& jm, job_id_t job_id, step_id_t step_id,
      uint32_t expected_exit_code, bool expected_node_launch_fault = false) {
    auto job_ptr = jm.m_job_map_.GetValueExclusivePtr(job_id);
    ASSERT_TRUE(static_cast<bool>(job_ptr));
    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    auto it = job_ptr->step_map.find(step_id);
    ASSERT_NE(it, job_ptr->step_map.end());
    EXPECT_TRUE(it->second->err_before_supv_start.load());
    ASSERT_TRUE(it->second->pending_terminal_status.has_value());
    EXPECT_EQ(it->second->pending_terminal_status->final_status,
              StepStatus::Failed);
    EXPECT_EQ(it->second->pending_terminal_status->exit_code,
              expected_exit_code);
    EXPECT_EQ(it->second->pending_terminal_status->node_launch_fault,
              expected_node_launch_fault);
  }

  static std::optional<std::string> FormatSpawnDrainReason(
      StepInstance::SpawnFailureKind kind) {
    return JobManager::FormatSpawnDrainReason_(kind);
  }

  void ExpectSingleDrain(std::string_view expected_reason) {
    auto reqs = controller_.TakeRequests();
    ASSERT_EQ(reqs.size(), 1U);
    EXPECT_TRUE(reqs[0].first);
    EXPECT_EQ(reqs[0].second, expected_reason);
  }

  MockController controller_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<JobManager> manager_;
  std::filesystem::path dir_;
  decltype(g_config.JobLifecycleHook) saved_hook_{};
  std::string saved_port_;
  std::string saved_id_;
  decltype(g_config.CranedRes) saved_res_;
  uint32_t saved_timeout_{};
  std::shared_ptr<spdlog::details::thread_pool> log_pool_;
  std::shared_ptr<spdlog::async_logger> saved_logger_;
  bool state_saved_{false};
};

TEST_F(EpilogCleanupIntegrationTest,
       ClassifiesExitTimeoutSignalLaunchErrorAndBoundaries) {
  g_config.JobLifecycleHook.Epilogs = {WriteScript("ok.sh", "exit 0")};
  RunCleanup(100);
  EXPECT_TRUE(controller_.TakeRequests().empty());

  g_config.JobLifecycleHook.Epilogs = {WriteScript("exit7.sh", "exit 7")};
  RunCleanup(101);
  ExpectSingleDrain("Epilog failed (exit 7)");

  g_config.JobLifecycleHook.Epilogs = {WriteScript("exit1.sh", "exit 1")};
  RunCleanup(102);
  ExpectSingleDrain("Epilog failed (exit 1)");

  g_config.JobLifecycleHook.Epilogs = {(dir_ / "missing.sh").string()};
  RunCleanup(103);
  ExpectSingleDrain("Epilog failed (launch error)");

  g_config.JobLifecycleHook.EpilogTimeout = 1;
  g_config.JobLifecycleHook.Epilogs = {
      WriteScript("timeout.sh", "exec /bin/sleep 30")};
  RunCleanup(104);
  ExpectSingleDrain("Epilog failed (timeout)");

  g_config.JobLifecycleHook.EpilogTimeout = 5;
  for (int sig : {SIGHUP, SIGINT, SIGTERM, SIGKILL}) {
    const auto runs = dir_ / ("sig_" + std::to_string(sig) + ".runs");
    const auto pidf = dir_ / ("sig_" + std::to_string(sig) + ".pid");
    g_config.JobLifecycleHook.Epilogs = {
        WritePidSleepScript("sig_" + std::to_string(sig) + ".sh", pidf,
                            "echo run >> '" + runs.string() + "'\n")};
    bool signaled = false;
    std::thread killer([&] { signaled = SignalSleepProcess(pidf, sig); });
    RunCleanup(110 + sig);
    killer.join();
    ASSERT_TRUE(signaled);
    ExpectSingleDrain("Epilog failed (signal " + std::to_string(sig) + ")");
    EXPECT_EQ(CountLines(runs), 1);
  }

  g_config.JobLifecycleHook.PrologFlags = PrologFlagEnum::RunInJob;
  g_config.JobLifecycleHook.Epilogs = {WriteScript("runinjob.sh", "exit 7")};
  RunCleanup(130);
  EXPECT_TRUE(controller_.TakeRequests().empty());

  g_config.JobLifecycleHook.PrologFlags = 0;
  controller_.reject = true;
  const auto reject_runs = dir_ / "reject.runs";
  g_config.JobLifecycleHook.Epilogs = {WriteScript(
      "reject.sh", "echo run >> '" + reject_runs.string() + "'\nexit 4")};
  RunCleanup(131);
  ExpectSingleDrain("Epilog failed (exit 4)");
  EXPECT_EQ(CountLines(reject_runs), 1);
  controller_.reject = false;
}

TEST_F(EpilogCleanupIntegrationTest, HandlesPipeHoldersAndTimeoutVariants) {
  g_config.JobLifecycleHook.EpilogTimeout = 1;

  // Descendant holds stdout after exit 0: closes after short flush grace
  // without burning the full EpilogTimeout budget, and emits 0 drain.
  {
    g_config.JobLifecycleHook.EpilogTimeout = 5;
    const auto sid_pid_file = dir_ / "setsid_ok.pid";
    const auto sid_tmp = sid_pid_file.string() + ".tmp";
    g_config.JobLifecycleHook.Epilogs = {WriteScript(
        "setsid_ok.sh",
        "/usr/bin/setsid /bin/sh -c 'echo $$ > \"" + sid_tmp + "\"; mv \"" +
            sid_tmp + "\" \"" + sid_pid_file.string() +
            "\"; exec /bin/sleep 3' &\nwhile [ ! -f '" + sid_pid_file.string() +
            "' ]; do /bin/sleep 0.01; done\nexit 0")};
    const auto t0 = std::chrono::steady_clock::now();
    RunCleanup(202);
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 1500ms);
    EXPECT_TRUE(controller_.TakeRequests().empty());
    const pid_t sid_pid = WaitForPid(sid_pid_file);
    ASSERT_GT(sid_pid, 0);
    (void)kill(sid_pid, SIGKILL);
  }

  // Timeout sends SIGKILL directly to the process group, killing both the
  // leader and any same-group descendant that ignores SIGTERM.
  {
    g_config.JobLifecycleHook.EpilogTimeout = 1;
    const auto child_pid_file = dir_ / "stubborn_child.pid";
    const auto child_tmp = child_pid_file.string() + ".tmp";
    g_config.JobLifecycleHook.Epilogs = {WriteScript(
        "stubborn_pg.sh",
        "/bin/sh -c 'trap \"\" TERM; echo $$ > \"" + child_tmp + "\"; mv \"" +
            child_tmp + "\" \"" + child_pid_file.string() +
            "\"; exec /bin/sleep 30' &\nwhile [ ! -f '" +
            child_pid_file.string() +
            "' ]; do /bin/sleep 0.01; done\n/bin/sleep 30 &\nwait")};
    const auto t0 = std::chrono::steady_clock::now();
    RunCleanup(203);
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 2000ms);
    ExpectSingleDrain("Epilog failed (timeout)");
    const pid_t child_pid = WaitForPid(child_pid_file);
    ASSERT_GT(child_pid, 0);
    auto is_dead = [](pid_t pid) {
      if (kill(pid, 0) == -1 && errno == ESRCH) return true;
      std::ifstream stat("/proc/" + std::to_string(pid) + "/stat");
      std::string line;
      if (!std::getline(stat, line)) return true;
      const auto rparen = line.rfind(')');
      return rparen != std::string::npos && rparen + 2 < line.size() &&
             (line[rparen + 2] == 'Z' || line[rparen + 2] == 'X');
    };
    bool gone = false;
    for (const auto end = std::chrono::steady_clock::now() + 500ms;
         std::chrono::steady_clock::now() < end;
         std::this_thread::sleep_for(10ms)) {
      if (is_dead(child_pid)) {
        gone = true;
        break;
      }
    }
    EXPECT_TRUE(gone);
    if (!gone) (void)kill(child_pid, SIGKILL);
  }

  // Script still running past deadline with trap 'exit 0' TERM + lingering pipe
  // still classifies as timeout.
  {
    const auto sid_pid_file = dir_ / "trap_timeout_sid.pid";
    const auto sid_tmp = sid_pid_file.string() + ".tmp";
    g_config.JobLifecycleHook.Epilogs = {WriteScript(
        "trap_timeout.sh",
        "trap 'exit 0' TERM\n"
        "/usr/bin/setsid /bin/sh -c 'echo $$ > \"" +
            sid_tmp + "\"; mv \"" + sid_tmp + "\" \"" + sid_pid_file.string() +
            "\"; exec /bin/sleep 3' &\n"
            "while [ ! -f '" +
            sid_pid_file.string() +
            "' ]; do /bin/sleep 0.01; done\n"
            "/bin/sleep 30 &\nwait")};
    const auto t0 = std::chrono::steady_clock::now();
    RunCleanup(204);
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 2500ms);
    ExpectSingleDrain("Epilog failed (timeout)");
    const pid_t sid_pid = WaitForPid(sid_pid_file);
    ASSERT_GT(sid_pid, 0);
    (void)kill(sid_pid, SIGKILL);
  }
}

TEST_F(EpilogCleanupIntegrationTest, ShutdownInFlightAndPostStopNoDeadlock) {
  const auto pidf = dir_ / "inflight.pid";
  g_config.JobLifecycleHook.EpilogTimeout = 5;
  g_config.JobLifecycleHook.Epilogs = {
      WritePidSleepScript("inflight.sh", pidf)};
  std::thread stop([&] {
    ASSERT_GT(WaitForPid(pidf), 0);
    ASSERT_EQ(kill(getpid(), SIGTERM), 0);
    manager_->Wait();
    ASSERT_TRUE(SignalSleepProcess(pidf, SIGTERM));
  });
  const auto t0 = std::chrono::steady_clock::now();
  RunCleanup(301);
  stop.join();
  EXPECT_LT(std::chrono::steady_clock::now() - t0, 3000ms);
  ExpectSingleDrain("Epilog failed (signal 15)");

  g_config.JobLifecycleHook.Epilogs = {WriteScript("post_e3.sh", "exit 3")};
  RunCleanup(302);
  ExpectSingleDrain("Epilog failed (exit 3)");
}

TEST_F(EpilogCleanupIntegrationTest,
       StepLaunchFaultsDrainOnNssThresholdAndSupervisorFailure) {
  const auto saved_supv_path = g_config.Supervisor.Path;
  const auto old_cg_ver = CgroupManager::GetCgroupVersion();
  CgroupManager::SetCgroupVersion(Common::CgConstant::CgroupVersion::CGROUP_V2);
  absl::Cleanup restore = [&] {
    g_config.Supervisor.Path = saved_supv_path;
    CgroupManager::SetCgroupVersion(old_cg_ver);
  };

  // Use an unstarted JobManager so AllocSteps/LaunchStepMt_ run
  // deterministically without background event-loop races.
  JobManager jm;
  auto install_job = [&](job_id_t job_id) {
    InstallJob(jm, job_id, dir_ / ("job_" + std::to_string(job_id)));
  };

  auto make_step_spec = [&](job_id_t job_id, step_id_t step_id, uint32_t uid,
                            uint32_t gid) {
    crane::grpc::StepToD spec;
    spec.set_job_id(job_id);
    spec.set_step_id(step_id);
    spec.set_step_type(step_id == kDaemonStepId ? crane::grpc::DAEMON
                                                : crane::grpc::COMMON);
    spec.set_type(crane::grpc::Batch);
    spec.set_uid(uid);
    spec.add_gids(gid);
    return spec;
  };

  // 1. Confirmed NSS errors classify as node failures; nonexistent UID and
  //    unauthorized primary GID rejections through AllocSteps must NEVER drain
  //    a healthy node.
  EXPECT_TRUE(
      IsNodeNssLookupFailure("user lookup NSS error: Input/output error"));
  EXPECT_TRUE(
      IsNodeNssLookupFailure("getgrouplist failed: Input/output error"));
  EXPECT_FALSE(IsNodeNssLookupFailure("user lookup failed: not found"));
  EXPECT_FALSE(IsNodeNssLookupFailure(
      "PRIMARY_GID_NOT_AUTHORIZED: gid 999999 is absent from node groups"));

  install_job(501);
  for (int attempt = 0; attempt < 3; ++attempt) {
    crane::grpc::AllocStepsReply reply;
    jm.AllocSteps(
        {make_step_spec(501, 0, std::numeric_limits<uint32_t>::max(), 0)},
        &reply);
    EXPECT_TRUE(reply.failed_job_step_ids_map().contains(501));
    ASSERT_EQ(reply.step_failures_size(), 1);
    EXPECT_EQ(reply.step_failures(0).job_id(), 501U);
    EXPECT_EQ(reply.step_failures(0).step_id(), 0U);
    EXPECT_EQ(reply.step_failures(0).exit_code(),
              ExitCode::EC_PERMISSION_DENIED);
    EXPECT_FALSE(reply.step_failures(0).node_launch_fault());
  }
  EXPECT_TRUE(controller_.TakeRequests().empty());

  const uint32_t unauthorized_gid = std::numeric_limits<uint32_t>::max() - 1;
  for (int attempt = 0; attempt < 3; ++attempt) {
    crane::grpc::AllocStepsReply reply;
    jm.AllocSteps({make_step_spec(501, 0, getuid(), unauthorized_gid)}, &reply);
    EXPECT_TRUE(reply.failed_job_step_ids_map().contains(501));
    ASSERT_EQ(reply.step_failures_size(), 1);
    EXPECT_EQ(reply.step_failures(0).exit_code(),
              ExitCode::EC_PERMISSION_DENIED);
    EXPECT_FALSE(reply.step_failures(0).node_launch_fault());
  }
  EXPECT_TRUE(controller_.TakeRequests().empty());

  // Consecutive confirmed NSS errors drain at threshold 2, and a successful
  // lookup resets the streak.
  EXPECT_FALSE(RecordNssLookupResult(
      jm, false, "user lookup NSS error: Input/output error"));
  EXPECT_TRUE(controller_.TakeRequests().empty());
  {
    crane::grpc::AllocStepsReply reply;
    jm.AllocSteps({make_step_spec(501, 0, getuid(), getgid())}, &reply);
    EXPECT_TRUE(reply.failed_job_step_ids_map().empty());
    EXPECT_TRUE(reply.step_failures().empty());
    EXPECT_TRUE(controller_.TakeRequests().empty());
  }
  EXPECT_FALSE(RecordNssLookupResult(
      jm, false, "user lookup NSS error: Input/output error"));
  EXPECT_TRUE(controller_.TakeRequests().empty());
  EXPECT_TRUE(RecordNssLookupResult(jm, false,
                                    "getgrouplist failed: Input/output error"));
  {
    auto reqs = controller_.TakeRequests();
    ASSERT_EQ(reqs.size(), 1U);
    EXPECT_TRUE(reqs.front().first);
    EXPECT_NE(reqs.front().second.find("NSS lookup failed:"),
              std::string::npos);
  }

  // 2. Invalid container identity through the production AllocSteps entry point
  //    must return EC_PERMISSION_DENIED and never drain the node.
  install_job(503);
  for (int attempt = 0; attempt < 3; ++attempt) {
    auto bad_pod = make_step_spec(503, 0, getuid(), getgid());
    auto* pod = bad_pod.mutable_pod_meta();
    pod->set_userns(false);
    pod->set_run_as_user(getuid() + 1);
    pod->set_run_as_group(getgid());
    crane::grpc::AllocStepsReply reply;
    jm.AllocSteps({bad_pod}, &reply);
    EXPECT_TRUE(reply.failed_job_step_ids_map().contains(503));
    ASSERT_EQ(reply.step_failures_size(), 1);
    EXPECT_EQ(reply.step_failures(0).exit_code(),
              ExitCode::EC_PERMISSION_DENIED);
    EXPECT_FALSE(reply.step_failures(0).node_launch_fault());
  }
  EXPECT_TRUE(controller_.TakeRequests().empty());

  // 3. Disabled container support and non-drainable SpawnSupervisor errors
  //    (e.g. missing peer endpoint) report EC_EXEC_ERR (not EC_SPAWN_FAILED),
  //    keep node_launch_fault=false, and do not drain the node.
  {
    const bool saved_container_enabled = g_config.Container.Enabled;
    g_config.Container.Enabled = false;
    absl::Cleanup restore_container = [&] {
      g_config.Container.Enabled = saved_container_enabled;
    };
    install_job(507);
    auto spec = make_step_spec(507, 0, getuid(), getgid());
    spec.set_type(crane::grpc::Container);
    spec.mutable_container_meta();
    LaunchStep(jm, std::make_unique<StepInstance>(spec));
    EXPECT_TRUE(controller_.TakeRequests().empty());
    DrainStepStatusQueue(jm);
    ExpectPendingStepFailure(jm, 507, 0, ExitCode::EC_EXEC_ERR, false);
  }

  // 4. Supervisor spawn failure (missing csupervisor binary) classifies as a
  //    node-drainable launch failure, whereas missing peer endpoint does not.
  {
    g_config.Supervisor.Path = (dir_ / "missing-csupervisor").string();
    auto spec = make_step_spec(504, 0, getuid(), getgid());
    StepInstance step(spec);
    auto step_cg_dir = dir_ / "step_504_0";
    std::filesystem::create_directories(step_cg_dir);
    step.crane_cgroup =
        std::make_unique<Common::CgroupV2>(step_cg_dir.string(), nullptr, 0);
    EXPECT_NE(step.SpawnSupervisor({}), CraneErrCode::SUCCESS);
    const auto failure = step.SpawnFailure();
    EXPECT_TRUE(failure ==
                    StepInstance::SpawnFailureKind::kSupervisorNotReady ||
                failure == StepInstance::SpawnFailureKind::kInitSendFailed)
        << "unexpected spawn failure kind: " << static_cast<int>(failure);
    auto reason = FormatSpawnDrainReason(failure);
    ASSERT_TRUE(reason.has_value());
    if (failure == StepInstance::SpawnFailureKind::kInitSendFailed) {
      EXPECT_EQ(*reason, "Supervisor launch failed (init pipe error)");
    } else {
      EXPECT_EQ(*reason, "Supervisor launch failed (not ready)");
    }
    EXPECT_EQ(
        FormatSpawnDrainReason(StepInstance::SpawnFailureKind::kInitSendFailed),
        std::optional<std::string>(
            "Supervisor launch failed (init pipe error)"));
    EXPECT_EQ(
        FormatSpawnDrainReason(
            StepInstance::SpawnFailureKind::kSupervisorNotReady),
        std::optional<std::string>("Supervisor launch failed (not ready)"));
  }
  {
    auto spec = make_step_spec(505, 0, getuid(), getgid());
    spec.add_nodelist("missing-peer");
    StepInstance step(spec);
    EXPECT_NE(step.SpawnSupervisor({}), CraneErrCode::SUCCESS);
    EXPECT_EQ(step.SpawnFailure(),
              StepInstance::SpawnFailureKind::kMissingNodeEndpoint);
    EXPECT_FALSE(FormatSpawnDrainReason(step.SpawnFailure()).has_value());
  }

  // 5. Job cgroup creation failure in LaunchStepMt_ must drain the node, finish
  //    FreeSteps cleanup cleanly with a null job cgroup, and actually deliver
  //    both Completing and Failed(EC_CGROUP_ERR, node_launch_fault=true) to
  //    CraneCtld over gRPC.
  {
    auto saved_pool = std::move(g_thread_pool);
    g_thread_pool = std::make_unique<BS::thread_pool>(2);
    absl::Cleanup restore_pool = [&] {
      g_thread_pool.reset();
      g_thread_pool = std::move(saved_pool);
    };

    CgroupManager::SetCgroupVersion(
        Common::CgConstant::CgroupVersion::UNDEFINED);
    InstallJobWithoutCgroup(jm, 506);
    auto spec = make_step_spec(506, 0, getuid(), getgid());
    spec.add_nodelist("crnd-test");
    LaunchStep(jm, std::make_unique<StepInstance>(spec));
    ExpectSingleDrain("Job cgroup creation failed");

    DrainStepStatusQueue(jm);
    ExpectPendingStepFailure(jm, 506, 0, ExitCode::EC_CGROUP_ERR, true);

    auto futures = jm.FreeSteps({{506, {0}}});
    DrainFreeStepsQueue(jm);
    EXPECT_TRUE(CheckSupervisorRunning(jm));
    ASSERT_EQ(futures.at(506).at(0).wait_for(5s), std::future_status::ready);
    EXPECT_EQ(futures.at(506).at(0).get(), CraneErrCode::SUCCESS);
    CgroupManager::SetCgroupVersion(
        Common::CgConstant::CgroupVersion::CGROUP_V2);

    // Flush CtldClient's outbound status queue over gRPC to MockController and
    // verify the controller receives Completing followed by
    // Failed(EC_CGROUP_ERR) carrying node_launch_fault=true and the explicit
    // drain reason.
    g_ctld_client->Shutdown();
    g_ctld_client->StartGrpcCtldConnection();
    g_ctld_client->Wait();
    g_ctld_client.reset();

    auto changes = controller_.TakeStatusChanges();
    std::vector<crane::grpc::StepStatusChangeRequest> job506_changes;
    for (const auto& req : changes) {
      if (req.job_id() == 506U && req.step_id() == 0U) {
        job506_changes.push_back(req);
      }
    }
    ASSERT_EQ(job506_changes.size(), 2U);
    EXPECT_EQ(job506_changes[0].new_status(), crane::grpc::Completing);
    EXPECT_EQ(job506_changes[0].exit_code(), ExitCode::EC_CGROUP_ERR);
    EXPECT_TRUE(job506_changes[0].node_launch_fault());
    EXPECT_EQ(job506_changes[0].node_drain_reason(),
              "Job cgroup creation failed");
    EXPECT_EQ(job506_changes[1].new_status(), crane::grpc::Failed);
    EXPECT_EQ(job506_changes[1].exit_code(), ExitCode::EC_CGROUP_ERR);
    EXPECT_TRUE(job506_changes[1].node_launch_fault());
    EXPECT_EQ(job506_changes[1].node_drain_reason(),
              "Job cgroup creation failed");
  }
}

namespace {

void DisableCoreDumpsInChild() {
  struct rlimit rl{0, 0};
  (void)setrlimit(RLIMIT_CORE, &rl);
}

std::pair<pid_t, int> SpawnAndReapSignal(int sig) {
  pid_t child = fork();
  EXPECT_GE(child, 0);
  if (child == 0) {
    DisableCoreDumpsInChild();
    signal(sig, SIG_DFL);
    raise(sig);
    _exit(0);
  }
  int status = 0;
  EXPECT_EQ(waitpid(child, &status, 0), child);
  return {child, status};
}

pid_t SpawnZombie(int sig) {
  pid_t child = fork();
  EXPECT_GE(child, 0);
  if (child == 0) {
    DisableCoreDumpsInChild();
    if (sig > 0) {
      signal(sig, SIG_DFL);
      raise(sig);
    }
    _exit(0);
  }
  siginfo_t siginfo{};
  EXPECT_EQ(
      waitid(P_PID, static_cast<id_t>(child), &siginfo, WEXITED | WNOWAIT), 0);
  return child;
}

std::unique_ptr<StepInstance> MakeTestStep(
    job_id_t job_id, step_id_t step_id, crane::grpc::StepType step_type,
    crane::grpc::JobType job_type, pid_t supv_pid,
    StepStatus status = StepStatus::Running) {
  crane::grpc::StepToD spec;
  spec.set_job_id(job_id);
  spec.set_step_id(step_id);
  spec.set_step_type(step_type);
  spec.set_type(job_type);
  auto step = std::make_unique<StepInstance>(spec);
  step->supv_pid = supv_pid;
  step->status = status;
  return step;
}

}  // namespace

TEST(JobManagerLifecycleTest, FormatsSigbusSignalNameAndExitCode) {
  const auto [child, status] = SpawnAndReapSignal(SIGBUS);
  auto info = BuildUnexpectedSupervisorExitInfo_(child, status);
  ASSERT_TRUE(info.has_value());
  EXPECT_EQ(info->first,
            static_cast<uint32_t>(ExitCode::kTerminationSignalBase + SIGBUS));
  EXPECT_NE(info->second.find("SIGBUS"), std::string::npos);
  EXPECT_NE(info->second.find("signal 7"), std::string::npos);
}

TEST(JobManagerLifecycleTest,
     CheckSupervisorCompletionTreatsClearedPidAsAlreadyExited) {
  auto step = MakeTestStep(47, 1, crane::grpc::PRIMARY, crane::grpc::Batch, 0);
  step->pending_terminal_status = StepInstance::PendingTerminalStatus{
      .final_status = StepStatus::Completed,
      .exit_code = 0,
      .reason = "",
      .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};

  CompletingStepState state{
      .step = step.get(),
      .completion_started_at =
          std::chrono::steady_clock::now() - std::chrono::seconds(600),
      .status_wait_count = 0,
      .sigkill_sent = false};
  EXPECT_TRUE(
      CheckSupervisorCompletion_(state, std::chrono::steady_clock::now()));
  EXPECT_FALSE(state.sigkill_sent);
}

TEST_F(EpilogCleanupIntegrationTest,
       UnexpectedSupervisorExitDuringCleanupPreservesSigbus) {
  JobManager jm;
  const auto [child, status] = SpawnAndReapSignal(SIGBUS);
  auto step = MakeTestStep(42, 1, crane::grpc::PRIMARY, crane::grpc::Batch,
                           child, StepStatus::Completing);
  step->pending_terminal_status.reset();

  RecordUnexpectedExitInCompletingMap(jm, step.get(), child, status);

  ASSERT_TRUE(step->pending_terminal_status.has_value());
  EXPECT_EQ(step->pending_terminal_status->final_status, StepStatus::Failed);
  EXPECT_EQ(step->pending_terminal_status->exit_code,
            static_cast<uint32_t>(ExitCode::kTerminationSignalBase + SIGBUS));
  EXPECT_TRUE(step->pending_terminal_status->supervisor_unexpected_exit);
  EXPECT_NE(step->pending_terminal_status->reason.find("SIGBUS"),
            std::string::npos);
}

TEST_F(EpilogCleanupIntegrationTest,
       TerminateStepConsumesUnexpectedExitAndIgnoresDuplicateBatchTerminate) {
  JobManager jm;
  constexpr uint32_t kSigbusExitCode =
      static_cast<uint32_t>(ExitCode::kTerminationSignalBase + SIGBUS);

  // 1) Recorded unexpected exit + duplicate TerminateStepAsync in the same
  //    batch must report Failed(SIGBUS, supervisor_unexpected_exit=true) once
  //    and must not fall through to a dead stub or overwrite with Cancelled.
  auto* step43 = [&] {
    const auto [child, status] = SpawnAndReapSignal(SIGBUS);
    auto* raw =
        InstallStepInJob(jm, MakeTestStep(43, 2, crane::grpc::COMMON,
                                          crane::grpc::Interactive, child));
    RecordUnexpectedExit(jm, child, status);
    EXPECT_EQ(raw->supv_pid, 0);
    jm.TerminateStepAsync(43, 2, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
    jm.TerminateStepAsync(43, 2, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
    DrainTerminateStepQueue(jm);
    DrainStepStatusQueue(jm);
    return raw;
  }();
  ASSERT_TRUE(step43->pending_terminal_status.has_value());
  EXPECT_EQ(step43->pending_terminal_status->final_status, StepStatus::Failed);
  EXPECT_EQ(step43->pending_terminal_status->exit_code, kSigbusExitCode);
  EXPECT_TRUE(step43->pending_terminal_status->supervisor_unexpected_exit);

  // 2) Unreaped zombie SIGBUS child is reaped and reported via TerminateStep.
  auto* step44 = [&] {
    const pid_t child = SpawnZombie(SIGBUS);
    auto* raw =
        InstallStepInJob(jm, MakeTestStep(44, 2, crane::grpc::COMMON,
                                          crane::grpc::Interactive, child));
    jm.TerminateStepAsync(44, 2, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
    DrainTerminateStepQueue(jm);
    DrainStepStatusQueue(jm);
    return raw;
  }();
  EXPECT_EQ(step44->supv_pid, 0);
  ASSERT_TRUE(step44->pending_terminal_status.has_value());
  EXPECT_EQ(step44->pending_terminal_status->final_status, StepStatus::Failed);
  EXPECT_EQ(step44->pending_terminal_status->exit_code, kSigbusExitCode);
  EXPECT_TRUE(step44->pending_terminal_status->supervisor_unexpected_exit);

  // 3) Healthy _exit(0) zombie is deferred to grace handling, not consumed.
  {
    const pid_t child = SpawnZombie(0);
    auto step45 = MakeTestStep(45, 2, crane::grpc::COMMON,
                               crane::grpc::Interactive, child);
    EXPECT_FALSE(HasNonZeroUnexpectedExit(jm, 45, 2, step45.get()));
    EXPECT_EQ(step45->supv_pid, 0);
    EXPECT_FALSE(HasNonZeroUnexpectedExit(jm, 45, 2, step45.get()));
  }

  // Ensure the lazy gRPC channel is READY before Shutdown() flushes queued
  // status changes over gRPC to MockController.
  ASSERT_TRUE(g_ctld_client->UpdateNodeDrainState(false, ""));
  g_ctld_client->Shutdown();
  g_ctld_client->StartGrpcCtldConnection();
  g_ctld_client->Wait();
  g_ctld_client.reset();

  auto changes = controller_.TakeStatusChanges();
  for (const job_id_t job_id : {job_id_t{43}, job_id_t{44}}) {
    std::vector<crane::grpc::StepStatusChangeRequest> job_changes;
    for (const auto& req : changes) {
      if (req.job_id() == job_id && req.step_id() == 2U) {
        job_changes.push_back(req);
      }
    }
    ASSERT_EQ(job_changes.size(), 1U);
    EXPECT_EQ(job_changes[0].new_status(), crane::grpc::Completing);
    EXPECT_EQ(job_changes[0].exit_code(), kSigbusExitCode);
    EXPECT_TRUE(job_changes[0].supervisor_unexpected_exit());
  }
}

}  // namespace Craned
