// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <poll.h>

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
    step_ = std::make_unique<StepInstance>(spec, pid_, StepStatus::Completing,
                                           nullptr);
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
    step_->RecordTerminalStatus(StepInstance::PendingTerminalStatus{
        .final_status = StepStatus::Completed,
        .exit_code = 0,
        .reason = "reported result",
        .timestamp = timestamp});
  }

  void ExpectReportedTerminal() {
    ASSERT_TRUE(step_->PendingTerminal().has_value());
    const auto& terminal = *step_->PendingTerminal();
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
  EXPECT_FALSE(step_->PendingTerminal().has_value());
  ASSERT_TRUE(step_->TerminalStatus().has_value());
  EXPECT_EQ(step_->TerminalStatus()->final_status, StepStatus::Failed);
  EXPECT_EQ(step_->TerminalStatus()->exit_code, ExitCode::EC_RPC_ERR);
}

TEST_F(JobManagerTest, RecoveredTerminalPreservedOnTimeoutAndAfterSigkill) {
  // Branch 1: After SIGKILL on a recovered terminal step, completion succeeds
  // immediately without spinning through the 50-tick status-wait grace period.
  crane::grpc::StepToD spec = step_->step_to_d;
  step_ = std::make_unique<StepInstance>(spec, step_->supv_pid,
                                         StepStatus::Completed, nullptr);
  state_ = CompletingStepState{.step = step_.get()};
  EXPECT_FALSE(PollAt(30s));
  ASSERT_TRUE(state_.sigkill_sent);
  ASSERT_NO_FATAL_FAILURE(ReapSupervisor());
  EXPECT_TRUE(PollAt(30200ms));
  EXPECT_EQ(state_.status_wait_count, 0);
  ASSERT_TRUE(step_->ResolveFinalTerminalStatus().has_value());
  EXPECT_EQ(step_->ResolveFinalTerminalStatus()->final_status,
            StepStatus::Completed);
  EXPECT_EQ(step_->ResolveFinalTerminalStatus()->exit_code, 0U);

  // Branch 2: When a recovered terminal supervisor exits cleanly without
  // sending a fresh RPC, waiting out the grace period preserves the recovered
  // status instead of forcing Failed/EC_RPC_ERR.
  auto cancelled = std::make_unique<StepInstance>(
      spec, step_->supv_pid, StepStatus::Cancelled, nullptr);
  CompletingStepState cancelled_state{.step = cancelled.get()};
  bool done = false;
  for (int i = 0; i < kMaxStatusWaitRetryCount + 5 && !done; ++i) {
    done = CheckSupervisorCompletion_(
        cancelled_state,
        cancelled_state.completion_started_at + std::chrono::milliseconds(i));
  }
  EXPECT_TRUE(done);
  EXPECT_EQ(cancelled_state.status_wait_count, kMaxStatusWaitRetryCount);
  EXPECT_FALSE(cancelled->PendingTerminal().has_value());
  ASSERT_TRUE(cancelled->ResolveFinalTerminalStatus().has_value());
  EXPECT_EQ(cancelled->ResolveFinalTerminalStatus()->final_status,
            StepStatus::Cancelled);
  EXPECT_EQ(cancelled->ResolveFinalTerminalStatus()->exit_code,
            ExitCode::EC_TERMINATED);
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
  EXPECT_TRUE(job->step_map.at(2)->IsTerminationStarted());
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
    if (terminating) job->step_map.at(step_id)->MarkTerminationStarted();
  }
  EXPECT_EQ(manager_->SuspendJobByCgroup(job_id),
            CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_EQ(FreezeState("."), "0");
}

}  // namespace
}  // namespace Craned
