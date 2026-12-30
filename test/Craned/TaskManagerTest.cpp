// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grp.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include <fstream>
#include <sstream>
#include <utility>

#include "crane/Logger.h"
// Logger.h must configure the log level before other spdlog headers.
#include <spdlog/sinks/ostream_sink.h>

// Include the implementation to exercise supervisor task logic without
// exposing a production interface solely for tests.
#include "../../src/Craned/Supervisor/TaskManager.cpp"

namespace Craned::Supervisor {

class CforedExitTest : public testing::Test {
 protected:
  void SetUp() override {
    client.m_stopped_ = true;
    client.m_ev_thread_.join();
    client.m_fwd_meta_map.try_emplace(0);
  }

  void Eof(bool stdout_stream) { client.HandleOutputStop_(0, stdout_stream); }
  bool Finish() { return client.FinishTaskIO_(0); }
  std::vector<uint32_t> ExitCodes() {
    std::vector<uint32_t> codes;
    CforedClient::FwdRequest req{.data = CforedClient::TaskFinishStatus{}};
    while (client.m_task_fwd_req_queue_.try_dequeue(req))
      codes.push_back(
          std::get<CforedClient::TaskFinishStatus>(req.data).exit_code);
    return codes;
  }
  void TearDown() override { client.m_fwd_meta_map.clear(); }

  CforedClient client;
};

TEST_F(CforedExitTest, FinalEofRacingWithProcessExitPublishesOnce) {
  Eof(true);
  Eof(false);
  client.TaskProcessStop(0, 7, false);
  EXPECT_TRUE(ExitCodes().empty());
  EXPECT_TRUE(Finish());
  EXPECT_FALSE(Finish());
  EXPECT_EQ(ExitCodes(), std::vector<uint32_t>{7});
}

namespace {

class TaskEnvironmentTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_node_ = g_config.CranedIdOfThisNode;
    original_env_ = g_config.JobEnv;
    original_slurm_ = g_config.EnableSlurmCompatibleEnv;
    auto hostname = util::os::GetHostname();
    ASSERT_TRUE(hostname);
    g_config.CranedIdOfThisNode = hostname.value() + "-scheduler-alias";
    g_config.JobEnv = {};
    g_config.EnableSlurmCompatibleEnv = false;

    spec_.set_type(crane::grpc::Batch);
    spec_.set_step_type(crane::grpc::PRIMARY);
    spec_.add_nodelist(g_config.CranedIdOfThisNode);
    spec_.add_task_node_list(0);
    (*spec_.mutable_env())["HOSTNAME"] = "submission-host";
    (*spec_.mutable_env())["ENVIRONMENT"] = "submission-environment";
  }

  void TearDown() override {
    g_config.CranedIdOfThisNode = std::move(original_node_);
    g_config.JobEnv = std::move(original_env_);
    g_config.EnableSlurmCompatibleEnv = original_slurm_;
  }

  StepToSupv spec_;

 private:
  std::string original_node_;
  EnvMap original_env_;
  bool original_slurm_{};
};

TEST_F(TaskEnvironmentTest, BatchHostnameUsesTheOperatingSystemName) {
  auto hostname = util::os::GetHostname();
  ASSERT_TRUE(hostname);
  ASSERT_NE(hostname.value(), g_config.CranedIdOfThisNode);
  for (bool pod : {false, true}) {
    spec_.set_type(pod ? crane::grpc::Container : crane::grpc::Batch);
    if (pod) spec_.mutable_batch_meta();
    StepInstance step(spec_);
    const auto env = step.GetStepProcessEnv();
    EXPECT_EQ(env.at("HOSTNAME"), hostname.value());
    EXPECT_EQ(env.at("ENVIRONMENT"), "BATCH");
  }
}

TEST_F(TaskEnvironmentTest, OtherStepsPreserveSubmittedHostname) {
  for (auto type :
       {crane::grpc::DAEMON, crane::grpc::PRIMARY, crane::grpc::COMMON}) {
    spec_.set_step_type(type);
    spec_.set_type(crane::grpc::Interactive);
    spec_.mutable_interactive_meta()->set_interactive_type(
        type == crane::grpc::PRIMARY ? crane::grpc::Calloc : crane::grpc::Crun);
    StepInstance step(spec_);
    const auto env = step.GetStepProcessEnv();
    EXPECT_EQ(env.at("HOSTNAME"), "submission-host");
    EXPECT_EQ(env.at("ENVIRONMENT"), "submission-environment");
    step.GetMutableStep().mutable_env()->clear();
    const auto empty_env = step.GetStepProcessEnv();
    EXPECT_FALSE(empty_env.contains("HOSTNAME"));
    EXPECT_FALSE(empty_env.contains("ENVIRONMENT"));
  }
}

class ScriptPermissionsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_directory_ = g_config.CraneScriptDir;
    old_job_ = g_config.JobId;
    old_step_ = g_config.StepId;
    old_umask_ = umask(0);
    std::string pattern = "/tmp/crane-script-permissions-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    directory_ = pattern;
    ASSERT_TRUE(util::os::EnsureServiceDirectory(directory_, 0755));
    g_config.CraneScriptDir = directory_;
    g_config.JobId = 42;
    g_config.StepId = 0;
    path_ = directory_ / "Crane-42.0.sh";
    spec_.set_type(crane::grpc::Batch);
    spec_.set_step_type(crane::grpc::PRIMARY);
    spec_.set_uid(geteuid());
    spec_.add_gids(getegid());
    spec_.set_sh_script("#!/bin/sh\nexit 0\n");
  }

  void TearDown() override {
    g_config.CraneScriptDir = std::move(old_directory_);
    g_config.JobId = old_job_;
    g_config.StepId = old_step_;
    umask(old_umask_);
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
  }

  void CheckScript() {
    struct stat st{};
    ASSERT_EQ(stat(path_.c_str(), &st), 0);
    EXPECT_EQ(st.st_mode & 07777, 0700);
    EXPECT_EQ(st.st_uid, spec_.uid());
    EXPECT_EQ(st.st_gid, spec_.gids(0));
    std::ifstream input(path_);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(input), {}),
              spec_.sh_script());
    EXPECT_EQ(umask(0), 0);
    EXPECT_EQ(std::distance(std::filesystem::directory_iterator(directory_),
                            std::filesystem::directory_iterator{}),
              1);
  }

  StepToSupv spec_;
  std::filesystem::path directory_, path_;

 private:
  std::filesystem::path old_directory_;
  job_id_t old_job_{};
  step_id_t old_step_{};
  mode_t old_umask_{};
};

TEST_F(ScriptPermissionsTest,
       PrepareCreatesPrivateExecutableAndCleanupRemovesIt) {
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(step.script_path, path_);
  CheckScript();
  step.CleanUp();
  EXPECT_FALSE(std::filesystem::exists(path_));
}

TEST_F(ScriptPermissionsTest, ReplacesExistingScriptWithoutReusingItsInode) {
  std::ofstream(path_) << "old content";
  ASSERT_EQ(chmod(path_.c_str(), 0755), 0);
  struct stat before{};
  ASSERT_EQ(stat(path_.c_str(), &before), 0);
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  CheckScript();
  struct stat after{};
  ASSERT_EQ(stat(path_.c_str(), &after), 0);
  EXPECT_NE(before.st_ino, after.st_ino);
}

TEST_F(ScriptPermissionsTest, FailedPreparationRemovesUnpublishedFile) {
  spec_.clear_gids();
  StepInstance step(spec_);
  EXPECT_EQ(step.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  EXPECT_FALSE(step.script_path.has_value());
  EXPECT_TRUE(std::filesystem::is_empty(directory_));
}

TEST_F(ScriptPermissionsTest, ScriptExecutesAsTheJobUser) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root to test another UID";
  spec_.set_uid(65534);
  spec_.set_gids(0, 65534);
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  CheckScript();
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    if (setgroups(0, nullptr) != 0 || setgid(65534) != 0 || setuid(65534) != 0)
      _exit(2);
    execl("/bin/bash", "bash", "-c", path_.c_str(), nullptr);
    _exit(3);
  }
  int status{};
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST_F(ScriptPermissionsTest, OtherUserInJobGroupCannotReadScript) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root to test another UID";
  spec_.set_uid(65534);
  spec_.set_gids(0, 65534);
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    if (setgroups(0, nullptr) != 0 || setgid(65534) != 0 || setuid(65533) != 0)
      _exit(2);
    int fd = open(path_.c_str(), O_RDONLY);
    _exit(fd == -1 && errno == EACCES ? 0 : 1);
  }
  int status{};
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}
class ResidualTask : public ITaskInstance {
 public:
  using ITaskInstance::ITaskInstance;
  std::optional<TaskExecId> GetExecId() const override { return pid_t{123}; }
  CraneErrCode Kill(int sig) override {
    signals.push_back(sig);
    return result;
  }
  CraneErrCode Spawn() override { return CraneErrCode::SUCCESS; }
  CraneErrCode Prepare() override { return CraneErrCode::SUCCESS; }
  CraneErrCode Cleanup() override { return CraneErrCode::SUCCESS; }

  std::vector<int> signals;
  CraneErrCode result{CraneErrCode::SUCCESS};
};

class NonRecursiveCgroup : public Common::CgroupInterface {
 public:
  NonRecursiveCgroup()
      : Common::CgroupInterface("non-recursive-test-cgroup", nullptr) {}
  bool KillAllProcesses(int) override {
    ++parent_kill_calls;
    return true;
  }
  bool Empty() override { return true; }
  bool SetCpuCoreLimit(double) override { return false; }
  bool SetCpuShares(uint64_t) override { return false; }
  bool SetCpuSet(const std::unordered_set<uint32_t>&) override { return false; }
  bool SetCpusetMems(const std::string&) override { return false; }
  bool SetMemoryLimitBytes(uint64_t) override { return false; }
  bool SetMemorySwLimitBytes(uint64_t, uint64_t) override { return false; }
  bool SetMemorySoftLimitBytes(uint64_t) override { return false; }
  bool SetBlockioWeight(uint64_t) override { return false; }
  bool SetPidsMax(uint64_t) override { return false; }
  bool SetDeviceAccess(const std::unordered_set<SlotId>&, bool, bool,
                       bool) override {
    return false;
  }
  int parent_kill_calls{0};
  int subtree_kill_calls{0};
  bool KillSubtree() override {
    ++subtree_kill_calls;
    return false;
  }
};

TEST(CrunResidualCleanup, WaitsForLastExitAndRetriesFailedTaskCleanup) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Interactive);
  spec.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  StepInstance step(spec);
  auto first = std::make_unique<ResidualTask>(&step, 0);
  auto last = std::make_unique<ResidualTask>(&step, 1);
  auto& a = *first;
  auto& b = *last;
  step.AddTaskInstance(0, std::move(first));
  step.AddTaskInstance(1, std::move(last));
  step.step_user_cg = std::make_unique<Common::CgroupV1>("test", nullptr);

  a.GetFinalInfo()->raw_exit.emplace();
  step.CleanResidualProcesses();
  EXPECT_TRUE(a.signals.empty());
  EXPECT_TRUE(b.signals.empty());

  b.GetFinalInfo()->raw_exit.emplace();
  b.result = CraneErrCode::ERR_GENERIC_FAILURE;
  step.CleanResidualProcesses();
  EXPECT_EQ(a.signals, std::vector<int>{SIGKILL});
  EXPECT_EQ(b.signals, std::vector<int>{SIGKILL});

  b.result = CraneErrCode::SUCCESS;
  step.CleanResidualProcesses();
  step.CleanResidualProcesses();
  EXPECT_EQ(a.signals, (std::vector<int>{SIGKILL, SIGKILL}));
  EXPECT_EQ(b.signals, (std::vector<int>{SIGKILL, SIGKILL}));
}

TEST(CrunResidualCleanup, FallsBackWhenCgroupV2BackendIsNotRecursive) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Interactive);
  spec.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  process.GetFinalInfo()->raw_exit.emplace();
  step.AddTaskInstance(0, std::move(task));
  auto cgroup = std::make_unique<NonRecursiveCgroup>();
  auto& parent = *cgroup;
  step.step_user_cg = std::move(cgroup);

  step.CleanResidualProcesses();

  EXPECT_EQ(parent.subtree_kill_calls, 1);
  EXPECT_EQ(parent.parent_kill_calls, 0);
  EXPECT_EQ(process.signals, std::vector<int>{SIGKILL});
}

}  // namespace

namespace {

class OomTerminationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "crane-oom-result-XXXXXX")
            .string();
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
    job_ = root_ / "job";
    cg_ = job_ / "step_1/user";
    std::filesystem::create_directories(cg_);
    spec_.set_type(crane::grpc::Batch);
    spec_.set_step_type(crane::grpc::PRIMARY);
  }

  void TearDown() override { std::filesystem::remove_all(root_); }

  static void Write(const std::filesystem::path& path, std::string_view text) {
    std::ofstream file(path, std::ios::trunc);
    ASSERT_TRUE(file.is_open());
    file << text;
    ASSERT_TRUE(file.good());
  }

  void InitCounter(StepInstance& step) {
    Write(cg_ / "memory.events", "oom 0\noom_kill 0\n");
    ASSERT_TRUE(step.oom_monitor.Start(cg_, job_, true));
  }

  void Oom() { Write(cg_ / "memory.events", "oom 1\noom_kill 1\n"); }

  static TaskFinalInfo Exit(int value = 0, bool signaled = false) {
    return {.raw_exit = TaskExitInfo{.is_terminated_by_signal = signaled,
                                     .value = value}};
  }

  std::filesystem::path root_, job_, cg_;
  StepToSupv spec_;
};

TEST_F(OomTerminationTest, InitOomMonitorUsesCraneJobAncestor) {
  using Common::CgroupManager;
  auto old_version = CgroupManager::GetCgroupVersion();
  auto old_job = g_config.JobCgStr;
  auto old_logger = spdlog::default_logger();
  std::ostringstream messages;
  auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(messages);
  auto logger = std::make_shared<spdlog::logger>("oom-init-test", sink);
  absl::Cleanup restore = [&] {
    CgroupManager::SetCgroupVersion(old_version);
    g_config.JobCgStr = old_job;
    spdlog::set_default_logger(old_logger);
  };
  CgroupManager::SetCgroupVersion(Common::CgConstant::CgroupVersion::CGROUP_V1);
  g_config.JobCgStr = "job_" + root_.filename().string();
  Write(cg_ / "memory.oom_control", "oom_kill_disable 0\nunder_oom 0\n");
  Write(cg_ / "cgroup.event_control", "");
  logger->set_level(spdlog::level::warn);
  spdlog::set_default_logger(logger);

  StepInstance step(spec_);
  step.step_user_cg = std::make_unique<Common::CgroupV1>(cg_.string(), nullptr);
  step.InitOomMonitor();

  // The workload uses temporary files. The missing ancestor's diagnostic
  // identifies the actual path requested by the production initialization.
  EXPECT_NE(
      messages.str().find("/sys/fs/cgroup/memory/crane/" + g_config.JobCgStr),
      std::string::npos);
  std::ifstream registration(cg_ / "cgroup.event_control");
  int event_fd = -1;
  ASSERT_TRUE(registration >> event_fd);
  EXPECT_GE(event_fd, 0);
}

TEST_F(OomTerminationTest, OomWinsOverSuccessfulShellExitAndPreservesReason) {
  StepInstance step(spec_);
  InitCounter(step);
  Oom();
  // Exactly the result of a shell which prints its OOM-killed child's status
  // and then exits successfully. No synthetic signal/exit code is introduced.
  step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
  step.FinalizeOomStatus();
  const auto& result = step.final_termination_status;
  EXPECT_EQ(result.final_status_on_termination, StepStatus::OutOfMemory);
  EXPECT_EQ(result.max_exit_code, 0);
  EXPECT_NE(result.final_reason_on_termination.find("oom_kill"),
            std::string::npos);
}

TEST_F(OomTerminationTest, OomPreservesNonzeroAndSignalExitCodes) {
  for (bool signal : {false, true}) {
    StepInstance step(spec_);
    InitCounter(step);
    Oom();
    auto info = Exit(signal ? SIGKILL : 137, signal);
    uint32_t code = signal ? ExitCode::kTerminationSignalBase + SIGKILL : 137;
    step.RecordTaskResult(StepStatus::Failed, code, std::nullopt, info);
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              StepStatus::OutOfMemory);
    EXPECT_EQ(step.final_termination_status.max_exit_code, code);
  }
}

TEST_F(OomTerminationTest, OrdinaryExitAndSigkillAreNotEvidenceOfOom) {
  for (auto code :
       {0U, 137U, uint32_t(ExitCode::kTerminationSignalBase + SIGKILL)}) {
    StepInstance step(spec_);
    InitCounter(step);
    auto status = code == 0 ? StepStatus::Completed : StepStatus::Failed;
    step.RecordTaskResult(status, code, std::nullopt, Exit());
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              status);
    EXPECT_EQ(step.final_termination_status.max_exit_code, code);
  }
}

TEST_F(OomTerminationTest, MonitoringFailureDoesNotInventOom) {
  StepInstance step(spec_);
  InitCounter(step);
  std::filesystem::remove(cg_ / "memory.events");
  step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
  step.FinalizeOomStatus();
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Completed);
}

TEST_F(OomTerminationTest, OomIsAppliedAfterAllTaskResultsInEitherOrder) {
  for (bool oom_first : {false, true}) {
    StepInstance step(spec_);
    InitCounter(step);
    auto failure = [&] {
      TaskFinalInfo info{.cause = TaskFinalizeCause::TASK_SPAWN_FAILED};
      step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                            "spawn failure", info);
    };
    if (!oom_first) failure();
    Oom();
    step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
    if (oom_first) failure();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              StepStatus::Failed);
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              StepStatus::OutOfMemory);
    EXPECT_EQ(step.final_termination_status.max_exit_code,
              ExitCode::EC_SPAWN_FAILED);
    EXPECT_NE(step.final_termination_status.final_reason_on_termination.find(
                  "oom_kill"),
              std::string::npos);
  }
}

TEST_F(OomTerminationTest, ExplicitTerminationSkipsOomClassification) {
  for (const auto& [cause, status] :
       {std::pair{TaskFinalizeCause::CANCELLED_BY_USER, StepStatus::Cancelled},
        std::pair{TaskFinalizeCause::TIMEOUT, StepStatus::ExceedTimeLimit},
        std::pair{TaskFinalizeCause::DEADLINE, StepStatus::Deadline},
        std::pair{TaskFinalizeCause::CFORED_DISCONNECTED,
                  StepStatus::Failed}}) {
    for (bool oom_first : {false, true}) {
      StepInstance step(spec_);
      InitCounter(step);
      Oom();
      auto normal = [&] {
        step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
      };
      if (oom_first) normal();
      auto info = Exit(9, true);
      info.cause = cause;
      step.RecordTaskResult(status, 265, "explicit termination", info);
      if (!oom_first) normal();
      step.FinalizeOomStatus();
      EXPECT_EQ(step.final_termination_status.final_status_on_termination,
                status);
      EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
                "explicit termination");
    }
  }
}

TEST_F(OomTerminationTest, OomFinalizationPreservesExistingTaskAggregation) {
  for (bool with_oom : {false, true}) {
    for (bool timeout_first : {false, true}) {
      StepInstance step(spec_);
      InitCounter(step);
      if (with_oom) Oom();
      auto timeout = [&] {
        TaskFinalInfo info{.cause = TaskFinalizeCause::TIMEOUT};
        step.RecordTaskResult(StepStatus::ExceedTimeLimit,
                              ExitCode::EC_EXCEED_TIME_LIMIT, "time limit",
                              info);
      };
      if (timeout_first) timeout();
      TaskFinalInfo info{.cause = TaskFinalizeCause::TASK_SPAWN_FAILED};
      step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                            "spawn failure", info);
      if (!timeout_first) timeout();
      step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
      step.FinalizeOomStatus();
      // Keep the pre-OOM aggregation: last non-success status and the reason
      // accompanying the largest exit code. OOM must not rank these failures.
      EXPECT_EQ(
          step.final_termination_status.final_status_on_termination,
          timeout_first ? StepStatus::Failed : StepStatus::ExceedTimeLimit);
      EXPECT_EQ(step.final_termination_status.max_exit_code,
                ExitCode::EC_EXCEED_TIME_LIMIT);
      EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
                "time limit");
    }
  }
}

TEST_F(OomTerminationTest, StartupFailureWithoutNaturalExitIsNotOom) {
  StepInstance step(spec_);
  InitCounter(step);
  Oom();
  TaskFinalInfo info{.cause = TaskFinalizeCause::TASK_SPAWN_FAILED};
  step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                        "spawn failure", info);
  step.FinalizeOomStatus();
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Failed);
  EXPECT_EQ(step.final_termination_status.max_exit_code,
            ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
            "spawn failure");
}

TEST_F(OomTerminationTest, CallocKeepsExistingCompletionSemantics) {
  spec_.set_type(crane::grpc::Interactive);
  spec_.mutable_interactive_meta()->set_interactive_type(crane::grpc::Calloc);
  StepInstance step(spec_);
  InitCounter(step);
  Oom();
  step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
  step.FinalizeOomStatus();
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Completed);
}

TEST_F(OomTerminationTest, OldKernelNotificationHandlesShellExitZero) {
  for (const auto& [ancestor, later_local_oom] :
       {std::pair{false, false}, std::pair{true, false},
        std::pair{true, true}}) {
    for (bool primary : {false, true}) {
      spec_.set_step_type(primary ? crane::grpc::PRIMARY : crane::grpc::COMMON);
      spec_.set_type(primary ? crane::grpc::Batch : crane::grpc::Interactive);
      spec_.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
      StepInstance step(spec_);
      for (const auto& path : {job_, cg_}) {
        Write(path / "memory.oom_control", "oom_kill_disable 0\nunder_oom 0\n");
        Write(path / "cgroup.event_control", "");
      }
      ASSERT_TRUE(step.oom_monitor.Start(cg_, job_, false));
      auto notify = [&](const auto& path) {
        std::ifstream input(path / "cgroup.event_control");
        int fd = -1;
        input >> fd;
        ASSERT_GE(fd, 0);
        ASSERT_EQ(eventfd_write(fd, 1), 0);
      };
      notify(cg_);
      if (ancestor) notify(job_);
      if (later_local_oom) {
        EXPECT_TRUE(step.oom_monitor.Sample().workload.empty());
        notify(cg_);
      }
      step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
      step.FinalizeOomStatus();
      EXPECT_EQ(step.final_termination_status.final_status_on_termination,
                !ancestor || later_local_oom || primary
                    ? StepStatus::OutOfMemory
                    : StepStatus::Completed);
      EXPECT_EQ(step.final_termination_status.max_exit_code, 0);
      EXPECT_FALSE(
          step.final_termination_status.final_reason_on_termination.empty());
      if (ancestor && !later_local_oom)
        EXPECT_NE(
            step.final_termination_status.final_reason_on_termination.find(
                "victim step is unknown"),
            std::string::npos);
    }
  }
}

}  // namespace

namespace {

TEST(StepTermination, CancelBeforeMpiRuntimeIsCreatedHasNoProcessExitCode) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Interactive);
  auto* meta = spec.mutable_interactive_meta();
  meta->set_interactive_type(crane::grpc::Crun);
  for (const auto* protocol : {"pmi2", "pmix", ""}) {
    SCOPED_TRACE(protocol);
    meta->set_mpi(protocol);
    StepInstance step(spec);
    ASSERT_FALSE(step.mpi_runtime);
    const auto result =
        TerminationBeforeLaunch_(step, TaskFinalizeCause::CANCELLED_BY_USER);
    EXPECT_EQ(result.final_status_on_termination, StepStatus::Cancelled);
    EXPECT_EQ(result.max_exit_code,
              meta->mpi().empty() ? 0U : ExitCode::EC_TERMINATED);
  }
}

// Use the real StepInstance termination state with a controllable clock. This
// catches premature SIGKILL, renewed grace periods and loss of timeout causes.
TEST(StepTermination, BatchAndInteractiveShareGracePeriodAndPreserveCause) {
  for (bool interactive : {false, true}) {
    for (auto cause :
         {TaskFinalizeCause::CANCELLED_BY_USER, TaskFinalizeCause::TIMEOUT,
          TaskFinalizeCause::DEADLINE, TaskFinalizeCause::MPI_FAILURE}) {
      SCOPED_TRACE(static_cast<int>(cause));
      ASSERT_TRUE(UsesKillWait_(cause));
      SCOPED_TRACE(interactive);
      StepToSupv spec;
      spec.set_type(interactive ? crane::grpc::Interactive
                                : crane::grpc::Batch);
      if (interactive)
        spec.mutable_interactive_meta()->set_interactive_type(
            crane::grpc::Crun);
      StepInstance step(spec);
      auto task = std::make_unique<ResidualTask>(&step, 0);
      auto& process = *task;
      step.AddTaskInstance(0, std::move(task));
      const auto start = std::chrono::steady_clock::now();

      ASSERT_TRUE(step.BeginTermination(cause, 30, start));
      EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
      EXPECT_EQ(process.GetFinalInfo()->cause, cause);
      step.CheckTermination(start + 29999ms);
      EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));

      // Neither a retry nor a different terminating cause extends the wait
      // or changes the reason already being acted on.
      EXPECT_FALSE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER,
                                         60, start + 29s));
      EXPECT_FALSE(
          step.BeginTermination(TaskFinalizeCause::TIMEOUT, 60, start + 29s));
      EXPECT_EQ(process.GetFinalInfo()->cause, cause);
      step.CheckTermination(start + 30s);
      step.CheckTermination(start + 90s);
      EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
      EXPECT_EQ(process.GetFinalInfo()->cause, cause);
    }
  }
}

TEST(StepTermination, SkipsExitedTasksAndOnlyEscalatesRemainingProcesses) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  StepInstance step(spec);
  auto first = std::make_unique<ResidualTask>(&step, 0);
  auto second = std::make_unique<ResidualTask>(&step, 1);
  auto already_exited = std::make_unique<ResidualTask>(&step, 2);
  auto& a = *first;
  auto& b = *second;
  auto& finished = *already_exited;
  finished.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 7};
  step.AddTaskInstance(0, std::move(first));
  step.AddTaskInstance(1, std::move(second));
  step.AddTaskInstance(2, std::move(already_exited));
  const auto start = std::chrono::steady_clock::now();

  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 10, start));
  a.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 0};
  step.CheckTermination(start + 10s);
  EXPECT_EQ(a.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  EXPECT_EQ(a.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
  EXPECT_EQ(b.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
  EXPECT_TRUE(finished.signals.empty());
  EXPECT_EQ(finished.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
  EXPECT_EQ(finished.GetFinalInfo()->raw_exit->value, 7);
}

TEST(StepTermination, SuccessfulEarlyExitCancelsEscalation) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(
      step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 30, start));
  process.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 0};
  step.CheckTermination(start + 1s);
  step.CheckTermination(start + 30s);
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  EXPECT_EQ(process.GetFinalInfo()->cause,
            TaskFinalizeCause::CANCELLED_BY_USER);
  // Cleanup may remove tasks before any further timer callback.
  step.RemoveTaskInstance(0);
  step.CheckTermination(start + 60s);
}

TEST(StepTermination, MinimumGraceAndSignalFailureStillReachSigkill) {
  for (uint32_t seconds : {0U, 4U, 5U, 60U}) {
    SCOPED_TRACE(seconds);
    StepToSupv spec;
    StepInstance step(spec);
    auto task = std::make_unique<ResidualTask>(&step, 0);
    auto& process = *task;
    process.result = CraneErrCode::ERR_GENERIC_FAILURE;
    step.AddTaskInstance(0, std::move(task));
    const auto start = std::chrono::steady_clock::now();
    const auto wait = seconds < 5 ? 5s : std::chrono::seconds(seconds);
    ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER,
                                      seconds, start));
    step.CheckTermination(start + wait - 1ms);
    EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
    process.result = CraneErrCode::SUCCESS;
    step.CheckTermination(start + wait);
    EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
  }
}

class NonProcessTerminationTask : public ResidualTask {
 public:
  using ResidualTask::ResidualTask;
  std::optional<TaskExecId> GetExecId() const override { return exec_id; }
  std::optional<TaskExecId> exec_id;
};

class LingeringTerminationTask : public ResidualTask {
 public:
  using ResidualTask::ResidualTask;
  bool HasLiveProcesses() const override {
    return ResidualTask::HasLiveProcesses() || lingering_process;
  }

  bool lingering_process{false};
};

TEST(StepTermination, MainExitDoesNotShortenGraceForLingeringProcesses) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  StepInstance step(spec);
  auto task = std::make_unique<LingeringTerminationTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();

  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 30, start));
  process.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 0};
  process.lingering_process = true;

  step.CheckTermination(start + 29s);
  EXPECT_TRUE(step.IsWaitingForTermination());
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  step.CheckTermination(start + 30s);
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
}

TEST(StepTermination, EmptyAllocationDoesNotNeedSignalsOrGrace) {
  StepToSupv spec;
  StepInstance step(spec);
  auto task = std::make_unique<NonProcessTerminationTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 30, start));
  step.CheckTermination(start + 60s);
  EXPECT_TRUE(process.signals.empty());
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(process.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
}

TEST(StepTermination,
     PendingRegistrationPreservesFirstCauseAndStartsGraceOnAck) {
  StepToSupv spec;
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(step.RequestTermination(TaskFinalizeCause::TIMEOUT),
            TaskFinalizeCause::TIMEOUT);
  EXPECT_TRUE(step.IsTerminating());
  EXPECT_FALSE(step.HasStartedTermination());
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(step.RequestTermination(TaskFinalizeCause::CANCELLED_BY_USER),
            TaskFinalizeCause::TIMEOUT);
  step.CheckTermination(start + 30s);
  EXPECT_TRUE(process.signals.empty());
  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 5,
                                    start + 30s));
  EXPECT_EQ(process.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
  step.CheckTermination(start + 34999ms);
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  step.CheckTermination(start + 35s);
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
}

TEST(StepTermination, RetriesFailedSigkillWithoutRenewingGrace) {
  StepToSupv spec;
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 5, start));
  process.result = CraneErrCode::ERR_GENERIC_FAILURE;
  step.CheckTermination(start + 5s);
  EXPECT_TRUE(step.IsWaitingForTermination());
  EXPECT_FALSE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 30,
                                     start + 5100ms));
  process.result = CraneErrCode::SUCCESS;
  step.CheckTermination(start + 5200ms);
  step.CheckTermination(start + 5400ms);
  EXPECT_EQ(process.signals,
            (std::vector<int>{SIGCONT, SIGTERM, SIGKILL, SIGKILL}));
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(process.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
}

}  // namespace

class SuspendTimerTest : public ::testing::Test {
 protected:
  class CaptureStatusService final : public crane::grpc::Craned::Service {
   public:
    struct Report {
      crane::grpc::JobStatus status{crane::grpc::Invalid};
      crane::grpc::JobStatus final_status{crane::grpc::Invalid};
      uint32_t exit_code{0};
    };

    grpc::Status StepStatusChange(
        grpc::ServerContext*,
        const crane::grpc::StepStatusChangeRequest* request,
        crane::grpc::StepStatusChangeReply* reply) override {
      {
        std::lock_guard<std::mutex> lk(mu_);
        reports_.push_back({.status = request->new_status(),
                            .final_status = request->final_status(),
                            .exit_code = request->exit_code()});
      }
      cv_.notify_all();
      reply->set_ok(true);
      return grpc::Status::OK;
    }

    bool WaitForCompleting(std::chrono::milliseconds timeout, Report* out) {
      std::unique_lock<std::mutex> lk(mu_);
      return cv_.wait_for(lk, timeout, [&] {
        for (const auto& r : reports_) {
          if (r.status == crane::grpc::JobStatus::Completing) {
            *out = r;
            return true;
          }
        }
        return false;
      });
    }

    bool WaitForStatusCount(size_t count, std::chrono::milliseconds timeout,
                            std::vector<Report>* out) {
      std::unique_lock<std::mutex> lk(mu_);
      const bool ok =
          cv_.wait_for(lk, timeout, [&] { return reports_.size() >= count; });
      *out = reports_;
      return ok;
    }

    void Clear() {
      std::lock_guard<std::mutex> lk(mu_);
      reports_.clear();
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    std::vector<Report> reports_;
  };

  struct TerminationObs {
    std::mutex mu;
    std::condition_variable cv;
    bool fired{false};
    int sigterm_count{0};
    TaskFinalizeCause cause{TaskFinalizeCause::NORMAL};
    absl::Time observed_at{absl::InfinitePast()};
  };

  class ObservingTask final : public ResidualTask {
   public:
    ObservingTask(StepInstance* step, TerminationObs* obs)
        : ResidualTask(step, 0), obs_(obs) {}
    CraneErrCode Kill(int sig) override {
      if (sig == SIGTERM) {
        std::lock_guard<std::mutex> lk(obs_->mu);
        ++obs_->sigterm_count;
        if (!obs_->fired) {
          obs_->fired = true;
          obs_->cause = GetFinalInfo()->cause;
          obs_->observed_at = absl::Now();
        }
        obs_->cv.notify_all();
      }
      return ResidualTask::Kill(sig);
    }

   private:
    TerminationObs* obs_;
  };

  void SetUp() override {
    old_spec_ = g_config.StepSpec;
    old_hooks_ = g_config.JobLifecycleHook;
    old_cg_ver_ = Common::CgroupManager::GetCgroupVersion();
    old_initially_suspended_ = g_config.InitiallySuspended;
    old_craned_client_ = std::move(g_craned_client);
    g_craned_client = std::make_unique<CranedClient>();

    g_config.JobLifecycleHook.Epilogs.clear();
    g_config.StepSpec.Clear();
    g_config.StepSpec.set_type(crane::grpc::Batch);
    g_config.StepSpec.set_step_type(crane::grpc::PRIMARY);
    g_config.StepSpec.mutable_start_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()));
    g_config.StepSpec.mutable_time_limit()->set_seconds(1000);
    g_config.StepSpec.mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()) + 900);
    manager_ = std::make_unique<TaskManager>();
    manager_->m_step_.GotNewStatus(StepStatus::Starting);
    manager_->m_step_.GotNewStatus(StepStatus::Running);
  }
  void TearDown() override {
    ShutdownAndResetManager();
    if (g_craned_client) g_craned_client->Shutdown();
    g_craned_client = std::move(old_craned_client_);
    if (status_server_) {
      status_server_->Shutdown();
      status_server_.reset();
    }
    g_config.InitiallySuspended = old_initially_suspended_;
    Common::CgroupManager::SetCgroupVersion(old_cg_ver_);
    g_config.StepSpec = old_spec_;
    g_config.JobLifecycleHook = old_hooks_;
    for (const auto& dir : temp_dirs_) {
      std::error_code ec;
      std::filesystem::remove_all(dir, ec);
    }
    temp_dirs_.clear();
  }
  void ShutdownAndResetManager() {
    if (manager_) {
      manager_->Shutdown();
      manager_.reset();
    }
  }
  std::filesystem::path CreateTempDir(std::string_view prefix) {
    std::string pattern = fmt::format("/tmp/{}-XXXXXX", prefix);
    EXPECT_NE(mkdtemp(pattern.data()), nullptr);
    std::filesystem::path dir(pattern);
    temp_dirs_.push_back(dir);
    return dir;
  }
  void ResetCranedClient(const std::string& endpoint = {}) {
    if (g_craned_client) {
      g_craned_client->Shutdown();
      g_craned_client.reset();
    }
    g_craned_client = std::make_unique<CranedClient>();
    if (!endpoint.empty()) {
      g_craned_client->InitChannelAndStub(endpoint);
    }
  }
  std::string StartStatusCaptureServer(const std::filesystem::path& dir) {
    const std::string endpoint = "unix:" + (dir / "craned.sock").string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&status_service_);
    status_server_ = builder.BuildAndStart();
    EXPECT_NE(status_server_, nullptr);
    ResetCranedClient(endpoint);
    return endpoint;
  }
  static void ConfigureCallocStepSpec(
      int64_t start_sec, int64_t time_limit_sec,
      std::optional<int64_t> deadline_sec = std::nullopt) {
    g_config.StepSpec.Clear();
    g_config.StepSpec.set_type(crane::grpc::Interactive);
    g_config.StepSpec.set_step_type(crane::grpc::PRIMARY);
    g_config.StepSpec.mutable_interactive_meta()->set_interactive_type(
        crane::grpc::Calloc);
    g_config.StepSpec.set_uid(::geteuid());
    g_config.StepSpec.add_gids(::getegid());
    (*g_config.StepSpec.mutable_task_res_map())[0];
    g_config.StepSpec.add_nodelist(g_config.CranedIdOfThisNode);
    g_config.StepSpec.add_task_node_list(0);
    g_config.StepSpec.mutable_start_time()->set_seconds(start_sec);
    g_config.StepSpec.mutable_time_limit()->set_seconds(time_limit_sec);
    if (deadline_sec.has_value()) {
      g_config.StepSpec.mutable_deadline_time()->set_seconds(*deadline_sec);
    }
  }
  void AttachObservingTask(TerminationObs* obs) {
    Step().AddTaskInstance(0, std::make_unique<ObservingTask>(&Step(), obs));
  }
  void Change(std::optional<int64_t> limit, std::optional<int64_t> deadline) {
    auto future = manager_->ChangeStepTimeConstraintAsync(limit, deadline);
    ASSERT_EQ(future.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(future.get(), CraneErrCode::SUCCESS);
  }
  CraneErrCode Suspend() {
    auto future = manager_->SetStepSuspendedAsync(/*suspended=*/true);
    const auto st = future.wait_for(2s);
    EXPECT_EQ(st, std::future_status::ready);
    return st == std::future_status::ready ? future.get()
                                           : CraneErrCode::ERR_RPC_FAILURE;
  }
  CraneErrCode Resume() {
    auto future = manager_->SetStepSuspendedAsync(/*suspended=*/false);
    const auto st = future.wait_for(2s);
    EXPECT_EQ(st, std::future_status::ready);
    return st == std::future_status::ready ? future.get()
                                           : CraneErrCode::ERR_RPC_FAILURE;
  }
  bool IsSuspended() const { return manager_->m_freeze_.IsSuspended(); }
  void StartActiveClock(std::chrono::steady_clock::time_point tp =
                            std::chrono::steady_clock::now()) {
    manager_->m_execution_started_ = true;
    manager_->m_time_.StartAt(tp);
  }
  std::pair<std::future_status, CraneErrCode> ApplyWithStaleLoopClock(
      std::optional<int64_t> limit, std::optional<int64_t> deadline) {
    // Stall the libuv event-loop thread itself before re-arming the timer so
    // the cached uv_now() clock is guaranteed stale unless AddTerminationTimer_
    // calls m_uvw_loop_->update().
    TaskManager::StepControlQueueElem elem{
        .kind = TaskManager::StepControlQueueElem::Kind::kChangeTimeConstraint,
        .time_limit = limit,
        .deadline_time = deadline,
    };
    auto fut = elem.ok_prom.get_future();
    {
      std::lock_guard<std::mutex> lk(manager_->m_control_.mtx);
      manager_->m_control_.queue.push_back(std::move(elem));
    }

    auto stall = manager_->m_uvw_loop_->resource<uvw::async_handle>();
    stall->on<uvw::async_event>(
        [mgr = manager_.get()](const uvw::async_event&,
                               uvw::async_handle& handle) {
          std::this_thread::sleep_for(200ms);
          mgr->EvCleanStepControlQueueCb_();
          handle.close();
        });
    stall->send();

    const auto wait_res = fut.wait_for(3s);
    const CraneErrCode code = wait_res == std::future_status::ready
                                  ? fut.get()
                                  : CraneErrCode::ERR_RPC_FAILURE;
    return {wait_res, code};
  }
  std::future<CraneErrCode> EnqueueRawResumeWithRpcDeadline(
      std::chrono::system_clock::time_point rpc_deadline, bool notify_loop) {
    TaskManager::StepControlQueueElem elem{
        .kind = TaskManager::StepControlQueueElem::Kind::kResume,
        .rpc_deadline = rpc_deadline,
    };
    auto fut = elem.ok_prom.get_future();
    {
      std::lock_guard<std::mutex> lk(manager_->m_control_.mtx);
      manager_->m_control_.queue.push_back(std::move(elem));
      if (notify_loop) {
        manager_->m_control_.async_handle->send();
      }
    }
    return fut;
  }
  std::future<CraneErrCode> EnqueueRawChangeTimeConstraint(
      std::optional<int64_t> limit, std::optional<int64_t> deadline,
      bool notify_loop) {
    TaskManager::StepControlQueueElem elem{
        .kind = TaskManager::StepControlQueueElem::Kind::kChangeTimeConstraint,
        .time_limit = limit,
        .deadline_time = deadline,
    };
    auto fut = elem.ok_prom.get_future();
    {
      std::lock_guard<std::mutex> lk(manager_->m_control_.mtx);
      manager_->m_control_.queue.push_back(std::move(elem));
      if (notify_loop) {
        manager_->m_control_.async_handle->send();
      }
    }
    return fut;
  }
  std::optional<absl::Duration> TimeLimitRemainingAt(
      std::chrono::steady_clock::time_point tp =
          std::chrono::steady_clock::now()) const {
    return manager_->TimeLimitRemainingAt_(tp);
  }
  std::optional<absl::Duration> PausedTimeLimitRemaining() const {
    return manager_->m_freeze_.IsSuspended()
               ? manager_->TimeLimitRemainingAt_(
                     std::chrono::steady_clock::now())
               : std::nullopt;
  }
  void AcknowledgeTerminateInConfiguringAndStopLoop(TaskFinalizeCause cause) {
    ASSERT_EQ(manager_->GetStepStatus(), StepStatus::Configuring);
    manager_->TerminateStepAsync(cause);
    manager_->Shutdown();
    manager_->Wait();
  }
  CraneErrCode RunExecuteStepCbOnStoppedLoop() {
    TaskManager::ExecuteStepElem elem;
    auto fut = elem.ok_prom.get_future();
    manager_->m_grpc_execute_step_queue_.enqueue(std::move(elem));
    manager_->m_control_.termination_requested.store(false,
                                                     std::memory_order_release);
    manager_->EvGrpcExecuteStepCb_();
    return fut.get();
  }
  bool HasTimer() const {
    return manager_->m_step_.termination_timer != nullptr;
  }
  bool HasActiveClock() const {
    return manager_->m_time_.active_since.has_value();
  }
  void DrainStoppedLoopHandles() {
    if (manager_ && manager_->m_uvw_loop_->alive()) {
      manager_->m_uvw_loop_->walk([](auto&& h) { h.close(); });
      manager_->m_uvw_loop_->run();
    }
  }
  const StepToSupv& Spec() const { return manager_->m_step_.GetStep(); }
  StepInstance& Step() { return manager_->m_step_; }

  std::unique_ptr<TaskManager> manager_;
  CaptureStatusService status_service_;
  std::unique_ptr<grpc::Server> status_server_;
  std::vector<std::filesystem::path> temp_dirs_;
  StepToSupv old_spec_;
  decltype(g_config.JobLifecycleHook) old_hooks_;
  Common::CgConstant::CgroupVersion old_cg_ver_{
      Common::CgConstant::CgroupVersion::CGROUP_V2};
  bool old_initially_suspended_{false};
  std::unique_ptr<CranedClient> old_craned_client_;
};

TEST_F(SuspendTimerTest,
       SuspendStepPausesTimeLimitKeepsDeadlineAndResumeRestoresTimers) {
  const auto deadline = Spec().deadline_time().seconds();
  Change(1000, deadline);
  EXPECT_TRUE(HasTimer());
  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(IsSuspended());
  // Deadline B: absolute wall-clock Deadline remains armed while suspended.
  EXPECT_TRUE(HasTimer());

  // Clearing Deadline while suspended leaves no active timer because monotonic
  // TimeLimit is paused.
  Change(500, kJobMaxTimeStampSec);
  EXPECT_FALSE(HasTimer());
  EXPECT_EQ(Spec().time_limit().seconds(), 500);
  EXPECT_FALSE(Spec().has_deadline_time());

  // Re-adding Deadline while suspended immediately re-arms the Deadline timer.
  Change(std::nullopt, deadline - 100);
  EXPECT_TRUE(HasTimer());
  EXPECT_EQ(Spec().deadline_time().seconds(), deadline - 100);

  ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(IsSuspended());
  EXPECT_TRUE(HasTimer());

  // Duplicate ResumeStep is idempotent.
  ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(IsSuspended());
  EXPECT_TRUE(HasTimer());
}

TEST_F(SuspendTimerTest, TerminatingStepRejectsSuspendStep) {
  Step().RequestTermination(TaskFinalizeCause::TIMEOUT);
  Step().MarkTerminationIntent();
  EXPECT_EQ(Suspend(), CraneErrCode::ERR_INVALID_PARAM);
  EXPECT_FALSE(IsSuspended());
}

TEST_F(SuspendTimerTest,
       StartingSuspendedStepAcceptsConstraintEditAndLaunchesSuspended) {
  ShutdownAndResetManager();
  const int64_t now_sec = absl::ToUnixSeconds(absl::Now());
  ConfigureCallocStepSpec(now_sec, 1000, now_sec + 900);

  manager_ = std::make_unique<TaskManager>();
  Step().GotNewStatus(StepStatus::Starting);
  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(IsSuspended());
  // Must ACK immediately instead of re-enqueuing while Starting + suspended.
  Change(600, Spec().deadline_time().seconds() - 50);
  EXPECT_EQ(Spec().time_limit().seconds(), 600);
  EXPECT_FALSE(HasTimer());

  // ExecuteStep transitions directly to Running + suspended (no Starting hold)
  // and arms wall-clock Deadline while keeping TimeLimit paused.
  auto exec_fut = manager_->ExecuteStepAsync();
  ASSERT_EQ(exec_fut.wait_for(2s), std::future_status::ready);
  EXPECT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);

  EXPECT_EQ(manager_->GetStepStatus(), StepStatus::Running);
  EXPECT_TRUE(IsSuspended());
  EXPECT_TRUE(HasTimer());

  ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(IsSuspended());
  EXPECT_TRUE(HasTimer());
}

TEST_F(SuspendTimerTest,
       FailedThawKeepsStepSuspendedAndSuspendedDeadlineTerminatesStep) {
  TerminationObs obs;
  absl::Cleanup stop_mgr = [&] { ShutdownAndResetManager(); };

  Common::CgroupManager::SetCgroupVersion(
      Common::CgConstant::CgroupVersion::CGROUP_V2);
  const auto cg_dir = CreateTempDir("crane-susp-deadline");

  {
    std::ofstream(cg_dir / "cgroup.freeze") << "0\n";
    std::ofstream(cg_dir / "cgroup.events") << "populated 1\nfrozen 1\n";
  }

  AttachObservingTask(&obs);
  Step().step_user_cg =
      std::make_unique<Common::CgroupV2>(cg_dir.string(), nullptr, 0);

  Change(1000, kJobMaxTimeStampSec);
  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(IsSuspended());
  EXPECT_FALSE(HasTimer());

  // When cgroup.events stays frozen 1 across thaw, Resume fails with
  // ERR_CGROUP and preserves suspended state.
  const int64_t far_dl = absl::ToUnixSeconds(absl::Now()) + 600;
  Change(std::nullopt, far_dl);
  EXPECT_EQ(Resume(), CraneErrCode::ERR_CGROUP);
  EXPECT_TRUE(IsSuspended());
  EXPECT_TRUE(HasTimer());
  EXPECT_EQ(Spec().deadline_time().seconds(), far_dl);

  // Reset cgroup.freeze back to "1" so we strictly verify that Deadline B's
  // teardown thaw (rather than the earlier failed ResumeStep write) clears it.
  {
    std::ofstream(cg_dir / "cgroup.freeze", std::ios::trunc) << "1\n";
    std::ofstream(cg_dir / "cgroup.events", std::ios::trunc)
        << "populated 1\nfrozen 0\n";
  }
  Change(std::nullopt, absl::ToUnixSeconds(absl::Now()) + 2);
  EXPECT_TRUE(HasTimer());

  std::unique_lock lk(obs.mu);
  ASSERT_TRUE(obs.cv.wait_for(lk, 4s, [&] { return obs.fired; }));
  EXPECT_EQ(obs.cause, TaskFinalizeCause::DEADLINE);
  lk.unlock();

  std::string freeze_val;
  std::ifstream(cg_dir / "cgroup.freeze") >> freeze_val;
  EXPECT_EQ(freeze_val, "0");
}

TEST_F(SuspendTimerTest,
       RunningAndSuspendedCallocStepsCompleteGracefulTermination) {
  const auto dir = CreateTempDir("crane-calloc-term");
  const std::string endpoint = StartStatusCaptureServer(dir);

  enum class Mode { kSuspendedDeadline, kResumedTimeout, kUserCancel };
  for (Mode mode :
       {Mode::kSuspendedDeadline, Mode::kResumedTimeout, Mode::kUserCancel}) {
    SCOPED_TRACE(static_cast<int>(mode));
    ShutdownAndResetManager();
    ResetCranedClient(endpoint);
    status_service_.Clear();

    const int64_t now_sec = absl::ToUnixSeconds(absl::Now());
    ConfigureCallocStepSpec(now_sec, mode == Mode::kResumedTimeout ? 1 : 600,
                            mode == Mode::kSuspendedDeadline
                                ? std::optional<int64_t>(now_sec + 1)
                                : std::nullopt);

    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);

    auto exec_fut = manager_->ExecuteStepAsync();
    ASSERT_EQ(exec_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);

    if (mode == Mode::kResumedTimeout) {
      ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
    } else if (mode == Mode::kUserCancel) {
      manager_->TerminateStepAsync(TaskFinalizeCause::CANCELLED_BY_USER);
    }

    CaptureStatusService::Report report;
    ASSERT_TRUE(status_service_.WaitForCompleting(3500ms, &report));
    if (mode == Mode::kSuspendedDeadline) {
      EXPECT_EQ(report.final_status, crane::grpc::JobStatus::Deadline);
      EXPECT_EQ(report.exit_code, ExitCode::EC_REACHED_DEADLINE);
    } else if (mode == Mode::kResumedTimeout) {
      EXPECT_EQ(report.final_status, crane::grpc::JobStatus::ExceedTimeLimit);
      EXPECT_EQ(report.exit_code, ExitCode::EC_EXCEED_TIME_LIMIT);
    } else {
      EXPECT_EQ(report.final_status, crane::grpc::JobStatus::Cancelled);
      EXPECT_EQ(report.exit_code, ExitCode::EC_TERMINATED);
    }
  }
}

TEST_F(SuspendTimerTest,
       MaxFiniteTimeLimitPreservesFullDurationWithoutOverflowAcrossLifecycle) {
  ShutdownAndResetManager();

  constexpr int64_t kMaxFiniteLimitSec = kJobMaxTimeLimitSec - 1;
  constexpr int64_t kFarFiniteDeadlineSec = kJobMaxTimeStampSec - 1;
  const int64_t start_sec = absl::ToUnixSeconds(absl::Now());
  ConfigureCallocStepSpec(start_sec, kMaxFiniteLimitSec);

  manager_ = std::make_unique<TaskManager>();
  Step().GotNewStatus(StepStatus::Starting);
  auto exec_fut = manager_->ExecuteStepAsync();
  ASSERT_EQ(exec_fut.wait_for(2s), std::future_status::ready);
  ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(Step().HasTerminationIntent());
  EXPECT_TRUE(HasTimer());
  ASSERT_TRUE(TimeLimitRemainingAt().has_value());
  EXPECT_GT(*TimeLimitRemainingAt(), absl::Seconds(kMaxFiniteLimitSec - 60));

  // Updating with kJobMaxTimeLimitSec - 1 and a finite year-9999 deadline
  // neither overflows steady_clock nor truncates the ~10,000-year time limit
  // below the ~7,973-year deadline.
  Change(kMaxFiniteLimitSec, kFarFiniteDeadlineSec);
  EXPECT_FALSE(Step().HasTerminationIntent());
  EXPECT_TRUE(HasTimer());
  ASSERT_TRUE(TimeLimitRemainingAt().has_value());
  EXPECT_GT(*TimeLimitRemainingAt(), absl::Seconds(kMaxFiniteLimitSec - 60));

  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(IsSuspended());
  ASSERT_TRUE(PausedTimeLimitRemaining().has_value());
  EXPECT_GT(*PausedTimeLimitRemaining(),
            absl::Seconds(kMaxFiniteLimitSec - 10));

  ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(IsSuspended());
  EXPECT_FALSE(Step().HasTerminationIntent());
  EXPECT_TRUE(HasTimer());
  ASSERT_TRUE(TimeLimitRemainingAt().has_value());
  EXPECT_GT(*TimeLimitRemainingAt(), absl::Seconds(kMaxFiniteLimitSec - 60));
}

TEST_F(SuspendTimerTest,
       PureActiveElapsedAccountingPreservesRuntimeAcrossReplayAndEdits) {
  // 1. Idempotent Resume on an already-running step must NOT reset active
  //    elapsed runtime (preventing unlimited runtime via repeated cresume).
  {
    ShutdownAndResetManager();
    ConfigureCallocStepSpec(absl::ToUnixSeconds(absl::Now()), 60);
    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    auto exec_fut = manager_->ExecuteStepAsync();
    ASSERT_EQ(exec_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);

    // Backdate active_since by 20s and issue redundant Resume while running.
    StartActiveClock(std::chrono::steady_clock::now() - 20s);
    ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
    ASSERT_TRUE(TimeLimitRemainingAt().has_value());
    EXPECT_LE(*TimeLimitRemainingAt(), absl::Seconds(41));
    EXPECT_GE(*TimeLimitRemainingAt(), absl::Seconds(38));
  }

  // 2. Infinite -> finite cchange subtracts active runtime already accrued
  //    while unlimited; finite -> infinite cancels TimeLimit and keeps
  //    Deadline.
  {
    ShutdownAndResetManager();
    const int64_t now_sec = absl::ToUnixSeconds(absl::Now());
    ConfigureCallocStepSpec(now_sec, kJobMaxTimeLimitSec, now_sec + 500);
    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    auto exec_fut = manager_->ExecuteStepAsync();
    ASSERT_EQ(exec_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(HasActiveClock());
    EXPECT_FALSE(TimeLimitRemainingAt().has_value());

    StartActiveClock(std::chrono::steady_clock::now() - 15s);
    Change(60, std::nullopt);
    ASSERT_TRUE(TimeLimitRemainingAt().has_value());
    EXPECT_LE(*TimeLimitRemainingAt(), absl::Seconds(46));
    EXPECT_GE(*TimeLimitRemainingAt(), absl::Seconds(43));

    Change(kJobMaxTimeLimitSec, std::nullopt);
    EXPECT_FALSE(TimeLimitRemainingAt().has_value());
    EXPECT_TRUE(HasTimer());  // Deadline still armed.
  }

  // 3. Shortening TimeLimit below active_elapsed while suspended preserves
  //    suspended state until Resume, then expires before thawing tasks.
  {
    TerminationObs obs;
    absl::Cleanup stop_mgr = [&] { ShutdownAndResetManager(); };
    ShutdownAndResetManager();
    g_config.StepSpec.mutable_time_limit()->set_seconds(300);
    g_config.StepSpec.clear_deadline_time();

    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);
    StartActiveClock(std::chrono::steady_clock::now() - 25s);

    ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(IsSuspended());

    Change(10, kJobMaxTimeStampSec);
    EXPECT_TRUE(IsSuspended());
    EXPECT_FALSE(Step().HasTerminationIntent());

    ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);

    std::unique_lock<std::mutex> lk(obs.mu);
    ASSERT_TRUE(obs.cv.wait_for(lk, 2s, [&] { return obs.fired; }));
    EXPECT_EQ(obs.cause, TaskFinalizeCause::TIMEOUT);
    lk.unlock();
    EXPECT_FALSE(IsSuspended());
  }
}

TEST_F(SuspendTimerTest, DelayedTeardownThawRetriesTerminationSignals) {
  TerminationObs sig_obs;
  absl::Cleanup stop_mgr = [&] { ShutdownAndResetManager(); };
  Common::CgroupManager::SetCgroupVersion(
      Common::CgConstant::CgroupVersion::CGROUP_V2);
  const auto v2_dir = CreateTempDir("crane-delayed-thaw");
  {
    std::ofstream(v2_dir / "cgroup.freeze") << "1\n";
    std::ofstream(v2_dir / "cgroup.events") << "populated 1\nfrozen 1\n";
  }

  AttachObservingTask(&sig_obs);
  Step().step_user_cg =
      std::make_unique<Common::CgroupV2>(v2_dir.string(), nullptr, 0);
  Change(1000, kJobMaxTimeStampSec);
  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(IsSuspended());

  manager_->TerminateStepAsync(TaskFinalizeCause::CANCELLED_BY_USER);
  {
    std::unique_lock<std::mutex> lk(sig_obs.mu);
    ASSERT_TRUE(sig_obs.cv.wait_for(
        lk, 2s, [&] { return sig_obs.sigterm_count >= 1; }));
  }
  {
    std::ofstream(v2_dir / "cgroup.events", std::ios::trunc)
        << "populated 1\nfrozen 0\n";
  }
  {
    std::unique_lock<std::mutex> lk(sig_obs.mu);
    ASSERT_TRUE(sig_obs.cv.wait_for(
        lk, 2s, [&] { return sig_obs.sigterm_count >= 2; }));
  }
}

TEST_F(SuspendTimerTest, PreLaunchConstraintEditResumeAndFirstCausePrecedence) {
  const auto dir = CreateTempDir("crane-prelaunch-tc");
  const std::string endpoint = StartStatusCaptureServer(dir);

  auto reset_calloc_spec = [&](int64_t start_sec, int64_t time_limit_sec) {
    ShutdownAndResetManager();
    ResetCranedClient(endpoint);
    status_service_.Clear();
    ConfigureCallocStepSpec(start_sec, time_limit_sec);
  };

  // 1. Unsuspended Starting step ACKs ChangeStepTimeConstraint immediately and
  //    enforces the updated active time limit on ExecuteStep.
  const int64_t now_sec = absl::ToUnixSeconds(absl::Now());
  reset_calloc_spec(now_sec - 5, 300);
  manager_ = std::make_unique<TaskManager>();
  Step().GotNewStatus(StepStatus::Starting);
  EXPECT_FALSE(IsSuspended());
  Change(1, kJobMaxTimeStampSec);
  EXPECT_EQ(Spec().time_limit().seconds(), 1);

  auto exec1 = manager_->ExecuteStepAsync();
  ASSERT_EQ(exec1.wait_for(2s), std::future_status::ready);
  EXPECT_EQ(exec1.get(), CraneErrCode::SUCCESS);
  CaptureStatusService::Report rep1;
  ASSERT_TRUE(status_service_.WaitForCompleting(2500ms, &rep1));
  EXPECT_EQ(rep1.final_status, crane::grpc::JobStatus::ExceedTimeLimit);
  EXPECT_EQ(rep1.exit_code, ExitCode::EC_EXCEED_TIME_LIMIT);

  // 2. Starting -> Suspend -> Resume -> ExecuteStep uses current suspension
  //    state (not stale InitiallySuspended) and enforces updated deadline.
  reset_calloc_spec(now_sec, 300);
  g_config.InitiallySuspended = true;
  {
    absl::Cleanup restore_init = [&] { g_config.InitiallySuspended = false; };
    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    ASSERT_TRUE(IsSuspended());
    ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
    EXPECT_FALSE(IsSuspended());
    Change(1, kJobMaxTimeStampSec);
  }
  auto exec2 = manager_->ExecuteStepAsync();
  ASSERT_EQ(exec2.wait_for(2s), std::future_status::ready);
  EXPECT_EQ(exec2.get(), CraneErrCode::SUCCESS);
  CaptureStatusService::Report rep2;
  ASSERT_TRUE(status_service_.WaitForCompleting(2500ms, &rep2));
  EXPECT_EQ(rep2.final_status, crane::grpc::JobStatus::ExceedTimeLimit);
  EXPECT_EQ(rep2.exit_code, ExitCode::EC_EXCEED_TIME_LIMIT);

  // 3. Pre-launch expiry consults LatchGracefulTerminationCause_() so an
  //    earlier acknowledged CANCELLED_BY_USER wins over timeout or deadline.
  for (bool suspended_deadline_expiry : {false, true}) {
    const int64_t prep_now = absl::ToUnixSeconds(absl::Now());
    reset_calloc_spec(prep_now - 20, 300);
    g_config.InitiallySuspended = suspended_deadline_expiry;
    absl::Cleanup restore_init = [&] { g_config.InitiallySuspended = false; };
    manager_ = std::make_unique<TaskManager>();
    if (suspended_deadline_expiry) {
      Change(std::nullopt, prep_now - 5);
    } else {
      Change(0, kJobMaxTimeStampSec);
    }
    AcknowledgeTerminateInConfiguringAndStopLoop(
        TaskFinalizeCause::CANCELLED_BY_USER);
    Step().GotNewStatus(StepStatus::Starting);
    EXPECT_EQ(RunExecuteStepCbOnStoppedLoop(), CraneErrCode::SUCCESS);
    CaptureStatusService::Report rep4;
    ASSERT_TRUE(status_service_.WaitForCompleting(2500ms, &rep4));
    EXPECT_EQ(rep4.final_status, crane::grpc::JobStatus::Cancelled);
    EXPECT_EQ(rep4.exit_code, ExitCode::EC_TERMINATED);
    DrainStoppedLoopHandles();
  }
}

TEST_F(
    SuspendTimerTest,
    UnifiedControlQueueDropsExpiredResumeAndBoundsSubtreeThawAndRestoresSighupTimers) {
  struct SignalRecord {
    std::mutex mu;
    std::condition_variable cv;
    std::vector<int> sigs;
  } rec;
  class StubbornCrunTask final : public ResidualTask {
   public:
    StubbornCrunTask(StepInstance* step, SignalRecord* r)
        : ResidualTask(step, 0), r_(r) {}
    CraneErrCode Kill(int sig) override {
      {
        std::lock_guard<std::mutex> lk(r_->mu);
        r_->sigs.push_back(sig);
      }
      r_->cv.notify_all();
      return CraneErrCode::SUCCESS;
    }

   private:
    SignalRecord* r_;
  };

  absl::Cleanup stop_mgr = [&] { ShutdownAndResetManager(); };
  const auto cg_dir = CreateTempDir("crane-ctrl-queue");

  // 1. A timed-out Resume queued ahead of a live ChangeStepTimeConstraint
  //    in the unified FIFO queue is dropped with ERR_RPC_FAILURE so it cannot
  //    thaw the step ahead of the newer time-limit edit.
  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  ASSERT_TRUE(IsSuspended());
  auto stale_resume_fut = EnqueueRawResumeWithRpcDeadline(
      std::chrono::system_clock::now() - 10ms, /*notify_loop=*/false);
  auto live_change_fut = EnqueueRawChangeTimeConstraint(
      /*limit=*/120, /*deadline=*/kJobMaxTimeStampSec, /*notify_loop=*/true);
  ASSERT_EQ(stale_resume_fut.wait_for(2s), std::future_status::ready);
  ASSERT_EQ(live_change_fut.wait_for(2s), std::future_status::ready);
  EXPECT_EQ(stale_resume_fut.get(), CraneErrCode::ERR_RPC_FAILURE);
  EXPECT_EQ(live_change_fut.get(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(IsSuspended());
  EXPECT_EQ(Spec().time_limit().seconds(), 120);

  // 2. Single-pass descendant thaw across a large subtree completes quickly
  //    while propagating missing/unwritable child freeze errors.
  Common::CgroupManager::SetCgroupVersion(
      Common::CgConstant::CgroupVersion::CGROUP_V2);
  {
    std::ofstream(cg_dir / "cgroup.freeze") << "1\n";
    std::ofstream(cg_dir / "cgroup.events") << "populated 1\nfrozen 0\n";
  }
  std::vector<std::filesystem::path> child_dirs;
  for (int idx = 0; idx < 64; ++idx) {
    const auto child_dir = cg_dir / fmt::format("nested_{}", idx);
    std::filesystem::create_directories(child_dir);
    std::ofstream(child_dir / "cgroup.freeze") << "1\n";
    std::ofstream(child_dir / "cgroup.events") << "populated 1\nfrozen 0\n";
    child_dirs.push_back(child_dir);
  }
  const auto missing_freeze_child = cg_dir / "nested_missing";
  std::filesystem::create_directories(missing_freeze_child);
  Step().step_user_cg =
      std::make_unique<Common::CgroupV2>(cg_dir.string(), nullptr, 0);
  const auto before_resume_steady = std::chrono::steady_clock::now();
  EXPECT_EQ(Resume(), CraneErrCode::ERR_CGROUP);
  const auto after_resume_steady = std::chrono::steady_clock::now();
  EXPECT_LT(after_resume_steady - before_resume_steady, 1500ms);
  EXPECT_TRUE(IsSuspended());
  // Parent remains frozen while descendant thaw fails so running tasks are
  // never released with paused timers.
  {
    std::string parent_val;
    std::ifstream(cg_dir / "cgroup.freeze") >> parent_val;
    EXPECT_EQ(parent_val, "1");
  }
  std::ofstream(missing_freeze_child / "cgroup.freeze") << "1\n";
  ASSERT_EQ(Resume(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(IsSuspended());
  EXPECT_TRUE(HasTimer());
  {
    std::string parent_val;
    std::ifstream(cg_dir / "cgroup.freeze") >> parent_val;
    EXPECT_EQ(parent_val, "0");
  }

  // 3. CFORED_DISCONNECTED on a suspended crun step thaws the workload,
  //    delivers SIGCONT + SIGHUP, and arms KillWait -> SIGKILL escalation so a
  //    workload ignoring SIGHUP cannot stay alive indefinitely.
  ShutdownAndResetManager();
  g_config.StepSpec.set_type(crane::grpc::Interactive);
  g_config.StepSpec.set_step_type(crane::grpc::COMMON);
  g_config.StepSpec.mutable_interactive_meta()->set_interactive_type(
      crane::grpc::Crun);
  g_config.StepSpec.mutable_time_limit()->set_seconds(300);
  g_config.StepSpec.clear_deadline_time();

  manager_ = std::make_unique<TaskManager>();
  Step().AddTaskInstance(0, std::make_unique<StubbornCrunTask>(&Step(), &rec));
  Step().GotNewStatus(StepStatus::Starting);
  Step().GotNewStatus(StepStatus::Running);
  Change(300, kJobMaxTimeStampSec);
  ASSERT_EQ(Suspend(), CraneErrCode::SUCCESS);
  ASSERT_TRUE(IsSuspended());
  EXPECT_FALSE(HasTimer());

  manager_->TerminateStepAsync(TaskFinalizeCause::CFORED_DISCONNECTED);
  {
    std::unique_lock<std::mutex> lk(rec.mu);
    ASSERT_TRUE(rec.cv.wait_for(lk, 2s, [&] { return rec.sigs.size() >= 2U; }));
    EXPECT_EQ(rec.sigs, (std::vector<int>{SIGCONT, SIGHUP}));
  }
  EXPECT_FALSE(IsSuspended());
  EXPECT_TRUE(Step().IsWaitingForTermination());
  EXPECT_TRUE(Step().HasStartedTermination());
}

TEST_F(SuspendTimerTest,
       AddingRunningDeadlinePreservesTimeLimitAndFiresOnTime) {
  const auto dir = CreateTempDir("crane-timer-cause");
  StartStatusCaptureServer(dir);

  auto run_case = [&](bool expect_deadline) {
    ShutdownAndResetManager();

    const int64_t start_sec = absl::ToUnixSeconds(absl::Now()) - 1;
    g_config.StepSpec.mutable_start_time()->set_seconds(start_sec);
    g_config.StepSpec.mutable_time_limit()->set_seconds(expect_deadline ? 30
                                                                        : 2);
    g_config.StepSpec.clear_deadline_time();
    TerminationObs obs;
    absl::Cleanup stop_sub_mgr = [&] { ShutdownAndResetManager(); };
    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);
    const absl::Time wall_start = absl::Now();
    const auto steady_start = std::chrono::steady_clock::now();
    StartActiveClock(steady_start - 1s);

    absl::Time target_end;
    int64_t spec_limit = 0;
    int64_t spec_deadline = 0;
    std::pair<std::future_status, CraneErrCode> change_res;
    if (expect_deadline) {
      const int64_t soon_deadline_sec = absl::ToUnixSeconds(wall_start) + 1;
      target_end = absl::FromUnixSeconds(soon_deadline_sec);
      change_res = ApplyWithStaleLoopClock(std::nullopt, soon_deadline_sec);
    } else {
      const int64_t later_deadline_sec = start_sec + 60;
      target_end = wall_start + absl::Milliseconds(950);
      change_res = ApplyWithStaleLoopClock(2, later_deadline_sec);
    }
    spec_limit = Spec().time_limit().seconds();
    spec_deadline = Spec().deadline_time().seconds();

    bool fired = false;
    TaskFinalizeCause cause = TaskFinalizeCause::NORMAL;
    absl::Time observed_at = absl::InfinitePast();
    {
      std::unique_lock<std::mutex> lock(obs.mu);
      fired = obs.cv.wait_for(lock, 3000ms, [&] { return obs.fired; });
      cause = obs.cause;
      observed_at = obs.observed_at;
    }
    ShutdownAndResetManager();

    ASSERT_EQ(change_res.first, std::future_status::ready);
    ASSERT_EQ(change_res.second, CraneErrCode::SUCCESS);
    EXPECT_EQ(spec_limit, expect_deadline ? 30 : 2);
    EXPECT_GT(spec_deadline, 0);
    ASSERT_TRUE(fired);
    EXPECT_EQ(cause, expect_deadline ? TaskFinalizeCause::DEADLINE
                                     : TaskFinalizeCause::TIMEOUT);
    EXPECT_GE(observed_at, target_end);
  };

  run_case(true);
  run_case(false);

  // Extending deadline on a running step preserves active-elapsed TimeLimit
  // enforcement cleanly.
  {
    const int64_t ctld_start_sec = absl::ToUnixSeconds(absl::Now()) - 1;
    g_config.StepSpec.mutable_start_time()->set_seconds(ctld_start_sec);
    g_config.StepSpec.mutable_time_limit()->set_seconds(2);
    g_config.StepSpec.clear_deadline_time();
    TerminationObs obs;
    absl::Cleanup stop_sub_mgr = [&] { ShutdownAndResetManager(); };
    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);
    StartActiveClock(std::chrono::steady_clock::now() - 1s);

    const int64_t far_deadline_sec = ctld_start_sec + 60;
    const absl::Time expected_min = absl::Now() + absl::Milliseconds(800);
    auto fut =
        manager_->ChangeStepTimeConstraintAsync(std::nullopt, far_deadline_sec);
    const auto wait_res = fut.wait_for(2s);
    const CraneErrCode code = wait_res == std::future_status::ready
                                  ? fut.get()
                                  : CraneErrCode::ERR_RPC_FAILURE;

    bool fired = false;
    TaskFinalizeCause cause = TaskFinalizeCause::NORMAL;
    absl::Time observed_at = absl::InfinitePast();
    {
      std::unique_lock<std::mutex> lock(obs.mu);
      fired = obs.cv.wait_for(lock, 4000ms, [&] { return obs.fired; });
      cause = obs.cause;
      observed_at = obs.observed_at;
    }
    ShutdownAndResetManager();

    ASSERT_EQ(wait_res, std::future_status::ready);
    ASSERT_EQ(code, CraneErrCode::SUCCESS);
    ASSERT_TRUE(fired);
    EXPECT_EQ(cause, TaskFinalizeCause::TIMEOUT);
    EXPECT_GE(observed_at, expected_min);
    EXPECT_LT(observed_at, expected_min + absl::Seconds(2));
  }

  // Delayed-start steps go through ExecuteStepAsync (preserving the full
  // initial time_limit window on first launch), yet a live deadline-only
  // update (omitting time_limit / time_limit_remaining_ms, matching
  // JobScheduler's real request) must enforce the controller-approved
  // start_time + time_limit endpoint so the step cannot overrun a future
  // reservation or misreport ExceedTimeLimit as Deadline.
  {
    auto make_calloc_spec = [&](int64_t start_sec, int64_t tl_sec,
                                int64_t tl_remaining_ms,
                                std::optional<int64_t> dl_sec,
                                std::optional<int64_t> dl_remaining_ms) {
      StepToSupv spec;
      spec.set_type(crane::grpc::Interactive);
      spec.set_step_type(crane::grpc::PRIMARY);
      spec.set_uid(::getuid());
      spec.add_gids(::getgid());
      spec.set_cwd(dir.string());
      spec.mutable_interactive_meta()->set_interactive_type(
          crane::grpc::Calloc);
      (*spec.mutable_task_res_map())[0];
      spec.add_nodelist(g_config.CranedIdOfThisNode);
      spec.add_task_node_list(0);
      spec.mutable_start_time()->set_seconds(start_sec);
      spec.mutable_time_limit()->set_seconds(tl_sec);
      spec.set_time_limit_remaining_ms(tl_remaining_ms);
      if (dl_sec.has_value()) {
        spec.mutable_deadline_time()->set_seconds(*dl_sec);
      }
      if (dl_remaining_ms.has_value()) {
        spec.set_deadline_remaining_ms(*dl_remaining_ms);
      }
      return spec;
    };

    // (a) Delayed start (time_limit=3s, controller remaining=900ms, initial
    //     deadline=500ms) + deadline-only extension to 1800ms (strictly
    //     between controller timelimit 900ms and full launch window 3000ms),
    //     even under a +200s skewed compute-node wall clock: must fire
    //     ExceedTimeLimit at ~900ms rather than Deadline at 1800ms.
    status_service_.Clear();
    const int64_t skewed_start_sec = absl::ToUnixSeconds(absl::Now()) - 200;
    g_config.StepSpec = make_calloc_spec(skewed_start_sec, /*tl_sec=*/3,
                                         /*tl_remaining_ms=*/900,
                                         /*dl_sec=*/skewed_start_sec + 1,
                                         /*dl_remaining_ms=*/500);
    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    const auto launch_at = std::chrono::steady_clock::now();
    auto exec_fut = manager_->ExecuteStepAsync();
    ASSERT_EQ(exec_fut.wait_for(3s), std::future_status::ready);
    ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);

    auto upd_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/std::nullopt,
        /*deadline_time=*/skewed_start_sec + 2,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/std::nullopt,
        /*deadline_remaining_ms=*/1800);
    ASSERT_EQ(upd_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(upd_fut.get(), CraneErrCode::SUCCESS);

    std::vector<CaptureStatusService::Report> reports;
    const bool got_report =
        status_service_.WaitForStatusCount(1, 3000ms, &reports);
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - launch_at)
            .count();
    ShutdownAndResetManager();

    ASSERT_TRUE(got_report);
    EXPECT_EQ(reports.front().final_status,
              crane::grpc::JobStatus::ExceedTimeLimit);
    EXPECT_EQ(reports.front().exit_code, ExitCode::EC_EXCEED_TIME_LIMIT);
    EXPECT_GE(elapsed_ms, 800);
    EXPECT_LT(elapsed_ms, 1600);

    // (b) Without any live constraint edit, initial launch preserves the full
    //     configured time_limit window (2s) despite 400ms controller remaining.
    status_service_.Clear();
    g_config.StepSpec = make_calloc_spec(skewed_start_sec, /*tl_sec=*/2,
                                         /*tl_remaining_ms=*/400,
                                         /*dl_sec=*/std::nullopt,
                                         /*dl_remaining_ms=*/std::nullopt);
    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    const auto full_launch_at = std::chrono::steady_clock::now();
    exec_fut = manager_->ExecuteStepAsync();
    ASSERT_EQ(exec_fut.wait_for(3s), std::future_status::ready);
    ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);

    reports.clear();
    const bool got_full =
        status_service_.WaitForStatusCount(1, 3500ms, &reports);
    const auto full_elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - full_launch_at)
            .count();
    ShutdownAndResetManager();

    ASSERT_TRUE(got_full);
    EXPECT_EQ(reports.front().final_status,
              crane::grpc::JobStatus::ExceedTimeLimit);
    EXPECT_GE(full_elapsed_ms, 1800);

    // (c) A prior live time-limit extension must not be clobbered by a
    //     subsequent deadline-only update.
    status_service_.Clear();
    g_config.StepSpec = make_calloc_spec(skewed_start_sec, /*tl_sec=*/3,
                                         /*tl_remaining_ms=*/400,
                                         /*dl_sec=*/std::nullopt,
                                         /*dl_remaining_ms=*/std::nullopt);
    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    const auto conc_launch_at = std::chrono::steady_clock::now();
    exec_fut = manager_->ExecuteStepAsync();
    ASSERT_EQ(exec_fut.wait_for(3s), std::future_status::ready);
    ASSERT_EQ(exec_fut.get(), CraneErrCode::SUCCESS);

    auto tl_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/10, /*deadline_time=*/std::nullopt,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/2500,
        /*deadline_remaining_ms=*/std::nullopt);
    ASSERT_EQ(tl_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(tl_fut.get(), CraneErrCode::SUCCESS);

    auto dl_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/std::nullopt, /*deadline_time=*/skewed_start_sec + 2,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/std::nullopt,
        /*deadline_remaining_ms=*/900);
    ASSERT_EQ(dl_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(dl_fut.get(), CraneErrCode::SUCCESS);

    reports.clear();
    const bool got_conc =
        status_service_.WaitForStatusCount(1, 3000ms, &reports);
    const auto conc_elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - conc_launch_at)
            .count();
    ShutdownAndResetManager();

    ASSERT_TRUE(got_conc);
    EXPECT_EQ(reports.front().final_status, crane::grpc::JobStatus::Deadline);
    EXPECT_EQ(reports.front().exit_code, ExitCode::EC_REACHED_DEADLINE);
    EXPECT_GE(conc_elapsed_ms, 800);
    EXPECT_LT(conc_elapsed_ms, 1800);
  }

  // An absolute deadline that already expired before ExecuteStep launches
  // tasks must finish immediately with Deadline/EC_REACHED_DEADLINE without
  // starting any user process.
  {
    status_service_.Clear();
    const auto old_script_dir = std::exchange(g_config.CraneScriptDir, dir);
    struct RestoreScriptDir {
      std::filesystem::path old_dir;
      ~RestoreScriptDir() { g_config.CraneScriptDir = std::move(old_dir); }
    } restore_script_dir{old_script_dir};
    const std::filesystem::path marker = dir / "must_not_run.marker";
    const std::filesystem::path script = dir / "expired_job.sh";
    {
      std::ofstream out(script);
      out << "#!/bin/sh\ntouch " << marker.string() << "\n";
    }
    ASSERT_EQ(::chmod(script.c_str(), 0755), 0);

    StepToSupv expired_spec;
    expired_spec.set_type(crane::grpc::Batch);
    expired_spec.set_step_type(crane::grpc::PRIMARY);
    expired_spec.set_uid(::getuid());
    expired_spec.add_gids(::getgid());
    expired_spec.set_cwd(dir.string());
    expired_spec.mutable_batch_meta()->set_script_path(script.string());
    (*expired_spec.mutable_task_res_map())[0];
    expired_spec.add_nodelist(g_config.CranedIdOfThisNode);
    expired_spec.add_task_node_list(0);
    expired_spec.mutable_start_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()) - 10);
    expired_spec.mutable_time_limit()->set_seconds(60);
    expired_spec.mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()) - 2);
    g_config.StepSpec = expired_spec;

    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    auto exec_fut = manager_->ExecuteStepAsync();
    const auto exec_wait = exec_fut.wait_for(3s);
    const CraneErrCode exec_code = exec_wait == std::future_status::ready
                                       ? exec_fut.get()
                                       : CraneErrCode::ERR_RPC_FAILURE;

    std::vector<CaptureStatusService::Report> reports;
    const bool got_report =
        status_service_.WaitForStatusCount(1, 3000ms, &reports);
    ShutdownAndResetManager();

    ASSERT_EQ(exec_wait, std::future_status::ready);
    ASSERT_EQ(exec_code, CraneErrCode::SUCCESS);
    ASSERT_TRUE(got_report);
    EXPECT_FALSE(std::filesystem::exists(marker));
    EXPECT_EQ(reports.front().status, crane::grpc::JobStatus::Completing);
    EXPECT_EQ(reports.front().final_status, crane::grpc::JobStatus::Deadline);
    EXPECT_EQ(reports.front().exit_code, ExitCode::EC_REACHED_DEADLINE);
  }

  // Relative remaining durations must override skewed controller wall-clock
  // start_time/deadline_time so a compute node whose wall clock is +200s fast
  // does not prematurely kill a running job on live constraint update.
  {
    const int64_t skewed_start_sec = absl::ToUnixSeconds(absl::Now()) - 200;
    g_config.StepSpec.mutable_start_time()->set_seconds(skewed_start_sec);
    g_config.StepSpec.mutable_time_limit()->set_seconds(60);
    g_config.StepSpec.clear_deadline_time();
    TerminationObs obs;
    absl::Cleanup stop_sub_mgr = [&] { ShutdownAndResetManager(); };
    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);

    const auto dispatch_at = std::chrono::steady_clock::now();
    // Skewed absolute deadline looks 199s in the past on this fast node, yet
    // controller-relative deadline_remaining_ms=600 (< time_limit_remaining_ms=
    // 5000) must wait ~600ms and fire DEADLINE rather than immediately
    // expiring.
    auto fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/std::nullopt,
        /*deadline_time=*/skewed_start_sec + 1,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/5000,
        /*deadline_remaining_ms=*/600);
    const auto wait_res = fut.wait_for(2s);
    const CraneErrCode code = wait_res == std::future_status::ready
                                  ? fut.get()
                                  : CraneErrCode::ERR_RPC_FAILURE;

    bool fired = false;
    TaskFinalizeCause cause = TaskFinalizeCause::NORMAL;
    {
      std::unique_lock lock(obs.mu);
      fired = obs.cv.wait_for(lock, 3000ms, [&] { return obs.fired; });
      cause = obs.cause;
    }
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - dispatch_at)
            .count();
    ShutdownAndResetManager();

    ASSERT_EQ(wait_res, std::future_status::ready);
    ASSERT_EQ(code, CraneErrCode::SUCCESS);
    ASSERT_TRUE(fired);
    EXPECT_EQ(cause, TaskFinalizeCause::DEADLINE);
    EXPECT_GE(elapsed_ms, 500);
    EXPECT_LT(elapsed_ms, 2500);
  }

  // StepToD.deadline_remaining_ms must account for preparation elapsed time
  // before launch: if deadline_remaining_ms expires during preparation, the
  // step must terminate immediately with Deadline even if absolute
  // deadline_time appears far in the future on a slow node.
  {
    status_service_.Clear();
    const auto old_script_dir = std::exchange(g_config.CraneScriptDir, dir);
    struct RestoreScriptDir {
      std::filesystem::path old_dir;
      ~RestoreScriptDir() { g_config.CraneScriptDir = std::move(old_dir); }
    } restore_script_dir{old_script_dir};
    const std::filesystem::path marker = dir / "must_not_run_rel.marker";
    const std::filesystem::path script = dir / "expired_rel_job.sh";
    {
      std::ofstream out(script);
      out << "#!/bin/sh\ntouch " << marker.string() << "\n";
    }
    ASSERT_EQ(::chmod(script.c_str(), 0755), 0);

    StepToSupv rel_spec;
    rel_spec.set_type(crane::grpc::Batch);
    rel_spec.set_step_type(crane::grpc::PRIMARY);
    rel_spec.set_uid(::getuid());
    rel_spec.add_gids(::getgid());
    rel_spec.set_cwd(dir.string());
    rel_spec.mutable_batch_meta()->set_script_path(script.string());
    (*rel_spec.mutable_task_res_map())[0];
    rel_spec.add_nodelist(g_config.CranedIdOfThisNode);
    rel_spec.add_task_node_list(0);
    rel_spec.mutable_start_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()));
    rel_spec.mutable_time_limit()->set_seconds(60);
    // Simulate a slow compute node whose wall clock is 200s behind deadline,
    // while controller-relative deadline_remaining_ms is only 40ms.
    rel_spec.mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()) + 200);
    rel_spec.set_deadline_remaining_ms(40);
    g_config.StepSpec = rel_spec;

    manager_ = std::make_unique<TaskManager>();
    Step().GotNewStatus(StepStatus::Starting);
    std::this_thread::sleep_for(80ms);
    auto exec_fut = manager_->ExecuteStepAsync();
    const auto exec_wait = exec_fut.wait_for(3s);
    const CraneErrCode exec_code = exec_wait == std::future_status::ready
                                       ? exec_fut.get()
                                       : CraneErrCode::ERR_RPC_FAILURE;

    std::vector<CaptureStatusService::Report> reports;
    const bool got_report =
        status_service_.WaitForStatusCount(1, 3000ms, &reports);
    ShutdownAndResetManager();

    ASSERT_EQ(exec_wait, std::future_status::ready);
    ASSERT_EQ(exec_code, CraneErrCode::SUCCESS);
    ASSERT_TRUE(got_report);
    EXPECT_FALSE(std::filesystem::exists(marker));
    EXPECT_EQ(reports.front().status, crane::grpc::JobStatus::Completing);
    EXPECT_EQ(reports.front().final_status, crane::grpc::JobStatus::Deadline);
    EXPECT_EQ(reports.front().exit_code, ExitCode::EC_REACHED_DEADLINE);
  }

  // Suspend/resume (SetStepSuspendedAsync(true) followed by
  // SetStepSuspendedAsync(false)) must reuse the retained monotonic deadline
  // anchor rather than falling back to skewed wall-clock timestamps.
  {
    const int64_t skewed_start_sec = absl::ToUnixSeconds(absl::Now()) - 200;
    g_config.StepSpec.mutable_start_time()->set_seconds(skewed_start_sec);
    g_config.StepSpec.mutable_time_limit()->set_seconds(60);
    g_config.StepSpec.clear_deadline_time();
    TerminationObs obs;
    absl::Cleanup stop_sub_mgr = [&] { ShutdownAndResetManager(); };
    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);
    StartActiveClock(std::chrono::steady_clock::now());

    const auto anchor_at = std::chrono::steady_clock::now();
    auto arm_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/std::nullopt,
        /*deadline_time=*/skewed_start_sec + 1,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/5000,
        /*deadline_remaining_ms=*/800);
    ASSERT_EQ(arm_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(arm_fut.get(), CraneErrCode::SUCCESS);

    auto suspend_fut = manager_->SetStepSuspendedAsync(true);
    ASSERT_EQ(suspend_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(suspend_fut.get(), CraneErrCode::SUCCESS);

    std::this_thread::sleep_for(100ms);
    auto restore_fut = manager_->SetStepSuspendedAsync(false);
    ASSERT_EQ(restore_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(restore_fut.get(), CraneErrCode::SUCCESS);

    bool fired = false;
    TaskFinalizeCause cause = TaskFinalizeCause::NORMAL;
    {
      std::unique_lock lock(obs.mu);
      fired = obs.cv.wait_for(lock, 3000ms, [&] { return obs.fired; });
      cause = obs.cause;
    }
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - anchor_at)
            .count();
    ShutdownAndResetManager();

    ASSERT_TRUE(fired);
    EXPECT_EQ(cause, TaskFinalizeCause::DEADLINE);
    EXPECT_GE(elapsed_ms, 650);
    EXPECT_LT(elapsed_ms, 2500);
  }

  // Unlimited time limit (kJobMaxTimeLimitSec, ~10,000 years) must not overflow
  // monotonic timer budgets or kill the job across suspend/resume.
  {
    const int64_t now_sec = absl::ToUnixSeconds(absl::Now());
    g_config.StepSpec.mutable_start_time()->set_seconds(now_sec);
    g_config.StepSpec.mutable_time_limit()->set_seconds(kJobMaxTimeLimitSec);
    g_config.StepSpec.clear_deadline_time();
    TerminationObs obs;
    absl::Cleanup stop_sub_mgr = [&] { ShutdownAndResetManager(); };
    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);
    StartActiveClock(std::chrono::steady_clock::now());

    auto arm_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/kJobMaxTimeLimitSec, /*deadline_time=*/std::nullopt,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/kJobMaxTimeLimitSec * 1000LL,
        /*deadline_remaining_ms=*/std::nullopt);
    ASSERT_EQ(arm_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(arm_fut.get(), CraneErrCode::SUCCESS);

    auto suspend_fut = manager_->SetStepSuspendedAsync(true);
    ASSERT_EQ(suspend_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(suspend_fut.get(), CraneErrCode::SUCCESS);

    auto restore_fut = manager_->SetStepSuspendedAsync(false);
    ASSERT_EQ(restore_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(restore_fut.get(), CraneErrCode::SUCCESS);

    bool fired = false;
    {
      std::unique_lock lock(obs.mu);
      fired = obs.cv.wait_for(lock, 250ms, [&] { return obs.fired; });
    }
    ShutdownAndResetManager();

    EXPECT_FALSE(fired);
  }

  // Editing TimeLimit while suspended (with time_limit_remaining_ms omitted,
  // matching cranectld's suspended update) must compute remaining time from
  // new_time_limit - active_elapsed upon resume:
  // (a) 5s active elapsed + 120s -> 30s keeps ~25s remaining after resume;
  // (b) 5s active elapsed + 120s -> 3s expires immediately with TIMEOUT on
  //     resume.
  {
    const int64_t now_sec = absl::ToUnixSeconds(absl::Now());
    g_config.StepSpec.mutable_start_time()->set_seconds(now_sec - 45);
    g_config.StepSpec.mutable_time_limit()->set_seconds(120);
    g_config.StepSpec.clear_deadline_time();
    TerminationObs obs;
    absl::Cleanup stop_sub_mgr = [&] { ShutdownAndResetManager(); };
    manager_ = std::make_unique<TaskManager>();
    AttachObservingTask(&obs);
    Step().GotNewStatus(StepStatus::Starting);
    Step().GotNewStatus(StepStatus::Running);
    StartActiveClock(std::chrono::steady_clock::now() - 5s);

    auto suspend_fut = manager_->SetStepSuspendedAsync(true);
    ASSERT_EQ(suspend_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(suspend_fut.get(), CraneErrCode::SUCCESS);

    auto edit_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/30, /*deadline_time=*/std::nullopt,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/std::nullopt,
        /*deadline_remaining_ms=*/std::nullopt);
    ASSERT_EQ(edit_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(edit_fut.get(), CraneErrCode::SUCCESS);

    auto resume_fut = manager_->SetStepSuspendedAsync(false);
    ASSERT_EQ(resume_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(resume_fut.get(), CraneErrCode::SUCCESS);

    bool fired = false;
    {
      std::unique_lock lock(obs.mu);
      fired = obs.cv.wait_for(lock, 250ms, [&] { return obs.fired; });
    }
    EXPECT_FALSE(fired);

    // Now suspend again and shorten time_limit below active_elapsed (5s -> 3s):
    // resume must immediately trigger TIMEOUT.
    auto suspend2_fut = manager_->SetStepSuspendedAsync(true);
    ASSERT_EQ(suspend2_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(suspend2_fut.get(), CraneErrCode::SUCCESS);

    auto shrink_fut = manager_->ChangeStepTimeConstraintAsync(
        /*time_limit=*/3, /*deadline_time=*/std::nullopt,
        /*context=*/nullptr,
        /*time_limit_remaining_ms=*/std::nullopt,
        /*deadline_remaining_ms=*/std::nullopt);
    ASSERT_EQ(shrink_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(shrink_fut.get(), CraneErrCode::SUCCESS);

    auto resume2_fut = manager_->SetStepSuspendedAsync(false);
    ASSERT_EQ(resume2_fut.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(resume2_fut.get(), CraneErrCode::SUCCESS);

    TaskFinalizeCause cause = TaskFinalizeCause::NORMAL;
    {
      std::unique_lock lock(obs.mu);
      fired = obs.cv.wait_for(lock, 2000ms, [&] { return obs.fired; });
      cause = obs.cause;
    }
    ShutdownAndResetManager();

    ASSERT_TRUE(fired);
    EXPECT_EQ(cause, TaskFinalizeCause::TIMEOUT);
  }
}

TEST(StepTerminationPlanTest,
     ComparesAbsoluteEndTimesWithSingleNowAndRoundsUp) {
  const absl::Time now = absl::FromUnixSeconds(1002) + absl::Milliseconds(400);
  const absl::Time tie_end = absl::FromUnixSeconds(1013);

  // Previously, truncating (time_limit - elapsed) to 10s while computing
  // deadline - ToUnixSeconds(now) = 11s picked TIMEOUT and fired 600ms early.
  const auto tie_plan = ComputeStepTerminationPlan(now, tie_end, tie_end);
  EXPECT_FALSE(tie_plan.expired);
  EXPECT_TRUE(tie_plan.is_deadline);
  EXPECT_EQ(tie_plan.target_end_time, tie_end);
  EXPECT_EQ(tie_plan.remaining, std::chrono::milliseconds(10600));

  // Sub-millisecond remainder rounds up so timer never fires early.
  const auto sub_ms_plan = ComputeStepTerminationPlan(
      now + absl::Microseconds(100), absl::FromUnixSeconds(1030), tie_end);
  EXPECT_FALSE(sub_ms_plan.expired);
  EXPECT_TRUE(sub_ms_plan.is_deadline);
  EXPECT_EQ(sub_ms_plan.remaining, std::chrono::milliseconds(10600));

  // Time limit strictly earlier than deadline picks TIMEOUT.
  const auto timeout_plan = ComputeStepTerminationPlan(
      now, absl::FromUnixSeconds(1020), absl::FromUnixSeconds(1030));
  EXPECT_FALSE(timeout_plan.expired);
  EXPECT_FALSE(timeout_plan.is_deadline);
  EXPECT_EQ(timeout_plan.remaining, std::chrono::milliseconds(17600));

  // Expired constraints respect the same earliest-end tie-breaker.
  const auto expired_deadline = ComputeStepTerminationPlan(
      absl::FromUnixSeconds(1020), absl::FromUnixSeconds(1015),
      absl::FromUnixSeconds(1015));
  EXPECT_TRUE(expired_deadline.expired);
  EXPECT_TRUE(expired_deadline.is_deadline);
  EXPECT_EQ(expired_deadline.remaining, std::chrono::milliseconds(0));

  const auto expired_timeout = ComputeStepTerminationPlan(
      absl::FromUnixSeconds(1020), absl::FromUnixSeconds(1014),
      absl::FromUnixSeconds(1015));
  EXPECT_TRUE(expired_timeout.expired);
  EXPECT_FALSE(expired_timeout.is_deadline);
  EXPECT_EQ(expired_timeout.remaining, std::chrono::milliseconds(0));
}

namespace {
class BlockingMpiRuntime final : public mpi::Runtime {
 public:
  BlockingMpiRuntime(std::promise<void>& entered,
                     std::shared_future<void> release,
                     std::atomic<bool>& delivery_finished,
                     std::atomic<bool>& destroyed,
                     std::atomic<bool>& destroyed_while_in_flight,
                     std::function<bool()> on_init = {})
      : m_entered_(entered),
        m_release_(std::move(release)),
        m_delivery_finished_(delivery_finished),
        m_destroyed_(destroyed),
        m_destroyed_while_in_flight_(destroyed_while_in_flight),
        m_on_init_(std::move(on_init)) {}

  ~BlockingMpiRuntime() override {
    if (!m_delivery_finished_.load(std::memory_order_acquire))
      m_destroyed_while_in_flight_.store(true, std::memory_order_release);
    m_destroyed_.store(true, std::memory_order_release);
  }

  bool Init(const mpi::Config&, const crane::grpc::StepToD&) override {
    return m_on_init_ ? m_on_init_() : true;
  }

  std::optional<mpi::LaunchInfo> PrepareTask(uint32_t) override {
    return std::nullopt;
  }

  bool ReceivePeers(
      const std::vector<std::pair<CranedId, std::string>>&) override {
    if (!m_entered_signaled_.exchange(true, std::memory_order_acq_rel)) {
      m_entered_.set_value();
      m_release_.wait();
      m_delivery_finished_.store(true, std::memory_order_release);
    }
    return !m_destroyed_.load(std::memory_order_acquire);
  }

  void TaskExited(uint32_t) override {}
  bool Failed() const override { return false; }

 private:
  std::promise<void>& m_entered_;
  std::shared_future<void> m_release_;
  std::atomic<bool>& m_delivery_finished_;
  std::atomic<bool>& m_destroyed_;
  std::atomic<bool>& m_destroyed_while_in_flight_;
  std::function<bool()> m_on_init_;
  std::atomic<bool> m_entered_signaled_{false};
};
}  // namespace

TEST(MpiEndpointDeliveryTeardownTest,
     WaitsForInFlightDeliveryAndRejectsNewDeliveriesDuringCleanUp) {
  crane::grpc::StepToD step_proto;
  step_proto.set_job_id(77);
  step_proto.set_step_id(1);
  step_proto.set_type(crane::grpc::JobType::Interactive);
  step_proto.mutable_interactive_meta()->set_mpi("pmix");
  StepInstance step(step_proto);

  std::promise<void> entered;
  auto entered_future = entered.get_future();
  std::promise<void> release;
  auto release_future = release.get_future().share();
  std::atomic<bool> delivery_finished{false};
  std::atomic<bool> destroyed{false};
  std::atomic<bool> destroyed_while_in_flight{false};

  mpi::Config mpi_config;
  ASSERT_TRUE(step.InitMpiRuntime(
      std::make_unique<BlockingMpiRuntime>(entered, release_future,
                                           delivery_finished, destroyed,
                                           destroyed_while_in_flight),
      mpi_config));

  const std::vector<std::pair<CranedId, std::string>> peers{
      {"node1", "127.0.0.1:41001"}};
  std::atomic<bool> first_ok{false};
  std::thread delivery_thread(
      [&] { first_ok.store(step.DeliverMpiEndpoints(peers)); });

  ASSERT_EQ(entered_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);

  std::atomic<bool> cleanup_done{false};
  std::thread cleanup_thread([&] {
    step.CleanUp();
    cleanup_done.store(true, std::memory_order_release);
  });

  // Once teardown starts, new deliveries must be rejected immediately while
  // the in-flight call keeps the runtime alive.
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  bool rejected_during_teardown = false;
  while (std::chrono::steady_clock::now() < deadline) {
    if (!step.DeliverMpiEndpoints(peers)) {
      rejected_during_teardown = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_TRUE(rejected_during_teardown);
  EXPECT_FALSE(destroyed.load(std::memory_order_acquire));
  EXPECT_FALSE(cleanup_done.load(std::memory_order_acquire));

  release.set_value();
  delivery_thread.join();
  cleanup_thread.join();

  EXPECT_TRUE(first_ok.load());
  EXPECT_TRUE(delivery_finished.load());
  EXPECT_TRUE(destroyed.load());
  EXPECT_FALSE(destroyed_while_in_flight.load());
  EXPECT_FALSE(step.DeliverMpiEndpoints(peers));
  EXPECT_EQ(step.mpi_runtime, nullptr);
}

TEST(MpiEndpointDeliveryTeardownTest,
     WaitsForInFlightDeliveryAndRejectsNewDeliveriesWhenInitFails) {
  crane::grpc::StepToD step_proto;
  step_proto.set_job_id(78);
  step_proto.set_step_id(1);
  step_proto.set_type(crane::grpc::JobType::Interactive);
  step_proto.mutable_interactive_meta()->set_mpi("pmix");
  StepInstance step(step_proto);

  std::promise<void> init_entered;
  auto init_entered_future = init_entered.get_future();
  std::promise<void> fail_init;
  auto fail_init_future = fail_init.get_future();

  std::promise<void> delivery_entered;
  auto delivery_entered_future = delivery_entered.get_future();
  std::promise<void> release_delivery;
  auto release_delivery_future = release_delivery.get_future().share();
  std::atomic<bool> delivery_finished{false};
  std::atomic<bool> destroyed{false};
  std::atomic<bool> destroyed_while_in_flight{false};

  const std::vector<std::pair<CranedId, std::string>> peers{
      {"node1", "127.0.0.1:41002"}};
  mpi::Config mpi_config;
  std::atomic<bool> init_result{true};
  std::atomic<bool> init_done{false};
  std::thread init_thread([&] {
    init_result.store(step.InitMpiRuntime(
        std::make_unique<BlockingMpiRuntime>(
            delivery_entered, release_delivery_future, delivery_finished,
            destroyed, destroyed_while_in_flight,
            [&] {
              init_entered.set_value();
              fail_init_future.wait();
              return false;
            }),
        mpi_config));
    init_done.store(true, std::memory_order_release);
  });

  // Endpoints must still be deliverable while Init() is running.
  ASSERT_EQ(init_entered_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  std::atomic<bool> first_ok{false};
  std::thread delivery_thread(
      [&] { first_ok.store(step.DeliverMpiEndpoints(peers)); });
  ASSERT_EQ(delivery_entered_future.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);

  // Fail Init() while the endpoint delivery is still in flight.
  fail_init.set_value();
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  bool rejected_during_teardown = false;
  while (std::chrono::steady_clock::now() < deadline) {
    if (!step.DeliverMpiEndpoints(peers)) {
      rejected_during_teardown = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_TRUE(rejected_during_teardown);
  EXPECT_FALSE(destroyed.load(std::memory_order_acquire));
  EXPECT_FALSE(init_done.load(std::memory_order_acquire));

  release_delivery.set_value();
  delivery_thread.join();
  init_thread.join();

  EXPECT_FALSE(init_result.load());
  EXPECT_TRUE(step.mpi_init_failed);
  EXPECT_TRUE(first_ok.load());
  EXPECT_TRUE(delivery_finished.load());
  EXPECT_TRUE(destroyed.load());
  EXPECT_FALSE(destroyed_while_in_flight.load());
  EXPECT_FALSE(step.DeliverMpiEndpoints(peers));
  EXPECT_EQ(step.mpi_runtime, nullptr);
}

class StepProcessEnvTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_slurm_env_ = g_config.EnableSlurmCompatibleEnv;
    original_job_env_ = g_config.JobEnv;
    original_node_ = g_config.CranedIdOfThisNode;
    g_config.CranedIdOfThisNode = "node-a";
    g_config.JobEnv.clear();
  }

  void TearDown() override {
    g_config.EnableSlurmCompatibleEnv = original_slurm_env_;
    g_config.JobEnv = std::move(original_job_env_);
    g_config.CranedIdOfThisNode = std::move(original_node_);
  }

  bool original_slurm_env_{};
  EnvMap original_job_env_;
  std::string original_node_;
};

TEST_F(StepProcessEnvTest, SlurmMpiTypeFollowsTheCurrentStep) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Interactive);
  spec.set_step_type(crane::grpc::COMMON);
  spec.add_nodelist(g_config.CranedIdOfThisNode);
  spec.add_task_node_list(0);
  auto* meta = spec.mutable_interactive_meta();
  meta->set_interactive_type(crane::grpc::Crun);
  g_config.EnableSlurmCompatibleEnv = true;
  EXPECT_FALSE(
      StepInstance(spec).GetStepProcessEnv().contains("SLURM_MPI_TYPE"));
  (*spec.mutable_env())["SLURM_MPI_TYPE"] = "stale";
  for (const auto* protocol : {"pmix", "pmi2"}) {
    meta->set_mpi(protocol);
    StepInstance step(spec);
    EXPECT_EQ(step.GetStepProcessEnv().at("SLURM_MPI_TYPE"), protocol);
    EXPECT_EQ(step.GetTaskEpilogEnv(0).at("SLURM_MPI_TYPE"), protocol);
  }
  g_config.EnableSlurmCompatibleEnv = false;
  EXPECT_EQ(StepInstance(spec).GetStepProcessEnv().at("SLURM_MPI_TYPE"),
            "stale");
  spec.mutable_env()->clear();
  EXPECT_FALSE(
      StepInstance(spec).GetStepProcessEnv().contains("SLURM_MPI_TYPE"));
}

TEST_F(StepProcessEnvTest, InjectsSlurmRestartCountWhenSlurmEnvEnabled) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  spec.set_step_type(crane::grpc::PRIMARY);
  spec.set_cwd("/tmp");
  spec.add_nodelist(g_config.CranedIdOfThisNode);
  spec.set_requeue_count(0);

  g_config.EnableSlurmCompatibleEnv = true;
  {
    StepInstance step(spec);
    const auto env = step.GetStepProcessEnv();
    ASSERT_TRUE(env.contains("SLURM_RESTART_COUNT"));
    EXPECT_EQ(env.at("SLURM_RESTART_COUNT"), "0");
  }

  spec.set_requeue_count(2);
  (*spec.mutable_env())["SLURM_RESTART_COUNT"] = "99";
  {
    StepInstance step(spec);
    const auto env = step.GetStepProcessEnv();
    ASSERT_TRUE(env.contains("SLURM_RESTART_COUNT"));
    EXPECT_EQ(env.at("SLURM_RESTART_COUNT"), "2");
  }

  g_config.EnableSlurmCompatibleEnv = false;
  spec.mutable_env()->erase("SLURM_RESTART_COUNT");
  {
    StepInstance step(spec);
    const auto env = step.GetStepProcessEnv();
    EXPECT_FALSE(env.contains("SLURM_RESTART_COUNT"));
  }
}

}  // namespace Craned::Supervisor
