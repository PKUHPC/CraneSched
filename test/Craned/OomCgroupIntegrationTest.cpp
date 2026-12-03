// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <sys/vfs.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <cstdlib>
#include <fstream>
#include <optional>

#include "../../src/Craned/Supervisor/TaskManager.h"

namespace Craned::Supervisor {
namespace {

// The child paths use only system calls after fork; the monitor may own a
// thread.
bool WriteControlFile(const char* path, std::string_view value) {
  const int fd = open(path, O_WRONLY | O_CLOEXEC);
  if (fd < 0) return false;
  const auto written =
      TEMP_FAILURE_RETRY(write(fd, value.data(), value.size()));
  const int closed = close(fd);
  return written == static_cast<ssize_t>(value.size()) && closed == 0;
}

[[noreturn]] void RunWorkload(bool oom, size_t page_size) {
  alarm(20);
  if (!oom) {
    kill(getpid(), SIGKILL);
    _exit(EXIT_FAILURE);
  }
  // Prefer the allocating worker as the victim so the batch main can reap it.
  if (!WriteControlFile("/proc/self/oom_score_adj", "1000"))
    _exit(EXIT_FAILURE);
  constexpr size_t kBytes = 128 * 1024 * 1024;
  void* memory = mmap(nullptr, kBytes, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  if (memory == MAP_FAILED) _exit(EXIT_FAILURE);
  auto* pages = static_cast<volatile unsigned char*>(memory);
  for (size_t offset = 0; offset < kBytes; offset += page_size)
    pages[offset] = 1;
  // Reaching the end means the memory controller did not kill the worker.
  _exit(EXIT_FAILURE);
}

[[noreturn]] void RunBatchMain(const char* task_procs, bool oom,
                               size_t page_size) {
  if (!WriteControlFile(task_procs, "0")) _exit(EXIT_FAILURE);
  const pid_t worker = fork();  // Inherits the task cgroup.
  if (worker < 0) _exit(EXIT_FAILURE);
  if (worker == 0) RunWorkload(oom, page_size);
  int status;
  if (TEMP_FAILURE_RETRY(waitpid(worker, &status, 0)) != worker)
    _exit(EXIT_FAILURE);
  _exit(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL ? EXIT_SUCCESS
                                                           : EXIT_FAILURE);
}

// Opt-in kernel test. The supplied directory must be a writable memory cgroup
// with delegation to create child cgroups. Only the test's own subtree changes.
class OomCgroupIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const char* base = std::getenv("CRANE_TEST_MEMORY_CGROUP_ROOT");
    if (!base) GTEST_SKIP() << "No delegated memory cgroup supplied";
    struct statfs fs{};
    ASSERT_EQ(statfs(base, &fs), 0);
    constexpr long kCgroupV1Magic = 0x27e0eb;
    constexpr long kCgroupV2Magic = 0x63677270;
    ASSERT_TRUE(fs.f_type == kCgroupV1Magic || fs.f_type == kCgroupV2Magic);
    v2_ = fs.f_type == kCgroupV2Magic;
    std::string pattern =
        (std::filesystem::path(base) / "crane-oom-test-XXXXXX").string();
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
    paths_.push_back(root_);
    if (v2_)
      ASSERT_TRUE(Write(root_ / "cgroup.subtree_control", "+memory"));
    else
      ASSERT_TRUE(Write(root_ / "memory.use_hierarchy", "1"));
    // Bound the whole test even if a lower-level limit is unexpectedly ignored.
    SetLimit(root_, 256 * 1024 * 1024);
    if (HasFatalFailure() || IsSkipped()) return;
    job_ = root_ / "job";
    step_ = job_ / "step_1/user";
    task_ = step_ / "task_0";
    for (const auto& path : {job_, step_.parent_path(), step_, task_}) {
      ASSERT_TRUE(std::filesystem::create_directory(path));
      paths_.push_back(path);
      if (v2_ && path != task_)
        ASSERT_TRUE(Write(path / "cgroup.subtree_control", "+memory"));
    }
  }

  void TearDown() override {
    for (auto it = paths_.rbegin(); it != paths_.rend(); ++it) {
      // All test processes have exited before normal teardown. A failed test
      // must still clean up only its own explicitly-created cgroups.
      std::ifstream procs(*it / "cgroup.procs");
      pid_t pid;
      while (procs >> pid) kill(pid, SIGKILL);
      EXPECT_EQ(rmdir(it->c_str()), 0) << *it << ": " << strerror(errno);
    }
  }

  static bool Write(const std::filesystem::path& path, std::string_view value) {
    return WriteControlFile(path.c_str(), value);
  }

  static std::optional<int64_t> ReadValue(const std::filesystem::path& path) {
    std::ifstream input(path);
    int64_t value;
    if (!(input >> value)) return std::nullopt;
    return value;
  }

  void SetLimit(const std::filesystem::path& path, int64_t bytes) {
    const auto memory = path / (v2_ ? "memory.max" : "memory.limit_in_bytes");
    ASSERT_TRUE(Write(memory, std::to_string(bytes))) << memory;
    ASSERT_EQ(ReadValue(memory), bytes) << memory;
    const auto swap =
        path / (v2_ ? "memory.swap.max" : "memory.memsw.limit_in_bytes");
    const auto swap_limit = v2_ ? 0 : bytes;
    if (!std::filesystem::exists(swap) ||
        !Write(swap, std::to_string(swap_limit)))
      GTEST_SKIP() << "Cannot bound memory plus swap in the delegated subtree: "
                   << swap << " is unavailable or not writable";
    ASSERT_EQ(ReadValue(swap), swap_limit) << swap;
  }

  void Run(const std::filesystem::path& limit_path, bool oom) {
    SetLimit(limit_path, 32 * 1024 * 1024);
    if (HasFatalFailure() || IsSkipped()) return;
    StepToSupv spec;
    spec.set_type(crane::grpc::Batch);
    spec.set_step_type(crane::grpc::PRIMARY);
    StepInstance step(spec);
    ASSERT_TRUE(step.oom_monitor.Start(step_, job_, v2_));
    ASSERT_TRUE(step.oom_monitor.AddTask(task_));

    const auto task_procs = task_ / "cgroup.procs";
    const long page_size = sysconf(_SC_PAGESIZE);
    ASSERT_GT(page_size, 0);
    const pid_t pid = fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) RunBatchMain(task_procs.c_str(), oom, page_size);

    int status;
    ASSERT_EQ(TEMP_FAILURE_RETRY(waitpid(pid, &status, 0)), pid);
    ASSERT_TRUE(WIFEXITED(status)) << "batch main wait status: " << status;
    ASSERT_EQ(WEXITSTATUS(status), 0)
        << "batch main must observe its worker die from SIGKILL";

    ProcInstance process(&step, 0);
    ASSERT_TRUE(process.HandleSigchld(pid, status));
    step.oom_monitor.FinishTask(task_);
    step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt,
                          *process.GetFinalInfo());
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              oom ? StepStatus::OutOfMemory : StepStatus::Completed);
    EXPECT_EQ(step.final_termination_status.max_exit_code, 0);
    if (oom)
      EXPECT_FALSE(
          step.final_termination_status.final_reason_on_termination.empty());
  }

  bool v2_{};
  std::filesystem::path root_, job_, step_, task_;
  std::vector<std::filesystem::path> paths_;
};

TEST_F(OomCgroupIntegrationTest, ChildOomAtTaskLimitDespiteShellExitZero) {
  Run(task_, true);
}

TEST_F(OomCgroupIntegrationTest, ChildOomAtStepLimitDespiteShellExitZero) {
  Run(step_, true);
}

TEST_F(OomCgroupIntegrationTest, ChildOomAtJobLimitDespiteShellExitZero) {
  Run(job_, true);
}

TEST_F(OomCgroupIntegrationTest, ManualSigkillIsNotAnOom) { Run(task_, false); }

}  // namespace
}  // namespace Craned::Supervisor
