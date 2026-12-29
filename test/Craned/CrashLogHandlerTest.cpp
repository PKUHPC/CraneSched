/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

#include <fcntl.h>
#include <gtest/gtest.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <sstream>
#include <string>

#include "CrashLogHandler.h"

namespace Craned::Supervisor {
namespace {

class CrashLogHandlerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::filesystem::path base = std::filesystem::temp_directory_path();
    std::string tmpl = (base / "crane_crash_log_test_XXXXXX").string();
    char* dir = ::mkdtemp(tmpl.data());
    ASSERT_NE(dir, nullptr) << std::strerror(errno);
    temp_dir_ = dir;
  }

  void TearDown() override {
    if (!temp_dir_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(temp_dir_, ec);
    }
  }

  static void DisableCoreDumps() {
    struct rlimit rl{0, 0};
    (void)::setrlimit(RLIMIT_CORE, &rl);
    (void)::prctl(PR_SET_DUMPABLE, 0, 0, 0, 0);
  }

  static void RedirectStderrToDevNull() {
    int fd = ::open("/dev/null", O_WRONLY);
    if (fd >= 0) {
      (void)::dup2(fd, STDERR_FILENO);
      if (fd != STDERR_FILENO) ::close(fd);
    }
  }

  static int RunInSubprocess(const std::function<void()>& fn,
                             pid_t* out_pid = nullptr) {
    pid_t pid = ::fork();
    if (pid == 0) {
      DisableCoreDumps();
      fn();
      ::_exit(0);
    }
    EXPECT_GT(pid, 0) << std::strerror(errno);
    if (out_pid != nullptr) *out_pid = pid;
    int status = 0;
    pid_t waited = -1;
    do {
      waited = ::waitpid(pid, &status, 0);
    } while (waited == -1 && errno == EINTR);
    EXPECT_EQ(waited, pid) << std::strerror(errno);
    return status;
  }

  static int RunSigbusOnPath(const std::filesystem::path& crash_log,
                             uint32_t job_id, uint32_t step_id,
                             pid_t* out_pid = nullptr) {
    return RunInSubprocess(
        [&]() {
          RedirectStderrToDevNull();
          if (!ConfigureCrashLog(crash_log.string(), job_id, step_id))
            ::_exit(91);
          if (!InstallCrashLogHandlers()) ::_exit(92);
          (void)::raise(SIGBUS);
          ::_exit(93);
        },
        out_pid);
  }

  static std::string ReadFile(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  }

  static size_t CountOccurrences(const std::string& haystack,
                                 const std::string& needle) {
    size_t count = 0;
    size_t pos = 0;
    while ((pos = haystack.find(needle, pos)) != std::string::npos) {
      ++count;
      pos += needle.size();
    }
    return count;
  }

  std::filesystem::path temp_dir_;
};

TEST_F(CrashLogHandlerTest, ConfigureCrashLogRejectsEmptyAndOverlongPaths) {
  EXPECT_FALSE(ConfigureCrashLog("", 1, 0));
  std::string overlong(PATH_MAX, 'a');
  EXPECT_FALSE(ConfigureCrashLog(overlong, 1, 0));
  std::string valid = (temp_dir_ / "1.0.crash.log").string();
  EXPECT_TRUE(ConfigureCrashLog(valid, 1, 0));
}

TEST_F(CrashLogHandlerTest,
       SigbusCreates0600CrashLogWithHeaderAndBacktraceAndPreservesSignal) {
  const auto crash_log = temp_dir_ / "42.7.crash.log";
  pid_t child_pid = 0;
  int status = RunSigbusOnPath(crash_log, 42, 7, &child_pid);

  ASSERT_TRUE(WIFSIGNALED(status)) << "status=" << status;
  EXPECT_EQ(WTERMSIG(status), SIGBUS);

  struct stat st{};
  ASSERT_EQ(::lstat(crash_log.c_str(), &st), 0) << std::strerror(errno);
  EXPECT_TRUE(S_ISREG(st.st_mode));
  EXPECT_EQ(st.st_mode & 0777, 0600);

  const std::string content = ReadFile(crash_log);
  const std::string expected_prefix =
      "[csupervisor crash] pid=" + std::to_string(child_pid) +
      " job=42 step=7 signal=" + std::to_string(SIGBUS) + " (SIGBUS) si_code=";
  EXPECT_NE(content.find(expected_prefix), std::string::npos) << content;
  EXPECT_NE(content.find("Stack trace"), std::string::npos) << content;
  EXPECT_NE(content.find("Bus error"), std::string::npos) << content;
}

TEST_F(CrashLogHandlerTest, RejectsSymlinkAndFifoAndTightensWideRegularFile) {
  // 1. Symlink must not be followed (O_NOFOLLOW).
  {
    const auto target = temp_dir_ / "symlink_target.txt";
    std::ofstream(target) << "untouched";
    const auto link_path = temp_dir_ / "10.0.crash.log";
    ASSERT_EQ(::symlink(target.c_str(), link_path.c_str()), 0);

    int status = RunSigbusOnPath(link_path, 10, 0);
    ASSERT_TRUE(WIFSIGNALED(status));
    EXPECT_EQ(WTERMSIG(status), SIGBUS);
    EXPECT_EQ(ReadFile(target), "untouched");
  }

  // 2. FIFO without reader must not block open() (O_NONBLOCK + S_ISREG).
  {
    const auto fifo_path = temp_dir_ / "11.0.crash.log";
    ASSERT_EQ(::mkfifo(fifo_path.c_str(), 0600), 0);

    int status = RunSigbusOnPath(fifo_path, 11, 0);
    ASSERT_TRUE(WIFSIGNALED(status));
    EXPECT_EQ(WTERMSIG(status), SIGBUS);
  }

  // 3. Pre-existing wide-mode regular file is tightened to 0600.
  {
    const auto wide_path = temp_dir_ / "13.0.crash.log";
    std::ofstream(wide_path) << "prior\n";
    ASSERT_EQ(::chmod(wide_path.c_str(), 0644), 0);

    int status = RunSigbusOnPath(wide_path, 13, 0);
    ASSERT_TRUE(WIFSIGNALED(status));
    EXPECT_EQ(WTERMSIG(status), SIGBUS);

    struct stat st{};
    ASSERT_EQ(::lstat(wide_path.c_str(), &st), 0);
    EXPECT_EQ(st.st_mode & 0777, 0600);
    const std::string content = ReadFile(wide_path);
    EXPECT_NE(content.find("prior\n"), std::string::npos);
    EXPECT_NE(content.find("[csupervisor crash]"), std::string::npos);
  }
}

TEST_F(CrashLogHandlerTest,
       ForkedChildDoesNotWriteSupervisorCrashLogOrHijackStderr) {
  const auto crash_log = temp_dir_ / "55.1.crash.log";
  int status_pipe[2] = {-1, -1};
  int stderr_pipe[2] = {-1, -1};
  ASSERT_EQ(::pipe(status_pipe), 0);
  ASSERT_EQ(::pipe(stderr_pipe), 0);

  int supv_status = RunInSubprocess([&]() {
    ::close(status_pipe[0]);
    ::close(stderr_pipe[0]);
    RedirectStderrToDevNull();
    if (!ConfigureCrashLog(crash_log.string(), 55, 1)) ::_exit(91);
    if (!InstallCrashLogHandlers()) ::_exit(92);

    pid_t child = ::fork();
    if (child < 0) ::_exit(93);
    if (child == 0) {
      ::close(status_pipe[1]);
      (void)::dup2(stderr_pipe[1], STDERR_FILENO);
      if (stderr_pipe[1] != STDERR_FILENO) ::close(stderr_pipe[1]);
      const char marker[] = "child-stderr\n";
      (void)::write(STDERR_FILENO, marker, sizeof(marker) - 1);
      // Intentionally do NOT reset handlers to verify PID-mismatch isolation.
      (void)::raise(SIGBUS);
      ::_exit(94);
    }
    ::close(stderr_pipe[1]);
    int child_status = 0;
    while (::waitpid(child, &child_status, 0) == -1 && errno == EINTR) {}
    (void)::write(status_pipe[1], &child_status, sizeof(child_status));
    ::close(status_pipe[1]);
    ::_exit(0);
  });

  ::close(status_pipe[1]);
  ::close(stderr_pipe[1]);

  ASSERT_TRUE(WIFEXITED(supv_status));
  EXPECT_EQ(WEXITSTATUS(supv_status), 0);

  int child_status = 0;
  ASSERT_EQ(::read(status_pipe[0], &child_status, sizeof(child_status)),
            static_cast<ssize_t>(sizeof(child_status)));
  ::close(status_pipe[0]);

  std::string child_stderr;
  char buf[256];
  ssize_t n = 0;
  while ((n = ::read(stderr_pipe[0], buf, sizeof(buf))) > 0) {
    child_stderr.append(buf, static_cast<size_t>(n));
  }
  ::close(stderr_pipe[0]);

  ASSERT_TRUE(WIFSIGNALED(child_status));
  EXPECT_EQ(WTERMSIG(child_status), SIGBUS);
  EXPECT_FALSE(std::filesystem::exists(crash_log));
  EXPECT_EQ(child_stderr, "child-stderr\n");
}

TEST_F(CrashLogHandlerTest,
       ConcurrentSameSignalSerializesCrashLogAndPreservesSignal) {
  const auto crash_log = temp_dir_ / "77.2.crash.log";

  struct SyncState {
    std::atomic<int> ready{0};
    std::atomic<int> go{0};
  };

  int status = RunInSubprocess([&]() {
    RedirectStderrToDevNull();
    if (!ConfigureCrashLog(crash_log.string(), 77, 2)) ::_exit(91);
    if (!InstallCrashLogHandlers()) ::_exit(92);

    SyncState sync;
    pthread_t peer{};
    auto thread_fn = [](void* arg) -> void* {
      auto* s = static_cast<SyncState*>(arg);
      s->ready.store(1, std::memory_order_release);
      while (s->go.load(std::memory_order_acquire) == 0) {}
      (void)::raise(SIGBUS);
      return nullptr;
    };
    if (::pthread_create(&peer, nullptr, thread_fn, &sync) != 0) ::_exit(93);
    while (sync.ready.load(std::memory_order_acquire) == 0) {}
    sync.go.store(1, std::memory_order_release);
    (void)::raise(SIGBUS);
    ::_exit(94);
  });

  ASSERT_TRUE(WIFSIGNALED(status));
  EXPECT_EQ(WTERMSIG(status), SIGBUS);

  const std::string content = ReadFile(crash_log);
  EXPECT_EQ(CountOccurrences(content, "[csupervisor crash]"), 1U) << content;
  EXPECT_NE(content.find("Stack trace"), std::string::npos) << content;
}

TEST_F(CrashLogHandlerTest,
       WriteTriggeredSigxfszDoesNotOverridePrimaryCrashSignal) {
  const auto crash_log = temp_dir_ / "88.0.crash.log";
  {
    std::ofstream out(crash_log);
    out << "0123456789abcdef";
  }

  int status = RunInSubprocess([&]() {
    RedirectStderrToDevNull();
    if (!ConfigureCrashLog(crash_log.string(), 88, 0)) ::_exit(91);
    if (!InstallCrashLogHandlers()) ::_exit(92);
    struct rlimit fsize{16, 16};
    if (::setrlimit(RLIMIT_FSIZE, &fsize) != 0) ::_exit(93);
    (void)::raise(SIGBUS);
    ::_exit(94);
  });

  ASSERT_TRUE(WIFSIGNALED(status));
  EXPECT_EQ(WTERMSIG(status), SIGBUS);
}

TEST_F(CrashLogHandlerTest, ResetCrashSignalsToDefaultRestoresSigDfl) {
  int status = RunInSubprocess([&]() {
    struct sigaction quit_before{};
    if (::sigaction(SIGQUIT, nullptr, &quit_before) != 0) ::_exit(90);
    if (!InstallCrashLogHandlers()) ::_exit(91);
    if (!InstallCrashLogHandlers()) ::_exit(91);
    struct sigaction quit_after{};
    if (::sigaction(SIGQUIT, nullptr, &quit_after) != 0) ::_exit(90);
    if (quit_before.sa_handler != quit_after.sa_handler ||
        quit_before.sa_flags != quit_after.sa_flags) {
      ::_exit(94);
    }
    ResetCrashSignalsToDefault();
    for (const auto& [sig, _] : kSupervisorCrashSignals) {
      struct sigaction cur{};
      if (::sigaction(sig, nullptr, &cur) != 0) ::_exit(92);
      if ((cur.sa_flags & SA_SIGINFO) != 0 || cur.sa_handler != SIG_DFL) {
        ::_exit(93);
      }
    }
    ::_exit(0);
  });

  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}

}  // namespace
}  // namespace Craned::Supervisor
