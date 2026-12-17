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

#include "CrashLogHandler.h"

#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <backward.hpp>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <vector>

namespace Craned::Supervisor {
namespace {

constexpr std::array<int, 7> kSynchronousCrashSignals = {
    SIGBUS, SIGSEGV, SIGABRT, SIGFPE, SIGILL, SIGTRAP, SIGSYS};

char g_crash_log_path[PATH_MAX] = {};
uint32_t g_crash_job_id = 0;
uint32_t g_crash_step_id = 0;
std::atomic<pid_t> g_supervisor_pid{0};
std::atomic<pid_t> g_crash_tid{0};
std::atomic<int> g_crash_signal{0};
static_assert(std::atomic<pid_t>::is_always_lock_free,
              "g_supervisor_pid/g_crash_tid must be lock-free for "
              "async-signal-safety");
static_assert(std::atomic<int>::is_always_lock_free,
              "g_crash_signal must be lock-free for async-signal-safety");

const char* CrashSignalName(int sig) noexcept {
  for (const auto& [num, name] : kSupervisorCrashSignals) {
    if (num == sig) return name;
  }
  return "UNKNOWN";
}

[[noreturn]] void TerminateWithSignal(int sig) noexcept {
  struct sigaction dfl{};
  dfl.sa_handler = SIG_DFL;
  sigemptyset(&dfl.sa_mask);
  (void)::sigaction(sig, &dfl, nullptr);
  sigset_t unblock;
  sigemptyset(&unblock);
  sigaddset(&unblock, sig);
  (void)::pthread_sigmask(SIG_UNBLOCK, &unblock, nullptr);
  (void)::raise(sig);
  ::_exit(128 + (sig > 0 ? sig : 1));
}

void AppendStr(char* buf, size_t cap, size_t* pos, const char* s) noexcept {
  if (s == nullptr) return;
  while (*s != '\0' && *pos < cap) buf[(*pos)++] = *s++;
}

void AppendUint(char* buf, size_t cap, size_t* pos, uint64_t val) noexcept {
  char tmp[32];
  size_t n = 0;
  do {
    tmp[n++] = static_cast<char>('0' + (val % 10));
    val /= 10;
  } while (val != 0 && n < sizeof(tmp));
  while (n > 0 && *pos < cap) buf[(*pos)++] = tmp[--n];
}

void AppendInt(char* buf, size_t cap, size_t* pos, int64_t val) noexcept {
  if (val < 0) {
    AppendStr(buf, cap, pos, "-");
    AppendUint(buf, cap, pos,
               static_cast<uint64_t>(-(val + 1)) + static_cast<uint64_t>(1));
    return;
  }
  AppendUint(buf, cap, pos, static_cast<uint64_t>(val));
}

void WriteAllAsyncSignalSafe(int fd, const char* buf, size_t len) noexcept {
  size_t written = 0;
  while (written < len) {
    ssize_t rc = ::write(fd, buf + written, len - written);
    if (rc > 0) {
      written += static_cast<size_t>(rc);
    } else if (rc == -1 && errno == EINTR) {
      continue;
    } else {
      break;
    }
  }
}

void SupervisorCrashSignalHandler(int sig, siginfo_t* info, void* ucontext) {
  const pid_t my_pid = ::getpid();
  const pid_t supv_pid = g_supervisor_pid.load(std::memory_order_acquire);
  if (supv_pid > 0 && my_pid != supv_pid) {
    // A forked child inherited this handler before execve/reset; never write
    // into the supervisor crash log or redirect the child's stderr.
    TerminateWithSignal(sig);
  }

  const pid_t my_tid = static_cast<pid_t>(::syscall(SYS_gettid));
  pid_t first_tid = 0;
  if (!g_crash_tid.compare_exchange_strong(first_tid, my_tid,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
    if (first_tid != my_tid) {
      // Another thread is actively writing the crash log; wait briefly so it
      // can finish and terminate the process cleanly.
      for (int i = 0; i < 10; ++i) {
        struct timeval tv{.tv_sec = 0, .tv_usec = 100000};
        (void)::select(0, nullptr, nullptr, nullptr, &tv);
      }
    }
    const int first_sig = g_crash_signal.load(std::memory_order_acquire);
    TerminateWithSignal(first_sig != 0 ? first_sig : sig);
  }
  g_crash_signal.store(sig, std::memory_order_release);

  bool redirected = false;
  if (g_crash_log_path[0] != '\0') {
    int fd = ::open(
        g_crash_log_path,
        O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK,
        0600);
    if (fd >= 0) {
      struct stat st{};
      if (::fstat(fd, &st) == 0 && S_ISREG(st.st_mode) &&
          st.st_uid == ::geteuid() && ::fchmod(fd, 0600) == 0) {
        char line[256];
        size_t pos = 0;
        AppendStr(line, sizeof(line), &pos, "[csupervisor crash] pid=");
        AppendInt(line, sizeof(line), &pos, my_pid);
        AppendStr(line, sizeof(line), &pos, " job=");
        AppendUint(line, sizeof(line), &pos, g_crash_job_id);
        AppendStr(line, sizeof(line), &pos, " step=");
        AppendUint(line, sizeof(line), &pos, g_crash_step_id);
        AppendStr(line, sizeof(line), &pos, " signal=");
        AppendInt(line, sizeof(line), &pos, sig);
        AppendStr(line, sizeof(line), &pos, " (");
        AppendStr(line, sizeof(line), &pos, CrashSignalName(sig));
        AppendStr(line, sizeof(line), &pos, ")");
        if (info != nullptr) {
          AppendStr(line, sizeof(line), &pos, " si_code=");
          AppendInt(line, sizeof(line), &pos, info->si_code);
        }
        AppendStr(line, sizeof(line), &pos, "\n");
        WriteAllAsyncSignalSafe(fd, line, pos);
        if (fd == STDERR_FILENO) {
          redirected = true;
        } else {
          int dup_rc = -1;
          do {
            dup_rc = ::dup3(fd, STDERR_FILENO, O_CLOEXEC);
          } while (dup_rc == -1 && errno == EINTR);
          redirected = (dup_rc != -1);
          ::close(fd);
        }
      } else {
        ::close(fd);
      }
    }
  }

  if (redirected && info != nullptr && ucontext != nullptr) {
    backward::SignalHandling::handleSignal(sig, info, ucontext);
  }

  TerminateWithSignal(sig);
}

}  // namespace

bool ConfigureCrashLog(std::string_view crash_log_path, uint32_t job_id,
                       uint32_t step_id) noexcept {
  g_crash_job_id = job_id;
  g_crash_step_id = step_id;
  if (crash_log_path.empty() ||
      crash_log_path.size() >= sizeof(g_crash_log_path)) {
    g_crash_log_path[0] = '\0';
    return false;
  }
  std::memcpy(g_crash_log_path, crash_log_path.data(), crash_log_path.size());
  g_crash_log_path[crash_log_path.size()] = '\0';
  return true;
}

bool InstallCrashLogHandlers() {
  // Pass an empty signal list so backward-cpp sets up its alternate signal
  // stack without installing redundant handlers (e.g. on SIGQUIT).
  static backward::SignalHandling sh(std::vector<int>{});
  if (!sh.loaded()) return false;

  g_supervisor_pid.store(::getpid(), std::memory_order_release);

  bool ok = true;
  for (const auto& [sig, _] : kSupervisorCrashSignals) {
    struct sigaction sa{};
    sa.sa_sigaction = SupervisorCrashSignalHandler;
    // Block async signals (including SIGXCPU and write-triggered SIGXFSZ)
    // during crash-log capture, while leaving synchronous fault signals
    // unmasked (with SA_NODEFER) so secondary faults re-enter immediately and
    // terminate cleanly.
    sigfillset(&sa.sa_mask);
    for (int sync_sig : kSynchronousCrashSignals) {
      sigdelset(&sa.sa_mask, sync_sig);
    }
    // Keep the wrapper installed (no SA_RESETHAND) so concurrent crashes with
    // the same signal still hit the atomic guard and wait for the first crash
    // log.
    sa.sa_flags = SA_SIGINFO | SA_NODEFER | SA_ONSTACK;
    if (::sigaction(sig, &sa, nullptr) != 0) ok = false;
  }
  return ok;
}

void ResetCrashSignalsToDefault() noexcept {
  struct sigaction dfl{};
  dfl.sa_handler = SIG_DFL;
  sigemptyset(&dfl.sa_mask);
  for (const auto& [sig, _] : kSupervisorCrashSignals) {
    (void)::sigaction(sig, &dfl, nullptr);
  }
}

}  // namespace Craned::Supervisor
