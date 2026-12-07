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

#include "TaskManager.h"

#include <absl/cleanup/cleanup.h>
#include <fcntl.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <google/protobuf/util/delimited_message_util.h>
#include <grp.h>
#include <linux/fs.h>
#include <linux/magic.h>
#include <poll.h>
#include <pty.h>
#include <sys/file.h>
#include <sys/ioctl.h>
#include <sys/random.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/vfs.h>
#include <sys/wait.h>

#include <atomic>
#include <cstring>
#include <iterator>
#include <limits>
#include <span>
#include <variant>

#include "CforedClient.h"
#include "CgroupManager.h"
#include "CranedClient.h"
#include "Pmix.h"
#include "PmixCommon.h"
#include "SupervisorPublicDefs.h"
#include "SupervisorServer.h"
#include "crane/CriClient.h"
#include "crane/Logger.h"
#include "crane/OS.h"
#include "crane/PasswordEntry.h"
#include "crane/PublicHeader.h"
#include "crane/StateReason.h"
#include "crane/String.h"
#include "crane/Tracing.h"

namespace Craned::Supervisor {
namespace {

bool WriteAllFd_(int fd, const char* data, size_t len) noexcept {
  size_t written_total = 0;
  while (written_total < len) {
    const ssize_t written =
        write(fd, data + written_total, len - written_total);
    if (written > 0) {
      written_total += static_cast<size_t>(written);
      continue;
    }
    if (written < 0 && errno == EINTR) continue;
    return false;
  }
  return true;
}

bool ReadAllFd_(int fd, std::string* out, size_t max_bytes) {
  out->clear();
  char buf[4096];
  while (true) {
    const ssize_t n = read(fd, buf, sizeof(buf));
    if (n > 0) {
      if (out->size() + static_cast<size_t>(n) > max_bytes) {
        errno = EFBIG;
        return false;
      }
      out->append(buf, static_cast<size_t>(n));
      continue;
    }
    if (n == 0) return true;
    if (errno == EINTR) continue;
    return false;
  }
}

int FlockRetry_(int fd, int operation) noexcept {
  int rc = -1;
  do {
    rc = flock(fd, operation);
  } while (rc == -1 && errno == EINTR);
  return rc;
}

// Lock-free diagnostic cleaner safe inside a forked child of a multi-threaded
// supervisor (never touches RE2 or absl::Mutex).
std::string SanitizeChildDiagnosticText_(
    std::string_view raw, size_t max_len = util::kMaxStateReasonLength) {
  if (raw.empty() || max_len == 0) return {};
  std::string out;
  out.reserve(std::min(raw.size(), max_len));
  bool pending_space = false;
  for (size_t i = 0; i < raw.size();) {
    const unsigned char ch = static_cast<unsigned char>(raw[i]);
    if (ch == 0x1B && i + 1 < raw.size() && raw[i + 1] == '[') {
      i += 2;
      while (i < raw.size()) {
        const unsigned char c = static_cast<unsigned char>(raw[i++]);
        if (c >= 0x40 && c <= 0x7E) break;
      }
      pending_space = !out.empty();
      continue;
    }
    if (ch < 0x20 || ch == 0x7F || ch == ' ') {
      pending_space = !out.empty();
      ++i;
      continue;
    }
    if (pending_space) {
      out.push_back(' ');
      pending_space = false;
    }
    out.push_back(static_cast<char>(ch));
    ++i;
  }
  if (out.size() > max_len) {
    size_t cut = max_len;
    while (cut > 0 && (static_cast<unsigned char>(out[cut]) & 0xC0U) == 0x80U) {
      --cut;
    }
    out.resize(cut);
  }
  return out;
}

std::string FormatDiagnosticLine_(std::string_view reason) {
  const std::string sanitized = util::SanitizeStateReason(reason);
  if (sanitized.empty()) return {};
  return fmt::format("[Subprocess] Error: {}\n", sanitized);
}

void WriteDiagnosticLineToFd_(int fd, std::string_view reason) {
  if (fd < 0) return;
  const std::string sanitized = SanitizeChildDiagnosticText_(reason);
  if (sanitized.empty()) return;
  const std::string line = fmt::format("[Subprocess] Error: {}\n", sanitized);
  // Preserve any pre-existing content on regular files opened without O_APPEND.
  (void)lseek(fd, 0, SEEK_END);
  (void)WriteAllFd_(fd, line.data(), line.size());
}

bool SplitRawParentAndBase_(std::string_view path, std::string* parent,
                            std::string* base) {
  while (path.size() > 1 && path.back() == '/') path.remove_suffix(1);
  if (path.empty()) return false;
  const size_t slash = path.find_last_of('/');
  if (slash == std::string_view::npos) {
    *parent = ".";
    *base = std::string(path);
    return true;
  }
  if (slash == 0) {
    *parent = "/";
    *base = std::string(path.substr(1));
    return !base->empty();
  }
  *parent = std::string(path.substr(0, slash));
  *base = std::string(path.substr(slash + 1));
  return !base->empty();
}

bool SameOpenFd_(int fd_a, int fd_b) {
  if (fd_a < 0 || fd_b < 0) return false;
  struct stat st_a{};
  struct stat st_b{};
  if (fstat(fd_a, &st_a) != 0 || fstat(fd_b, &st_b) != 0) return false;
  return st_a.st_dev == st_b.st_dev && st_a.st_ino == st_b.st_ino;
}

bool ResolveNonExistentLocalTarget_(const std::string& path,
                                    struct stat* parent_st,
                                    std::string* base_name) {
  std::string cur = path;
  for (int hop = 0; hop < 16; ++hop) {
    std::string parent;
    std::string base;
    if (!SplitRawParentAndBase_(cur, &parent, &base)) return false;
    struct stat lst{};
    if (lstat(cur.c_str(), &lst) == 0 && S_ISLNK(lst.st_mode)) {
      size_t buf_len =
          lst.st_size > 0 ? static_cast<size_t>(lst.st_size) + 1 : size_t{256};
      if (buf_len > 65536) buf_len = 65536;
      std::string target(buf_len, '\0');
      ssize_t n = readlink(cur.c_str(), target.data(), target.size());
      while (n >= 0 && static_cast<size_t>(n) == target.size() &&
             target.size() < 65536) {
        target.resize(std::min<size_t>(target.size() * 2, 65536));
        n = readlink(cur.c_str(), target.data(), target.size());
      }
      if (n <= 0 || static_cast<size_t>(n) == target.size()) return false;
      target.resize(static_cast<size_t>(n));
      if (target.front() == '/') {
        cur = std::move(target);
      } else if (parent == "/") {
        cur = "/" + target;
      } else {
        cur = parent + "/" + target;
      }
      continue;
    }
    if (stat(parent.c_str(), parent_st) != 0) return false;
    *base_name = std::move(base);
    return true;
  }
  return false;
}

bool SameLocalTargetPath_(const std::string& path_a,
                          const std::string& path_b) {
  if (path_a.empty() || path_b.empty()) return false;
  struct stat st_a{};
  struct stat st_b{};
  const bool has_a = (stat(path_a.c_str(), &st_a) == 0);
  const int err_a = has_a ? 0 : errno;
  const bool has_b = (stat(path_b.c_str(), &st_b) == 0);
  const int err_b = has_b ? 0 : errno;
  if (has_a && has_b) {
    return st_a.st_dev == st_b.st_dev && st_a.st_ino == st_b.st_ino;
  }
  if ((has_a && err_b == ENOENT) || (has_b && err_a == ENOENT)) {
    return false;
  }
  struct stat p_st_a{};
  struct stat p_st_b{};
  std::string base_a;
  std::string base_b;
  if (ResolveNonExistentLocalTarget_(path_a, &p_st_a, &base_a) &&
      ResolveNonExistentLocalTarget_(path_b, &p_st_b, &base_b) &&
      base_a == base_b) {
    return p_st_a.st_dev == p_st_b.st_dev && p_st_a.st_ino == p_st_b.st_ino;
  }
  return path_a == path_b;
}

bool PrecheckReadableLocalTarget_(const std::string& path, int* out_errno) {
  if (path.empty()) {
    if (out_errno != nullptr) *out_errno = ENOENT;
    return false;
  }
  struct stat st{};
  if (stat(path.c_str(), &st) != 0) {
    if (out_errno != nullptr) *out_errno = errno;
    return false;
  }
  if (S_ISSOCK(st.st_mode)) {
    if (out_errno != nullptr) *out_errno = ENXIO;
    return false;
  }
  if (access(path.c_str(), R_OK) != 0) {
    if (out_errno != nullptr) *out_errno = errno;
    return false;
  }
  return true;
}

bool PrecheckWritableLocalTarget_(const std::string& path, int* out_errno) {
  auto fail = [out_errno](int err_no) {
    if (out_errno != nullptr) *out_errno = err_no;
    return false;
  };
  if (path.empty()) return fail(ENOENT);

  struct stat st{};
  if (stat(path.c_str(), &st) == 0) {
    if (S_ISDIR(st.st_mode)) return fail(EISDIR);
    if (S_ISSOCK(st.st_mode)) return fail(ENXIO);
    if (access(path.c_str(), W_OK) != 0) return fail(errno);
    return true;
  }
  const int stat_err = errno;
  if (stat_err != ENOENT) return fail(stat_err);

  // Target does not exist yet (or is a dangling symlink). Walk any symlink
  // chain read-only and verify the final parent directory exists and allows
  // creating the target without creating or modifying any files.
  std::string cur = path;
  for (int hop = 0; hop < 40; ++hop) {
    const bool trailing_slash = cur.size() > 1 && cur.back() == '/';
    std::string parent;
    std::string base;
    if (!SplitRawParentAndBase_(cur, &parent, &base)) {
      return fail(trailing_slash ? EISDIR : ENOENT);
    }
    if (trailing_slash) {
      struct stat parent_st{};
      if (stat(parent.c_str(), &parent_st) != 0) return fail(errno);
      if (!S_ISDIR(parent_st.st_mode)) return fail(ENOTDIR);
      return fail(EISDIR);
    }

    struct stat lst{};
    if (lstat(cur.c_str(), &lst) == 0) {
      if (S_ISLNK(lst.st_mode)) {
        size_t buf_len = lst.st_size > 0 ? static_cast<size_t>(lst.st_size) + 1
                                         : size_t{256};
        if (buf_len > 65536) buf_len = 65536;
        std::string target(buf_len, '\0');
        ssize_t n = readlink(cur.c_str(), target.data(), target.size());
        while (n >= 0 && static_cast<size_t>(n) == target.size() &&
               target.size() < 65536) {
          target.resize(std::min<size_t>(target.size() * 2, 65536));
          n = readlink(cur.c_str(), target.data(), target.size());
        }
        if (n < 0) return fail(errno);
        if (n == 0) return fail(ENOENT);
        if (static_cast<size_t>(n) == target.size()) return fail(ENAMETOOLONG);
        target.resize(static_cast<size_t>(n));
        if (target.front() == '/') {
          cur = std::move(target);
        } else if (parent == "/") {
          cur = "/" + target;
        } else {
          cur = parent + "/" + target;
        }
        continue;
      }
      if (S_ISDIR(lst.st_mode)) return fail(EISDIR);
      if (S_ISSOCK(lst.st_mode)) return fail(ENXIO);
      if (access(cur.c_str(), W_OK) != 0) return fail(errno);
      return true;
    }
    const int lstat_err = errno;
    if (lstat_err != ENOENT) return fail(lstat_err);

    struct stat parent_st{};
    if (stat(parent.c_str(), &parent_st) != 0) return fail(errno);
    if (!S_ISDIR(parent_st.st_mode)) return fail(ENOTDIR);
    if (access(parent.c_str(), W_OK | X_OK) != 0) return fail(errno);
    errno = 0;
    const long name_max = pathconf(parent.c_str(), _PC_NAME_MAX);
    if (name_max > 0 && base.size() > static_cast<size_t>(name_max)) {
      return fail(ENAMETOOLONG);
    }
    return true;
  }
  return fail(ELOOP);
}

void AppendDiagnosticToSeparateLocalFile_(const std::string& error_path,
                                          const std::string& output_path,
                                          std::string_view reason) {
  // Only write startup diagnostics to an explicitly configured separate local
  // stderr file as the already-dropped job user; never fall back to stdout,
  // create parent directories, or truncate pre-existing content.
  if (error_path.empty() || SameLocalTargetPath_(error_path, output_path)) {
    return;
  }
  const int fd =
      open(error_path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd == -1) return;
  WriteDiagnosticLineToFd_(fd, reason);
  close(fd);
}

bool IsRegularFd_(int fd, bool* is_regular) {
  if (fd < 0) {
    *is_regular = false;
    return true;
  }
  struct stat st{};
  if (fstat(fd, &st) != 0) return false;
  *is_regular = S_ISREG(st.st_mode);
  return true;
}

bool TruncateRegularFd_(int fd) {
  if (fd < 0) return true;
  struct stat st{};
  if (fstat(fd, &st) != 0) return false;
  if (!S_ISREG(st.st_mode)) return true;
  if (ftruncate(fd, 0) != 0) return false;
  return lseek(fd, 0, SEEK_SET) != -1;
}

bool TruncateConfiguredLocalFiles_(
    int stdout_fd, const std::string& stdout_path, bool truncate_stdout,
    int stderr_fd, const std::string& stderr_path, bool truncate_stderr,
    int stdout_diag_fd, std::string* error_reason, int* fail_diag_fd) {
  if (!truncate_stdout && !truncate_stderr) return true;
  bool is_reg_out = false;
  bool is_reg_err = false;
  if (truncate_stdout && !IsRegularFd_(stdout_fd, &is_reg_out)) {
    const int err_no = errno;
    if (error_reason != nullptr) {
      *error_reason = fmt::format("Failed to truncate output file '{}': {}",
                                  stdout_path, strerror(err_no));
    }
    if (fail_diag_fd != nullptr) *fail_diag_fd = stdout_diag_fd;
    return false;
  }
  if (truncate_stderr && !IsRegularFd_(stderr_fd, &is_reg_err)) {
    const int err_no = errno;
    if (error_reason != nullptr) {
      *error_reason = fmt::format("Failed to truncate error file '{}': {}",
                                  stderr_path, strerror(err_no));
    }
    if (fail_diag_fd != nullptr) *fail_diag_fd = -1;
    return false;
  }
  if (is_reg_out && !TruncateRegularFd_(stdout_fd)) {
    const int err_no = errno;
    if (error_reason != nullptr) {
      *error_reason = fmt::format("Failed to truncate output file '{}': {}",
                                  stdout_path, strerror(err_no));
    }
    if (fail_diag_fd != nullptr) *fail_diag_fd = stdout_diag_fd;
    return false;
  }
  if (is_reg_err && !TruncateRegularFd_(stderr_fd)) {
    const int err_no = errno;
    if (error_reason != nullptr) {
      *error_reason = fmt::format("Failed to truncate error file '{}': {}",
                                  stderr_path, strerror(err_no));
    }
    if (fail_diag_fd != nullptr) *fail_diag_fd = -1;
    return false;
  }
  return true;
}

enum class JobFsStage : uint8_t {
  kOk = 0,
  kDropPriv,
  kCwdOpen,
  kLogDirCreate,
  kLogDirOpen,
  kLogDirOwner,
  kLogDirAccess,
  kConfigExists,
  kConfigOpen,
  kConfigOwner,
  kLockExists,
  kLockOpen,
  kLockOwner,
  kLogFileOpen,
  kLogFileType,
  kLogFileOwner,
  kLogFilePerms,
  kPublishFile,
  kUnlinkFailed,
};

struct JobFsResult {
  JobFsStage stage{JobFsStage::kOk};
  int err_no{0};
  bool created{false};
  bool flock_ok{false};
  dev_t dev{0};
  ino_t ino{0};
  dev_t dev2{0};
  ino_t ino2{0};
  int fd_count{0};
};

std::string GeneratePodAttemptId_() {
  static std::atomic<uint64_t> fallback_seq{0};
  std::array<uint8_t, 16> raw{};
  size_t filled = 0;
  while (filled < raw.size()) {
    const ssize_t n = getrandom(raw.data() + filled, raw.size() - filled, 0);
    if (n > 0) {
      filled += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    break;
  }
  if (filled < raw.size()) {
    const uint64_t a =
        static_cast<uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count()) ^
        (static_cast<uint64_t>(getpid()) << 32);
    const uint64_t b = fallback_seq.fetch_add(1, std::memory_order_relaxed) + 1;
    std::memcpy(raw.data(), &a, sizeof(a));
    std::memcpy(raw.data() + sizeof(a), &b, sizeof(b));
  }
  std::string hex;
  hex.reserve(raw.size() * 2);
  for (uint8_t byte : raw) {
    fmt::format_to(std::back_inserter(hex), "{:02x}", byte);
  }
  return hex;
}

bool IsLocalFlockFilesystem_(int dir_fd) noexcept {
  struct statfs sfs{};
  if (fstatfs(dir_fd, &sfs) != 0) return false;
  switch (static_cast<uint64_t>(sfs.f_type)) {
  case EXT4_SUPER_MAGIC:
  case TMPFS_MAGIC:
  case BTRFS_SUPER_MAGIC:
  case OVERLAYFS_SUPER_MAGIC:
  case RAMFS_MAGIC:
  case ECRYPTFS_SUPER_MAGIC:
  case 0x58465342ULL:  // XFS_SUPER_MAGIC
  case 0xF2F52010ULL:  // F2FS_SUPER_MAGIC
    return true;
  default:
    return false;
  }
}

bool SendJobFsResult_(int sock, const JobFsResult& res,
                      const int fds[2]) noexcept {
  struct iovec iov{
      .iov_base = const_cast<JobFsResult*>(&res),
      .iov_len = sizeof(res),
  };
  union {
    char buf[CMSG_SPACE(sizeof(int) * 2)];
    struct cmsghdr align;
  } ctrl{};
  struct msghdr msg{};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  if (res.fd_count > 0 && res.fd_count <= 2) {
    msg.msg_control = ctrl.buf;
    msg.msg_controllen = CMSG_SPACE(sizeof(int) * res.fd_count);
    struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type = SCM_RIGHTS;
    cmsg->cmsg_len = CMSG_LEN(sizeof(int) * res.fd_count);
    std::memcpy(CMSG_DATA(cmsg), fds, sizeof(int) * res.fd_count);
  }
  ssize_t sent = -1;
  do {
    sent = sendmsg(sock, &msg, MSG_NOSIGNAL);
  } while (sent == -1 && errno == EINTR);
  return sent == static_cast<ssize_t>(sizeof(res));
}

bool RecvJobFsResult_(int sock, JobFsResult* res, int out_fds[2]) noexcept {
  out_fds[0] = -1;
  out_fds[1] = -1;
  struct iovec iov{
      .iov_base = res,
      .iov_len = sizeof(*res),
  };
  union {
    char buf[CMSG_SPACE(sizeof(int) * 2)];
    struct cmsghdr align;
  } ctrl{};
  struct msghdr msg{};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = ctrl.buf;
  msg.msg_controllen = sizeof(ctrl.buf);

  ssize_t recvd = -1;
  do {
    recvd = recvmsg(sock, &msg, MSG_CMSG_CLOEXEC);
  } while (recvd == -1 && errno == EINTR);
  if (recvd != static_cast<ssize_t>(sizeof(*res))) return false;

  int received_fds = 0;
  for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg != nullptr;
       cmsg = CMSG_NXTHDR(&msg, cmsg)) {
    if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS &&
        cmsg->cmsg_len >= CMSG_LEN(0)) {
      const size_t data_len = cmsg->cmsg_len - CMSG_LEN(0);
      const int count = static_cast<int>(data_len / sizeof(int));
      for (int i = 0; i < count; ++i) {
        int fd = -1;
        std::memcpy(&fd, CMSG_DATA(cmsg) + i * sizeof(int), sizeof(int));
        if (received_fds < 2) {
          out_fds[received_fds++] = fd;
        } else if (fd >= 0) {
          close(fd);
        }
      }
    }
  }
  if ((msg.msg_flags & MSG_CTRUNC) != 0 || received_fds < res->fd_count) {
    for (int i = 0; i < 2; ++i) {
      if (out_fds[i] >= 0) {
        close(out_fds[i]);
        out_fds[i] = -1;
      }
    }
    return false;
  }
  return true;
}

// Runs a strictly async-signal-safe filesystem operation under the job's
// effective UID and authorized execution groups (gids[0] = effective GID,
// gids[1:] = supplementary GIDs). In privileged processes this forks a
// single-threaded helper child and transfers resulting descriptors via
// SCM_RIGHTS so multi-threaded supervisor credentials are never mutated.
template <typename Fn>
bool RunAsJobIdentity_(uid_t uid, std::span<const gid_t> gids, Fn&& fn,
                       JobFsResult* out_res, int out_fds[2]) {
  *out_res = JobFsResult{};
  out_fds[0] = -1;
  out_fds[1] = -1;
  if (gids.empty()) {
    out_res->stage = JobFsStage::kDropPriv;
    out_res->err_no = EINVAL;
    return true;
  }

  if (geteuid() != 0) {
    if (uid != geteuid() || gids.front() != getegid()) {
      out_res->stage = JobFsStage::kDropPriv;
      out_res->err_no = EPERM;
      return true;
    }
    fn(*out_res, out_fds);
    return true;
  }

  int sv[2]{-1, -1};
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sv) != 0) {
    out_res->stage = JobFsStage::kDropPriv;
    out_res->err_no = errno;
    return false;
  }

  const pid_t pid = fork();
  if (pid < 0) {
    const int err_no = errno;
    close(sv[0]);
    close(sv[1]);
    out_res->stage = JobFsStage::kDropPriv;
    out_res->err_no = err_no;
    return false;
  }

  if (pid == 0) {
    close(sv[0]);
    JobFsResult res{};
    int fds[2]{-1, -1};
    umask(0077);
    if (setgroups(gids.size(), gids.data()) != 0 ||
        setresgid(gids.front(), gids.front(), gids.front()) != 0 ||
        setresuid(uid, uid, uid) != 0) {
      res.stage = JobFsStage::kDropPriv;
      res.err_no = errno;
    } else {
      fn(res, fds);
    }
    (void)SendJobFsResult_(sv[1], res, fds);
    if (fds[0] >= 0) close(fds[0]);
    if (fds[1] >= 0) close(fds[1]);
    close(sv[1]);
    _exit(0);
  }

  close(sv[1]);
  const bool recvd = RecvJobFsResult_(sv[0], out_res, out_fds);
  close(sv[0]);
  int status = 0;
  while (waitpid(pid, &status, 0) == -1 && errno == EINTR) {}
  return recvd;
}

int OpenOrCreateJobLogDirFdAsCurrentUser_(const char* cwd,
                                          const char* log_dir_name, uid_t uid,
                                          gid_t egid, bool create_if_missing,
                                          JobFsResult& res) noexcept {
  const int cwd_fd = open(cwd, O_PATH | O_DIRECTORY | O_CLOEXEC);
  if (cwd_fd == -1) {
    res.stage = JobFsStage::kCwdOpen;
    res.err_no = errno;
    return -1;
  }

  if (create_if_missing) {
    if (mkdirat(cwd_fd, log_dir_name, 0700) == 0) {
      const int dir_fd =
          openat(cwd_fd, log_dir_name,
                 O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
      const int open_errno = errno;
      close(cwd_fd);
      if (dir_fd == -1) {
        res.stage = JobFsStage::kLogDirOpen;
        res.err_no = open_errno;
        return -1;
      }
      struct stat st{};
      if (fstat(dir_fd, &st) != 0 || !S_ISDIR(st.st_mode)) {
        res.stage = JobFsStage::kLogDirOpen;
        res.err_no = errno != 0 ? errno : ENOTDIR;
        close(dir_fd);
        return -1;
      }
      if (st.st_uid != uid) {
        res.stage = JobFsStage::kLogDirOwner;
        res.err_no = EACCES;
        close(dir_fd);
        return -1;
      }
      if (fchmod(dir_fd, 0700) != 0 ||
          fchown(dir_fd, static_cast<uid_t>(-1), egid) != 0) {
        res.stage = JobFsStage::kLogDirCreate;
        res.err_no = errno;
        close(dir_fd);
        return -1;
      }
      return dir_fd;
    }
    if (errno != EEXIST) {
      res.stage = JobFsStage::kLogDirCreate;
      res.err_no = errno;
      close(cwd_fd);
      return -1;
    }
  }

  const int dir_fd = openat(cwd_fd, log_dir_name,
                            O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  const int open_errno = errno;
  close(cwd_fd);
  if (dir_fd == -1) {
    res.stage = JobFsStage::kLogDirOpen;
    res.err_no = open_errno;
    return -1;
  }
  struct stat st{};
  if (fstat(dir_fd, &st) != 0 || !S_ISDIR(st.st_mode)) {
    res.stage = JobFsStage::kLogDirOpen;
    res.err_no = errno != 0 ? errno : ENOTDIR;
    close(dir_fd);
    return -1;
  }
  if (st.st_uid != uid) {
    res.stage = JobFsStage::kLogDirOwner;
    res.err_no = EACCES;
    close(dir_fd);
    return -1;
  }
  return dir_fd;
}

std::string FormatCwdOpenError_(const std::string& cwd, int err_no) {
  if (err_no == ENOENT) {
    return fmt::format("Working directory '{}' does not exist", cwd);
  }
  if (err_no == ENOTDIR) {
    return fmt::format("Working directory '{}' is not a directory", cwd);
  }
  return fmt::format("Failed to access working directory '{}': {}", cwd,
                     strerror(err_no));
}

bool ValidateHostWorkingDirAndPodMetadataAbsence_(
    const std::string& cwd, const std::string& log_dir_name,
    const std::string& config_name, const std::string& lock_name, uid_t uid,
    std::span<const gid_t> gids, std::string* error_reason) {
  if (cwd.empty()) {
    if (error_reason != nullptr) *error_reason = "Working directory is empty";
    return false;
  }
  const char* cwd_cstr = cwd.c_str();
  const char* log_dir_cstr = log_dir_name.c_str();
  const char* config_cstr = config_name.c_str();
  const char* lock_cstr = lock_name.c_str();
  JobFsResult res{};
  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [cwd_cstr, log_dir_cstr, config_cstr, lock_cstr, uid](
          JobFsResult& r, int /*out_fds*/[2]) noexcept {
        const int cwd_fd = open(cwd_cstr, O_PATH | O_DIRECTORY | O_CLOEXEC);
        if (cwd_fd == -1) {
          r.stage = JobFsStage::kCwdOpen;
          r.err_no = errno;
          return;
        }
        const int dir_fd =
            openat(cwd_fd, log_dir_cstr,
                   O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        const int dir_errno = errno;
        close(cwd_fd);
        if (dir_fd == -1) {
          if (dir_errno == ENOENT) {
            r.stage = JobFsStage::kOk;
            return;
          }
          r.stage = JobFsStage::kLogDirOpen;
          r.err_no = dir_errno;
          return;
        }
        struct stat dir_st{};
        if (fstat(dir_fd, &dir_st) != 0 || !S_ISDIR(dir_st.st_mode)) {
          r.stage = JobFsStage::kLogDirOpen;
          r.err_no = errno != 0 ? errno : ENOTDIR;
          close(dir_fd);
          return;
        }
        if (dir_st.st_uid != uid) {
          r.stage = JobFsStage::kLogDirOwner;
          r.err_no = EACCES;
          close(dir_fd);
          return;
        }
        struct stat entry_st{};
        if (fstatat(dir_fd, config_cstr, &entry_st, AT_SYMLINK_NOFOLLOW) == 0) {
          r.stage = JobFsStage::kConfigExists;
          r.err_no = EEXIST;
        } else if (errno != ENOENT) {
          r.stage = JobFsStage::kConfigOpen;
          r.err_no = errno;
        } else if (fstatat(dir_fd, lock_cstr, &entry_st, AT_SYMLINK_NOFOLLOW) ==
                   0) {
          r.stage = JobFsStage::kLockExists;
          r.err_no = EEXIST;
        } else if (errno != ENOENT) {
          r.stage = JobFsStage::kLockOpen;
          r.err_no = errno;
        }
        close(dir_fd);
      },
      &res, fds);
  for (int fd : fds) {
    if (fd >= 0) close(fd);
  }
  if (!ok) {
    if (error_reason != nullptr) {
      *error_reason = "Failed to validate host working directory";
    }
    return false;
  }
  switch (res.stage) {
  case JobFsStage::kOk:
    return true;
  case JobFsStage::kCwdOpen:
    if (error_reason != nullptr) {
      *error_reason = FormatCwdOpenError_(cwd, res.err_no);
    }
    return false;
  case JobFsStage::kConfigExists:
    if (error_reason != nullptr) {
      *error_reason = "Pod configuration file already exists";
    }
    return false;
  case JobFsStage::kLockExists:
    if (error_reason != nullptr) {
      *error_reason = "Pod metadata lock file already exists";
    }
    return false;
  case JobFsStage::kLogDirOwner:
    if (error_reason != nullptr) {
      *error_reason =
          "Failed to prepare container log directory: unexpected directory "
          "owner";
    }
    return false;
  default:
    if (error_reason != nullptr) {
      *error_reason =
          fmt::format("Failed to prepare container log directory: {}",
                      strerror(res.err_no));
    }
    return false;
  }
}

bool PreparePodLogDirAsJobUser_(const std::string& cwd,
                                const std::string& log_dir_name,
                                const std::string& config_name,
                                const std::string& lock_name, uid_t uid,
                                std::span<const gid_t> gids, int* out_dir_fd,
                                std::string* error_reason) {
  *out_dir_fd = -1;
  const char* cwd_cstr = cwd.c_str();
  const char* log_dir_cstr = log_dir_name.c_str();
  const char* config_cstr = config_name.c_str();
  const char* lock_cstr = lock_name.c_str();
  const gid_t egid = gids.empty() ? 0 : gids.front();
  JobFsResult res{};
  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [cwd_cstr, log_dir_cstr, config_cstr, lock_cstr, uid, egid](
          JobFsResult& r, int out_fds[2]) noexcept {
        const int dir_fd = OpenOrCreateJobLogDirFdAsCurrentUser_(
            cwd_cstr, log_dir_cstr, uid, egid, /*create_if_missing=*/true, r);
        if (dir_fd == -1) return;
        if (faccessat(dir_fd, ".", W_OK | X_OK, 0) != 0) {
          r.stage = JobFsStage::kLogDirAccess;
          r.err_no = errno;
          close(dir_fd);
          return;
        }
        const bool dir_locked = (FlockRetry_(dir_fd, LOCK_EX) == 0);
        auto unlock_dir = [dir_fd, dir_locked]() noexcept {
          if (dir_locked) (void)FlockRetry_(dir_fd, LOCK_UN);
        };
        struct stat entry_st{};
        if (fstatat(dir_fd, config_cstr, &entry_st, AT_SYMLINK_NOFOLLOW) == 0) {
          r.stage = JobFsStage::kConfigExists;
          r.err_no = EEXIST;
          unlock_dir();
          close(dir_fd);
          return;
        }
        if (errno != ENOENT) {
          r.stage = JobFsStage::kConfigOpen;
          r.err_no = errno;
          unlock_dir();
          close(dir_fd);
          return;
        }
        if (fstatat(dir_fd, lock_cstr, &entry_st, AT_SYMLINK_NOFOLLOW) == 0) {
          r.stage = JobFsStage::kLockExists;
          r.err_no = EEXIST;
          unlock_dir();
          close(dir_fd);
          return;
        }
        if (errno != ENOENT) {
          r.stage = JobFsStage::kLockOpen;
          r.err_no = errno;
          unlock_dir();
          close(dir_fd);
          return;
        }
        unlock_dir();
        out_fds[0] = dir_fd;
        r.fd_count = 1;
        r.stage = JobFsStage::kOk;
      },
      &res, fds);
  if (!ok) {
    for (int fd : fds) {
      if (fd >= 0) close(fd);
    }
    if (error_reason != nullptr) {
      *error_reason = "Failed to prepare container log directory";
    }
    return false;
  }
  if (res.stage != JobFsStage::kOk || fds[0] < 0) {
    for (int fd : fds) {
      if (fd >= 0) close(fd);
    }
    if (error_reason != nullptr) {
      if (res.stage == JobFsStage::kCwdOpen) {
        *error_reason = FormatCwdOpenError_(cwd, res.err_no);
      } else if (res.stage == JobFsStage::kConfigExists) {
        *error_reason = "Pod configuration file already exists";
      } else if (res.stage == JobFsStage::kLockExists) {
        *error_reason = "Pod metadata lock file already exists";
      } else if (res.stage == JobFsStage::kLogDirOwner) {
        *error_reason =
            "Failed to create container log directory: unexpected directory "
            "owner";
      } else {
        *error_reason =
            fmt::format("Failed to create container log directory: {}",
                        strerror(res.err_no));
      }
    }
    return false;
  }
  if (fds[1] >= 0) close(fds[1]);
  *out_dir_fd = fds[0];
  return true;
}

bool PublishOneAtomicNoReplace_(int dir_fd, const char* file_cstr,
                                const char* tmp_cstr, const char* data,
                                size_t len, gid_t egid, bool force_no_linkat,
                                dev_t* out_dev, ino_t* out_ino,
                                int* out_errno) noexcept {
  const int tmp_fd =
      openat(dir_fd, tmp_cstr,
             O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
  if (tmp_fd == -1) {
    *out_errno = errno;
    return false;
  }
  if (fchmod(tmp_fd, 0600) != 0 ||
      fchown(tmp_fd, static_cast<uid_t>(-1), egid) != 0 ||
      !WriteAllFd_(tmp_fd, data, len)) {
    const int err_no = errno != 0 ? errno : EIO;
    close(tmp_fd);
    (void)unlinkat(dir_fd, tmp_cstr, 0);
    *out_errno = err_no;
    return false;
  }
  struct stat st{};
  if (fstat(tmp_fd, &st) != 0 || !S_ISREG(st.st_mode)) {
    const int err_no = errno != 0 ? errno : EINVAL;
    close(tmp_fd);
    (void)unlinkat(dir_fd, tmp_cstr, 0);
    *out_errno = err_no;
    return false;
  }
  close(tmp_fd);

  int link_errno = EOPNOTSUPP;
  if (!force_no_linkat) {
    if (linkat(dir_fd, tmp_cstr, dir_fd, file_cstr, 0) == 0) {
      (void)unlinkat(dir_fd, tmp_cstr, 0);
      *out_dev = st.st_dev;
      *out_ino = st.st_ino;
      return true;
    }
    link_errno = errno;
  }
  if (link_errno == EPERM || link_errno == EOPNOTSUPP || link_errno == ENOSYS) {
    // Keep atomic visibility without overwriting when hard links are
    // unavailable; never fall back to creating and writing at the final path.
    if (syscall(SYS_renameat2, dir_fd, tmp_cstr, dir_fd, file_cstr,
                RENAME_NOREPLACE) == 0) {
      *out_dev = st.st_dev;
      *out_ino = st.st_ino;
      return true;
    }
    const int rename_errno = errno;
    (void)unlinkat(dir_fd, tmp_cstr, 0);
    *out_errno = rename_errno;
    return false;
  }
  (void)unlinkat(dir_fd, tmp_cstr, 0);
  *out_errno = link_errno;
  return false;
}

bool PublishPodMetadataPairAsJobUser_(
    int dir_fd, const std::string& config_name, std::string_view config_content,
    const std::string& lock_name, std::string_view lock_content, uid_t uid,
    std::span<const gid_t> gids, bool force_no_linkat, dev_t* out_cfg_dev,
    ino_t* out_cfg_ino, dev_t* out_lock_dev, ino_t* out_lock_ino,
    int* out_errno) {
  static std::atomic<uint64_t> tmp_seq{0};
  const uint64_t seq = tmp_seq.fetch_add(1, std::memory_order_relaxed);
  const std::string cfg_tmp =
      fmt::format("{}.tmp.{}.{}", config_name, getpid(), seq);
  const std::string lock_tmp =
      fmt::format("{}.tmp.{}.{}", lock_name, getpid(), seq);
  const char* cfg_cstr = config_name.c_str();
  const char* cfg_tmp_cstr = cfg_tmp.c_str();
  const char* cfg_data = config_content.data();
  const size_t cfg_len = config_content.size();
  const char* lock_cstr = lock_name.c_str();
  const char* lock_tmp_cstr = lock_tmp.c_str();
  const char* lock_data = lock_content.data();
  const size_t lock_len = lock_content.size();
  const gid_t egid = gids.empty() ? 0 : gids.front();

  JobFsResult res{};
  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [dir_fd, cfg_cstr, cfg_tmp_cstr, cfg_data, cfg_len, lock_cstr,
       lock_tmp_cstr, lock_data, lock_len, uid, egid,
       force_no_linkat](JobFsResult& r, int /*out_fds*/[2]) noexcept {
        struct stat dir_st{};
        if (fstat(dir_fd, &dir_st) != 0 || !S_ISDIR(dir_st.st_mode)) {
          r.stage = JobFsStage::kLogDirOpen;
          r.err_no = errno != 0 ? errno : ENOTDIR;
          return;
        }
        if (dir_st.st_uid != uid) {
          r.stage = JobFsStage::kLogDirOwner;
          r.err_no = EACCES;
          return;
        }

        const bool dir_locked = (FlockRetry_(dir_fd, LOCK_EX) == 0);
        auto unlock_dir = [dir_fd, dir_locked]() noexcept {
          if (dir_locked) (void)FlockRetry_(dir_fd, LOCK_UN);
        };

        struct stat existing_st{};
        if (fstatat(dir_fd, cfg_cstr, &existing_st, AT_SYMLINK_NOFOLLOW) == 0) {
          r.stage = JobFsStage::kConfigExists;
          r.err_no = EEXIST;
          unlock_dir();
          return;
        } else if (errno != ENOENT) {
          r.stage = JobFsStage::kConfigOpen;
          r.err_no = errno;
          unlock_dir();
          return;
        }
        if (fstatat(dir_fd, lock_cstr, &existing_st, AT_SYMLINK_NOFOLLOW) ==
            0) {
          r.stage = JobFsStage::kLockExists;
          r.err_no = EEXIST;
          unlock_dir();
          return;
        } else if (errno != ENOENT) {
          r.stage = JobFsStage::kLockOpen;
          r.err_no = errno;
          unlock_dir();
          return;
        }

        dev_t lock_dev = 0;
        ino_t lock_ino = 0;
        int pub_errno = 0;
        if (!PublishOneAtomicNoReplace_(
                dir_fd, lock_cstr, lock_tmp_cstr, lock_data, lock_len, egid,
                force_no_linkat, &lock_dev, &lock_ino, &pub_errno)) {
          r.stage = JobFsStage::kPublishFile;
          r.err_no = pub_errno;
          unlock_dir();
          return;
        }

        dev_t cfg_dev = 0;
        ino_t cfg_ino = 0;
        if (!PublishOneAtomicNoReplace_(
                dir_fd, cfg_cstr, cfg_tmp_cstr, cfg_data, cfg_len, egid,
                force_no_linkat, &cfg_dev, &cfg_ino, &pub_errno)) {
          // Roll back the lock file published for this attempt before
          // unlocking.
          struct stat check_st{};
          if (fstatat(dir_fd, lock_cstr, &check_st, AT_SYMLINK_NOFOLLOW) == 0 &&
              S_ISREG(check_st.st_mode) && check_st.st_uid == uid &&
              check_st.st_dev == lock_dev && check_st.st_ino == lock_ino) {
            (void)unlinkat(dir_fd, lock_cstr, 0);
          }
          r.stage = JobFsStage::kPublishFile;
          r.err_no = pub_errno;
          unlock_dir();
          return;
        }

        unlock_dir();
        r.stage = JobFsStage::kOk;
        r.dev = cfg_dev;
        r.ino = cfg_ino;
        r.dev2 = lock_dev;
        r.ino2 = lock_ino;
      },
      &res, fds);
  for (int fd : fds) {
    if (fd >= 0) close(fd);
  }
  if (!ok || res.stage != JobFsStage::kOk) {
    if (out_errno != nullptr) *out_errno = res.err_no != 0 ? res.err_no : EIO;
    return false;
  }
  if (out_cfg_dev != nullptr) *out_cfg_dev = res.dev;
  if (out_cfg_ino != nullptr) *out_cfg_ino = res.ino;
  if (out_lock_dev != nullptr) *out_lock_dev = res.dev2;
  if (out_lock_ino != nullptr) *out_lock_ino = res.ino2;
  return true;
}

bool UnlinkPodMetadataAsJobUser_(int dir_fd, bool owns_cfg,
                                 const std::string& cfg_name, dev_t cfg_dev,
                                 ino_t cfg_ino, bool owns_lock,
                                 const std::string& lock_name, dev_t lock_dev,
                                 ino_t lock_ino, uid_t uid,
                                 std::span<const gid_t> gids, int* out_errno) {
  const char* cfg_cstr = owns_cfg ? cfg_name.c_str() : "";
  const char* lock_cstr = owns_lock ? lock_name.c_str() : "";
  JobFsResult res{};
  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [dir_fd, owns_cfg, cfg_cstr, cfg_dev, cfg_ino, owns_lock, lock_cstr,
       lock_dev, lock_ino, uid](JobFsResult& r, int /*out_fds*/[2]) noexcept {
        struct stat dir_st{};
        if (fstat(dir_fd, &dir_st) != 0 || !S_ISDIR(dir_st.st_mode)) {
          r.stage = JobFsStage::kLogDirOpen;
          r.err_no = errno != 0 ? errno : ENOTDIR;
          return;
        }
        if (dir_st.st_uid != uid) {
          r.stage = JobFsStage::kLogDirOwner;
          r.err_no = EACCES;
          return;
        }

        const bool dir_locked = (FlockRetry_(dir_fd, LOCK_EX) == 0);
        auto unlock_dir = [dir_fd, dir_locked]() noexcept {
          if (dir_locked) (void)FlockRetry_(dir_fd, LOCK_UN);
        };

        auto unlink_one = [dir_fd, uid](bool owned, const char* name, dev_t dev,
                                        ino_t ino, int* first_err) noexcept {
          if (!owned || name[0] == '\0') return;
          struct stat st{};
          if (fstatat(dir_fd, name, &st, AT_SYMLINK_NOFOLLOW) != 0) {
            if (errno != ENOENT && *first_err == 0) *first_err = errno;
            return;
          }
          if (!S_ISREG(st.st_mode) || st.st_uid != uid || st.st_dev != dev ||
              st.st_ino != ino) {
            return;
          }
          if (unlinkat(dir_fd, name, 0) != 0 && errno != ENOENT &&
              *first_err == 0) {
            *first_err = errno;
          }
        };

        int first_err = 0;
        unlink_one(owns_cfg, cfg_cstr, cfg_dev, cfg_ino, &first_err);
        unlink_one(owns_lock, lock_cstr, lock_dev, lock_ino, &first_err);
        unlock_dir();
        if (first_err != 0) {
          r.stage = JobFsStage::kUnlinkFailed;
          r.err_no = first_err;
        } else {
          r.stage = JobFsStage::kOk;
        }
      },
      &res, fds);
  for (int fd : fds) {
    if (fd >= 0) close(fd);
  }
  if (!ok || res.stage != JobFsStage::kOk) {
    if (out_errno != nullptr) *out_errno = res.err_no != 0 ? res.err_no : EIO;
    return false;
  }
  return true;
}

bool UnlinkCreatedEmptyLogFileAsJobUser_(int dir_fd, int held_log_fd,
                                         const std::string& log_name,
                                         dev_t expected_dev, ino_t expected_ino,
                                         uid_t uid,
                                         std::span<const gid_t> gids) {
  const char* log_cstr = log_name.c_str();
  JobFsResult res{};
  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [dir_fd, held_log_fd, log_cstr, expected_dev, expected_ino, uid](
          JobFsResult& r, int /*out_fds*/[2]) noexcept {
        struct stat dir_st{};
        if (fstat(dir_fd, &dir_st) != 0 || !S_ISDIR(dir_st.st_mode) ||
            dir_st.st_uid != uid) {
          r.stage = JobFsStage::kLogDirOwner;
          r.err_no = errno != 0 ? errno : EACCES;
          return;
        }
        // Acquire exclusive locks on both the log directory and the created
        // log inode under the job's authorized identity. If another attempt
        // concurrently holds a shared lock on the same inode (even while empty)
        // or the directory is no longer writable by the job user, preserve it.
        if (FlockRetry_(dir_fd, LOCK_EX) != 0) {
          r.stage = JobFsStage::kUnlinkFailed;
          r.err_no = errno;
          return;
        }
        if (FlockRetry_(held_log_fd, LOCK_EX | LOCK_NB) == 0) {
          struct stat held_st{};
          struct stat path_st{};
          const bool same_empty_file =
              fstat(held_log_fd, &held_st) == 0 && S_ISREG(held_st.st_mode) &&
              held_st.st_uid == uid && held_st.st_size == 0 &&
              held_st.st_nlink == 1 &&
              fstatat(dir_fd, log_cstr, &path_st, AT_SYMLINK_NOFOLLOW) == 0 &&
              S_ISREG(path_st.st_mode) && path_st.st_uid == uid &&
              path_st.st_dev == expected_dev &&
              path_st.st_ino == expected_ino &&
              path_st.st_dev == held_st.st_dev &&
              path_st.st_ino == held_st.st_ino && path_st.st_size == 0 &&
              path_st.st_nlink == 1;
          if (same_empty_file) {
            if (unlinkat(dir_fd, log_cstr, 0) != 0 && errno != ENOENT) {
              r.stage = JobFsStage::kUnlinkFailed;
              r.err_no = errno;
            }
          }
        }
        (void)FlockRetry_(dir_fd, LOCK_UN);
      },
      &res, fds);
  for (int fd : fds) {
    if (fd >= 0) close(fd);
  }
  return ok && res.stage == JobFsStage::kOk;
}

bool ReadPodMetadataFilesAsJobUser_(const std::string& cwd,
                                    const std::string& log_dir_name,
                                    const std::string& config_name,
                                    const std::string& lock_name, uid_t uid,
                                    std::span<const gid_t> gids,
                                    int* out_config_fd, int* out_lock_fd,
                                    JobFsResult* out_res) {
  *out_config_fd = -1;
  *out_lock_fd = -1;
  const char* cwd_cstr = cwd.c_str();
  const char* log_dir_cstr = log_dir_name.c_str();
  const char* config_cstr = config_name.c_str();
  const char* lock_cstr = lock_name.c_str();
  const gid_t egid = gids.empty() ? 0 : gids.front();

  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [cwd_cstr, log_dir_cstr, config_cstr, lock_cstr, uid, egid](
          JobFsResult& r, int out_fds[2]) noexcept {
        const int dir_fd = OpenOrCreateJobLogDirFdAsCurrentUser_(
            cwd_cstr, log_dir_cstr, uid, egid, /*create_if_missing=*/false, r);
        if (dir_fd == -1) return;

        const bool dir_locked = (FlockRetry_(dir_fd, LOCK_SH) == 0);
        auto unlock_dir = [dir_fd, dir_locked]() noexcept {
          if (dir_locked) (void)FlockRetry_(dir_fd, LOCK_UN);
        };

        const int cfg_fd =
            openat(dir_fd, config_cstr, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
        if (cfg_fd == -1) {
          r.stage = JobFsStage::kConfigOpen;
          r.err_no = errno;
          unlock_dir();
          close(dir_fd);
          return;
        }
        struct stat cfg_st{};
        if (fstat(cfg_fd, &cfg_st) != 0 || !S_ISREG(cfg_st.st_mode)) {
          r.stage = JobFsStage::kConfigOpen;
          r.err_no = errno != 0 ? errno : EINVAL;
          close(cfg_fd);
          unlock_dir();
          close(dir_fd);
          return;
        }
        // Accept job-owned metadata and legacy root-owned (0644) metadata
        // written inside the job-owned <job_id>.out directory by older
        // csupervisor releases during rolling upgrades; all CRI config and
        // sandbox bindings are still verified from trusted supervisor/CRI
        // state before use.
        if (cfg_st.st_uid != uid && cfg_st.st_uid != 0) {
          r.stage = JobFsStage::kConfigOwner;
          r.err_no = EACCES;
          close(cfg_fd);
          unlock_dir();
          close(dir_fd);
          return;
        }

        int lock_fd =
            openat(dir_fd, lock_cstr, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
        if (lock_fd == -1) {
          if (errno != ENOENT) {
            r.stage = JobFsStage::kLockOpen;
            r.err_no = errno;
            close(cfg_fd);
            unlock_dir();
            close(dir_fd);
            return;
          }
        } else {
          struct stat lock_st{};
          if (fstat(lock_fd, &lock_st) != 0 || !S_ISREG(lock_st.st_mode)) {
            r.stage = JobFsStage::kLockOpen;
            r.err_no = errno != 0 ? errno : EINVAL;
            close(lock_fd);
            close(cfg_fd);
            unlock_dir();
            close(dir_fd);
            return;
          }
          if (lock_st.st_uid != uid && lock_st.st_uid != 0) {
            r.stage = JobFsStage::kLockOwner;
            r.err_no = EACCES;
            close(lock_fd);
            close(cfg_fd);
            unlock_dir();
            close(dir_fd);
            return;
          }
        }
        unlock_dir();
        close(dir_fd);

        out_fds[0] = cfg_fd;
        if (lock_fd >= 0) {
          out_fds[1] = lock_fd;
          r.fd_count = 2;
        } else {
          r.fd_count = 1;
        }
        r.stage = JobFsStage::kOk;
      },
      out_res, fds);
  if (!ok || out_res->stage != JobFsStage::kOk || fds[0] < 0) {
    for (int fd : fds) {
      if (fd >= 0) close(fd);
    }
    return false;
  }
  *out_config_fd = fds[0];
  *out_lock_fd = fds[1];
  return true;
}

bool PrepareContainerLogFileAsJobUser_(const std::string& cwd,
                                       const std::string& log_dir_name,
                                       const std::string& log_name, uid_t uid,
                                       std::span<const gid_t> gids,
                                       int* out_dir_fd, int* out_log_fd,
                                       JobFsResult* out_res) {
  *out_dir_fd = -1;
  *out_log_fd = -1;
  const char* cwd_cstr = cwd.c_str();
  const char* log_dir_cstr = log_dir_name.c_str();
  const char* log_cstr = log_name.c_str();
  const gid_t egid = gids.empty() ? 0 : gids.front();

  int fds[2]{-1, -1};
  const bool ok = RunAsJobIdentity_(
      uid, gids,
      [cwd_cstr, log_dir_cstr, log_cstr, uid, egid](JobFsResult& r,
                                                    int out_fds[2]) noexcept {
        const int dir_fd = OpenOrCreateJobLogDirFdAsCurrentUser_(
            cwd_cstr, log_dir_cstr, uid, egid, /*create_if_missing=*/true, r);
        if (dir_fd == -1) return;

        // Serialize create/reuse/rollback mutations inside the job log
        // directory across attempts. On remote/network filesystems or when
        // flock is unsupported, still prepare the file but disable automatic
        // rollback so ownership is never guessed across non-local locks.
        const bool local_flock_fs = IsLocalFlockFilesystem_(dir_fd);
        const bool dir_locked = (FlockRetry_(dir_fd, LOCK_EX) == 0);
        auto unlock_dir = [dir_fd, dir_locked]() noexcept {
          if (dir_locked) (void)FlockRetry_(dir_fd, LOCK_UN);
        };

        int log_fd =
            openat(dir_fd, log_cstr,
                   O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
        if (log_fd != -1) {
          struct stat created_st{};
          if (fstat(log_fd, &created_st) != 0 || !S_ISREG(created_st.st_mode)) {
            r.stage = JobFsStage::kLogFileType;
            r.err_no = errno != 0 ? errno : EINVAL;
            close(log_fd);
            unlock_dir();
            close(dir_fd);
            return;
          }
          if (fchmod(log_fd, 0600) != 0 ||
              fchown(log_fd, static_cast<uid_t>(-1), egid) != 0) {
            const int perm_errno = errno;
            close(log_fd);
            (void)unlinkat(dir_fd, log_cstr, 0);
            unlock_dir();
            close(dir_fd);
            r.stage = JobFsStage::kLogFilePerms;
            r.err_no = perm_errno;
            return;
          }
          const bool log_locked = (FlockRetry_(log_fd, LOCK_SH | LOCK_NB) == 0);
          unlock_dir();
          r.stage = JobFsStage::kOk;
          r.created = true;
          r.flock_ok = local_flock_fs && dir_locked && log_locked;
          r.dev = created_st.st_dev;
          r.ino = created_st.st_ino;
          r.fd_count = 2;
          out_fds[0] = dir_fd;
          out_fds[1] = log_fd;
          return;
        }

        if (errno == EEXIST) {
          // Reuse existing log file under the job's identity without
          // truncating or altering its original permissions or group.
          log_fd = openat(dir_fd, log_cstr,
                          O_WRONLY | O_APPEND | O_NOFOLLOW | O_CLOEXEC);
          if (log_fd == -1) {
            r.stage = JobFsStage::kLogFileOpen;
            r.err_no = errno;
            unlock_dir();
            close(dir_fd);
            return;
          }
          struct stat existing_st{};
          if (fstat(log_fd, &existing_st) != 0 ||
              !S_ISREG(existing_st.st_mode)) {
            r.stage = JobFsStage::kLogFileType;
            r.err_no = errno != 0 ? errno : EINVAL;
            close(log_fd);
            unlock_dir();
            close(dir_fd);
            return;
          }
          if (existing_st.st_uid != uid) {
            r.stage = JobFsStage::kLogFileOwner;
            r.err_no = EACCES;
            close(log_fd);
            unlock_dir();
            close(dir_fd);
            return;
          }
          const bool log_locked = (FlockRetry_(log_fd, LOCK_SH | LOCK_NB) == 0);
          unlock_dir();
          close(dir_fd);
          r.stage = JobFsStage::kOk;
          r.created = false;
          r.flock_ok = local_flock_fs && log_locked;
          r.dev = existing_st.st_dev;
          r.ino = existing_st.st_ino;
          r.fd_count = 1;
          out_fds[0] = log_fd;
          return;
        }

        r.stage = JobFsStage::kLogFileOpen;
        r.err_no = errno;
        unlock_dir();
        close(dir_fd);
      },
      out_res, fds);
  if (!ok || out_res->stage != JobFsStage::kOk) {
    for (int fd : fds) {
      if (fd >= 0) close(fd);
    }
    return false;
  }
  if (out_res->created) {
    if (fds[0] < 0 || fds[1] < 0) {
      for (int fd : fds) {
        if (fd >= 0) close(fd);
      }
      return false;
    }
    *out_dir_fd = fds[0];
    *out_log_fd = fds[1];
  } else {
    if (fds[0] < 0) {
      for (int fd : fds) {
        if (fd >= 0) close(fd);
      }
      return false;
    }
    if (fds[1] >= 0) close(fds[1]);
    *out_log_fd = fds[0];
  }
  return true;
}

bool IdMappingsEqual_(
    const google::protobuf::RepeatedPtrField<cri::api::IDMapping>& a,
    const google::protobuf::RepeatedPtrField<cri::api::IDMapping>& b) {
  if (a.size() != b.size()) return false;
  for (int i = 0; i < a.size(); ++i) {
    if (a.Get(i).host_id() != b.Get(i).host_id() ||
        a.Get(i).container_id() != b.Get(i).container_id() ||
        a.Get(i).length() != b.Get(i).length()) {
      return false;
    }
  }
  return true;
}

bool NamespaceOptionsMatch_(const cri::api::NamespaceOption& actual,
                            const cri::api::NamespaceOption& expected,
                            bool check_target_id) {
  if (actual.network() != expected.network() ||
      actual.pid() != expected.pid() || actual.ipc() != expected.ipc()) {
    return false;
  }
  if (check_target_id && actual.target_id() != expected.target_id()) {
    return false;
  }
  const bool exp_pod_userns =
      expected.has_userns_options() &&
      expected.userns_options().mode() == cri::api::NamespaceMode::POD;
  const bool act_pod_userns =
      actual.has_userns_options() &&
      actual.userns_options().mode() == cri::api::NamespaceMode::POD;
  if (exp_pod_userns != act_pod_userns) return false;
  if (exp_pod_userns) {
    if (!IdMappingsEqual_(actual.userns_options().uids(),
                          expected.userns_options().uids()) ||
        !IdMappingsEqual_(actual.userns_options().gids(),
                          expected.userns_options().gids())) {
      return false;
    }
  }
  return true;
}

bool ProtoMapContainsAll_(
    const google::protobuf::Map<std::string, std::string>& actual,
    const google::protobuf::Map<std::string, std::string>& expected) {
  for (const auto& [k, v] : expected) {
    auto it = actual.find(k);
    if (it == actual.end() || it->second != v) return false;
  }
  return true;
}

std::optional<std::string> ExtractPodAttemptAnnotation_(
    const google::protobuf::Map<std::string, std::string>& annotations) {
  auto it =
      annotations.find(std::string(PodInstance::kPodAttemptAnnotationKey));
  if (it == annotations.end() || it->second.empty()) return std::nullopt;
  return it->second;
}

bool VerifyDiskPodConfigMatchesTrusted_(
    const cri::api::PodSandboxConfig& disk_cfg,
    const cri::api::PodSandboxConfig& expected_cfg,
    std::optional<std::string>* out_disk_attempt) {
  out_disk_attempt->reset();
  if (!disk_cfg.has_metadata() ||
      disk_cfg.metadata().name() != expected_cfg.metadata().name() ||
      disk_cfg.metadata().uid() != expected_cfg.metadata().uid()) {
    return false;
  }
  if (!disk_cfg.metadata().namespace_().empty() &&
      disk_cfg.metadata().namespace_() !=
          expected_cfg.metadata().namespace_()) {
    return false;
  }
  if (disk_cfg.log_directory() != expected_cfg.log_directory() ||
      disk_cfg.hostname() != expected_cfg.hostname()) {
    return false;
  }
  if (!ProtoMapContainsAll_(disk_cfg.labels(), expected_cfg.labels()) ||
      !ProtoMapContainsAll_(disk_cfg.annotations(),
                            expected_cfg.annotations())) {
    return false;
  }
#pragma push_macro("linux")
#undef linux
  if (disk_cfg.linux().cgroup_parent() !=
      expected_cfg.linux().cgroup_parent()) {
    return false;
  }
  const auto& disk_sec = disk_cfg.linux().security_context();
  const auto& exp_sec = expected_cfg.linux().security_context();
#pragma pop_macro("linux")
  if (!NamespaceOptionsMatch_(disk_sec.namespace_options(),
                              exp_sec.namespace_options(),
                              /*check_target_id=*/true)) {
    return false;
  }
  if (disk_sec.has_run_as_user() != exp_sec.has_run_as_user() ||
      (exp_sec.has_run_as_user() &&
       disk_sec.run_as_user().value() != exp_sec.run_as_user().value()) ||
      disk_sec.has_run_as_group() != exp_sec.has_run_as_group() ||
      (exp_sec.has_run_as_group() &&
       disk_sec.run_as_group().value() != exp_sec.run_as_group().value())) {
    return false;
  }
  if (disk_sec.supplemental_groups_size() !=
      exp_sec.supplemental_groups_size()) {
    return false;
  }
  for (int i = 0; i < exp_sec.supplemental_groups_size(); ++i) {
    if (disk_sec.supplemental_groups(i) != exp_sec.supplemental_groups(i)) {
      return false;
    }
  }
  if (disk_cfg.port_mappings_size() != expected_cfg.port_mappings_size()) {
    return false;
  }
  for (int i = 0; i < expected_cfg.port_mappings_size(); ++i) {
    const auto& dp = disk_cfg.port_mappings(i);
    const auto& ep = expected_cfg.port_mappings(i);
    if (dp.protocol() != ep.protocol() ||
        dp.container_port() != ep.container_port() ||
        dp.host_port() != ep.host_port() || dp.host_ip() != ep.host_ip()) {
      return false;
    }
  }
  *out_disk_attempt = ExtractPodAttemptAnnotation_(disk_cfg.annotations());
  return true;
}

bool PodSandboxMatchesTrustedJob_(
    const cri::api::PodSandbox& sandbox,
    const cri::api::PodSandboxConfig& expected_cfg) {
  if (sandbox.state() != cri::api::PodSandboxState::SANDBOX_READY) {
    return false;
  }
  if (!sandbox.has_metadata() ||
      sandbox.metadata().namespace_() != expected_cfg.metadata().namespace_() ||
      sandbox.metadata().name() != expected_cfg.metadata().name() ||
      sandbox.metadata().uid() != expected_cfg.metadata().uid()) {
    return false;
  }
  if (!ProtoMapContainsAll_(sandbox.labels(), expected_cfg.labels()) ||
      !ProtoMapContainsAll_(sandbox.annotations(),
                            expected_cfg.annotations())) {
    return false;
  }
  return true;
}

bool PodSandboxMatchesTrusted_(
    const cri::api::PodSandbox& sandbox,
    const cri::api::PodSandboxConfig& expected_cfg,
    const std::optional<std::string>& expected_attempt) {
  if (!PodSandboxMatchesTrustedJob_(sandbox, expected_cfg)) {
    return false;
  }
  const auto sb_attempt = ExtractPodAttemptAnnotation_(sandbox.annotations());
  if (expected_attempt.has_value() != sb_attempt.has_value()) return false;
  if (expected_attempt.has_value() && *expected_attempt != *sb_attempt) {
    return false;
  }
  return true;
}

bool VerifyPodSandboxStatusMatchesTrusted_(
    const cri::api::PodSandboxStatus& status,
    const std::string& expected_pod_id,
    const cri::api::PodSandboxConfig& expected_cfg,
    const std::optional<std::string>& expected_attempt,
    std::optional<std::string>* out_status_attempt, std::string* fail_reason) {
  out_status_attempt->reset();
  if (status.state() != cri::api::PodSandboxState::SANDBOX_READY) {
    if (fail_reason != nullptr) *fail_reason = "Pod sandbox is not ready";
    return false;
  }
  if (!status.id().empty() && status.id() != expected_pod_id) {
    if (fail_reason != nullptr) {
      *fail_reason = "Pod sandbox metadata does not match active pod sandbox";
    }
    return false;
  }
  if (!status.has_metadata() ||
      status.metadata().namespace_() != expected_cfg.metadata().namespace_() ||
      status.metadata().name() != expected_cfg.metadata().name() ||
      status.metadata().uid() != expected_cfg.metadata().uid() ||
      !ProtoMapContainsAll_(status.labels(), expected_cfg.labels()) ||
      !ProtoMapContainsAll_(status.annotations(), expected_cfg.annotations())) {
    if (fail_reason != nullptr) {
      *fail_reason = "Pod sandbox metadata does not match active pod sandbox";
    }
    return false;
  }
  const auto status_attempt =
      ExtractPodAttemptAnnotation_(status.annotations());
  if (expected_attempt.has_value() != status_attempt.has_value() ||
      (expected_attempt.has_value() && *expected_attempt != *status_attempt)) {
    if (fail_reason != nullptr) {
      *fail_reason = "Pod sandbox metadata does not match active pod attempt";
    }
    return false;
  }
#pragma push_macro("linux")
#undef linux
  if (status.has_linux() && status.linux().has_namespaces() &&
      status.linux().namespaces().has_options() &&
      !NamespaceOptionsMatch_(
          status.linux().namespaces().options(),
          expected_cfg.linux().security_context().namespace_options(),
          /*check_target_id=*/false)) {
#pragma pop_macro("linux")
    if (fail_reason != nullptr) {
      *fail_reason = "Pod sandbox metadata does not match active pod sandbox";
    }
    return false;
  }
  *out_status_attempt = status_attempt;
  return true;
}

bool UsesKillWait_(TaskFinalizeCause cause) {
  return cause == TaskFinalizeCause::CANCELLED_BY_USER ||
         cause == TaskFinalizeCause::TIMEOUT ||
         cause == TaskFinalizeCause::DEADLINE;
}

std::chrono::seconds KillWaitDuration_(uint32_t seconds) {
  // Match Slurm's job/step termination path, including its minimum delay.
  return std::chrono::seconds{std::max(seconds, 5U)};
}

template <typename SecurityContext>
std::expected<void, std::string> SetContainerIdentity_(
    uid_t host_uid, std::span<const gid_t> host_gids,
    const crane::grpc::PodJobAdditionalMeta& pod_meta, SecurityContext* ctx) {
  auto valid = util::os::ValidateContainerIdentity(
      host_uid, host_gids, pod_meta.userns(), pod_meta.run_as_user(),
      pod_meta.run_as_group());
  if (!valid) return valid;

  if (pod_meta.userns()) {
    const auto& mappings = ctx->namespace_options().userns_options();
    auto mapped = [](uint32_t id, const auto& ranges) {
      return std::ranges::any_of(ranges, [id](const auto& range) {
        return id >= range.container_id() &&
               uint64_t{id} - range.container_id() < range.length();
      });
    };
    if (!mapped(pod_meta.run_as_user(), mappings.uids()))
      return std::unexpected(
          "container UID is outside the user namespace mapping");
    if (!mapped(pod_meta.run_as_group(), mappings.gids()))
      return std::unexpected(
          "container GID is outside the user namespace mapping");
  }

  ctx->mutable_run_as_user()->set_value(pod_meta.run_as_user());
  ctx->mutable_run_as_group()->set_value(pod_meta.run_as_group());
  ctx->clear_supplemental_groups();
  // Do not add image-defined groups to the validated submission identity.
  ctx->set_supplemental_groups_policy(runtime::v1::Strict);
  if (!pod_meta.userns()) {
    for (gid_t gid : host_gids.subspan(1)) {
      if (gid != host_gids.front()) ctx->add_supplemental_groups(gid);
    }
  }
  return {};
}

constexpr uint32_t kInitialTerminalSizeDiagnosticLimit = 8;

bool ShouldLogInitialTerminalSizeDiagnostic() {
  static std::atomic_uint32_t count{0};
  return count.fetch_add(1, std::memory_order_relaxed) <
         kInitialTerminalSizeDiagnosticLimit;
}

std::vector<uint32_t> GetTaskCounts_(const StepToSupv& step) {
  std::vector<uint32_t> counts(step.nodelist_size(), 0);
  for (uint32_t node_index : step.task_node_list()) ++counts[node_index];
  return counts;
}

uint32_t GetCurrentStepNodeId_(const StepToSupv& step) {
  auto it = std::ranges::find(step.nodelist(), g_config.CranedIdOfThisNode);
  return static_cast<uint32_t>(it - step.nodelist().begin());
}

uint32_t GetLocalTaskId_(const StepToSupv& step, task_id_t task_id) {
  const auto& task_node_list = step.task_node_list();
  const uint32_t node_id = task_node_list.Get(task_id);
  uint32_t local_task_id = 0;
  for (task_id_t preceding_task_id = 0; preceding_task_id < task_id;
       ++preceding_task_id) {
    if (task_node_list.Get(preceding_task_id) == node_id) ++local_task_id;
  }
  return local_task_id;
}

std::string FormatTaskIds_(const StepToSupv& step) {
  std::vector<task_id_t> task_ids;
  task_ids.reserve(step.task_res_map_size());
  for (const auto& entry : step.task_res_map())
    task_ids.emplace_back(entry.first);
  std::ranges::sort(task_ids);
  return fmt::format("{}", fmt::join(task_ids, ","));
}
}  // namespace

using namespace std::chrono_literals;
using Common::CgroupManager;
using Common::kStepRequestCheckIntervalMs;

CraneErrCode StepInstance::Prepare() {
  prepare_error_reason.clear();
  if (!(IsCalloc() || IsContainer() || IsPod())) {
    auto sh_path =
        g_config.CraneScriptDir /
        fmt::format("Crane-{}.{}.sh", g_config.JobId, g_config.StepId);

    // Write privately, then publish the completed script atomically. In
    // particular, never truncate a leftover user-owned script in place.
    auto tmp_path = sh_path.string() + ".XXXXXX";
    int fd = mkostemp(tmp_path.data(), O_CLOEXEC);
    if (fd == -1) {
      CRANE_ERROR("Failed to create script {}: {}", sh_path, strerror(errno));
      prepare_error_reason = "Failed to prepare job script on execution node";
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    absl::Cleanup cleanup = [&] {
      if (fd != -1) close(fd);
      unlink(tmp_path.c_str());
    };

    std::string_view remaining = m_step_to_supv_.sh_script();
    while (!remaining.empty()) {
      ssize_t written = write(fd, remaining.data(), remaining.size());
      if (written < 0 && errno == EINTR) continue;
      if (written <= 0) {
        CRANE_ERROR("Failed to write script {}: {}", sh_path, strerror(errno));
        prepare_error_reason = "Failed to prepare job script on execution node";
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
      remaining.remove_prefix(written);
    }
    if (gids.empty() || fchown(fd, m_step_to_supv_.uid(), gids[0]) != 0 ||
        fchmod(fd, 0700) != 0) {
      CRANE_ERROR("Failed to set script ownership/permissions for {}", sh_path);
      prepare_error_reason = "Failed to prepare job script on execution node";
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    int close_result = close(fd);
    fd = -1;
    if (close_result != 0 || rename(tmp_path.c_str(), sh_path.c_str()) != 0) {
      CRANE_ERROR("Failed to publish script {}: {}", sh_path, strerror(errno));
      prepare_error_reason = "Failed to prepare job script on execution node";
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    script_path = sh_path;
  }

  // Init CriClient before preparation
  if ((IsPod() || IsContainer()) && InitCriClient() != CraneErrCode::SUCCESS) {
    prepare_error_reason = "Container runtime is unavailable on execution node";
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  // Init cfored
  if (IsCrun()) {
    InitCforedClient();

    auto* cfored_client = GetCforedClient();
    if (x11) {
      X11Meta x11_meta{};
      if (x11_fwd)
        x11_meta.x11_port = cfored_client->InitUvX11FwdHandler();
      else
        x11_meta.x11_port = GetStep().interactive_meta().x11_meta().port();

      CRANE_TRACE("Crun task x11 enabled. Forwarding: {}, X11 Port: {}",
                  x11_fwd, x11_meta.x11_port);

      auto x11_auth_path =
          fmt::sprintf("%s/.crane/xauth/.Xauthority-XXXXXX", pwd.HomeDir());

      bool ok = util::os::CreateFoldersForFileEx(x11_auth_path, pwd.Uid(),
                                                 pwd.Gid(), 0700);
      if (!ok) {
        CRANE_ERROR("Failed to create xauth source file for");
        prepare_error_reason = "Failed to prepare X11 forwarding";
        return CraneErrCode::ERR_SYSTEM_ERR;
      }

      // Default file permission is 0600.
      int xauth_fd = mkstemp(x11_auth_path.data());
      if (xauth_fd == -1) {
        CRANE_ERROR("mkstemp() for xauth file failed: {}\n", strerror(errno));
        prepare_error_reason = "Failed to prepare X11 forwarding";
        return CraneErrCode::ERR_SYSTEM_ERR;
      }

      int ret = fchown(xauth_fd, pwd.Uid(), pwd.Gid());
      if (ret == -1) {
        CRANE_ERROR("fchown() for xauth file failed: {}\n", strerror(errno));
        close(xauth_fd);
        prepare_error_reason = "Failed to prepare X11 forwarding";
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
      x11_meta.x11_auth_path = x11_auth_path;
      this->x11_meta = std::move(x11_meta);
      close(xauth_fd);
    }
    if (!IsDaemon() && IsPmix()) {
      pmix_server = std::make_unique<pmix::PmixServer>();
      pmix::Config pmix_config{
          .UseTls = g_config.CforedListenConf.TlsConfig.Enabled,
          .TlsCerts = g_config.CforedListenConf.TlsConfig.TlsCerts,
          .CompressedRpc = g_config.CompressedRpc,
          .CraneBaseDir = g_config.CraneBaseDir,
          .CraneScriptDir = g_config.CraneScriptDir,
          .CranedUnixSocketPath = g_config.CranedUnixSocketPath,
          .CranedIdOfThisNode = g_config.CranedIdOfThisNode,
          .CranedIdToNodeHostname = g_config.CranedIdToNodeHostname,
          .CranedIdToNodeAddr = g_config.CranedIdToNodeAddr,
          .EnableSlurmCompatibleEnv = g_config.EnableSlurmCompatibleEnv};

      if (!pmix_server->Init(pmix_config, m_step_to_supv_)) {
        // Init() already cleaned up PMIx internals on failure.
        // Reset here so ~PmixServer() does not attempt a second finalize.
        pmix_server.reset();
        prepare_error_reason = "Failed to initialize PMIx server";
        return CraneErrCode::ERR_PMIX_ERR;
      }
    }
  }
  return CraneErrCode::SUCCESS;
}

void StepInstance::CleanUp() {
  if (script_path.has_value()) util::os::DeleteFile(script_path.value());
  if (x11_meta.has_value()) {
    auto x11_auth_path = x11_meta.value().x11_auth_path;
    if (!x11_auth_path.empty() && !absl::EndsWith(x11_auth_path, "XXXXXX")) {
      std::error_code ec;
      bool ok = std::filesystem::remove(x11_auth_path, ec);
      if (!ok)
        CRANE_ERROR("Failed to remove x11 auth {}: {}", x11_auth_path,
                    ec.message());
    }
  }

  if (step_user_cg) {
    int cnt = 0;

    while (true) {
      if (step_user_cg->Empty()) break;

      if (cnt >= 5) {
        CRANE_ERROR(
            "Couldn't kill the processes in cgroup {} after {} times. "
            "Skipping it.",
            step_user_cg->CgroupName(), cnt);
        break;
      }

      step_user_cg->KillAllProcesses(SIGKILL);
      ++cnt;
      std::this_thread::sleep_for(100ms);
    }
    oom_monitor.Stop();
    step_user_cg->Destroy();

    step_user_cg.reset();
  }
  StopCforedClient();
  // Explicitly release CriClient
  StopCriClient();
}

bool StepInstance::IsBatch() const noexcept {
  return this->m_step_to_supv_.type() == crane::grpc::Batch;
}

bool StepInstance::IsInteractive() const noexcept {
  return interactive_type.has_value();
}

bool StepInstance::IsCrun() const noexcept {
  return interactive_type.has_value() &&
         interactive_type.value() == crane::grpc::Crun;
}

bool StepInstance::IsCalloc() const noexcept {
  return interactive_type.has_value() &&
         interactive_type.value() == crane::grpc::Calloc;
}

bool StepInstance::IsPod() const noexcept {
  return IsDaemon() && m_step_to_supv_.has_pod_meta();
}

bool StepInstance::IsContainer() const noexcept {
  return m_step_to_supv_.has_container_meta();
}

bool StepInstance::IsPmix() const noexcept {
  return m_step_to_supv_.interactive_meta().mpi() == kMpiTypePmix;
}

bool StepInstance::IsDaemon() const noexcept {
  return m_step_to_supv_.step_type() == crane::grpc::StepType::DAEMON;
}
bool StepInstance::IsPrimary() const noexcept {
  return m_step_to_supv_.step_type() == crane::grpc::StepType::PRIMARY;
}

EnvMap StepInstance::GetStepProcessEnv() const {
  std::unordered_map<std::string, std::string> env_map;

  // Job env from CraneD
  for (auto& [name, value] : g_config.JobEnv) {
    env_map.emplace(name, value);
  }

  // Crane env will override user task env;
  for (const auto& [name, value] : m_step_to_supv_.env()) {
    env_map.emplace(name, value);
  }

  if (m_step_to_supv_.get_user_env()) {
    // If --get-user-env is set, the new environment is inherited
    // from the execution CraneD rather than the submitting node.
    //
    // Since we want to reinitialize the environment variables of the user
    // by reloading the settings in something like .bashrc or /etc/profile,
    // we are actually performing two steps: login -> start shell.
    // Shell starting is done by calling "bash --login".
    //
    // During shell starting step, the settings in
    // /etc/profile, ~/.bash_profile, ... are loaded.
    //
    // During login step, "HOME" and "SHELL" are set.
    // Here we are just mimicking the login module.

    // Slurm uses `su <username> -c /usr/bin/env` to retrieve
    // all the environment variables.
    // We use a more tidy way.
    env_map.emplace("HOME", pwd.HomeDir());
    env_map.emplace("SHELL", pwd.Shell());
  }

  if (IsPrimary() && (IsBatch() || m_step_to_supv_.has_batch_meta())) {
    env_map.insert_or_assign("ENVIRONMENT", "BATCH");
    if (auto hostname = util::os::GetHostname(); hostname) {
      env_map.insert_or_assign("HOSTNAME", std::move(hostname.value()));
    } else {
      // Do not report the submit host or the scheduler's node alias.
      env_map.erase("HOSTNAME");
    }
  }

  int64_t time_limit_sec = m_step_to_supv_.time_limit().seconds();
  int64_t hours = time_limit_sec / 3600;
  int64_t minutes = (time_limit_sec % 3600) / 60;
  int64_t seconds = time_limit_sec % 60;
  std::string time_limit =
      fmt::format("{:0>2}:{:0>2}:{:0>2}", hours, minutes, seconds);
  env_map.emplace("CRANE_TIMELIMIT", time_limit);

  env_map.insert_or_assign("CRANE_WORKING_DIR", m_step_to_supv_.cwd());
  const uint32_t step_task_count =
      static_cast<uint32_t>(m_step_to_supv_.task_node_list_size());
  const uint32_t step_node_count =
      static_cast<uint32_t>(m_step_to_supv_.nodelist_size());
  const auto task_ids = FormatTaskIds_(m_step_to_supv_);
  const auto task_counts = GetTaskCounts_(m_step_to_supv_);
  const auto task_counts_str = absl::StrJoin(task_counts, ",");
  env_map.insert_or_assign("CRANE_STEP_NUM_TASKS",
                           std::to_string(step_task_count));
  env_map.insert_or_assign("CRANE_GTIDS", task_ids);

  const bool batch_like_primary =
      IsPrimary() &&
      (IsBatch() || IsCalloc() || m_step_to_supv_.has_batch_meta());
  if (!IsDaemon() && !batch_like_primary) {
    env_map.insert_or_assign("CRANE_STEP_ID",
                             std::to_string(m_step_to_supv_.step_id()));
    env_map.insert_or_assign("CRANE_STEP_NODELIST",
                             absl::StrJoin(m_step_to_supv_.nodelist(), ";"));
    env_map.insert_or_assign("CRANE_STEP_NUM_NODES",
                             std::to_string(step_node_count));
    env_map.insert_or_assign("CRANE_TASKS_PER_NODE", task_counts_str);
  }

  // SLURM
  if (g_config.EnableSlurmCompatibleEnv) {
    if (pwd.Valid()) env_map.insert_or_assign("SLURM_JOB_USER", pwd.Username());
    const auto slurm_nodelist = absl::StrJoin(m_step_to_supv_.nodelist(), ",");
    ResourceInNodeV3 step_res(m_step_to_supv_.res());
    const cpu_t cpus_on_node = step_res.GetCpuSet().cpu_count;
    const uint64_t gpus_on_node = step_res.ToResourceView().GpuCount();
    if (m_step_to_supv_.external_launcher()) {
      env_map.insert_or_assign("SLURM_EXTERNAL_LAUNCHER", "1");
    }
    env_map.insert_or_assign("SLURM_CPU_BIND_TYPE", "none");
    env_map.insert_or_assign(
        "SLURM_CPUS_ON_NODE",
        fmt::format("{}", static_cast<double>(cpus_on_node)));
    env_map.insert_or_assign(
        "SLURM_CPUS_PER_TASK",
        fmt::format("{}", m_step_to_supv_.cpus_per_task()));
    env_map.insert_or_assign(
        "SLURM_MEM_PER_NODE",
        std::to_string(m_step_to_supv_.res().memory_bytes() /
                       static_cast<uint64_t>(1024 * 1024)));
    if (gpus_on_node > 0) {
      env_map.insert_or_assign("SLURM_GPUS_ON_NODE",
                               std::to_string(gpus_on_node));
    }
    env_map.insert_or_assign("SLURM_WORKING_DIR", m_step_to_supv_.cwd());
    env_map.insert_or_assign("SLURM_STEP_NUM_TASKS",
                             std::to_string(step_task_count));
    env_map.insert_or_assign("SLURM_GTIDS", task_ids);

    if (!IsDaemon() && !batch_like_primary) {
      env_map.insert_or_assign("SLURM_NNODES", std::to_string(step_node_count));
      env_map.insert_or_assign("SLURM_NTASKS", std::to_string(step_task_count));
      env_map.insert_or_assign("SLURM_NPROCS", std::to_string(step_task_count));
      env_map.insert_or_assign(
          "SLURM_NTASKS_PER_NODE",
          std::to_string(m_step_to_supv_.ntasks_per_node()));
      env_map.insert_or_assign("SLURM_TASKS_PER_NODE", task_counts_str);
      env_map.insert_or_assign("SLURM_STEP_TASKS_PER_NODE", task_counts_str);

      env_map.insert_or_assign("SLURM_STEP_ID",
                               std::to_string(m_step_to_supv_.step_id()));
      env_map.insert_or_assign("SLURM_STEPID",
                               std::to_string(m_step_to_supv_.step_id()));
      env_map.insert_or_assign("SLURM_STEP_NODELIST", slurm_nodelist);
      env_map.insert_or_assign("SLURM_STEP_NUM_NODES",
                               std::to_string(step_node_count));
      const auto node_id = GetCurrentStepNodeId_(m_step_to_supv_);
      env_map.insert_or_assign("SLURM_NODEID", std::to_string(node_id));
      env_map.insert_or_assign("SLURM_STEP_NODEID", std::to_string(node_id));
    }
  }

  return env_map;
}

EnvMap StepInstance::GetTaskEpilogEnv(task_id_t task_id) const {
  auto env_map = GetStepProcessEnv();

  // Keep task identifiers consistent with the environment used by task
  // processes. This environment is constructed in the supervisor parent,
  // because the task's private m_env_ is initialized only after fork().
  env_map.insert_or_assign("CRANE_PROCID", std::to_string(task_id));
  env_map.insert_or_assign("CRANE_PROC_ID", std::to_string(task_id));
  const auto local_task_id =
      std::to_string(GetLocalTaskId_(m_step_to_supv_, task_id));
  env_map.insert_or_assign("CRANE_LOCALID", local_task_id);
  if (g_config.EnableSlurmCompatibleEnv) {
    env_map.insert_or_assign("SLURM_PROCID", std::to_string(task_id));
    env_map.insert_or_assign("SLURM_LOCALID", local_task_id);

    const bool batch_like_primary =
        IsPrimary() &&
        (IsBatch() || IsCalloc() || m_step_to_supv_.has_batch_meta());
    if (!IsDaemon() && !batch_like_primary) {
      const auto node_id = m_step_to_supv_.task_node_list().Get(task_id);
      env_map.insert_or_assign("SLURM_NODEID", std::to_string(node_id));
      env_map.insert_or_assign("SLURM_STEP_NODEID", std::to_string(node_id));
      env_map.insert_or_assign("SLURM_STEP_PROCID", std::to_string(task_id));
      env_map.insert_or_assign("SLURM_STEP_LOCALID", local_task_id);
    }
  }

  env_map.insert_or_assign("CRANE_SCRIPT_CONTEXT", "task_epilog");
  if (pwd.Valid()) {
    // RunPrologOrEpiLog uses an explicit environment and does not inherit
    // USER/LOGNAME from the supervisor's ambient environment.
    env_map.insert_or_assign("USER", pwd.Username());
    env_map.insert_or_assign("LOGNAME", pwd.Username());
  }

  return env_map;
}

void StepInstance::GotNewStatus(StepStatus new_status) {
  if (IsFinishedStepStatus(new_status)) {
    if (m_status_ == new_status) return;

    if (m_status_ != StepStatus::Running &&
        m_status_ != StepStatus::Completing &&
        m_status_ != StepStatus::Starting &&
        m_status_ != StepStatus::Configuring) {
      CRANE_WARN(
          "[Step {}.{}] Step status is not "
          "Running/Completing/Starting/Configuring when receiving new finished "
          "status {}, current status: {}.",
          job_id, step_id, new_status, m_status_.load());
    }

    m_status_ = new_status;
    return;
  }

  switch (new_status) {
  case StepStatus::Configuring:
  case StepStatus::Pending:
  case StepStatus::Invalid: {
    CRANE_ERROR("[Step #{}.{}] Invalid new status received: {}, ignored.",
                job_id, step_id, new_status);
    return;
  }

  case StepStatus::Running: {
    if (this->IsDaemon()) {
      if (m_status_ != StepStatus::Configuring)
        CRANE_WARN(
            "[Step {}.{}] Daemon step status is not 'Configuring' when "
            "receiving new status 'Running', current status: {}.",
            job_id, step_id, m_status_.load());
    } else {
      if (m_status_ != StepStatus::Starting)
        CRANE_WARN(
            "[Step {}.{}] Step status is not 'Starting' when receiving new "
            "status 'Running', current status: {}.",
            job_id, step_id, m_status_.load());
    }
    break;
  }

  case StepStatus::Starting: {
    CRANE_ASSERT_MSG(!this->IsDaemon(),
                     "Daemon step should never be set to STARTING status");

    if (m_status_ != StepStatus::Configuring)
      CRANE_WARN(
          "[Step {}.{}] Step status is not 'Configuring' when "
          "receiving new status 'Starting', current status: {}.",
          job_id, step_id, m_status_.load());

    break;
  }

  case StepStatus::Completing: {
    // Starting -> Completing is used when a termination request reaches the
    // supervisor before ExecuteStep gets a chance to launch tasks.
    if (m_status_ != StepStatus::Running && m_status_ != StepStatus::Starting)
      CRANE_WARN(
          "[Step {}.{}] Step status is not 'Running/Starting' when receiving "
          "new status 'Completing', current status: {}.",
          job_id, step_id, m_status_.load());
    break;
  }

  default: {
    std::unreachable();
  }
  }

  m_status_ = new_status;
}

void StepInstance::AddTaskInstance(task_id_t task_id,
                                   std::unique_ptr<ITaskInstance>&& task) {
  m_task_map_.emplace(task_id, std::move(task));
}

std::unique_ptr<ITaskInstance> StepInstance::RemoveTaskInstance(
    task_id_t task_id) {
  auto it = m_task_map_.find(task_id);
  if (it == m_task_map_.end()) {
    return nullptr;
  }
  std::unique_ptr task = std::move(it->second);
  m_task_map_.erase(it);
  return task;
}

bool StepInstance::AllTaskFinished() const { return m_task_map_.empty(); }

bool StepInstance::AllTaskMainProcessesExited() const {
  for (const auto& task_entry : m_task_map_) {
    const ITaskInstance& task_instance = *task_entry.second;
    if (task_instance.GetExecId().has_value() &&
        !task_instance.GetFinalInfo()->raw_exit.has_value()) {
      return false;
    }
  }
  return true;
}

void StepInstance::CleanResidualProcesses() {
  if ((IsTerminating() && !HasStartedTermination()) ||
      IsWaitingForTermination() || !IsCrun() || m_residual_processes_cleaned_ ||
      AllTaskFinished() || !AllTaskMainProcessesExited())
    return;

  if (step_user_cg && step_user_cg->KillSubtree()) {
    m_residual_processes_cleaned_ = true;
    return;
  }

  bool success = true;
  for (const auto& [task_id, task] : m_task_map_) {
    if (!task->GetExecId().has_value()) continue;
    if (task->Kill(SIGKILL) != CraneErrCode::SUCCESS) {
      CRANE_WARN("[Task #{}] Failed to kill residual task processes.", task_id);
      success = false;
    }
  }
  m_residual_processes_cleaned_ = success;
}

TaskFinalizeCause StepInstance::RequestTermination(TaskFinalizeCause cause) {
  if (!m_termination_cause_) {
    CRANE_ASSERT(UsesKillWait_(cause));
    m_termination_cause_ = cause;
    for (const auto& [task_id, task] : m_task_map_)
      task->GetFinalInfo()->cause = cause;
  }
  return *m_termination_cause_;
}

bool StepInstance::BeginTermination(TaskFinalizeCause cause,
                                    uint32_t kill_wait_seconds,
                                    std::chrono::steady_clock::time_point now) {
  if (HasStartedTermination()) return false;
  cause = RequestTermination(cause);
  m_termination_started_ = true;

  // SIGCONT does not thaw a freezer cgroup. Craned thaws suspended jobs before
  // cancellation; the local time-limit/deadline path must do the same for any
  // frozen task descendants before allowing their TERM handlers to run.
  if (!g_config.JobCgStr.empty()) {
    const auto job_cg_path =
        (Common::CgConstant::kSystemCgPathPrefix /
         Common::CgConstant::kRootCgNamePrefix / g_config.JobCgStr)
            .string();
    const bool root_ok = CgroupManager::ThawCgroupByPath(job_cg_path);
    const bool children_ok = CgroupManager::ThawChildCgroupsByPath(job_cg_path);
    if (!root_ok || !children_ok)
      CRANE_WARN("[Step #{}.{}] Could not fully thaw job before termination.",
                 job_id, step_id);
  }

  bool has_process = false;
  for (const auto& [task_id, task] : m_task_map_) {
    task->GetFinalInfo()->cause = cause;
    auto exec_id = task->GetExecId();
    if (!exec_id || !task->HasLiveProcesses()) continue;
    has_process = true;
    // CRI owns its graceful stop. While the task remains live, failures are
    // retried at the shared deadline without granting another grace period.
    // After an exit event, finalization performs best-effort cleanup.
    if (std::holds_alternative<std::string>(*exec_id)) {
      if (task->Kill(SIGTERM) == CraneErrCode::SUCCESS)
        m_termination_killed_tasks_.insert(task_id);
      continue;
    }
    for (int signal : {SIGCONT, SIGTERM}) {
      if (task->Kill(signal) != CraneErrCode::SUCCESS) {
        CRANE_WARN("[Task #{}] Failed to send termination signal {}.", task_id,
                   signal);
      }
    }
  }
  if (has_process) {
    m_kill_deadline_ = now + KillWaitDuration_(kill_wait_seconds);
    CRANE_DEBUG("[Step #{}.{}] Waiting up to {} seconds for task termination.",
                job_id, step_id, KillWaitDuration_(kill_wait_seconds).count());
  }
  return true;
}

void StepInstance::CheckTermination(std::chrono::steady_clock::time_point now) {
  if (!m_kill_deadline_) return;
  if (std::ranges::none_of(m_task_map_, [](const auto& entry) {
        return entry.second->HasLiveProcesses();
      })) {
    m_kill_deadline_.reset();
    return;
  }
  if (now < *m_kill_deadline_) return;
  bool retry = false;
  for (const auto& [task_id, task] : m_task_map_) {
    if (!task->HasLiveProcesses() ||
        m_termination_killed_tasks_.contains(task_id))
      continue;
    CRANE_INFO("[Task #{}] KillWait expired; forcing termination.", task_id);
    if (task->Kill(SIGKILL) != CraneErrCode::SUCCESS) {
      retry = true;
      CRANE_WARN("[Task #{}] Failed to terminate after KillWait; will retry.",
                 task_id);
    } else {
      m_termination_killed_tasks_.insert(task_id);
    }
  }
  // Keep the original deadline after failure: the poll retries immediately
  // without resending TERM or extending the grace period.
  if (!retry) m_kill_deadline_.reset();
}

void StepInstance::InitOomMonitor() {
  if (!step_user_cg) return;
  if (!oom_monitor.Start(
          Common::CgroupManager::MemoryCgroupPath(step_user_cg->CgroupName()),
          Common::CgroupManager::MemoryCgroupPath(
              Common::CgConstant::kRootCgNamePrefix + "/" + g_config.JobCgStr),
          Common::CgroupManager::IsCgV2())) {
    CRANE_WARN("[Step #{}.{}] OOM monitoring is incomplete", job_id, step_id);
  }
}

void StepInstance::RecordTaskResult(StepStatus new_status, uint32_t exit_code,
                                    std::optional<std::string> reason,
                                    const TaskFinalInfo& final_info) {
  // Preserve task-result aggregation independently of OOM detection.
  auto& result = final_termination_status;
  if (result.max_exit_code < exit_code) {
    result.max_exit_code = exit_code;
    result.final_status_on_termination = new_status;
    result.final_reason_on_termination = new_status == StepStatus::Completed
                                             ? std::string{}
                                             : reason.value_or("");
  } else if (result.max_exit_code == exit_code &&
             new_status != StepStatus::Completed &&
             result.final_reason_on_termination.empty() && reason.has_value() &&
             !reason->empty()) {
    result.final_reason_on_termination = *reason;
  }
  if (new_status != StepStatus::Completed)
    result.final_status_on_termination = new_status;

  switch (final_info.cause) {
  case TaskFinalizeCause::NORMAL:
    m_has_natural_task_exit_ |= final_info.raw_exit.has_value();
    break;
  case TaskFinalizeCause::CANCELLED_BY_USER:
  case TaskFinalizeCause::TIMEOUT:
  case TaskFinalizeCause::DEADLINE:
  case TaskFinalizeCause::CFORED_DISCONNECTED:
    m_has_explicit_termination_ = true;
    break;
  default:
    break;
  }
}

void StepInstance::FinalizeOomStatus() {
  CRANE_ASSERT(AllTaskFinished());
  // Each task's cleanup saved its evidence before removing the cgroup. Drain
  // the step monitor once, after all results, so no later task can erase OOM.
  oom_monitor.Stop();
  if (IsCalloc() || !m_has_natural_task_exit_ || m_has_explicit_termination_)
    return;

  const auto& evidence = oom_monitor.GetEvidence();
  auto& result = final_termination_status;
  if (!evidence.workload.empty()) {
    result.final_status_on_termination = StepStatus::OutOfMemory;
    result.final_reason_on_termination = evidence.workload;
  } else if (!evidence.ancestor.empty()) {
    // An old-v1 parent event can reach every sibling. A batch primary owns
    // the allocation's result, but a common step must not claim a local kill.
    if (IsBatch() && IsPrimary())
      result.final_status_on_termination = StepStatus::OutOfMemory;
    if (result.final_reason_on_termination.empty())
      result.final_reason_on_termination = evidence.ancestor;
  }
}

void ITaskInstance::InitEnvMap() {
  // Job env from CraneD
  for (const auto& [name, value] : g_config.JobEnv) {
    m_env_.emplace(name, value);
  }
  // Crane env will override user task env;
  for (const auto& [name, value] : m_parent_step_inst_->GetStep().env()) {
    m_env_.emplace(name, value);
  }
  for (const auto& [name, value] : m_parent_step_inst_->GetStepProcessEnv()) {
    m_env_.insert_or_assign(name, value);
  }
  const auto local_task_id =
      std::to_string(GetLocalTaskId_(m_parent_step_inst_->GetStep(), task_id));
  m_env_.insert_or_assign("CRANE_LOCALID", local_task_id);
  if (g_config.EnableSlurmCompatibleEnv) {
    // Global task id
    m_env_.insert_or_assign("SLURM_PROCID", std::to_string(task_id));
    m_env_.insert_or_assign("SLURM_LOCALID", local_task_id);

    const bool batch_like_primary =
        m_parent_step_inst_->IsPrimary() &&
        (m_parent_step_inst_->IsBatch() || m_parent_step_inst_->IsCalloc() ||
         m_parent_step_inst_->GetStep().has_batch_meta());
    if (!m_parent_step_inst_->IsDaemon() && !batch_like_primary) {
      const auto node_id =
          m_parent_step_inst_->GetStep().task_node_list().Get(task_id);
      m_env_.insert_or_assign("SLURM_NODEID", std::to_string(node_id));
      m_env_.insert_or_assign("SLURM_STEP_NODEID", std::to_string(node_id));
      m_env_.insert_or_assign("SLURM_STEP_PROCID", std::to_string(task_id));
      m_env_.insert_or_assign("SLURM_STEP_LOCALID", local_task_id);
    }
  }
}

ProcInstance::~ProcInstance() {
  if (m_parent_step_inst_->IsCrun()) {
    auto* crun_meta = GetCrunMeta_();

    // For crun non pty job, close out fd in CforedClient
    // For crun pty job, close tty fd in CforedClient
    if (crun_meta && !m_parent_step_inst_->pty && crun_meta->stdin_write >= 0) {
      close(crun_meta->stdin_write);
      crun_meta->stdin_write = -1;
    }
  }
}

void ProcInstance::InitEnvMap() {
  ITaskInstance::InitEnvMap();
  if (m_parent_step_inst_->IsCrun()) {
    const auto& ia_meta = m_parent_step_inst_->GetStep().interactive_meta();
    if (!ia_meta.term_env().empty()) m_env_.emplace("TERM", ia_meta.term_env());
    if (ia_meta.x11()) {
      auto const& x11_meta = ia_meta.x11_meta();

      std::string target =
          ia_meta.x11_meta().enable_forwarding() ? "" : x11_meta.target();
      m_env_["DISPLAY"] = fmt::format(
          "{}:{}", target, m_parent_step_inst_->x11_meta->x11_port - 6000);
      m_env_["XAUTHORITY"] = m_parent_step_inst_->x11_meta->x11_auth_path;
    }
  }
  m_env_.insert_or_assign("CRANE_PROCID", std::to_string(task_id));
  m_env_.insert_or_assign("CRANE_PROC_ID", std::to_string(task_id));

  if (g_config.EnableSlurmCompatibleEnv)
    m_env_.insert_or_assign("SLURM_TASK_PID", std::to_string(getpid()));

  if (m_parent_step_inst_->IsCrun() &&
      m_parent_step_inst_->GetStep().interactive_meta().mpi() == kMpiTypePmix) {
    auto result = m_parent_step_inst_->pmix_server->SetupFork(task_id);
    if (!result) {
      fmt::print(stderr,
                 "[Craned Subprocess] Pmix Server SetupFork() failed for "
                 "task_id={}. Terminating child process.\n",
                 task_id);
      m_init_env_error_ = "Failed to initialize PMIx task environment";
      return;
    }
    for (const auto& [k, v] : result.value()) {
      m_env_.insert_or_assign(k, v);
    }
  }
}

std::string ProcInstance::ParseFilePathPattern_(const std::string& pattern,
                                                const std::string& cwd,
                                                bool is_batch_stdout,
                                                bool* is_local_file) const {
  if (is_local_file != nullptr) *is_local_file = false;
  if (pattern.empty()) {
    if (is_batch_stdout) {
      std::filesystem::path default_path = cwd;
      // Always place the default batch output inside cwd so a missing cwd
      // never resolves to the missing directory path itself.
      if (!default_path.empty()) {
        default_path =
            default_path / fmt::format("Crane-{}.out", g_config.JobId);
      }
      return default_path.string();
    } else
      return "";
  }

  auto path_to_parse = pattern;
  if (absl::StrContains(path_to_parse, "\\")) {
    absl::StrReplaceAll({{"\\", ""}}, &path_to_parse);
    return path_to_parse;
  }

  auto hostname_expt = util::os::GetHostname();
  if (!hostname_expt) {
    return path_to_parse;
  }
  auto& full_hostname = hostname_expt.value();
  auto short_hostname = full_hostname.substr(0, full_hostname.find('.'));
  auto& grpc_nodelist = m_parent_step_inst_->GetStep().nodelist();
  auto node_it = std::ranges::find(grpc_nodelist, g_config.CranedIdOfThisNode);
  if (node_it == grpc_nodelist.end()) {
    CRANE_ERROR("Failed to find current node {} in nodelist",
                g_config.CranedIdOfThisNode);
    return path_to_parse;
  }
  int node_index = std::distance(grpc_nodelist.begin(), node_it);
  // Pattern with following format specifiers will be created on compute node.
  // For crun, will redirect io to local file instead of forwarding from/to
  // cfored and crun , otherwise will be forwarded from/to cfored and crun.
  const std::unordered_set<char> local_file_replacement{'A', 'a', 'N', 'n',
                                                        't'};
  // Sentinel for "%a" when the step is not an array task. Matches Slurm's
  // NO_VAL (UINT32_MAX - 1) so filenames stay compatible with Slurm tooling.
  constexpr uint32_t kNoArrayTaskIdSentinel =
      std::numeric_limits<uint32_t>::max() - 1;
  //clang-format off
  std::unordered_map<char, std::string> replacement_map{
      {'%', "%"},
      // Job array's master job allocation number.
      {'A',
       m_parent_step_inst_->GetStep().has_array_task()
           ? std::to_string(
                 m_parent_step_inst_->GetStep().array_task().array_job_id())
           : std::to_string(g_config.JobId)},
      // Job array ID (index) number.
      {'a', m_parent_step_inst_->GetStep().has_array_task()
                ? std::to_string(
                      m_parent_step_inst_->GetStep().array_task().task_id())
                : std::to_string(kNoArrayTaskIdSentinel)},
      // jobid.stepid of the running job (e.g. "128.0")
      {'J', fmt::format("{}.{}", g_config.JobId, g_config.StepId)},
      // job id
      {'j', std::to_string(g_config.JobId)},
      // step id
      {'s', std::to_string(g_config.StepId)},
      // short hostname
      {'N', std::move(short_hostname)},
      // Node identifier relative to current job (e.g. "0" is the first node of
      // the running job)
      {'n', std::to_string(node_index)},
      // task identifier (rank) relative to current step.
      {'t', std::to_string(task_id)},
      // User name
      {'u', m_parent_step_inst_->pwd.Username()},
      // Job name
      {'x', m_parent_step_inst_->GetStep().name()},
  };
  //clang-format on

  static constexpr re2::LazyRE2 kPatternRe = {"%%|%(\\d*)([AajJsNntuUx])"};
  std::string result;
  result.reserve(path_to_parse.size() + 128);

  re2::StringPiece input(path_to_parse);
  re2::StringPiece groups[3];  // 0: full match, 1: padding, 2: specifier
  size_t cursor = 0;

  while (cursor < input.size() &&
         kPatternRe->Match(input, cursor, input.size(), re2::RE2::UNANCHORED,
                           groups, 3)) {
    size_t prefix_len =
        std::distance(input.begin() + cursor, groups[0].begin());
    absl::StrAppend(&result, input.substr(cursor, prefix_len));

    re2::StringPiece full_match = groups[0];  //  "%5j" or "%%"

    // Case 1: "%%"
    if (full_match == "%%") {
      result.push_back('%');
    }  // Case 2: "%5j" or "%j"
    else {
      re2::StringPiece padding_str = groups[1];  // "5"
      char specifier = groups[2][0];             // "j"

      auto it = replacement_map.find(specifier);
      if (it == replacement_map.end()) {
        result.append(full_match.data(), full_match.size());
      } else {
        const std::string& value = it->second;
        if (local_file_replacement.contains(specifier)) {
          if (is_local_file != nullptr) *is_local_file = true;
        }
        int width = 0;
        bool is_numeric_field =
            !(specifier == 'N' || specifier == 'u' || specifier == 'x');

        if (is_numeric_field && !padding_str.empty() &&
            absl::SimpleAtoi(padding_str, &width)) {
          absl::StrAppend(&result, fmt::format("{:0>{}}", value, width));
        } else {
          absl::StrAppend(&result, value);
        }
      }
    }
    cursor += prefix_len + full_match.size();
  }

  if (cursor < input.size()) {
    absl::StrAppend(&result, input.substr(cursor));
  }
  std::filesystem::path path(result);
  if (path.is_relative()) {
    return (cwd / path).string();
  } else {
    return result;
  }
}

std::pair<std::string, bool> ProcInstance::CrunParseFilePattern_(
    const std::string& pattern) const {
  if (pattern == kCrunFwdALL) {
    return {"", true};
  } else if (pattern == kCrunFwdNONE) {
    return {"", false};
  } else {
    task_id_t req_task_id;
    if (absl::SimpleAtoi(pattern, &req_task_id)) {
      if (req_task_id == task_id) {
        return {"", true};
      } else {
        return {"", false};
      }
    }
    bool local_file{false};
    auto path = ParseFilePathPattern_(pattern, GetParentStep().cwd(), false,
                                      &local_file);
    if (!local_file) {
      return {"", true};
    } else {
      return {path, false};
    }
  }
}

CraneExpected<pid_t> ProcInstance::ForkCrunAndInitIOfd_() {
  if (!m_parent_step_inst_->IsCrun()) return fork();
  auto* meta = GetCrunMeta_();
  CRANE_DEBUG("Launch crun task #{} pty: {}", task_id,
              m_parent_step_inst_->pty);

  if (m_parent_step_inst_->pty && m_parent_step_inst_->task_ids.size() > 1) {
    CRANE_ERROR("Crun pty task with task-per-node >1 not supported.");
    m_final_info_.reason =
        "Interactive PTY does not support multiple tasks per node";
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }

  std::set<int> opened_fd{};
  const auto close_opened_fds = [&opened_fd]() {
    for (int fd : opened_fd) {
      if (fd >= 0) close(fd);
    }
    opened_fd.clear();
  };

  int to_crun_pipe[2]{-1, -1};
  int from_crun_stdout_pipe[2]{-1, -1};
  int from_crun_stderr_pipe[2]{-1, -1};
  int crun_pty_fd = -1;

  if (!m_parent_step_inst_->pty) {
    // Only create IPC pipes for forwarded streams in the privileged parent.
    // Local user input/output/error files and startup diagnostics are handled
    // in the forked child strictly after dropping privileges, changing to cwd,
    // and applying CPU affinity.
    if (meta->fwd_stdin) {
      if (pipe(to_crun_pipe) == -1) {
        const int err_no = errno;
        CRANE_ERROR("[Task #{}] Failed to create pipe for task io forward: {}",
                    task_id, std::strerror(err_no));
        m_final_info_.reason = "Failed to initialize task standard input pipe";
        close_opened_fds();
        return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
      }
      opened_fd.insert(to_crun_pipe[0]);
      opened_fd.insert(to_crun_pipe[1]);
    }
    if (meta->fwd_stderr) {
      if (pipe(from_crun_stderr_pipe) == -1) {
        const int err_no = errno;
        CRANE_ERROR("[Task #{}] Failed to create pipe for task io forward: {}",
                    task_id, std::strerror(err_no));
        m_final_info_.reason = "Failed to initialize task standard error pipe";
        close_opened_fds();
        return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
      }
      opened_fd.insert(from_crun_stderr_pipe[0]);
      opened_fd.insert(from_crun_stderr_pipe[1]);
    }
    if (meta->fwd_stdout) {
      if (pipe(from_crun_stdout_pipe) == -1) {
        const int err_no = errno;
        CRANE_ERROR("[Task #{}] Failed to create pipe for task io forward: {}",
                    task_id, std::strerror(err_no));
        m_final_info_.reason = "Failed to initialize task standard output pipe";
        close_opened_fds();
        return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
      }
      opened_fd.insert(from_crun_stdout_pipe[0]);
      opened_fd.insert(from_crun_stdout_pipe[1]);
    }
  }

  pid_t pid = -1;
  if (m_parent_step_inst_->pty) {
    struct winsize terminal_size{};
    struct winsize* terminal_size_ptr = nullptr;
    if (GetParentStep().has_interactive_meta() &&
        GetParentStep().interactive_meta().has_terminal_size()) {
      const auto& requested_size =
          GetParentStep().interactive_meta().terminal_size();
      if (requested_size.rows() > 0 &&
          requested_size.rows() <= std::numeric_limits<uint16_t>::max() &&
          requested_size.columns() > 0 &&
          requested_size.columns() <= std::numeric_limits<uint16_t>::max()) {
        terminal_size.ws_row = static_cast<uint16_t>(requested_size.rows());
        terminal_size.ws_col = static_cast<uint16_t>(requested_size.columns());
        terminal_size_ptr = &terminal_size;
      } else {
        if (ShouldLogInitialTerminalSizeDiagnostic()) {
          CRANE_WARN("[Task #{}] Ignoring invalid initial terminal size {}x{}.",
                     task_id, requested_size.rows(), requested_size.columns());
        }
      }
    }

    pid = forkpty(&crun_pty_fd, nullptr, nullptr, terminal_size_ptr);

    if (pid > 0) {
      meta->stdin_read = -1;
      meta->stdout_read = crun_pty_fd;
      meta->stderr_read = -1;
      meta->stdin_write = crun_pty_fd;
      meta->stdout_write = -1;
      meta->stderr_write = -1;
    }
  } else {
    pid = fork();

    meta->stdin_write = meta->fwd_stdin ? to_crun_pipe[1] : -1;
    meta->stdin_read = meta->fwd_stdin ? to_crun_pipe[0] : -1;
    meta->stdout_write = meta->fwd_stdout ? from_crun_stdout_pipe[1] : -1;
    meta->stdout_read = meta->fwd_stdout ? from_crun_stdout_pipe[0] : -1;
    meta->stderr_write = meta->fwd_stderr ? from_crun_stderr_pipe[1] : -1;
    meta->stderr_read = meta->fwd_stderr ? from_crun_stderr_pipe[0] : -1;

    if (pid == -1) {
      close_opened_fds();
      meta->stdin_write = -1;
      meta->stdin_read = -1;
      meta->stdout_write = -1;
      meta->stdout_read = -1;
      meta->stderr_write = -1;
      meta->stderr_read = -1;
    }
  }

  return pid;
}

void ProcInstance::CloseCrunChildPipeEndsInParent_() {
  auto* meta = GetCrunMeta_();
  if (meta == nullptr || m_parent_step_inst_->pty) return;
  // For non-pty tasks, pipe is used for forwarded streams and the child end
  // should be closed in the parent.
  if (meta->fwd_stdin && meta->stdin_read >= 0) {
    close(meta->stdin_read);
    meta->stdin_read = -1;
  }
  if (meta->fwd_stdout && meta->stdout_write >= 0) {
    close(meta->stdout_write);
    meta->stdout_write = -1;
  }
  if (meta->fwd_stderr && meta->stderr_write >= 0) {
    close(meta->stderr_write);
    meta->stderr_write = -1;
  }
}

void ProcInstance::DiscardCrunParentPipesOnStartupFailure_() {
  auto* meta = GetCrunMeta_();
  if (meta == nullptr || m_parent_step_inst_->pty) return;
  CloseCrunChildPipeEndsInParent_();
  if (meta->stdin_write >= 0) {
    close(meta->stdin_write);
    meta->stdin_write = -1;
  }
  if (meta->stdout_read >= 0) {
    close(meta->stdout_read);
    meta->stdout_read = -1;
  }
  if (meta->stderr_read >= 0) {
    close(meta->stderr_read);
    meta->stderr_read = -1;
  }
  if (auto* parent_cfored_client = m_parent_step_inst_->GetCforedClient();
      parent_cfored_client != nullptr) {
    (void)parent_cfored_client->InitFwdMetaAndUvStdoutFwdHandler(
        task_id, /*stdin_write=*/-1, /*stdout_read=*/-1, /*stderr_read=*/-1,
        /*pty=*/false);
  }
}

bool ProcInstance::SetupCrunFwdAtParent_(std::string initial_stdout,
                                         std::string initial_stderr) {
  auto* meta = GetCrunMeta_();

  CloseCrunChildPipeEndsInParent_();
  // For pty tasks, stdin_read and stdout_write are the same fd and should not
  // be closed.

  auto* parent_cfored_client = m_parent_step_inst_->GetCforedClient();
  if (parent_cfored_client == nullptr) {
    return !meta->fwd_stdin && !meta->fwd_stdout && !meta->fwd_stderr &&
           !m_parent_step_inst_->pty;
  }

  auto ok = parent_cfored_client->InitFwdMetaAndUvStdoutFwdHandler(
      task_id, meta->stdin_write, meta->stdout_read, meta->stderr_read,
      m_parent_step_inst_->pty, std::move(initial_stdout),
      std::move(initial_stderr));
  if (!ok) return false;
  CRANE_INFO("Task #{} fwd ready.", task_id);
  return true;
}

void ProcInstance::ResetChildProcSigHandler_() {
  // Recover SIGPIPE default handler in from child processes.
  signal(SIGPIPE, SIG_DFL);
  // Disable SIGABRT backtrace from child processes.
  signal(SIGABRT, SIG_DFL);
  // Reset the following signal handlers to default.
  signal(SIGINT, SIG_DFL);
  signal(SIGTERM, SIG_DFL);
  signal(SIGTSTP, SIG_DFL);
  signal(SIGQUIT, SIG_DFL);
  signal(SIGUSR1, SIG_DFL);
  signal(SIGUSR2, SIG_DFL);
  signal(SIGALRM, SIG_DFL);
  signal(SIGHUP, SIG_DFL);
  // Prevent any suprocess like x11 trigger uvw signal handler
  signal(SIGCHLD, SIG_DFL);
}

CraneErrCode ProcInstance::SetChildProcProperty_(std::string* error_reason,
                                                 bool* privileges_dropped) {
  if (privileges_dropped != nullptr) *privileges_dropped = false;
  auto set_error = [&](std::string msg) {
    if (error_reason != nullptr) *error_reason = std::move(msg);
  };

  // Reset OOM score adjustment for child process
  std::filesystem::path oom_score_adj_file =
      fmt::format("/proc/{}/oom_score_adj", getpid());
  std::ofstream oom_score_adj_stream(oom_score_adj_file);
  if (oom_score_adj_stream.is_open()) {
    oom_score_adj_stream << "0";
  } else {
    fmt::print(stderr,
               "[Subprocess] Error: Failed to open oom_score_adj file: pid #{}",
               getpid());
  }
  oom_score_adj_stream.close();

  auto& pwd = m_parent_step_inst_->pwd;
  std::vector<gid_t> gids = m_parent_step_inst_->gids;
  if (gids.empty()) {
    fmt::print(stderr, "[Subprocess] Error: resolved group list is empty\n");
    set_error("Resolved execution group list is empty");
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  int rc = setgroups(gids.size(), gids.data());
  if (rc == -1) {
    const int err_no = errno;
    fmt::print(stderr, "[Subprocess] Error: setgroups() failed: {}\n",
               strerror(err_no));
    set_error(
        fmt::format("Failed to drop task privileges: {}", strerror(err_no)));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  rc = setresgid(gids[0], gids[0], gids[0]);
  if (rc == -1) {
    const int err_no = errno;
    fmt::print(stderr, "[Subprocess] Error: setegid() failed: {}\n",
               strerror(err_no));
    set_error(
        fmt::format("Failed to drop task privileges: {}", strerror(err_no)));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  rc = setresuid(pwd.Uid(), pwd.Uid(), pwd.Uid());
  if (rc == -1) {
    const int err_no = errno;
    fmt::print(stderr, "[Subprocess] Error: seteuid() failed: {}\n",
               strerror(err_no));
    set_error(
        fmt::format("Failed to drop task privileges: {}", strerror(err_no)));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  if (privileges_dropped != nullptr) *privileges_dropped = true;

  const std::string& cwd = GetParentStep().cwd();
  rc = chdir(cwd.c_str());
  if (rc == -1) {
    const int err_no = errno;
    fmt::print(stderr, "[Subprocess] Error: chdir to {}. {}\n", cwd.c_str(),
               strerror(err_no));
    set_error(fmt::format("Failed to change working directory '{}': {}", cwd,
                          strerror(err_no)));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Set pgid to the pid of task root process.
  setpgid(0, 0);

  return CraneErrCode::SUCCESS;
}

bool ProcInstance::PrecheckChildIoPaths_(std::string* error_reason,
                                         bool* write_diagnostic) const {
  auto fail = [&](std::string reason, bool should_write_diag) {
    if (error_reason != nullptr) *error_reason = std::move(reason);
    if (write_diagnostic != nullptr) *write_diagnostic = should_write_diag;
    return false;
  };

  if (m_parent_step_inst_->IsCrun()) {
    if (m_parent_step_inst_->pty) return true;
    const auto* meta = GetCrunMeta_();
    if (meta == nullptr) return true;

    const bool has_separate_local_stderr =
        !meta->fwd_stderr && !meta->parsed_error_file_pattern.empty() &&
        (meta->fwd_stdout ||
         !SameLocalTargetPath_(meta->parsed_error_file_pattern,
                               meta->parsed_output_file_pattern));

    int err_no = 0;
    if (!meta->fwd_stdin) {
      if (meta->parsed_input_file_pattern.empty()) {
        if (!PrecheckReadableLocalTarget_("/dev/null", &err_no) ||
            !PrecheckWritableLocalTarget_("/dev/null", &err_no)) {
          return fail("Failed to open /dev/null for task input", true);
        }
      } else if (!PrecheckReadableLocalTarget_(meta->parsed_input_file_pattern,
                                               &err_no)) {
        return fail(
            fmt::format("Failed to open input file '{}': {}",
                        meta->parsed_input_file_pattern, strerror(err_no)),
            true);
      }
    }

    if (has_separate_local_stderr &&
        !PrecheckWritableLocalTarget_(meta->parsed_error_file_pattern,
                                      &err_no)) {
      return fail(
          fmt::format("Failed to open error file '{}': {}",
                      meta->parsed_error_file_pattern, strerror(err_no)),
          false);
    }

    if (!meta->fwd_stdout) {
      if (meta->parsed_output_file_pattern.empty()) {
        if (!PrecheckReadableLocalTarget_("/dev/null", &err_no) ||
            !PrecheckWritableLocalTarget_("/dev/null", &err_no)) {
          return fail("Failed to open /dev/null for task output", true);
        }
      } else if (!PrecheckWritableLocalTarget_(meta->parsed_output_file_pattern,
                                               &err_no)) {
        return fail(
            fmt::format("Failed to open output file '{}': {}",
                        meta->parsed_output_file_pattern, strerror(err_no)),
            true);
      }
    }

    if (!meta->fwd_stderr && !has_separate_local_stderr) {
      if (meta->parsed_error_file_pattern.empty() &&
          meta->parsed_output_file_pattern.empty()) {
        if (!PrecheckReadableLocalTarget_("/dev/null", &err_no) ||
            !PrecheckWritableLocalTarget_("/dev/null", &err_no)) {
          return fail("Failed to open /dev/null for task error", false);
        }
      } else if (meta->fwd_stdout) {
        const std::string& err_path = meta->parsed_error_file_pattern.empty()
                                          ? meta->parsed_output_file_pattern
                                          : meta->parsed_error_file_pattern;
        if (!PrecheckWritableLocalTarget_(err_path, &err_no)) {
          return fail(fmt::format("Failed to open error file '{}': {}",
                                  err_path, strerror(err_no)),
                      false);
        }
      }
    }
    return true;
  }

  const auto* meta = dynamic_cast<const BatchInstanceMeta*>(m_meta_.get());
  if (meta == nullptr) return true;

  const std::string& stdin_file_path = meta->parsed_input_file_pattern;
  const std::string& stdout_file_path = meta->parsed_output_file_pattern;
  const std::string& stderr_file_path = meta->parsed_error_file_pattern;
  const bool has_separate_stderr =
      !stderr_file_path.empty() &&
      !SameLocalTargetPath_(stderr_file_path, stdout_file_path);

  int err_no = 0;
  if (stdin_file_path.empty()) {
    if (m_parent_step_inst_->IsBatch() &&
        (!PrecheckReadableLocalTarget_("/dev/null", &err_no) ||
         !PrecheckWritableLocalTarget_("/dev/null", &err_no))) {
      return fail(fmt::format("Failed to open /dev/null for stdin: {}",
                              strerror(err_no)),
                  true);
    }
  } else if (!PrecheckReadableLocalTarget_(stdin_file_path, &err_no)) {
    return fail(fmt::format("Failed to open input file '{}': {}",
                            stdin_file_path, strerror(err_no)),
                true);
  }

  if (has_separate_stderr &&
      !PrecheckWritableLocalTarget_(stderr_file_path, &err_no)) {
    return fail(fmt::format("Failed to open error file '{}': {}",
                            stderr_file_path, strerror(err_no)),
                false);
  }

  if (!PrecheckWritableLocalTarget_(stdout_file_path, &err_no)) {
    return fail(fmt::format("Failed to open output file '{}': {}",
                            stdout_file_path, strerror(err_no)),
                true);
  }

  return true;
}

void ProcInstance::WriteChildStartupDiagnostic_(
    const std::string& reason) const {
  if (reason.empty()) return;
  if (m_parent_step_inst_->IsCrun()) {
    if (m_parent_step_inst_->pty) {
      WriteDiagnosticLineToFd_(STDERR_FILENO, reason);
      return;
    }
    const auto* meta = GetCrunMeta_();
    if (meta == nullptr) return;
    if (meta->fwd_stderr) {
      // Forwarded startup diagnostics are emitted by the supervisor parent via
      // CforedClient with is_startup_diagnostic=true after receiving
      // ChildProcessReady(ok=false), so the submit side never mistakes them for
      // normal task output and never truncates existing files.
      return;
    }
    AppendDiagnosticToSeparateLocalFile_(meta->parsed_error_file_pattern,
                                         meta->parsed_output_file_pattern,
                                         reason);
    return;
  }

  const auto* meta = dynamic_cast<const BatchInstanceMeta*>(m_meta_.get());
  if (meta == nullptr) return;
  AppendDiagnosticToSeparateLocalFile_(meta->parsed_error_file_pattern,
                                       meta->parsed_output_file_pattern,
                                       reason);
}

CraneErrCode ProcInstance::SetChildProcBatchFd_(std::string* error_reason) {
  int stdin_fd{-1}, stdout_fd{-1}, stderr_fd{-1};
  auto close_if_open = [](int& fd) {
    if (fd >= 0) {
      close(fd);
      fd = -1;
    }
  };
  auto fail = [&](std::string reason, int diagnostic_fd) {
    if (diagnostic_fd >= 0) {
      WriteDiagnosticLineToFd_(diagnostic_fd, reason);
    } else {
      WriteChildStartupDiagnostic_(reason);
    }
    if (error_reason != nullptr) *error_reason = std::move(reason);
    close_if_open(stdin_fd);
    close_if_open(stdout_fd);
    close_if_open(stderr_fd);
    return CraneErrCode::ERR_SYSTEM_ERR;
  };

  auto* meta = dynamic_cast<BatchInstanceMeta*>(m_meta_.get());
  const std::string& stdin_file_path = meta->parsed_input_file_pattern;
  const std::string& stdout_file_path = meta->parsed_output_file_pattern;
  const std::string& stderr_file_path = meta->parsed_error_file_pattern;

  const bool append = GetParentStep().io_meta().open_mode_append();
  // Open write targets without O_TRUNC first so a subsequent open failure never
  // discards existing stdout/stderr contents; truncate regular files only once
  // all pre-launch checks and descriptor opens have succeeded.
  const int write_flags = O_WRONLY | O_CREAT | (append ? O_APPEND : 0);
  const bool has_separate_stderr =
      !stderr_file_path.empty() &&
      !SameLocalTargetPath_(stderr_file_path, stdout_file_path);

  if (stdin_file_path.empty()) {
    // Close stdin for batch tasks.
    // If these file descriptors are not closed, a program like mpirun may
    // keep waiting for the input from stdin or other fds and will never
    // end.
    if (m_parent_step_inst_->IsBatch()) {
      stdin_fd = open("/dev/null", O_RDWR);
      if (stdin_fd == -1) {
        const int err_no = errno;
        return fail(fmt::format("Failed to open /dev/null for stdin: {}",
                                strerror(err_no)),
                    -1);
      }
    }
  } else {
    stdin_fd = open(stdin_file_path.c_str(), O_RDONLY);
    if (stdin_fd == -1) {
      const int err_no = errno;
      return fail(fmt::format("Failed to open input file '{}': {}",
                              stdin_file_path, strerror(err_no)),
                  -1);
    }
  }

  // Open an explicitly configured separate error file before stdout so an
  // invalid error path fails before creating/touching stdout, while a valid
  // error file can capture diagnostics (without truncation) if stdout fails.
  if (has_separate_stderr) {
    stderr_fd = open(stderr_file_path.c_str(), write_flags, 0644);
    if (stderr_fd == -1) {
      const int err_no = errno;
      if (error_reason != nullptr) {
        *error_reason = fmt::format("Failed to open error file '{}': {}",
                                    stderr_file_path, strerror(err_no));
      }
      close_if_open(stdin_fd);
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  }

  stdout_fd = open(stdout_file_path.c_str(), write_flags, 0644);
  if (stdout_fd == -1) {
    const int err_no = errno;
    return fail(fmt::format("Failed to open output file '{}': {}",
                            stdout_file_path, strerror(err_no)),
                stderr_fd);
  }

  if (stderr_fd >= 0 && SameOpenFd_(stdout_fd, stderr_fd)) {
    close_if_open(stderr_fd);
  }

  if (!append) {
    std::string trunc_err;
    int trunc_diag_fd = -1;
    if (!TruncateConfiguredLocalFiles_(
            stdout_fd, stdout_file_path, /*truncate_stdout=*/true, stderr_fd,
            stderr_file_path, /*truncate_stderr=*/stderr_fd >= 0, stderr_fd,
            &trunc_err, &trunc_diag_fd)) {
      return fail(std::move(trunc_err), trunc_diag_fd);
    }
  }

  const int configured_err_fd = stderr_fd != -1 ? stderr_fd : stdout_fd;
  if (stdin_fd != -1 && dup2(stdin_fd, STDIN_FILENO) == -1) {
    const int err_no = errno;
    return fail(
        fmt::format("Failed to redirect standard input: {}", strerror(err_no)),
        configured_err_fd);
  }
  if (dup2(stdout_fd, STDOUT_FILENO) == -1) {
    const int err_no = errno;
    return fail(
        fmt::format("Failed to redirect standard output: {}", strerror(err_no)),
        configured_err_fd);
  }
  if (dup2(configured_err_fd, STDERR_FILENO) == -1) {
    const int err_no = errno;
    return fail(
        fmt::format("Failed to redirect standard error: {}", strerror(err_no)),
        configured_err_fd);
  }

  if (stdin_fd > STDERR_FILENO) close(stdin_fd);
  if (stderr_fd > STDERR_FILENO) close(stderr_fd);
  if (stdout_fd > STDERR_FILENO) close(stdout_fd);

  return CraneErrCode::SUCCESS;
}

bool ProcInstance::SetupCrunFwdAtChild_(std::string* error_reason) {
  const auto* meta = GetCrunMeta_();
  if (m_parent_step_inst_->pty) return true;

  int stdin_fd = meta->fwd_stdin ? meta->stdin_read : -1;
  int stdout_fd = meta->fwd_stdout ? meta->stdout_write : -1;
  int stderr_fd = meta->fwd_stderr ? meta->stderr_write : -1;
  std::vector<int> locally_opened_fds;
  auto close_local_fds = [&locally_opened_fds]() {
    for (int fd : locally_opened_fds) {
      if (fd >= 0) close(fd);
    }
    locally_opened_fds.clear();
  };
  auto fail = [&](std::string reason, int diagnostic_fd) {
    if (diagnostic_fd >= 0) {
      WriteDiagnosticLineToFd_(diagnostic_fd, reason);
    } else {
      WriteChildStartupDiagnostic_(reason);
    }
    if (error_reason != nullptr) *error_reason = std::move(reason);
    close_local_fds();
    return false;
  };

  const bool append = GetParentStep().io_meta().open_mode_append();
  const int write_flags = O_WRONLY | O_CREAT | (append ? O_APPEND : 0);
  bool has_separate_local_stderr =
      !meta->fwd_stderr && !meta->parsed_error_file_pattern.empty() &&
      (meta->fwd_stdout ||
       !SameLocalTargetPath_(meta->parsed_error_file_pattern,
                             meta->parsed_output_file_pattern));

  if (!meta->fwd_stdin) {
    if (meta->parsed_input_file_pattern.empty()) {
      stdin_fd = open("/dev/null", O_RDWR);
      if (stdin_fd == -1) {
        return fail("Failed to open /dev/null for task input", -1);
      }
    } else {
      stdin_fd = open(meta->parsed_input_file_pattern.c_str(), O_RDONLY);
      if (stdin_fd == -1) {
        const int err_no = errno;
        return fail(
            fmt::format("Failed to open input file '{}': {}",
                        meta->parsed_input_file_pattern, strerror(err_no)),
            -1);
      }
    }
    locally_opened_fds.push_back(stdin_fd);
  }

  // Open an explicitly configured separate local stderr before stdout so an
  // invalid error path fails before creating/touching stdout, while a valid
  // separate local stderr can receive diagnostics (without truncation) if
  // stdout fails to open.
  if (has_separate_local_stderr) {
    stderr_fd =
        open(meta->parsed_error_file_pattern.c_str(), write_flags, 0644);
    if (stderr_fd == -1) {
      const int err_no = errno;
      if (error_reason != nullptr) {
        *error_reason =
            fmt::format("Failed to open error file '{}': {}",
                        meta->parsed_error_file_pattern, strerror(err_no));
      }
      close_local_fds();
      return false;
    }
    locally_opened_fds.push_back(stderr_fd);
  }

  if (!meta->fwd_stdout) {
    const int local_err_diag_fd = has_separate_local_stderr ? stderr_fd : -1;
    if (meta->parsed_output_file_pattern.empty()) {
      stdout_fd = open("/dev/null", O_RDWR);
      if (stdout_fd == -1) {
        return fail("Failed to open /dev/null for task output",
                    local_err_diag_fd);
      }
    } else {
      stdout_fd =
          open(meta->parsed_output_file_pattern.c_str(), write_flags, 0644);
      if (stdout_fd == -1) {
        const int err_no = errno;
        return fail(
            fmt::format("Failed to open output file '{}': {}",
                        meta->parsed_output_file_pattern, strerror(err_no)),
            local_err_diag_fd);
      }
    }
    locally_opened_fds.push_back(stdout_fd);
  }

  if (has_separate_local_stderr && !meta->fwd_stdout && stdout_fd >= 0 &&
      stderr_fd >= 0 && SameOpenFd_(stdout_fd, stderr_fd)) {
    // Both paths resolved to the same inode; share one open file description so
    // stdout and stderr share a single offset and truncate once.
    auto it = std::find(locally_opened_fds.begin(), locally_opened_fds.end(),
                        stderr_fd);
    if (it != locally_opened_fds.end()) locally_opened_fds.erase(it);
    close(stderr_fd);
    stderr_fd = dup(stdout_fd);
    if (stderr_fd == -1) {
      const int err_no = errno;
      return fail(fmt::format("Failed to initialize task standard error: {}",
                              strerror(err_no)),
                  -1);
    }
    locally_opened_fds.push_back(stderr_fd);
    has_separate_local_stderr = false;
  }

  if (!meta->fwd_stderr && !has_separate_local_stderr && stderr_fd == -1) {
    if (meta->parsed_error_file_pattern.empty() &&
        meta->parsed_output_file_pattern.empty()) {
      stderr_fd = open("/dev/null", O_RDWR);
      if (stderr_fd == -1) {
        return fail("Failed to open /dev/null for task error", -1);
      }
      locally_opened_fds.push_back(stderr_fd);
    } else if (!meta->fwd_stdout && stdout_fd >= 0) {
      stderr_fd = dup(stdout_fd);
      if (stderr_fd == -1) {
        const int err_no = errno;
        return fail(fmt::format("Failed to initialize task standard error: {}",
                                strerror(err_no)),
                    -1);
      }
      locally_opened_fds.push_back(stderr_fd);
    } else {
      const std::string& err_path = meta->parsed_error_file_pattern.empty()
                                        ? meta->parsed_output_file_pattern
                                        : meta->parsed_error_file_pattern;
      stderr_fd = open(err_path.c_str(), write_flags, 0644);
      if (stderr_fd == -1) {
        const int err_no = errno;
        if (error_reason != nullptr) {
          *error_reason = fmt::format("Failed to open error file '{}': {}",
                                      err_path, strerror(err_no));
        }
        close_local_fds();
        return false;
      }
      locally_opened_fds.push_back(stderr_fd);
    }
  }

  const bool truncate_stdout =
      !append && !meta->fwd_stdout && !meta->parsed_output_file_pattern.empty();
  const bool truncate_stderr = !append && has_separate_local_stderr;
  if (truncate_stdout || truncate_stderr) {
    std::string trunc_err;
    int trunc_diag_fd = -1;
    const int local_err_diag_fd = has_separate_local_stderr ? stderr_fd : -1;
    if (!TruncateConfiguredLocalFiles_(
            stdout_fd, meta->parsed_output_file_pattern, truncate_stdout,
            stderr_fd, meta->parsed_error_file_pattern, truncate_stderr,
            local_err_diag_fd, &trunc_err, &trunc_diag_fd)) {
      return fail(std::move(trunc_err), trunc_diag_fd);
    }
  }

  const int redirect_diag_fd = has_separate_local_stderr ? stderr_fd : -1;
  if (dup2(stdin_fd, STDIN_FILENO) == -1) {
    return fail(
        fmt::format("Failed to redirect standard input: {}", strerror(errno)),
        redirect_diag_fd);
  }
  if (dup2(stdout_fd, STDOUT_FILENO) == -1) {
    return fail(
        fmt::format("Failed to redirect standard output: {}", strerror(errno)),
        redirect_diag_fd);
  }
  if (dup2(stderr_fd, STDERR_FILENO) == -1) {
    return fail(
        fmt::format("Failed to redirect standard error: {}", strerror(errno)),
        redirect_diag_fd);
  }

  if (stdin_fd > STDERR_FILENO) close(stdin_fd);
  if (stdout_fd > STDERR_FILENO && stdout_fd != stdin_fd) close(stdout_fd);
  if (stderr_fd > STDERR_FILENO && stderr_fd != stdin_fd &&
      stderr_fd != stdout_fd) {
    close(stderr_fd);
  }
  return true;
}

void ProcInstance::SetupChildProcCrunX11_() {
  auto x11_meta = m_parent_step_inst_->x11_meta.value();
  const auto& proto_x11_meta =
      this->GetParentStep().interactive_meta().x11_meta();

  std::string x11_target = proto_x11_meta.enable_forwarding()
                               ? g_config.CranedIdOfThisNode
                               : proto_x11_meta.target();
  std::string x11_disp_fmt =
      proto_x11_meta.enable_forwarding() ? "%s/unix:%u" : "%s:%u";

  std::string display =
      fmt::sprintf(x11_disp_fmt, x11_target,
                   m_parent_step_inst_->x11_meta.value().x11_port - 6000);

  std::vector<const char*> xauth_argv{
      "/usr/bin/xauth",
      "-v",
      "-f",
      x11_meta.x11_auth_path.c_str(),
      "add",
      display.c_str(),
      "MIT-MAGIC-COOKIE-1",
      proto_x11_meta.cookie().c_str(),
  };

  xauth_argv.push_back(nullptr);

  subprocess_s subprocess{};
  int result = subprocess_create(xauth_argv.data(), 0, &subprocess);
  if (0 != result) {
    fmt::print(stderr,
               "[Craned Subprocess] xauth subprocess creation failed: {}.\n",
               strerror(errno));
    std::abort();
  }

  auto buf = std::array<char, 4096>();
  std::string xauth_stdout_str;
  std::string xauth_stderr_str;

  std::FILE* cmd_fd = subprocess_stdout(&subprocess);
  while (std::fgets(buf.data(), 4096, cmd_fd) != nullptr)
    xauth_stdout_str.append(buf.data());

  cmd_fd = subprocess_stderr(&subprocess);
  while (std::fgets(buf.data(), 4096, cmd_fd) != nullptr)
    xauth_stderr_str.append(buf.data());

  if (0 != subprocess_join(&subprocess, &result))
    fmt::print(stderr, "[Craned Subprocess] xauth join failed.\n");

  if (0 != subprocess_destroy(&subprocess))
    fmt::print(stderr, "[Craned Subprocess] xauth destroy failed.\n");

  if (result != 0) {
    fmt::print(stderr, "[Craned Subprocess] xauth return with {}.\n", result);
    fmt::print(stderr, "[Craned Subprocess] xauth stdout: {}\n",
               xauth_stdout_str);
    fmt::print(stderr, "[Craned Subprocess] xauth stderr: {}\n",
               xauth_stderr_str);
  }
}

CraneErrCode ProcInstance::SetChildProcEnv_() const {
  if (clearenv() != 0)
    fmt::print(stderr, "[Subprocess] Warning: clearenv() failed.\n");

  for (const auto& [name, value] : m_env_)
    if (setenv(name.c_str(), value.c_str(), 1) != 0)
      fmt::print(stderr, "[Subprocess] Warning: setenv() for {}={} failed.\n",
                 name, value);

  if (setenv("TMPDIR", "/tmp", 0) != 0)
    fmt::print(stderr, "[Subprocess] Warning: setenv() for TMPDIR failed.\n");

  return CraneErrCode::SUCCESS;
}

std::vector<std::string> ProcInstance::GetChildProcExecArgv_() const {
  // "bash (--login) -c 'm_executable_ [m_arguments_...]'"
  std::vector<std::string> argv;
  argv.emplace_back(m_exec_shell_path_);
  if (GetParentStep().get_user_env()) {
    // Use --login to load user's shell settings
    argv.emplace_back("--login");
  }
  argv.emplace_back("-c");

  // Build the command string as: "m_executable_ [m_arguments_...]"
  std::string cmd = m_executable_;
  for (const auto& arg : m_arguments_) {
    cmd += " " + arg;
  }
  argv.emplace_back(std::move(cmd));

  return argv;
}

std::string PodInstance::MakeHashId_(job_id_t job_id,
                                     const std::string& job_name,
                                     const std::string& node_name) {
  std::string h_msg =
      std::format("{}\x1f{}\x1f{}", job_id, node_name, job_name);
  uint64_t h64 =
      (static_cast<uint64_t>(util::Crc32Of(h_msg, 0xA5A5A5A5U)) << 32) |
      util::Adler32Of(h_msg, 0x3C3C3C3CU);
  return std::format("{:016x}", h64);  // 16 hex chars, lowercase
}

CraneErrCode PodInstance::ResolveUserNsMapping_(
    const PasswordEntry& pwd, cri::api::LinuxSandboxSecurityContext* sec_ctx) {
  using cri::CriClient;

  const uint64_t uid = pwd.Uid();
  const uint64_t gid = pwd.Gid();

  const auto& subid_conf = g_config.Container.SubId;

  uint64_t uid_start{};
  uint64_t uid_count{};
  uint64_t gid_start{};
  uint64_t gid_count{};

  auto resolve_managed_range = [&](const auto& mappings, uint64_t id,
                                   std::string_view id_label,
                                   std::string_view field_name, uint64_t& start,
                                   uint64_t& count) -> bool {
    for (const auto& mapping : mappings) {
      uint64_t id_end_exclusive{};
      if (util::AddOverflow(mapping.Id, mapping.IdCount, id_end_exclusive)) {
        CRANE_ERROR(
            "Failed to resolve {} SubId range for user {}: {} mapping "
            "overflowed.",
            id_label, pwd.Username(), field_name);
        return false;
      }

      if (id < mapping.Id || id >= id_end_exclusive) continue;

      const uint64_t id_offset = id - mapping.Id;
      uint64_t start_offset{};
      if (util::MulOverflow(id_offset, mapping.SubIdSize, start_offset) ||
          util::AddOverflow(mapping.SubIdStart, start_offset, start)) {
        CRANE_ERROR(
            "Failed to resolve {} SubId range for user {}: {} mapping "
            "overflowed.",
            id_label, pwd.Username(), field_name);
        return false;
      }

      count = mapping.SubIdSize;
      return true;
    }

    CRANE_ERROR(
        "Failed to resolve {} SubId range for user {}: {} {} is not covered "
        "by Container.SubId.{}.",
        id_label, pwd.Username(), id_label, id, field_name);
    return false;
  };

  if (subid_conf.Managed) {
    if (!resolve_managed_range(subid_conf.UidMappings, uid, "uid",
                               "UidMappings", uid_start, uid_count) ||
        !resolve_managed_range(subid_conf.GidMappings, gid, "gid",
                               "GidMappings", gid_start, gid_count)) {
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  }

  auto subuid = pwd.SubUidRanges();
  auto subgid = pwd.SubGidRanges();

  bool uid_exists = subuid.Valid() && subuid.Count() > 0;
  bool gid_exists = subgid.Valid() && subgid.Count() > 0;

  auto matches = [](const SubIdRanges& ranges, uint64_t start,
                    uint64_t count) -> bool {
    return ranges.Valid() && ranges.Count() == 1 && ranges[0].start == start &&
           ranges[0].count == count;
  };
  auto fits_runtime_mapping = [](uint64_t start, uint64_t count) -> bool {
    if (count == 0) return false;

    constexpr uint64_t kMaxRuntimeId = std::numeric_limits<uint32_t>::max();
    if (start > kMaxRuntimeId || count > kMaxRuntimeId) return false;

    uint64_t end{};
    if (util::AddOverflow(start, count - 1, end)) return false;
    return end <= kMaxRuntimeId;
  };

  if (!subid_conf.Managed) {
    // Unmanaged mode: require any usable ranges for both UID and GID.
    if (!uid_exists || !gid_exists) {
      CRANE_ERROR(
          "SubId unmanaged mode: missing subuid/subgid ranges for user {} "
          "(subuid: {}, subgid: {})",
          pwd.Username(), uid_exists ? "present" : "missing",
          gid_exists ? "present" : "missing");
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  } else {
    // Managed mode: validate or ensure mappings
    if (uid_exists || gid_exists) {
      // /etc/subuid and /etc/subgid are the higher-priority override.
      // If they exist, both entries must match the configured mapping exactly.
      if (!matches(subuid, uid_start, uid_count) ||
          !matches(subgid, gid_start, gid_count)) {
        CRANE_ERROR(
            "SubId mismatch: expected uid range [{}, {}], gid range [{}, {}] "
            "for user {}, but found uid range [{}, {}], gid range [{}, {}]",
            uid_start, uid_count, gid_start, gid_count, pwd.Username(),
            uid_exists ? subuid[0].start : 0, uid_exists ? subuid[0].count : 0,
            gid_exists ? subgid[0].start : 0, gid_exists ? subgid[0].count : 0);
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
    } else {
      // Both missing: allocate them
      auto ensure_result = PasswordEntry::EnsureSubIdRanges(
          pwd.Username(), uid_start, uid_count, gid_start, gid_count);
      if (!ensure_result) {
        CRANE_ERROR("Failed to ensure SubId ranges for user {}: {}",
                    pwd.Username(), ensure_result.error());
        return CraneErrCode::ERR_SYSTEM_ERR;
      }

      // Re-query to verify
      PasswordEntry pwd_recheck(uid);
      subuid = pwd_recheck.SubUidRanges();
      subgid = pwd_recheck.SubGidRanges();

      if (!matches(subuid, uid_start, uid_count) ||
          !matches(subgid, gid_start, gid_count)) {
        CRANE_ERROR(
            "SubId verification failed after allocation for user {}: expected "
            "uid range [{}, {}], gid range [{}, {}]",
            pwd.Username(), uid_start, uid_count, gid_start, gid_count);
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
    }
  }

  if (!fits_runtime_mapping(subuid[0].start, subuid[0].count) ||
      !fits_runtime_mapping(subgid[0].start, subgid[0].count)) {
    CRANE_ERROR(
        "SubId range exceeds runtime 32-bit id mapping limits for user {}: "
        "uid range [{}, {}], gid range [{}, {}]. Adjust "
        "Container.SubId.UidMappings/GidMappings or the user's uid/gid "
        "assignments.",
        pwd.Username(), subuid[0].start, subuid[0].count, subgid[0].start,
        subgid[0].count);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // NOTE: Using 0 as the start of the range no matter run_as_user is 0 or not.
  auto uid_mapping =
      CriClient::MakeIdMapping(subuid[0].start, 0, subuid[0].count);
  auto gid_mapping =
      CriClient::MakeIdMapping(subgid[0].start, 0, subgid[0].count);

  auto* userns_options =
      sec_ctx->mutable_namespace_options()->mutable_userns_options();

  // NOTE: Always use POD mode for userns.
  userns_options->set_mode(cri::api::NamespaceMode::POD);
  userns_options->clear_uids();
  userns_options->clear_gids();

  // K8s/Containerd currently assume only one continuous range is set for
  // userns. Otherwise, netns in userns will fail. See:
  // https://kubernetes.io/docs/concepts/workloads/pods/user-namespaces/
  // https://github.com/containerd/containerd/blob/release/2.1/internal/cri/server/sandbox_run_linux.go#L51
  userns_options->mutable_uids()->Add(std::move(uid_mapping));
  userns_options->mutable_gids()->Add(std::move(gid_mapping));

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::BuildPodSandboxConfig_(
    const StepInstance& step_inst,
    const crane::grpc::PodJobAdditionalMeta& pod_meta,
    const std::filesystem::path& log_dir,
    std::optional<std::string_view> pod_attempt,
    cri::api::PodSandboxConfig* out_config, std::string* error_reason) {
  out_config->Clear();
  job_id_t job_id = g_config.JobId;
  const std::string& job_name = g_config.JobName;
  const std::string& node_name = g_config.CranedIdOfThisNode;
  uid_t uid = step_inst.pwd.Uid();

  // Generate hash for pod name and uid.
  std::string h16 = MakeHashId_(job_id, job_name, node_name);
  // Hostname: job-<job_id>-<node_name>, might not be used if network is `node`.
  std::string hostname = util::SlugDns1123(
      std::format("job-{}-{}", job_id, node_name), kCriDnsMaxLabelLen);

  auto* metadata = out_config->mutable_metadata();
  metadata->set_namespace_(std::string(cri::kCriDefaultPodNamespace));
  metadata->set_name(hostname);
  metadata->set_uid(std::move(h16));

  auto* labels = out_config->mutable_labels();
  labels->insert({{std::string(cri::kCriDefaultLabel), "true"},
                  {std::string(cri::kCriUidKey), std::to_string(uid)},
                  {std::string(cri::kCriJobIdKey), std::to_string(job_id)},
                  {std::string(cri::kCriJobNameKey), job_name}});
  labels->insert(pod_meta.labels().begin(), pod_meta.labels().end());

  auto prefix = [](std::string_view key) -> std::string {
    return std::string(cri::kCriAnnotationPrefix) + std::string(key);
  };
  std::string fqdn =
      std::format("{}.{}", hostname, g_config.Container.Dns.ClusterDomain);
  auto* annotations = out_config->mutable_annotations();
  annotations->insert({{prefix(cri::kCriUidKey), std::to_string(uid)},
                       {prefix(cri::kCriJobIdKey), std::to_string(job_id)},
                       {prefix(cri::kCriJobNameKey), job_name},
                       {prefix(cri::kCriHostnameKey), hostname},
                       {prefix(cri::kCriFQDNKey), std::move(fqdn)}});
  annotations->insert(pod_meta.annotations().begin(),
                      pod_meta.annotations().end());
  if (pod_attempt.has_value() && !pod_attempt->empty()) {
    (*annotations)[std::string(kPodAttemptAnnotationKey)] =
        std::string(*pod_attempt);
  } else {
    annotations->erase(std::string(kPodAttemptAnnotationKey));
  }

  auto* dns_config = out_config->mutable_dns_config();
  for (const auto& s : pod_meta.dns_servers()) dns_config->add_servers(s);
  for (const auto& s : g_config.Container.Dns.Servers)
    dns_config->add_servers(s);
  dns_config->add_searches(g_config.Container.Dns.ClusterDomain);
  for (const auto& s : g_config.Container.Dns.Searches)
    dns_config->add_searches(s);
  for (const auto& s : g_config.Container.Dns.Options)
    dns_config->add_options(s);

  out_config->set_log_directory(log_dir.string());

  auto* linux_config = out_config->mutable_linux();
  linux_config->set_cgroup_parent(std::filesystem::path(g_config.SupvCgroupPath)
                                      .parent_path()
                                      .parent_path()
                                      .string());

  auto* sec_ctx = linux_config->mutable_security_context();
  if (step_inst.gids.empty()) {
    CRANE_ERROR("Container job #{} has no resolved execution groups", job_id);
    if (error_reason != nullptr) {
      *error_reason = "Resolved execution group list is empty";
    }
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  auto* ns_options = sec_ctx->mutable_namespace_options();
  ns_options->set_network(
      static_cast<cri::api::NamespaceMode>(pod_meta.namespace_().network()));
  ns_options->set_pid(
      static_cast<cri::api::NamespaceMode>(pod_meta.namespace_().pid()));
  ns_options->set_ipc(
      static_cast<cri::api::NamespaceMode>(pod_meta.namespace_().ipc()));
  ns_options->set_target_id(pod_meta.namespace_().target_id());

  if (ns_options->network() != cri::api::NamespaceMode::NODE) {
    out_config->set_hostname(std::move(hostname));
    for (const auto& ports : pod_meta.ports()) {
      auto* p = out_config->add_port_mappings();
      p->set_protocol(static_cast<cri::api::Protocol>(ports.protocol()));
      p->set_host_port(ports.host_port());
      p->set_container_port(ports.container_port());
      p->set_host_ip(ports.host_ip());
    }
  }

  if (pod_meta.userns()) {
    if (ResolveUserNsMapping_(step_inst.pwd, sec_ctx) !=
        CraneErrCode::SUCCESS) {
      CRANE_ERROR("Failed to setup userns config for pod of job #{}", job_id);
      if (error_reason != nullptr) {
        *error_reason = "Failed to configure container user-namespace mapping";
      }
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  }

  auto identity = SetContainerIdentity_(uid, step_inst.gids, pod_meta, sec_ctx);
  if (!identity) {
    CRANE_ERROR("Invalid container identity for pod #{}: {}", job_id,
                identity.error());
    if (error_reason != nullptr) {
      *error_reason = util::SanitizeStateReason(identity.error());
    }
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::SetPodSandboxConfig_(
    const crane::grpc::PodJobAdditionalMeta& pod_meta) {
  m_pod_attempt_id_ = GeneratePodAttemptId_();
  std::string build_error;
  const CraneErrCode err =
      BuildPodSandboxConfig_(*m_parent_step_inst_, pod_meta, m_log_dir_,
                             m_pod_attempt_id_, &m_pod_config_, &build_error);
  if (err != CraneErrCode::SUCCESS && !build_error.empty()) {
    m_final_info_.reason = std::move(build_error);
  }
  return err;
}

PodInstance::~PodInstance() { ReleaseOwnedPodDirFd_(); }

void PodInstance::ReleaseOwnedPodDirFd_() noexcept {
  if (m_owned_pod_dir_fd_ >= 0) {
    close(m_owned_pod_dir_fd_);
    m_owned_pod_dir_fd_ = -1;
  }
  m_owns_config_file_ = false;
  m_owned_config_dev_ = 0;
  m_owned_config_ino_ = 0;
  m_owns_lock_file_ = false;
  m_owned_lock_dev_ = 0;
  m_owned_lock_ino_ = 0;
}

CraneErrCode PodInstance::PersistPodSandboxInfo_() {
  if (m_owned_pod_dir_fd_ < 0 || m_parent_step_inst_->gids.empty()) {
    CRANE_ERROR("Missing owned pod log directory for job #{}", g_config.JobId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  std::string serialized_config;
  if (!m_pod_config_.SerializeToString(&serialized_config)) {
    CRANE_ERROR("Failed to serialize pod config for job #{}", g_config.JobId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  const std::string config_name = m_config_file_.filename().string();
  const std::string lock_name = m_lock_file_.filename().string();
  dev_t cfg_dev = 0;
  ino_t cfg_ino = 0;
  dev_t lock_dev = 0;
  ino_t lock_ino = 0;
  int pub_errno = 0;
  if (!PublishPodMetadataPairAsJobUser_(
          m_owned_pod_dir_fd_, config_name, serialized_config, lock_name,
          m_pod_id_, m_parent_step_inst_->pwd.Uid(), m_parent_step_inst_->gids,
          m_force_no_linkat_for_test_, &cfg_dev, &cfg_ino, &lock_dev, &lock_ino,
          &pub_errno)) {
    CRANE_ERROR("Failed to publish pod metadata pair in {}: {}", m_log_dir_,
                strerror(pub_errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  m_owns_config_file_ = true;
  m_owned_config_dev_ = cfg_dev;
  m_owned_config_ino_ = cfg_ino;
  m_owns_lock_file_ = true;
  m_owned_lock_dev_ = lock_dev;
  m_owned_lock_ino_ = lock_ino;

  CRANE_DEBUG("Pod metadata published in {} for job #{}", m_log_dir_,
              g_config.JobId);

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::StopAndRemovePodSandbox_(std::string_view context) {
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  auto stop_ret = cri_client->StopPodSandbox(m_pod_id_);
  if (!stop_ret.has_value()) {
    const auto& rich_err = stop_ret.error();
    CRANE_WARN("Failed to stop pod sandbox {} for job #{}: {}", context,
               g_config.JobId,
               util::SanitizeStateReason(rich_err.description()));
  }

  auto remove_ret = cri_client->RemovePodSandbox(m_pod_id_);
  if (!remove_ret.has_value()) {
    const auto& rich_err = remove_ret.error();
    CRANE_ERROR("Failed to remove pod sandbox {} for job #{}: {}", context,
                g_config.JobId,
                util::SanitizeStateReason(rich_err.description()));
    return rich_err.code();
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Prepare() {
  ReleaseOwnedPodDirFd_();
  const auto& step_to_supv = m_parent_step_inst_->GetStep();
  const auto* pod_meta =
      step_to_supv.has_pod_meta() ? &step_to_supv.pod_meta() : nullptr;

  if (pod_meta == nullptr) {
    CRANE_ERROR("Missing pod meta for container job #{}", g_config.JobId);
    m_final_info_.reason = "Missing pod configuration";
    return CraneErrCode::ERR_INVALID_PARAM;
  }
  if (m_parent_step_inst_->gids.empty()) {
    CRANE_ERROR("Container job #{} has no resolved execution groups",
                g_config.JobId);
    m_final_info_.reason = "Resolved execution group list is empty";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Generate log paths without creating directories or marking ownership yet.
  const std::string log_dir_name =
      std::format(kPodLogDirPattern, g_config.JobId);
  const std::string config_name =
      std::format(kPodConfigFilePattern, g_config.CranedIdOfThisNode);
  const std::string lock_name =
      std::format(kPodIdLockFilePattern, g_config.CranedIdOfThisNode);
  m_log_dir_ = std::filesystem::path(step_to_supv.cwd()) / log_dir_name;
  m_config_file_ = m_log_dir_ / config_name;
  m_lock_file_ = m_log_dir_ / lock_name;

  // Validate host working directory and check for pre-existing pod metadata
  // (.bin or .lock) under the job's effective user and execution groups before
  // touching the host fs.
  std::string precheck_error;
  if (!ValidateHostWorkingDirAndPodMetadataAbsence_(
          step_to_supv.cwd(), log_dir_name, config_name, lock_name,
          m_parent_step_inst_->pwd.Uid(), m_parent_step_inst_->gids,
          &precheck_error)) {
    CRANE_ERROR("Pod prepare host precheck failed for container #{}.{}: {}",
                g_config.JobId, g_config.StepId, precheck_error);
    m_final_info_.reason = std::move(precheck_error);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Validate pod configuration before touching the host filesystem.
  if (auto err = SetPodSandboxConfig_(*pod_meta); err != CraneErrCode::SUCCESS)
    return err;

  // Create or verify the private log directory under the job's effective user
  // and execution groups, retaining the directory fd for ownership-scoped
  // metadata publication and cleanup.
  int dir_fd = -1;
  std::string dir_error;
  if (!PreparePodLogDirAsJobUser_(step_to_supv.cwd(), log_dir_name, config_name,
                                  lock_name, m_parent_step_inst_->pwd.Uid(),
                                  m_parent_step_inst_->gids, &dir_fd,
                                  &dir_error)) {
    CRANE_ERROR("Failed to prepare log directory {} for container #{}.{}: {}",
                m_log_dir_, g_config.JobId, g_config.StepId, dir_error);
    m_final_info_.reason = std::move(dir_error);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  m_owned_pod_dir_fd_ = dir_fd;

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Spawn() {
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  auto pod_id_expt = cri_client->RunPodSandbox(&m_pod_config_);
  if (!pod_id_expt.has_value()) {
    const auto& rich_err = pod_id_expt.error();
    std::string reason = util::SanitizeStateReason(rich_err.description());
    CRANE_ERROR("Failed to run pod sandbox for container job #{}: {}",
                g_config.JobId, reason);
    m_final_info_.reason = std::move(reason);
    return rich_err.code();
  }

  m_pod_id_ = std::move(pod_id_expt.value());
  CRANE_DEBUG("Pod sandbox created for job #{}", g_config.JobId);

  if (auto err = PersistPodSandboxInfo_(); err != CraneErrCode::SUCCESS) {
    CRANE_ERROR("Failed to persist pod sandbox config for job #{}",
                g_config.JobId);
    m_final_info_.reason = "Failed to persist pod sandbox metadata";
    if (StopAndRemovePodSandbox_("after persist error") ==
        CraneErrCode::SUCCESS) {
      m_pod_id_.clear();
    }

    return err;
  }

  // TODO: Add monitoring for pod status, preferably in Craned, not here.

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Kill(int /*signum*/) {
  if (auto err = StopAndRemovePodSandbox_("during stop request");
      err != CraneErrCode::SUCCESS)
    return err;

  CRANE_DEBUG("Pod sandbox stopped for job #{}", g_config.JobId);
  HandlePodExited();

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Cleanup() {
  const int dir_fd = std::exchange(m_owned_pod_dir_fd_, -1);
  const bool owns_cfg = std::exchange(m_owns_config_file_, false);
  const dev_t cfg_dev = std::exchange(m_owned_config_dev_, 0);
  const ino_t cfg_ino = std::exchange(m_owned_config_ino_, 0);
  const bool owns_lock = std::exchange(m_owns_lock_file_, false);
  const dev_t lock_dev = std::exchange(m_owned_lock_dev_, 0);
  const ino_t lock_ino = std::exchange(m_owned_lock_ino_, 0);
  const std::string cfg_name =
      owns_cfg ? m_config_file_.filename().string() : std::string{};
  const std::string lock_name =
      owns_lock ? m_lock_file_.filename().string() : std::string{};

  const uid_t job_uid = m_parent_step_inst_->pwd.Uid();
  const std::vector<gid_t> job_gids = m_parent_step_inst_->gids;
  if (dir_fd < 0 || (!owns_cfg && !owns_lock) || job_gids.empty()) {
    if (dir_fd >= 0) close(dir_fd);
    CRANE_TRACE(
        "No pod metadata owned by this attempt; skipping metadata cleanup.");
    return CraneErrCode::SUCCESS;
  }

  auto cleanup_task = [dir_fd, owns_cfg, cfg_name, cfg_dev, cfg_ino, owns_lock,
                       lock_name, lock_dev, lock_ino, job_uid, job_gids]() {
    int unlink_errno = 0;
    if (!UnlinkPodMetadataAsJobUser_(
            dir_fd, owns_cfg, cfg_name, cfg_dev, cfg_ino, owns_lock, lock_name,
            lock_dev, lock_ino, job_uid, job_gids, &unlink_errno)) {
      CRANE_ERROR("Failed to remove pod metadata under job identity: {}",
                  strerror(unlink_errno));
    }
    close(dir_fd);
  };

  if (g_thread_pool != nullptr) {
    g_thread_pool->detach_task(std::move(cleanup_task));
  } else {
    cleanup_task();
  }

  return CraneErrCode::SUCCESS;
}

const TaskExitInfo& PodInstance::HandlePodExited() {
  // m_exit_info_.is_terminated_by_signal = status.exit_code() > 128;
  // m_exit_info_.value = m_exit_info_.is_terminated_by_signal
  //                          ? status.exit_code() - 128
  //                          : status.exit_code();
  // TODO: See PodInstance::Spawn() TODO.
  m_final_info_.raw_exit = TaskExitInfo{
      .is_terminated_by_signal = false,
      .value = 0,
  };

  return m_final_info_.raw_exit.value();
}

ContainerInstance::~ContainerInstance() { ReleaseAllLogFileHolds_(); }

void ContainerInstance::ReleaseLogRollbackHold_() noexcept {
  if (m_created_log_dir_fd_ >= 0) {
    close(m_created_log_dir_fd_);
    m_created_log_dir_fd_ = -1;
  }
  m_created_log_by_this_attempt_ = false;
  m_created_log_flock_ok_ = false;
  m_created_log_name_.clear();
  m_created_log_dev_ = 0;
  m_created_log_ino_ = 0;
}

void ContainerInstance::ReleaseAllLogFileHolds_() noexcept {
  if (m_held_log_fd_ >= 0) {
    close(m_held_log_fd_);
    m_held_log_fd_ = -1;
  }
  ReleaseLogRollbackHold_();
}

void ContainerInstance::RemoveCreatedEmptyLogFile_() noexcept {
  if (!m_created_log_by_this_attempt_ || !m_created_log_flock_ok_ ||
      m_held_log_fd_ < 0 || m_created_log_dir_fd_ < 0 ||
      m_created_log_name_.empty() || m_parent_step_inst_ == nullptr ||
      m_parent_step_inst_->gids.empty()) {
    ReleaseAllLogFileHolds_();
    return;
  }

  (void)UnlinkCreatedEmptyLogFileAsJobUser_(
      m_created_log_dir_fd_, m_held_log_fd_, m_created_log_name_,
      m_created_log_dev_, m_created_log_ino_, m_parent_step_inst_->pwd.Uid(),
      m_parent_step_inst_->gids);
  ReleaseAllLogFileHolds_();
}

void ContainerInstance::InitEnvMap() {
  ITaskInstance::InitEnvMap();
  if (!GetParentStep().has_container_meta()) return;
  const auto& ca_meta = this->GetParentStep().container_meta();
  for (const auto& [name, value] : ca_meta.env()) {
    m_env_.emplace(name, value);
  }
}

CraneErrCode ContainerInstance::Prepare() {
  ReleaseAllLogFileHolds_();
  const auto& step_to_supv = m_parent_step_inst_->GetStep();
  const auto* pod_meta =
      step_to_supv.has_pod_meta() ? &step_to_supv.pod_meta() : nullptr;
  const auto* ca_meta = step_to_supv.has_container_meta()
                            ? &step_to_supv.container_meta()
                            : nullptr;

  auto* cri_client = m_parent_step_inst_->GetCriClient();

  if (ca_meta == nullptr) {
    CRANE_ERROR("Missing container meta for container job #{}", g_config.JobId);
    m_final_info_.reason = "Missing container configuration";
    return CraneErrCode::ERR_INVALID_PARAM;
  }
  if (pod_meta == nullptr) {
    CRANE_ERROR("Missing pod meta for container step #{}.{}", g_config.JobId,
                g_config.StepId);
    m_final_info_.reason = "Missing pod configuration";
    return CraneErrCode::ERR_INVALID_PARAM;
  }
  if (m_parent_step_inst_->gids.empty()) {
    CRANE_ERROR("Container step #{}.{} has no resolved execution groups",
                g_config.JobId, g_config.StepId);
    m_final_info_.reason = "Resolved execution group list is empty";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (step_to_supv.cwd().empty()) {
    CRANE_ERROR("Empty working directory for container #{}.{}", g_config.JobId,
                g_config.StepId);
    m_final_info_.reason = "Working directory is empty";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Generate log paths
  // NOTE：These should be consistent with ccon CLI.
  const std::string log_dir_name =
      std::format(PodInstance::kPodLogDirPattern, g_config.JobId);
  const std::string log_name = std::format(
      kContainerLogFilePattern, g_config.StepId, g_config.CranedIdOfThisNode);
  m_log_dir_ = std::filesystem::path(step_to_supv.cwd()) / log_dir_name;
  m_log_file_ = m_log_dir_ / log_name;

  // Verify host cwd, pod sandbox metadata (under job identity), pull image,
  // and validate container config (mounts, identity) BEFORE creating or
  // touching the user log file so pre-launch failures do not create empty logs
  // or alter existing retry logs.
  if (auto err = LoadPodSandboxInfo_(pod_meta); err != CraneErrCode::SUCCESS)
    return err;

  // Pull image according to pull policy
  auto image_id_expt = cri_client->PullImage(
      ca_meta->image().image(), ca_meta->image().username(),
      ca_meta->image().password(), ca_meta->image().pull_policy());

  if (!image_id_expt.has_value()) {
    const auto& rich_err = image_id_expt.error();
    std::string reason = util::SanitizeStateReason(rich_err.description());
    CRANE_ERROR("Failed to pull image for container step #{}.{}: {}",
                g_config.JobId, g_config.StepId, reason);
    m_final_info_.reason = std::move(reason);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  m_image_id_ = std::move(image_id_expt.value());

  // Prepare environment variables, will be used in SetContainerConfig_
  InitEnvMap();

  // Build and validate container config before creating/touching the log file.
  if (auto err = SetContainerConfig_(*ca_meta, pod_meta);
      err != CraneErrCode::SUCCESS)
    return err;

  // Prepare the host container log directory and file strictly under the job's
  // effective UID and authorized execution groups. Newly created logs use mode
  // 0600 and effective GID gids[0]; pre-existing retry logs preserve their
  // content, permissions, and group ownership. Both hold a shared flock so
  // concurrent attempts cannot unlink an active empty log.
  int dir_fd = -1;
  int log_fd = -1;
  JobFsResult log_res{};
  if (!PrepareContainerLogFileAsJobUser_(
          step_to_supv.cwd(), log_dir_name, log_name,
          m_parent_step_inst_->pwd.Uid(), m_parent_step_inst_->gids, &dir_fd,
          &log_fd, &log_res)) {
    switch (log_res.stage) {
    case JobFsStage::kCwdOpen:
      m_final_info_.reason =
          FormatCwdOpenError_(step_to_supv.cwd(), log_res.err_no);
      break;
    case JobFsStage::kLogDirOwner:
      m_final_info_.reason =
          "Failed to prepare container log directory: unexpected directory "
          "owner";
      break;
    case JobFsStage::kLogDirCreate:
    case JobFsStage::kLogDirOpen:
      m_final_info_.reason =
          fmt::format("Failed to create container log directory '{}': {}",
                      m_log_dir_.string(), strerror(log_res.err_no));
      break;
    case JobFsStage::kLogFileOwner:
      m_final_info_.reason =
          "Failed to prepare container log file: unexpected file owner";
      break;
    default:
      m_final_info_.reason =
          fmt::format("Failed to prepare container log file: {}",
                      strerror(log_res.err_no != 0 ? log_res.err_no : EIO));
      break;
    }
    CRANE_ERROR("Failed to prepare container log {} for #{}.{}: {}",
                m_log_file_, g_config.JobId, g_config.StepId,
                *m_final_info_.reason);
    m_bindfs_mounts_.clear();
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  m_held_log_fd_ = log_fd;
  if (log_res.created) {
    m_created_log_dir_fd_ = dir_fd;
    m_created_log_by_this_attempt_ = true;
    m_created_log_flock_ok_ = log_res.flock_ok;
    m_created_log_name_ = log_name;
    m_created_log_dev_ = log_res.dev;
    m_created_log_ino_ = log_res.ino;
  }

  auto container_id_expt = cri_client->CreateContainer(m_pod_id_, m_pod_config_,
                                                       &m_container_config_);
  if (!container_id_expt.has_value()) {
    const auto& rich_err = container_id_expt.error();
    std::string reason = util::SanitizeStateReason(rich_err.description());
    CRANE_ERROR("Failed to create container for #{}.{}: {}", g_config.JobId,
                g_config.StepId, reason);
    m_final_info_.reason = std::move(reason);
    m_bindfs_mounts_.clear();
    RemoveCreatedEmptyLogFile_();
    return rich_err.code();
  }

  m_container_id_ = std::move(container_id_expt.value());
  CRANE_DEBUG("Container created for #{}.{}", g_config.JobId, g_config.StepId);
  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::Spawn() {
  using cri::kCriJobIdKey;
  using cri::kCriStepIdKey;
  using cri::kCriUidKey;

  job_id_t job_id = m_parent_step_inst_->job_id;
  step_id_t step_id = m_parent_step_inst_->step_id;
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  // Subscribe to container event stream
  // NOTE: The callback is called in another thread!
  if (!cri_client->IsEventStreamActive())
    cri_client->StartContainerEventStream(
        [](const cri::api::ContainerEventResponse& ev) {
          // Only care about stopped and deleted events
          if (ev.container_event_type() !=
                  cri::api::ContainerEventType::CONTAINER_STOPPED_EVENT &&
              ev.container_event_type() !=
                  cri::api::ContainerEventType::CONTAINER_DELETED_EVENT)
            return;

          CRANE_TRACE(
              "Received CRI event: type={}, container_statuses={}",
              cri::api::ContainerEventType_Name(ev.container_event_type()),
              ev.containers_statuses_size());

          auto changes =
              ev.containers_statuses() |
              std::views::filter([](const auto& status) {
                return cri::CriClient::ParseAndCompareLabel(
                           status, std::string(kCriJobIdKey), g_config.JobId) &&
                       cri::CriClient::ParseAndCompareLabel(
                           status, std::string(kCriStepIdKey),
                           g_config.StepId) &&
                       (status.state() ==
                            cri::api::ContainerState::CONTAINER_EXITED ||
                        status.state() ==
                            cri::api::ContainerState::CONTAINER_UNKNOWN);
              }) |
              std::ranges::to<std::vector<cri::api::ContainerStatus>>();

          if (!changes.empty()) g_task_mgr->HandleCriEvents(std::move(changes));
        });

  auto ret = cri_client->StartContainer(m_container_id_);
  if (!ret.has_value()) {
    const auto& rich_err = ret.error();
    std::string reason = util::SanitizeStateReason(rich_err.description());
    CRANE_ERROR("Failed to start container for #{}.{}: {}", job_id, step_id,
                reason);
    m_final_info_.reason = std::move(reason);
    RemoveCreatedEmptyLogFile_();
    return rich_err.code();
  }
  // Keep m_held_log_fd_ (holding LOCK_SH) open until container teardown so no
  // stale rollback can unlink an active empty log, while dropping rollback
  // state now that startup succeeded.
  ReleaseLogRollbackHold_();

  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::Kill(int signum) {
  // CRI owns graceful stop and escalation. SIGKILL requests immediate stop.
  // Stop Container -> Remove Container. Pod is cleaned up in PodInstance.
  if (m_container_id_.empty() || m_container_removed_)
    return CraneErrCode::SUCCESS;
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  // Step 1: Stop Container
  if (!m_container_stopped_ && !m_final_info_.raw_exit.has_value()) {
    const auto timeout = signum == SIGKILL ? 0
                         : UsesKillWait_(m_final_info_.cause)
                             ? KillWaitDuration_(g_config.KillWaitSec).count()
                             : 10;
    auto stop_ret = cri_client->StopContainer(m_container_id_, timeout);
    if (!stop_ret.has_value()) {
      const auto& rich_err = stop_ret.error();
      CRANE_ERROR("Failed to stop container for #{}.{}: {}", g_config.JobId,
                  g_config.StepId,
                  util::SanitizeStateReason(rich_err.description()));
      // Try best effort to remove container, continue even if stopping fails.
    } else {
      m_container_stopped_ = true;
    }
  }

  // Step 2: Remove Container
  auto remove_ret = cri_client->RemoveContainer(m_container_id_);
  if (!remove_ret.has_value()) {
    const auto& rich_err = remove_ret.error();
    CRANE_ERROR("Failed to remove container for #{}.{}: {}", g_config.JobId,
                g_config.StepId,
                util::SanitizeStateReason(rich_err.description()));
    return rich_err.code();
  }
  m_container_removed_ = true;
  ReleaseAllLogFileHolds_();

  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::Cleanup() {
  // Do not grant another grace period when retrying failed termination.
  const CraneErrCode err = Kill(SIGKILL);
  ReleaseAllLogFileHolds_();
  return err;
}

const TaskExitInfo& ContainerInstance::HandleContainerExited(
    const cri::api::ContainerStatus& status) {
  bool signaled = status.exit_code() > 128;
  m_final_info_.raw_exit = TaskExitInfo{
      .is_terminated_by_signal = signaled,
      .value = signaled ? status.exit_code() - 128 : status.exit_code(),
  };

  return m_final_info_.raw_exit.value();
}

CraneErrCode ContainerInstance::LoadPodSandboxInfo_(
    const crane::grpc::PodJobAdditionalMeta* pod_meta) {
  auto* cri_client = m_parent_step_inst_->GetCriClient();
  const auto& step_to_supv = m_parent_step_inst_->GetStep();
  if (pod_meta == nullptr) {
    m_final_info_.reason = "Missing pod configuration";
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  // Build the authoritative PodSandboxConfig from trusted supervisor inputs so
  // user-writable host metadata files can never alter CRI sandbox config.
  cri::api::PodSandboxConfig expected_pod_config;
  std::string build_error;
  if (const CraneErrCode err = PodInstance::BuildPodSandboxConfig_(
          *m_parent_step_inst_, *pod_meta, m_log_dir_,
          /*pod_attempt=*/std::nullopt, &expected_pod_config, &build_error);
      err != CraneErrCode::SUCCESS) {
    if (!build_error.empty()) m_final_info_.reason = std::move(build_error);
    return err;
  }

  const std::string log_dir_name =
      std::format(PodInstance::kPodLogDirPattern, g_config.JobId);
  const std::string config_name = std::format(
      PodInstance::kPodConfigFilePattern, g_config.CranedIdOfThisNode);
  const std::string lock_name = std::format(PodInstance::kPodIdLockFilePattern,
                                            g_config.CranedIdOfThisNode);
  auto pod_config_file = m_log_dir_ / config_name;
  auto lock_file = m_log_dir_ / lock_name;

  int config_fd = -1;
  int lock_fd = -1;
  JobFsResult meta_res{};
  if (!ReadPodMetadataFilesAsJobUser_(
          step_to_supv.cwd(), log_dir_name, config_name, lock_name,
          m_parent_step_inst_->pwd.Uid(), m_parent_step_inst_->gids, &config_fd,
          &lock_fd, &meta_res)) {
    if (meta_res.stage == JobFsStage::kCwdOpen) {
      m_final_info_.reason =
          FormatCwdOpenError_(step_to_supv.cwd(), meta_res.err_no);
    } else if (meta_res.stage == JobFsStage::kLogDirOwner ||
               meta_res.stage == JobFsStage::kConfigOwner ||
               meta_res.stage == JobFsStage::kLockOwner) {
      m_final_info_.reason =
          "Failed to read pod sandbox metadata: unexpected file owner";
    } else if (meta_res.err_no == ENOENT) {
      m_final_info_.reason = "Pod sandbox metadata not found";
    } else {
      m_final_info_.reason = "Failed to read pod sandbox metadata";
    }
    CRANE_ERROR("Failed to open pod config file {} for container #{}.{}: {}",
                pod_config_file, g_config.JobId, g_config.StepId,
                *m_final_info_.reason);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  constexpr size_t kMaxPodMetadataBytes = 16 * 1024 * 1024;
  std::string config_bytes;
  const bool read_cfg_ok =
      ReadAllFd_(config_fd, &config_bytes, kMaxPodMetadataBytes);
  const int read_cfg_errno = errno;
  close(config_fd);
  if (!read_cfg_ok) {
    if (lock_fd >= 0) close(lock_fd);
    CRANE_ERROR("Failed to read pod config file {}: {}", pod_config_file,
                strerror(read_cfg_errno));
    m_final_info_.reason = "Failed to read pod sandbox metadata";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  cri::api::PodSandboxConfig disk_pod_config;
  if (!disk_pod_config.ParseFromString(config_bytes)) {
    if (lock_fd >= 0) close(lock_fd);
    CRANE_ERROR("Failed to parse pod config from file {}", pod_config_file);
    m_final_info_.reason = "Invalid pod sandbox metadata";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  std::optional<std::string> disk_attempt;
  if (!VerifyDiskPodConfigMatchesTrusted_(disk_pod_config, expected_pod_config,
                                          &disk_attempt)) {
    if (lock_fd >= 0) close(lock_fd);
    CRANE_ERROR(
        "Pod config file {} does not match trusted job config for #{}.{}",
        pod_config_file, g_config.JobId, g_config.StepId);
    m_final_info_.reason =
        "Pod sandbox metadata does not match job configuration";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  std::string pod_id;
  if (lock_fd >= 0) {
    std::string lock_bytes;
    if (!ReadAllFd_(lock_fd, &lock_bytes, 4096)) {
      close(lock_fd);
      CRANE_ERROR("Failed to read pod id file {}: {}", lock_file,
                  strerror(errno));
      m_final_info_.reason = "Failed to read pod sandbox metadata";
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    close(lock_fd);
    std::istringstream pid_input(lock_bytes);
    std::string extra_token;
    if (!(pid_input >> pod_id) || (pid_input >> extra_token)) {
      CRANE_WARN("Pod id file {} is empty or malformed for container #{}.{}",
                 lock_file, g_config.JobId, g_config.StepId);
      pod_id.clear();
    } else {
      CRANE_DEBUG("Loaded pod sandbox metadata lock file {} for #{}.{}",
                  lock_file, g_config.JobId, g_config.StepId);
    }
  }

  std::unordered_map<std::string, std::string> label_selector(
      expected_pod_config.labels().begin(), expected_pod_config.labels().end());

  std::optional<std::vector<cri::api::PodSandbox>> listed_sandboxes;
  if (pod_id.empty()) {
    auto sandboxes_expt = cri_client->ListPodSandbox(label_selector);
    if (!sandboxes_expt.has_value()) {
      const auto& rich_err = sandboxes_expt.error();
      std::string reason = util::SanitizeStateReason(rich_err.description());
      CRANE_ERROR("Failed to find pod sandbox for #{}.{}: {}", g_config.JobId,
                  g_config.StepId, reason);
      m_final_info_.reason = std::move(reason);
      return rich_err.code();
    }
    listed_sandboxes = std::move(sandboxes_expt.value());

    std::vector<std::string> matched_ids;
    size_t job_ready_count = 0;
    for (const auto& sb : *listed_sandboxes) {
      if (PodSandboxMatchesTrustedJob_(sb, expected_pod_config)) {
        ++job_ready_count;
      }
      if (PodSandboxMatchesTrusted_(sb, expected_pod_config, disk_attempt)) {
        matched_ids.push_back(sb.id());
      }
    }
    if (matched_ids.empty()) {
      CRANE_ERROR("No matching ready pod sandbox found for #{}.{}",
                  g_config.JobId, g_config.StepId);
      m_final_info_.reason =
          "Failed to locate pod sandbox: pod sandbox unavailable";
      return CraneErrCode::ERR_CRI_GENERIC;
    }
    if (matched_ids.size() > 1 ||
        (!disk_attempt.has_value() && job_ready_count > 1)) {
      CRANE_ERROR(
          "Multiple ({}) ready pod sandboxes matched trusted metadata for "
          "#{}.{}",
          !disk_attempt.has_value() ? job_ready_count : matched_ids.size(),
          g_config.JobId, g_config.StepId);
      m_final_info_.reason = "Multiple active pod sandboxes match job metadata";
      return CraneErrCode::ERR_CRI_GENERIC;
    }

    pod_id = std::move(matched_ids.front());
    CRANE_DEBUG("Resolved pod sandbox via trusted CRI query for #{}.{}",
                g_config.JobId, g_config.StepId);
  }

  auto status_expt = cri_client->GetPodSandboxStatus(pod_id);
  if (!status_expt.has_value()) {
    const auto& rich_err = status_expt.error();
    std::string reason = util::SanitizeStateReason(rich_err.description());
    CRANE_ERROR("Failed to get pod sandbox status for #{}.{}: {}",
                g_config.JobId, g_config.StepId, reason);
    m_final_info_.reason = std::move(reason);
    return rich_err.code();
  }

  const auto& status = status_expt.value();
  std::optional<std::string> status_attempt;
  std::string verify_reason;
  if (!VerifyPodSandboxStatusMatchesTrusted_(status, pod_id,
                                             expected_pod_config, disk_attempt,
                                             &status_attempt, &verify_reason)) {
    CRANE_ERROR("Pod sandbox verification failed for #{}.{}: {}",
                g_config.JobId, g_config.StepId, verify_reason);
    m_final_info_.reason = std::move(verify_reason);
    return CraneErrCode::ERR_CRI_GENERIC;
  }

  if (!disk_attempt.has_value()) {
    // Legacy pods without a per-attempt annotation cannot disambiguate
    // multiple Ready sandboxes by attempt ID; require CRI ListPodSandbox to
    // succeed and report exactly one Ready sandbox for this job (across both
    // legacy and attempt-tagged sandboxes) whose ID matches pod_id.
    if (!listed_sandboxes.has_value()) {
      auto sandboxes_expt = cri_client->ListPodSandbox(label_selector);
      if (!sandboxes_expt.has_value()) {
        const auto& rich_err = sandboxes_expt.error();
        std::string reason = util::SanitizeStateReason(rich_err.description());
        CRANE_ERROR(
            "Failed to verify legacy pod sandbox uniqueness for #{}.{}: {}",
            g_config.JobId, g_config.StepId, reason);
        m_final_info_.reason = std::move(reason);
        return rich_err.code();
      }
      listed_sandboxes = std::move(sandboxes_expt.value());
    }

    std::vector<std::string> job_ready_ids;
    for (const auto& sb : *listed_sandboxes) {
      if (PodSandboxMatchesTrustedJob_(sb, expected_pod_config)) {
        job_ready_ids.push_back(sb.id());
      }
    }
    if (job_ready_ids.empty()) {
      CRANE_ERROR("Legacy pod sandbox not found in CRI list for #{}.{}",
                  g_config.JobId, g_config.StepId);
      m_final_info_.reason =
          "Failed to locate pod sandbox: pod sandbox unavailable";
      return CraneErrCode::ERR_CRI_GENERIC;
    }
    if (job_ready_ids.size() > 1) {
      CRANE_ERROR(
          "Multiple ({}) active pod sandboxes matched legacy metadata for "
          "#{}.{}",
          job_ready_ids.size(), g_config.JobId, g_config.StepId);
      m_final_info_.reason = "Multiple active pod sandboxes match job metadata";
      return CraneErrCode::ERR_CRI_GENERIC;
    }
    if (job_ready_ids.front() != pod_id) {
      CRANE_ERROR("Legacy pod sandbox ID mismatch against CRI list for #{}.{}",
                  g_config.JobId, g_config.StepId);
      m_final_info_.reason =
          "Pod sandbox metadata does not match active pod sandbox";
      return CraneErrCode::ERR_CRI_GENERIC;
    }
  }

  if (status_attempt.has_value()) {
    (*expected_pod_config.mutable_annotations())[std::string(
        PodInstance::kPodAttemptAnnotationKey)] = *status_attempt;
  }
  m_pod_config_ = std::move(expected_pod_config);
  m_pod_id_ = std::move(pod_id);
  return CraneErrCode::SUCCESS;
}

void ContainerInstance::SetContainerLabels_(uid_t uid, job_id_t job_id,
                                            step_id_t step_id,
                                            const std::string& job_name,
                                            const std::string& step_name) {
  m_container_config_.mutable_labels()->insert({
      {std::string(cri::kCriUidKey), std::to_string(uid)},
      {std::string(cri::kCriJobIdKey), std::to_string(job_id)},
      {std::string(cri::kCriStepIdKey), std::to_string(step_id)},
      {std::string(cri::kCriJobNameKey), job_name},
      {std::string(cri::kCriStepNameKey), step_name},
  });
}

CraneErrCode ContainerInstance::SetContainerConfig_(
    const crane::grpc::ContainerJobAdditionalMeta& ca_meta,
    const crane::grpc::PodJobAdditionalMeta* pod_meta) {
  // There is only one container in a step. So we use step_id and job_id here.
  job_id_t job_id = g_config.JobId;
  step_id_t step_id = g_config.StepId;

  const std::string& job_name = g_config.JobName;
  const std::string& step_name = GetParentStep().name();

  uid_t uid = m_parent_step_inst_->pwd.Uid();

  // Using job_id/step_id to generate unique name in container metadata
  m_container_config_.mutable_metadata()->set_name(
      std::format("job-{}-{}", job_id, step_id));

  // labels
  SetContainerLabels_(uid, job_id, step_id, job_name, step_name);

  // log_path (a relative path to pod log dir)
  m_container_config_.set_log_path(m_log_file_.filename());

  // image already checked and pulled.
  m_container_config_.mutable_image()->set_image(m_image_id_);

  // interactive options
  m_container_config_.set_stdin(ca_meta.stdin());
  m_container_config_.set_stdin_once(ca_meta.stdin_once());
  m_container_config_.set_tty(ca_meta.tty());

  // security context
  auto* sec_ctx =
      m_container_config_.mutable_linux()->mutable_security_context();

  if (m_parent_step_inst_->gids.empty()) {
    CRANE_ERROR("Container #{}.{} has no resolved execution groups", job_id,
                step_id);
    m_final_info_.reason = "Resolved execution group list is empty";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  // Currently we don't support setting namespace mode per container.
  sec_ctx->mutable_namespace_options()->CopyFrom(
      m_pod_config_.mutable_linux()
          ->mutable_security_context()
          ->namespace_options());

  auto identity =
      SetContainerIdentity_(uid, m_parent_step_inst_->gids, *pod_meta, sec_ctx);
  if (!identity) {
    CRANE_ERROR("Invalid container identity for container #{}.{}: {}", job_id,
                step_id, identity.error());
    m_final_info_.reason = util::SanitizeStateReason(identity.error());
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  bool use_bindfs = pod_meta->userns() && g_config.Container.BindFs.Enabled &&
                    !ca_meta.mounts().empty();
  if (use_bindfs)
    CRANE_TRACE("Using bindfs for container mounts of #{}.{}", job_id, step_id);

  // mounts
  for (const auto& mount : ca_meta.mounts()) {
    auto* m = m_container_config_.add_mounts();

    // If relative path is given, handle it with cwd.
    std::filesystem::path host_path(mount.first);
    if (host_path.is_relative()) host_path = GetParentStep().cwd() / host_path;
    if (!std::filesystem::exists(host_path)) {
      CRANE_ERROR("Mount host path {} does not exist for #{}.{}", host_path,
                  job_id, step_id);
      m_final_info_.reason = fmt::format(
          "Container mount path '{}' does not exist", host_path.string());
      return CraneErrCode::ERR_INVALID_PARAM;
    }

    // Check file permissions
    if (!util::os::CheckUserHasPermission(
            uid, m_parent_step_inst_->gids.front(), host_path)) {
      CRANE_ERROR("User {} does not have permission to access mount path {}",
                  uid, host_path);
      m_final_info_.reason =
          fmt::format("Permission denied accessing container mount path '{}'",
                      host_path.string());
      return CraneErrCode::ERR_INVALID_PARAM;
    }

    // Pre check for bindfs
    if (use_bindfs) {
      if (!std::filesystem::is_directory(host_path)) {
        CRANE_ERROR(
            "Bindfs only supports directory mounts. Host path {} is invalid "
            "for #{}.{}",
            host_path, job_id, step_id);
        m_final_info_.reason =
            fmt::format("Container mount path '{}' must be a directory",
                        host_path.string());
        return CraneErrCode::ERR_INVALID_PARAM;
      }
    }

    m->set_host_path(std::move(host_path));
    m->set_container_path(mount.second);
    m->set_propagation(cri::api::MountPropagation::PROPAGATION_PRIVATE);
  }

  // Setup idmapped mounts if using userns.
  if (pod_meta->userns() &&
      ApplyIdMappedMounts_(
          m_parent_step_inst_->pwd, m_parent_step_inst_->gids.front(),
          &m_container_config_, use_bindfs) != CraneErrCode::SUCCESS) {
    CRANE_ERROR("Failed to apply idmapped mounts for #{}.{}", job_id, step_id);
    m_final_info_.reason =
        "Failed to configure container user-namespace mounts";
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // workdir
  if (!ca_meta.workdir().empty())
    m_container_config_.set_working_dir(ca_meta.workdir());

  // command and args
  if (!ca_meta.command().empty())
    m_container_config_.mutable_command()->Add()->assign(ca_meta.command());
  m_container_config_.mutable_args()->CopyFrom(ca_meta.args());

  // envs
  for (const auto& [name, value] : m_env_) {
    auto* env = m_container_config_.add_envs();
    env->set_key(name);
    env->set_value(value);
  }

  // CDI devices injection — read from container_meta populated by craned.
  if (ca_meta.cdi_devices_size() > 0) {
    for (const auto& cdi_name : ca_meta.cdi_devices())
      m_container_config_.add_cdi_devices()->set_name(cdi_name);
    CRANE_INFO("Injected {} CDI devices into container config for #{}.{}",
               ca_meta.cdi_devices_size(), job_id, step_id);
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::ApplyIdMappedMounts_(
    const PasswordEntry& pwd, gid_t egid, cri::api::ContainerConfig* config,
    bool use_bindfs) {
  if (use_bindfs) {
    // If idmapped mounts not supported by FS/kernel,
    // use bindfs as a workaround.
    return SetupIdMappedBindFs_(pwd, egid, config);
  }
  // Use standard linux idmapped mounts
  return SetupIdMappedMounts_(pwd, egid, config);
}

CraneErrCode ContainerInstance::SetupIdMappedBindFs_(
    const PasswordEntry& pwd, gid_t egid, cri::api::ContainerConfig* config) {
  const auto& sec_ctx = config->mutable_linux()->mutable_security_context();
  uid_t run_as_user = sec_ctx->run_as_user().value();
  gid_t run_as_group = sec_ctx->run_as_group().value();

  const auto& uid_mapping =
      sec_ctx->mutable_namespace_options()->mutable_userns_options()->uids(0);
  const auto& gid_mapping =
      sec_ctx->mutable_namespace_options()->mutable_userns_options()->gids(0);

  // For example, leo has UID 1000 on the host and SubUID range
  // [101000, 102000). To run as UID 10 inside the container:
  //   uid_offset = 101000 - 1000 + 10 = 100010
  // The user namespace maps container UID 10 to kernel UID 101010.
  // bindfs presents a source file owned by UID 1000 as UID 101010:
  //   1000(source) + 100010(offset) = 101010(bindfs)
  // That ownership is shown as UID 10 inside the container; the source
  // file remains owned by UID 1000.
  // GIDs use the same calculation with the submitter's effective GID.
  uid_t uid_offset = uid_mapping.host_id() - pwd.Uid() + run_as_user;
  gid_t gid_offset = gid_mapping.host_id() - egid + run_as_group;

  std::vector<std::unique_ptr<bindfs::IdMappedBindFs>> bindfs_mounts;
  bindfs_mounts.reserve(config->mounts().size());
  m_bindfs_mounts_.clear();

  try {
    for (auto& m : *config->mutable_mounts()) {
      auto mount = std::make_unique<bindfs::IdMappedBindFs>(
          m.host_path(), pwd, pwd.Uid(), egid, uid_offset, gid_offset,
          g_config.Container.BindFs.BindfsBinary,
          g_config.Container.BindFs.FusermountBinary,
          g_config.Container.BindFs.MountBaseDir);

      m.set_host_path(mount->GetMountedPath());
      bindfs_mounts.emplace_back(std::move(mount));
    }
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to setup bindfs: {}",
                util::SanitizeStateReason(e.what()));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  m_bindfs_mounts_ = std::move(bindfs_mounts);
  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::SetupIdMappedMounts_(
    const PasswordEntry& pwd, gid_t egid, cri::api::ContainerConfig* config) {
  using cri::CriClient;

  const auto& sec_ctx = config->mutable_linux()->mutable_security_context();
  uid_t run_as_user = sec_ctx->run_as_user().value();
  gid_t run_as_group = sec_ctx->run_as_group().value();

  const auto& uid_mapping =
      sec_ctx->mutable_namespace_options()->mutable_userns_options()->uids(0);
  const auto& gid_mapping =
      sec_ctx->mutable_namespace_options()->mutable_userns_options()->gids(0);

  // Use idmapped mounts for user ns.
  // Code below could be unintuitive. Check vfsuid for details.
  auto kuid = run_as_user + uid_mapping.host_id();
  auto kgid = run_as_group + gid_mapping.host_id();

  auto mount_uid_mapping = CriClient::MakeIdMapping(kuid, pwd.Uid(), 1);
  auto mount_gid_mapping = CriClient::MakeIdMapping(kgid, egid, 1);

  // modify mounts, see comments regarding *mapping members
  for (auto& mount : *config->mutable_mounts()) {
    mount.mutable_uidmappings()->Add()->CopyFrom(mount_uid_mapping);
    mount.mutable_gidmappings()->Add()->CopyFrom(mount_gid_mapping);
  }

  return CraneErrCode::SUCCESS;
}

std::expected<void, std::string> ProcInstance::PrepareCpuAffinity_() {
  const auto& step = GetParentStep();
  if (!step.has_cpu_binding() || !m_parent_step_inst_->IsCrun() ||
      m_parent_step_inst_->IsDaemon() || step.external_launcher())
    return {};
  const auto& binding = step.cpu_binding();
  if (binding.mode() != crane::grpc::CpuBinding::THREADS &&
      binding.mode() != crane::grpc::CpuBinding::NONE)
    return std::unexpected("Invalid CPU binding mode");

  const auto& resource = step.task_res_map().at(task_id);
  const bool bind = binding.mode() == crane::grpc::CpuBinding::THREADS &&
                    !resource.cpu_ids().empty();
  if (!bind && !binding.verbose()) return {};

  const size_t bytes = g_config.CpuAffinityMaskBytes;
  if (bytes == 0 || bytes % sizeof(unsigned long) != 0)
    return std::unexpected("No usable CPU affinity mask size from craned");
  const size_t words = bytes / sizeof(unsigned long);
  auto& affinity = m_cpu_affinity_.emplace();
  affinity.bind = bind;
  affinity.effective.resize(words);

  if (bind) {
    affinity.requested.resize(words);
    for (uint32_t id : resource.cpu_ids()) {
      if (id / std::numeric_limits<unsigned long>::digits >= words)
        return std::unexpected("CPU ID exceeds the CPU affinity mask capacity");
      CPU_SET_S(id, bytes,
                reinterpret_cast<cpu_set_t*>(affinity.requested.data()));
    }
  }
  return {};
}

std::expected<void, std::string> ProcInstance::ApplyCpuAffinity_() {
  auto& affinity = *m_cpu_affinity_;
  const size_t bytes = affinity.effective.size() * sizeof(unsigned long);
  if (affinity.bind && sched_setaffinity(0, bytes,
                                         reinterpret_cast<const cpu_set_t*>(
                                             affinity.requested.data())) != 0)
    return std::unexpected(std::string("Cannot set CPU affinity: ") +
                           std::strerror(errno));
  CPU_ZERO_S(bytes, reinterpret_cast<cpu_set_t*>(affinity.effective.data()));
  if (sched_getaffinity(
          0, bytes, reinterpret_cast<cpu_set_t*>(affinity.effective.data())) !=
      0)
    return std::unexpected(std::string("Cannot read CPU affinity: ") +
                           std::strerror(errno));
  if (affinity.bind && affinity.requested != affinity.effective)
    return std::unexpected("CPU affinity does not match the allocated CPU IDs");
  return {};
}

CraneErrCode ProcInstance::Prepare() {
  if (auto prepared = PrepareCpuAffinity_(); !prepared) {
    CRANE_ERROR("CPU binding preparation failed for task {}: {}", task_id,
                prepared.error());
    m_final_info_.reason =
        fmt::format("CPU binding failed: {}", prepared.error());
    return CraneErrCode::ERR_INVALID_PARAM;
  }
  // Create cgroup for task.
  {
    CRANE_TRACE_SCOPE_FROM_REMOTE(task_cg_span, "cgroup/task_create",
                                  g_config.Tracing.Traceparent);
    task_cg_span.SetAttribute("job_id", g_config.JobId);
    task_cg_span.SetAttribute("step_id", g_config.StepId);
    task_cg_span.SetAttribute("task_id", static_cast<int64_t>(task_id));
    task_cg_span.SetAttribute("cgroup_name",
                              CgroupManager::CgroupStrByTaskId(
                                  g_config.JobCgStr, g_config.StepId, task_id));
    const auto& task_resource =
        m_parent_step_inst_->GetStep().task_res_map().at(task_id);
    // Tasks do not have an independent GRES allocation. Leave the task
    // cgroup unattached so it inherits the step device policy.
    auto cg_expt = CgroupManager::AllocateAndGetCgroup(
        CgroupManager::CgroupStrByTaskId(g_config.JobCgStr, g_config.StepId,
                                         task_id),
        task_resource, false, 0U, Common::CgroupLevel::TASK);
    if (!cg_expt.has_value()) {
      CRANE_WARN("[Step #{}.{}] Failed to allocate cgroup for task #{}: {}",
                 g_config.JobId, g_config.StepId, task_id,
                 static_cast<int>(cg_expt.error()));
      task_cg_span.SetStatus(crane::StatusCode::kError, "task_cgroup_failed");
      m_final_info_.reason = "Failed to allocate task cgroup";
      return cg_expt.error();
    }
    m_task_cg_ = std::move(cg_expt.value());
    if (!m_parent_step_inst_->oom_monitor.AddTask(
            CgroupManager::MemoryCgroupPath(m_task_cg_->CgroupName()))) {
      CRANE_WARN("[Task #{}] OOM monitoring is incomplete", task_id);
    }
  }

  // Write m_meta_
  if (m_parent_step_inst_->IsCrun()) {
    m_meta_ = std::make_unique<CrunInstanceMeta>();
  } else {
    // Prepare file output name for batch tasks.
    auto meta = std::make_unique<BatchInstanceMeta>();
    m_meta_ = std::move(meta);
  }
  if (m_parent_step_inst_->IsCrun()) {
    auto* meta = GetCrunMeta_();
    {
      auto [path, fwd] = CrunParseFilePattern_(
          GetParentStep().io_meta().output_file_pattern());
      meta->fwd_stdout = fwd;
      meta->parsed_output_file_pattern = path;
    }
    {
      auto [path, fwd] =
          CrunParseFilePattern_(GetParentStep().io_meta().input_file_pattern());
      meta->fwd_stdin = fwd;
      meta->parsed_input_file_pattern = path;
    }
    {
      auto [path, fwd] =
          CrunParseFilePattern_(GetParentStep().io_meta().error_file_pattern());
      meta->fwd_stderr = fwd;
      meta->parsed_error_file_pattern = path;
    }

  } else {
    m_meta_->parsed_output_file_pattern =
        ParseFilePathPattern_(GetParentStep().io_meta().output_file_pattern(),
                              GetParentStep().cwd(), true, nullptr);

    // If -e / --error is not defined, leave
    // parsed_error_file_pattern empty;
    m_meta_->parsed_error_file_pattern =
        ParseFilePathPattern_(GetParentStep().io_meta().error_file_pattern(),
                              GetParentStep().cwd(), false, nullptr);

    m_meta_->parsed_input_file_pattern =
        ParseFilePathPattern_(GetParentStep().io_meta().input_file_pattern(),
                              GetParentStep().cwd(), false, nullptr);
  }

  // If interpreter is not set, let system decide.
  m_executable_ = m_parent_step_inst_->script_path.value().string();
  if (m_parent_step_inst_->IsBatch() &&
      !GetParentStep().batch_meta().interpreter().empty()) {
    m_executable_ =
        fmt::format("{} {}", GetParentStep().batch_meta().interpreter(),
                    m_parent_step_inst_->script_path.value().string());
  }
  // TODO: Currently we don't support arguments in scripts.
  // m_arguments_ = std::list<std::string>{};

  return CraneErrCode::SUCCESS;
}

CraneErrCode ProcInstance::Spawn() {
  using google::protobuf::io::FileInputStream;
  using google::protobuf::io::FileOutputStream;
  using google::protobuf::util::ParseDelimitedFromZeroCopyStream;
  using google::protobuf::util::SerializeDelimitedToZeroCopyStream;

  using crane::grpc::supervisor::CanStartMessage;
  using crane::grpc::supervisor::ChildProcessReady;

  // NOLINTNEXTLINE(hicpp-avoid-c-arrays, modernize-avoid-c-arrays)
  int ctrl_sock_pair[2];  // Socket pair for passing control messages.

  std::vector<int> to_crun_pipe(2, -1);
  std::vector<int> from_crun_pipe(2, -1);

  // NOLINTNEXTLINE(hicpp-no-array-decay)
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, ctrl_sock_pair) != 0) {
    CRANE_ERROR("Failed to create socket pair: {}", strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  pid_t child_pid = -1;
  if (m_parent_step_inst_->IsCrun()) {
    auto pid_expt = ForkCrunAndInitIOfd_();
    if (!pid_expt) {
      close(ctrl_sock_pair[0]);
      close(ctrl_sock_pair[1]);
      return pid_expt.error();
    }

    child_pid = pid_expt.value();

  } else {
    child_pid = fork();
  }

  if (child_pid == -1) {
    const int err_no = errno;
    CRANE_ERROR("fork() failed for task #{}: {}", task_id, strerror(err_no));
    close(ctrl_sock_pair[0]);
    close(ctrl_sock_pair[1]);
    m_final_info_.reason =
        fmt::format("Failed to fork task process: {}", strerror(err_no));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  if (child_pid > 0) {  // Parent proc
    m_pid_ = child_pid;
    CRANE_DEBUG("Subprocess was created for task #{} pid: {}", task_id, m_pid_);

    int ctrl_fd = ctrl_sock_pair[0];
    close(ctrl_sock_pair[1]);

    bool ok;
    FileOutputStream ostream(ctrl_fd);
    CanStartMessage msg;
    ChildProcessReady child_process_ready;

    auto handle_comm_err = [this](std::string msg,
                                  std::optional<uint32_t> startup_exit_code =
                                      std::nullopt) {
      // Communication failure caused by process crash or grpc error.
      // Since now the parent cannot ask the child process to commit
      // suicide, kill child process here and just return.

      // We must return SUCCESS, as child process will be reaped in SIGCHLD
      // handler and thus only ONE TaskStatusChange will be triggered!

      m_final_info_.cause = TaskFinalizeCause::TASK_SPAWN_FAILED;
      m_final_info_.startup_exit_code = startup_exit_code;
      m_final_info_.reason = std::move(msg);
    };

    auto fail_crun_startup = [&](std::string final_reason,
                                 std::optional<uint32_t> startup_exit_code =
                                     std::nullopt) {
      if (m_parent_step_inst_->IsCrun() && !m_parent_step_inst_->pty) {
        // Discard any pre-exec bytes in the pipes and mark streams stopped
        // so only the tagged startup diagnostic reaches the submit side.
        DiscardCrunParentPipesOnStartupFailure_();
        if (const auto* meta = GetCrunMeta_();
            meta != nullptr && meta->fwd_stderr) {
          if (auto* cfored = m_parent_step_inst_->GetCforedClient();
              cfored != nullptr) {
            cfored->TaskStartupDiagnosticForward(
                FormatDiagnosticLine_(final_reason));
          }
        }
      }
      handle_comm_err(std::move(final_reason), startup_exit_code);
      Kill(SIGKILL);
      return CraneErrCode::SUCCESS;
    };

    bool crun_init_success{true};
    if (m_parent_step_inst_->IsCrun()) {
      if (m_parent_step_inst_->x11) {
        msg.set_x11_port(m_parent_step_inst_->x11_meta.value().x11_port);
      }
      if (m_parent_step_inst_->pty) {
        crun_init_success = SetupCrunFwdAtParent_();
      } else {
        // Defer attaching non-PTY read ends to CforedClient until execv is
        // confirmed via FD_CLOEXEC EOF on ctrl_fd, so pre-exec failures never
        // forward raw stdout/stderr bytes as normal task output.
        CloseCrunChildPipeEndsInParent_();
      }
      CRANE_DEBUG("Task #{} prepared parent crun pipes.", task_id);
    }

    CRANE_TRACE("New task #{} is ready. Asking subprocess to execv...",
                task_id);

    // Tell subprocess that the parent process is ready. Then the
    // subprocess should continue to exec().
    msg.set_ok(crun_init_success);
    ok = SerializeDelimitedToZeroCopyStream(msg, &ostream);
    if (!ok) {
      CRANE_ERROR("Failed to serialize msg to ostream: {}",
                  strerror(ostream.GetErrno()));
    }

    if (ok) ok &= ostream.Flush();
    if (!ok) {
      CRANE_ERROR("Failed to send ok=true to subprocess {} for task #{}: {}",
                  child_pid, task_id, strerror(ostream.GetErrno()));
      close(ctrl_fd);
      return fail_crun_startup("Failed to flush message to subprocess");
    }

    // Message 1 confirms pre-exec setup (cgroup, privileges, cwd, affinity,
    // task prologs, and I/O redirection). Message 2 must be clean EOF caused
    // by FD_CLOEXEC closing ctrl_fd on successful execv(); a delimited message
    // reports execv() failure.
    // While waiting for ctrl_fd EOF in non-PTY crun mode, also drain
    // stdout_read/stderr_read into parent buffers so large prolog stdout or
    // verbose cpu-bind output cannot fill the pipe buffer and deadlock the
    // child before execv(). Those buffers are forwarded only if execv()
    // succeeds and discarded on any startup failure.
    std::string ctrl_bytes;
    std::string buffered_stdout;
    std::string buffered_stderr;
    int ctrl_read_errno = 0;
    {
      constexpr size_t kMaxCtrlBytes = 64 * 1024;
      constexpr size_t kMinStartupPipeBuffer = 8 * 1024 * 1024;
      constexpr size_t kStartupPipeReadChunk = 64 * 1024;
      const size_t prolog_script_count =
          g_config.JobLifecycleHook.TaskPrologs.size() +
          (GetParentStep().task_prolog().empty() ? 0U : 1U);
      size_t max_startup_stdout_buffer = kMinStartupPipeBuffer;
      if (prolog_script_count > 0 &&
          g_config.JobLifecycleHook.MaxOutputSize > 0) {
        const uint64_t per_script = g_config.JobLifecycleHook.MaxOutputSize;
        constexpr size_t kHeadroom = 64 * 1024;
        if (per_script > (std::numeric_limits<size_t>::max() - kHeadroom) /
                             prolog_script_count) {
          max_startup_stdout_buffer = std::numeric_limits<size_t>::max();
        } else {
          max_startup_stdout_buffer = std::max<size_t>(
              kMinStartupPipeBuffer,
              static_cast<size_t>(prolog_script_count * per_script) +
                  kHeadroom);
        }
      }
      int poll_stdout_fd = -1;
      int poll_stderr_fd = -1;
      if (m_parent_step_inst_->IsCrun() && !m_parent_step_inst_->pty) {
        if (const auto* meta = GetCrunMeta_(); meta != nullptr) {
          poll_stdout_fd = meta->stdout_read;
          poll_stderr_fd = meta->stderr_read;
          if (poll_stdout_fd >= 0) util::os::SetFdNonBlocking(poll_stdout_fd);
          if (poll_stderr_fd >= 0) util::os::SetFdNonBlocking(poll_stderr_fd);
        }
      }
      struct pollfd pfds[3]{
          {.fd = ctrl_fd, .events = POLLIN, .revents = 0},
          {.fd = poll_stdout_fd, .events = POLLIN, .revents = 0},
          {.fd = poll_stderr_fd, .events = POLLIN, .revents = 0},
      };
      std::vector<char> pipe_buf(kStartupPipeReadChunk);
      // Read at most one bounded chunk per poll iteration so ctrl_fd is always
      // serviced promptly, and stop polling (leaving remaining bytes in the
      // kernel pipe for libuv) once the cap is reached rather than dropping.
      auto read_one_nonblocking_chunk = [&pipe_buf](int fd, std::string* dst,
                                                    size_t max_bytes) -> bool {
        if (dst->size() >= max_bytes) return false;
        const size_t to_read =
            std::min(pipe_buf.size(), max_bytes - dst->size());
        while (true) {
          const ssize_t n = read(fd, pipe_buf.data(), to_read);
          if (n > 0) {
            dst->append(pipe_buf.data(), static_cast<size_t>(n));
            return dst->size() < max_bytes;
          }
          if (n == 0) return false;  // EOF
          if (errno == EINTR) continue;
          if (errno == EAGAIN || errno == EWOULDBLOCK) return true;
          return false;
        }
      };

      bool ctrl_open = true;
      while (ctrl_open) {
        for (auto& pfd : pfds) pfd.revents = 0;
        const int rc = poll(pfds, 3, -1);
        if (rc < 0) {
          if (errno == EINTR) continue;
          ctrl_read_errno = errno;
          break;
        }
        // Always prioritize ctrl_fd so FD_CLOEXEC EOF on successful execv()
        // terminates the handshake loop immediately without draining post-exec
        // user output out of the pipe.
        if (pfds[0].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) {
          char buf[1024];
          const ssize_t n = read(ctrl_fd, buf, sizeof(buf));
          if (n > 0) {
            if (ctrl_bytes.size() + static_cast<size_t>(n) > kMaxCtrlBytes) {
              ctrl_read_errno = EMSGSIZE;
              ctrl_open = false;
            } else {
              ctrl_bytes.append(buf, static_cast<size_t>(n));
            }
          } else if (n == 0) {
            ctrl_open = false;
          } else if (errno != EINTR) {
            ctrl_read_errno = errno;
            ctrl_open = false;
          }
          continue;
        }
        if (pfds[1].fd >= 0 &&
            (pfds[1].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
          if (!read_one_nonblocking_chunk(pfds[1].fd, &buffered_stdout,
                                          max_startup_stdout_buffer)) {
            pfds[1].fd = -1;
          }
        }
        if (pfds[2].fd >= 0 &&
            (pfds[2].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
          if (!read_one_nonblocking_chunk(pfds[2].fd, &buffered_stderr,
                                          kMinStartupPipeBuffer)) {
            pfds[2].fd = -1;
          }
        }
      }
    }

    ok = (ctrl_read_errno == 0);
    std::optional<uint32_t> startup_exit_code;
    if (ok) {
      google::protobuf::io::ArrayInputStream ctrl_in(
          ctrl_bytes.data(), static_cast<int>(ctrl_bytes.size()));
      ok = ParseDelimitedFromZeroCopyStream(&child_process_ready, &ctrl_in,
                                            nullptr);
      if (ok && child_process_ready.ok()) {
        ChildProcessReady exec_ready;
        bool exec_clean_eof = false;
        const bool has_exec_msg = ParseDelimitedFromZeroCopyStream(
            &exec_ready, &ctrl_in, &exec_clean_eof);
        if (has_exec_msg) {
          child_process_ready = std::move(exec_ready);
          if (child_process_ready.ok()) {
            child_process_ready.set_ok(false);
            child_process_ready.set_reason(
                "Unexpected response from subprocess");
          } else {
            // Message 1 (ok=true) followed by Message 2 (ok=false) marks a
            // failure after the legacy pre-exec handshake (PMIx init, task
            // prologs, or execv), preserving external Failed/1 exit code.
            startup_exit_code = static_cast<uint32_t>(EXIT_FAILURE);
          }
        } else if (!exec_clean_eof) {
          ok = false;
        }
      }
    }

    if (!ok || !child_process_ready.ok()) {
      std::string child_reason;
      if (!ok) {
        CRANE_ERROR("Socket child endpoint failed: {}",
                    ctrl_read_errno != 0 ? strerror(ctrl_read_errno)
                                         : "invalid or truncated message");
      }
      if (ok && !child_process_ready.ok()) {
        child_reason = util::SanitizeStateReason(child_process_ready.reason());
        CRANE_ERROR("False from subprocess {} of task #{}: {}", child_pid,
                    task_id,
                    child_reason.empty() ? "unknown error" : child_reason);
      }
      close(ctrl_fd);

      std::string final_reason =
          child_reason.empty()
              ? std::string("Failed to receive response from subprocess")
              : std::move(child_reason);
      return fail_crun_startup(std::move(final_reason), startup_exit_code);
    }

    close(ctrl_fd);
    if (m_parent_step_inst_->IsCrun() && !m_parent_step_inst_->pty) {
      if (!SetupCrunFwdAtParent_(std::move(buffered_stdout),
                                 std::move(buffered_stderr))) {
        return fail_crun_startup("Failed to initialize task I/O forwarding");
      }
      CRANE_DEBUG("Task #{} has initialized crun forwarding.", task_id);
    }
    return CraneErrCode::SUCCESS;

  } else {  // Child proc
    ResetChildProcSigHandler_();
    close(ctrl_sock_pair[0]);
    int ctrl_fd = ctrl_sock_pair[1];
    if (ctrl_fd <= STDERR_FILENO) {
      const int duped = fcntl(ctrl_fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
      if (duped >= 0) {
        close(ctrl_fd);
        ctrl_fd = duped;
      }
    }
    (void)fcntl(ctrl_fd, F_SETFD, FD_CLOEXEC);

    FileInputStream istream(ctrl_fd);
    FileOutputStream ostream(ctrl_fd);
    CanStartMessage msg;
    ChildProcessReady child_process_ready;
    bool ok;

    auto report_startup_error_and_exit = [&](std::string reason,
                                             bool legacy_exit_failure = false) {
      if (legacy_exit_failure) {
        child_process_ready.Clear();
        child_process_ready.set_ok(true);
        SerializeDelimitedToZeroCopyStream(child_process_ready, &ostream);
      }
      child_process_ready.Clear();
      child_process_ready.set_ok(false);
      // Avoid calling RE2/absl::Mutex (util::SanitizeStateReason) in the
      // forked child; the parent runs full SanitizeStateReason on receipt.
      child_process_ready.set_reason(SanitizeChildDiagnosticText_(reason));
      SerializeDelimitedToZeroCopyStream(child_process_ready, &ostream);
      ostream.Flush();
      close(ctrl_fd);
      _exit(EXIT_FAILURE);
    };

    std::string early_error;
    bool privileges_dropped = false;
    auto success = m_task_cg_->MigrateProcIn(getpid());
    if (!success) {
      fmt::print(stderr, "[Subprocess] MigrateProcIn returned {}\n", success);
      early_error = "Failed to join task cgroup";
    }
    if (early_error.empty()) {
      CraneErrCode err =
          SetChildProcProperty_(&early_error, &privileges_dropped);
      if (err != CraneErrCode::SUCCESS && early_error.empty()) {
        early_error = "Failed to configure task execution environment";
      }
    }

    ok = ParseDelimitedFromZeroCopyStream(&msg, &istream, nullptr);
    if (!ok || !msg.ok()) {
      if (!ok) {
        int err = istream.GetErrno();
        fmt::print(stderr,
                   "[Subprocess] Error: Failed to read socket from "
                   "parent: {}\n",
                   strerror(err));
      }

      if (!msg.ok()) {
        fmt::print(stderr,
                   "[Subprocess] Error: Parent process ask to suicide.\n");
      }

      close(ctrl_fd);
      _exit(EXIT_FAILURE);
    }

    if (!early_error.empty()) {
      if (privileges_dropped) {
        WriteChildStartupDiagnostic_(early_error);
      }
      report_startup_error_and_exit(std::move(early_error));
    }

    // Pre-validate local I/O paths read-only (without creating or truncating
    // files) before CPU affinity, X11, PMIx, and TaskPrologs so pre-existing
    // output/error/input path failures keep baseline priority (Failed/324)
    // without executing site hooks or clobbering existing stdout/stderr.
    {
      std::string io_precheck_err;
      bool write_diag = false;
      if (!PrecheckChildIoPaths_(&io_precheck_err, &write_diag)) {
        if (write_diag) {
          WriteChildStartupDiagnostic_(io_precheck_err);
        }
        report_startup_error_and_exit(std::move(io_precheck_err));
      }
    }

    // Apply CPU affinity before running hooks or opening/truncating user I/O
    // files so an affinity failure never discards existing stdout/stderr.
    if (m_cpu_affinity_) {
      if (auto applied = ApplyCpuAffinity_(); !applied) {
        const std::string cpu_err =
            fmt::format("CPU binding failed: {}", applied.error());
        WriteChildStartupDiagnostic_(cpu_err);
        report_startup_error_and_exit(cpu_err);
      }
    }

    // Close unrelated supervisor fds before running X11/PMIx/task prologs,
    // retaining ctrl_fd and non-PTY crun pipe ends needed for I/O setup.
    {
      std::set<int> keep_fds{ctrl_fd};
      if (m_parent_step_inst_->IsCrun() && !m_parent_step_inst_->pty) {
        if (const auto* meta = GetCrunMeta_(); meta != nullptr) {
          if (meta->stdin_read >= 0) keep_fds.insert(meta->stdin_read);
          if (meta->stdout_write >= 0) keep_fds.insert(meta->stdout_write);
          if (meta->stderr_write >= 0) keep_fds.insert(meta->stderr_write);
        }
      }
      util::os::CloseFdFromExcept(3, keep_fds);
    }

    if (m_parent_step_inst_->IsCrun() && m_parent_step_inst_->x11) {
      SetupChildProcCrunX11_();
    }

    // Build environment variables and run task prologs BEFORE opening or
    // truncating any user output files or reporting task startup.
    m_init_env_error_.clear();
    InitEnvMap();
    if (!m_init_env_error_.empty()) {
      WriteChildStartupDiagnostic_(m_init_env_error_);
      report_startup_error_and_exit(std::move(m_init_env_error_),
                                    /*legacy_exit_failure=*/true);
    }

    std::string pending_prolog_stdout;
    if (!g_config.JobLifecycleHook.TaskPrologs.empty()) {
      RunPrologEpilogArgs run_prolog_args{
          .scripts = g_config.JobLifecycleHook.TaskPrologs,
          .envs = m_env_,
          .timeout_sec = g_config.JobLifecycleHook.PrologTimeout,
          .run_uid = m_parent_step_inst_->uid,
          .run_gid = m_parent_step_inst_->gids[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};

      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_prolog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;
      auto result = util::os::RunPrologOrEpiLog(run_prolog_args);
      if (!result) {
        auto status = result.error();
        const std::string prolog_err =
            fmt::format("Failed to run task prolog, status={}:{}",
                        status.exit_code, status.signal_num);
        WriteChildStartupDiagnostic_(prolog_err);
        report_startup_error_and_exit(prolog_err,
                                      /*legacy_exit_failure=*/true);
      }
      util::os::ApplyPrologOutputToEnvAndBuffer(result.value(), &m_env_,
                                                &pending_prolog_stdout);
    }

    if (!m_parent_step_inst_->GetStep().task_prolog().empty()) {
      RunPrologEpilogArgs run_prolog_args{
          .scripts =
              std::vector<std::string>{
                  m_parent_step_inst_->GetStep().task_prolog()},
          .envs = m_env_,
          .timeout_sec = g_config.JobLifecycleHook.PrologTimeout,
          .run_uid = m_parent_step_inst_->uid,
          .run_gid = m_parent_step_inst_->gids[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};
      if (g_config.JobLifecycleHook.PrologTimeout > 0)
        run_prolog_args.timeout_sec = g_config.JobLifecycleHook.PrologTimeout;
      else if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_prolog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;
      auto result = util::os::RunPrologOrEpiLog(run_prolog_args);
      if (!result) {
        auto status = result.error();
        const std::string prolog_err =
            fmt::format("Failed to run step task prolog, status={}:{}",
                        status.exit_code, status.signal_num);
        WriteChildStartupDiagnostic_(prolog_err);
        report_startup_error_and_exit(prolog_err,
                                      /*legacy_exit_failure=*/true);
      }
      util::os::ApplyPrologOutputToEnvAndBuffer(result.value(), &m_env_,
                                                &pending_prolog_stdout);
    }

    const CraneErrCode env_err = SetChildProcEnv_();
    if (env_err != CraneErrCode::SUCCESS) {
      fmt::print(stderr, "[Subprocess] Error: Failed to set environment ");
    }

    // Prepare and pre-validate execv target before opening/truncating local
    // output files so missing or non-executable binaries preserve prior output.
    auto argv = GetChildProcExecArgv_();
    if (argv.empty() || argv[0].empty()) {
      const std::string exec_err =
          "Failed to execute task: empty executable path";
      WriteChildStartupDiagnostic_(exec_err);
      report_startup_error_and_exit(exec_err, /*legacy_exit_failure=*/true);
    }
    {
      struct stat exec_st{};
      if (stat(argv[0].c_str(), &exec_st) != 0) {
        const std::string exec_err = fmt::format(
            "Failed to execute task '{}': {}", argv[0], strerror(errno));
        WriteChildStartupDiagnostic_(exec_err);
        report_startup_error_and_exit(exec_err, /*legacy_exit_failure=*/true);
      }
      if (!S_ISREG(exec_st.st_mode)) {
        const std::string exec_err = fmt::format(
            "Failed to execute task '{}': {}", argv[0],
            S_ISDIR(exec_st.st_mode) ? strerror(EISDIR) : strerror(EACCES));
        WriteChildStartupDiagnostic_(exec_err);
        report_startup_error_and_exit(exec_err, /*legacy_exit_failure=*/true);
      }
      if (access(argv[0].c_str(), X_OK) != 0) {
        const std::string exec_err = fmt::format(
            "Failed to execute task '{}': {}", argv[0], strerror(errno));
        WriteChildStartupDiagnostic_(exec_err);
        report_startup_error_and_exit(exec_err, /*legacy_exit_failure=*/true);
      }
    }

    std::string io_error;
    if (m_parent_step_inst_->IsCrun()) {
      if (!SetupCrunFwdAtChild_(&io_error)) {
        report_startup_error_and_exit(
            io_error.empty() ? "Failed to set up task I/O redirection"
                             : std::move(io_error));
      }
    } else if (SetChildProcBatchFd_(&io_error) != CraneErrCode::SUCCESS) {
      report_startup_error_and_exit(io_error.empty()
                                        ? "Failed to open task I/O files"
                                        : std::move(io_error));
    }

    if (!pending_prolog_stdout.empty()) {
      (void)WriteAllFd_(STDOUT_FILENO, pending_prolog_stdout.data(),
                        pending_prolog_stdout.size());
    }

    if (m_cpu_affinity_ && GetParentStep().cpu_binding().verbose()) {
      const auto& requested =
          GetParentStep().task_res_map().at(task_id).cpu_ids();
      const auto& effective = m_cpu_affinity_->effective;
      const size_t mask_bits =
          effective.size() * std::numeric_limits<unsigned long>::digits;
      const size_t mask_bytes = effective.size() * sizeof(unsigned long);
      const auto* mask = reinterpret_cast<const cpu_set_t*>(effective.data());
      auto effective_ids = std::views::iota(size_t{0}, mask_bits) |
                           std::views::filter([=](size_t id) {
                             return CPU_ISSET_S(id, mask_bytes, mask) != 0;
                           });
      fmt::print(stderr,
                 "cpu-bind: node={} job={} step={} task={} mode={} bound={} "
                 "allocated={} effective={}\n",
                 g_config.CranedIdOfThisNode, g_config.JobId, g_config.StepId,
                 task_id,
                 GetParentStep().cpu_binding().mode() ==
                         crane::grpc::CpuBinding::THREADS
                     ? "threads"
                     : "none",
                 m_cpu_affinity_->bind, fmt::join(requested, ","),
                 fmt::join(effective_ids, ","));
      fflush(stderr);
    }

    auto argv_ptrs = argv |
                     std::ranges::views::transform(
                         [](const std::string& s) { return s.c_str(); }) |
                     std::ranges::to<std::vector<const char*>>();
    argv_ptrs.push_back(nullptr);

    util::os::CloseFdFromExcept(3, {ctrl_fd});
    (void)fcntl(ctrl_fd, F_SETFD, FD_CLOEXEC);

    // Send pre-exec ready marker, keeping ctrl_fd open with FD_CLOEXEC so the
    // parent observes clean EOF if and only if execv() succeeds.
    child_process_ready.Clear();
    child_process_ready.set_ok(true);
    ok = SerializeDelimitedToZeroCopyStream(child_process_ready, &ostream);
    ok &= ostream.Flush();
    if (!ok) {
      close(ctrl_fd);
      _exit(EXIT_FAILURE);
    }

    // Exec
    execv(argv_ptrs[0], const_cast<char* const*>(argv_ptrs.data()));

    // Error occurred since execv returned. At this point, errno is set and
    // ctrl_fd is still open so we report failure as Message 2 to the parent.
    const int exec_errno = errno;
    const std::string exec_err = fmt::format("Failed to execute task '{}': {}",
                                             argv[0], strerror(exec_errno));
    if (m_parent_step_inst_->IsCrun()) {
      if (m_parent_step_inst_->pty) {
        WriteDiagnosticLineToFd_(STDERR_FILENO, exec_err);
      } else if (const auto* meta = GetCrunMeta_();
                 meta != nullptr && !meta->fwd_stderr &&
                 !meta->parsed_error_file_pattern.empty() &&
                 (meta->fwd_stdout ||
                  !SameLocalTargetPath_(meta->parsed_error_file_pattern,
                                        meta->parsed_output_file_pattern))) {
        WriteDiagnosticLineToFd_(STDERR_FILENO, exec_err);
      }
    } else if (const auto* meta =
                   dynamic_cast<const BatchInstanceMeta*>(m_meta_.get());
               meta != nullptr && !meta->parsed_error_file_pattern.empty() &&
               !SameLocalTargetPath_(meta->parsed_error_file_pattern,
                                     meta->parsed_output_file_pattern)) {
      WriteDiagnosticLineToFd_(STDERR_FILENO, exec_err);
    }
    // Message 1 (ok=true) was already sent right before execv(), so sending
    // only Message 2 (ok=false) here signals a post-handshake failure (exit 1).
    report_startup_error_and_exit(exec_err, /*legacy_exit_failure=*/false);
    std::unreachable();
  }
}

CraneErrCode ProcInstance::Kill(int signum) {
  if (m_pid_ != 0) {
    CRANE_TRACE("Killing pid {} with signal {}", m_pid_, signum);

    // Send the signal to every process in the task cgroup.
    bool success = this->m_task_cg_->KillAllProcesses(signum);
    if (success) return CraneErrCode::SUCCESS;

    CRANE_TRACE("[Task #{}] failed to kill.", task_id);
    return CraneErrCode::ERR_GENERIC_FAILURE;
  }

  return CraneErrCode::ERR_NON_EXISTENT;
}

bool ProcInstance::HasLiveProcesses() const {
  // A batch shell or crun task can exit while children are still handling TERM.
  return ITaskInstance::HasLiveProcesses() ||
         (m_task_cg_ && !m_task_cg_->Empty());
}

CraneErrCode ProcInstance::Cleanup() {
  if (m_task_cg_) {
    int cnt = 0;

    while (true) {
      if (m_task_cg_->Empty()) break;

      if (cnt >= 5) {
        CRANE_ERROR(
            "Couldn't kill the processes in cgroup {} after {} times. "
            "Skipping it.",
            m_task_cg_->CgroupName(), cnt);
        break;
      }

      m_task_cg_->KillAllProcesses(SIGKILL);
      ++cnt;
      std::this_thread::sleep_for(100ms);
    }

    // Drain and unregister before removal: removing a v1 cgroup can itself
    // signal its eventfd, which must not be recorded as an OOM.
    m_parent_step_inst_->oom_monitor.FinishTask(
        CgroupManager::MemoryCgroupPath(m_task_cg_->CgroupName()));
    m_task_cg_->Destroy();
    m_task_cg_.reset();
  }

  // TODO: Plugin support step cgroup destroy hooks?
  // NOTE: Pod and container have seperated cgroup handling.
  return CraneErrCode::SUCCESS;
}

std::optional<const TaskExitInfo> ProcInstance::HandleSigchld(pid_t pid,
                                                              int status) {
  auto exit_info = TaskExitInfo{};
  exit_info.pid = pid;

  if (WIFEXITED(status)) {
    // Exited with status WEXITSTATUS(status)
    exit_info.is_terminated_by_signal = false;
    exit_info.value = WEXITSTATUS(status);
  } else if (WIFSIGNALED(status)) {
    // Killed by signal WTERMSIG(status)
    exit_info.is_terminated_by_signal = true;
    exit_info.value = WTERMSIG(status);
  } else {
    CRANE_TRACE("Received SIGCHLD with status {} for task #{} but ignored.",
                status, task_id);
    return std::nullopt;
  }

  m_final_info_.raw_exit = std::move(exit_info);
  return m_final_info_.raw_exit;
}

TaskManager::TaskManager()
    : m_supervisor_exit_(false), m_step_(g_config.StepSpec) {
  m_uvw_loop_ = uvw::loop::create();

  m_shutdown_supervisor_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_shutdown_supervisor_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvShutdownSupervisorCb_();
      });

  m_sigchld_handle_ = m_uvw_loop_->resource<uvw::signal_handle>();
  m_sigchld_handle_->on<uvw::signal_event>(
      [this](const uvw::signal_event&, uvw::signal_handle&) {
        EvSigchldCb_();
      });
  if (m_sigchld_handle_->start(SIGCHLD) != 0) {
    CRANE_ERROR("Failed to start the SIGCHLD handle");
  }
  m_sigchld_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_sigchld_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        EvSigchldTimerCb_();
      });
  m_sigchld_timer_handle_->start(1s, 1s);

  m_process_sigchld_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_process_sigchld_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanSigchldQueueCb_();
      });

  m_task_finalizing_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_task_finalizing_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanFinalizingTaskQueueCb_();
      });

  m_cri_event_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_cri_event_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanCriEventQueueCb_();
      });

  m_execute_daemon_pod_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_execute_daemon_pod_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvExecuteDaemonPodCb_();
      });

  m_terminate_daemon_pod_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_terminate_daemon_pod_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanTerminateDaemonPodQueueCb_();
      });

  m_terminate_step_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_terminate_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanTerminateStepQueueCb_();
      });

  m_terminate_step_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_terminate_step_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        m_terminate_step_async_handle_->send();
      });
  m_terminate_step_timer_handle_->start(
      std::chrono::milliseconds(kStepRequestCheckIntervalMs * 3),
      std::chrono::milliseconds(kStepRequestCheckIntervalMs));

  m_change_step_time_constraint_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_change_step_time_constraint_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanChangeStepTimeConstraintQueueCb_();
      });
  m_change_step_time_constraint_timer_handle_ =
      m_uvw_loop_->resource<uvw::timer_handle>();
  m_change_step_time_constraint_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        m_change_step_time_constraint_async_handle_->send();
      });
  m_change_step_time_constraint_timer_handle_->start(
      std::chrono::milliseconds(kStepRequestCheckIntervalMs * 3),
      std::chrono::milliseconds(kStepRequestCheckIntervalMs));

  m_grpc_execute_step_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_execute_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvGrpcExecuteStepCb_();
      });

  m_grpc_query_step_env_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_query_step_env_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvGrpcQueryStepEnvCb_();
      });

  m_grpc_check_status_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_check_status_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvGrpcCheckStatusCb_();
      });

  m_grpc_migrate_ssh_proc_to_cgroup_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_migrate_ssh_proc_to_cgroup_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvGrpcMigrateSshProcToCgroupCb_();
      });

  m_uvw_thread_ = std::thread([this]() {
    util::SetCurrentThreadName("TaskMgrLoopThr");
    auto idle_handle = m_uvw_loop_->resource<uvw::idle_handle>();
    idle_handle->on<uvw::idle_event>(
        [this](const uvw::idle_event&, uvw::idle_handle& h) {
          if (m_supervisor_exit_) {
            h.parent().walk([](auto&& h) { h.close(); });
            h.parent().stop();
            CRANE_TRACE("Stopping supervisor.");
          }
          std::this_thread::sleep_for(50ms);
        });
    if (idle_handle->start() != 0) {
      CRANE_ERROR("Failed to start the idle event in TaskManager loop.");
    }
    m_uvw_loop_->run();
  });
}

TaskManager::~TaskManager() {
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
  CRANE_TRACE("TaskManager destroyed.");

  if (!g_config.JobLifecycleHook.Epilogs.empty()) {
    CRANE_TRACE("Running Epilogs...");
    CRANE_TRACE_SCOPE_FROM_REMOTE(epilog_span, "step/supervisor_epilog",
                                  g_config.Tracing.Traceparent);
    epilog_span.SetAttribute("job_id", m_step_.job_id);
    epilog_span.SetAttribute("step_id", m_step_.step_id);

    auto epilog_env = g_config.JobEnv;
    epilog_env.insert_or_assign("CRANE_SCRIPT_CONTEXT", "epilog");
    RunPrologEpilogArgs run_epilog_args{
        .scripts = g_config.JobLifecycleHook.Epilogs,
        .envs = std::move(epilog_env),
        .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
        .run_uid = 0,
        .run_gid = 0,
        .output_size = g_config.JobLifecycleHook.MaxOutputSize};
    if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
      run_epilog_args.timeout_sec =
          g_config.JobLifecycleHook.PrologEpilogTimeout;

    auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
    if (!result) {
      auto status = result.error();
      CRANE_DEBUG("Epilog failed status={}:{}", status.exit_code,
                  status.signal_num);
      epilog_span.SetStatus(crane::StatusCode::kError,
                            "supervisor_epilog_failed");
    } else {
      CRANE_DEBUG("Epilog success");
    }
  }
}

void TaskManager::SupervisorFinishInit(StepStatus status) {
  m_step_.GotNewStatus(status);
  g_craned_client->StepStatusChangeAsync(status, 0, std::nullopt);
}

bool TaskManager::ReceivePmixPort(
    const crane::grpc::supervisor::ReceivePmixPortRequest& request) {
  if (!m_step_.pmix_server) {
    CRANE_ERROR(
        "[Step#{}.{}] PMIx server is not initialized when receiving "
        "pmix ports.",
        g_config.JobId, g_config.StepId);
    return false;
  }

  auto* pmix_client = m_step_.pmix_server->GetPmixClient();
  if (!pmix_client) {
    CRANE_ERROR("[Step#{}.{}] PMIx client is null when receiving pmix ports.",
                g_config.JobId, g_config.StepId);
    return false;
  }

  CRANE_DEBUG("[Step#{}.{}] Receiving {} PMIx port(s).", g_config.JobId,
              g_config.StepId, request.pmix_ports().size());

  for (const auto& pmix_port : request.pmix_ports()) {
    if (pmix_port.craned_id() == g_config.CranedIdOfThisNode ||
        !g_config.CranedIdToNodeHostname.contains(pmix_port.craned_id()) ||
        !g_config.CranedIdToNodeAddr.contains(pmix_port.craned_id())) {
      CRANE_ERROR("[Step#{}.{}] Unexpected PMIx peer ID: {}", g_config.JobId,
                  g_config.StepId, pmix_port.craned_id());
      return false;
    }
    CRANE_TRACE("[Step#{}.{}] Emplacing PMIx stub: craned_id={}, port={}",
                g_config.JobId, g_config.StepId, pmix_port.craned_id(),
                pmix_port.port());
    pmix_client->EmplacePmixStub(pmix_port.craned_id(), pmix_port.port());
  }

  return true;
}

void TaskManager::Wait() {
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
}

void TaskManager::ShutdownSupervisorAsync(crane::grpc::JobStatus new_status,
                                          uint32_t exit_code,
                                          std::string reason) {
  CRANE_INFO("All tasks finished, exiting...");
  m_shutdown_status_queue_.enqueue(
      std::make_tuple(new_status, exit_code, std::move(reason)));
  m_shutdown_supervisor_handle_->send();
}

void TaskManager::FinalizeTaskAsync(task_id_t task_id, TaskFinalizeCause cause,
                                    std::optional<std::string> reason) {
  auto* task = m_step_.GetTaskInstance(task_id);
  if (task == nullptr) {
    CRANE_DEBUG("[Task #{}] Task not found when setting finalize cause {}.",
                task_id, static_cast<int>(cause));
    return;
  }

  auto* final_info = task->GetFinalInfo();
  final_info->cause = cause;
  if (cause != TaskFinalizeCause::TASK_SPAWN_FAILED) {
    final_info->startup_exit_code.reset();
  }
  final_info->reason = std::move(reason);

  m_task_finalizing_queue_.enqueue(task_id);
  m_task_finalizing_async_handle_->send();
}

uint32_t TaskManager::ResolveSpawnFailureExitCode(
    const TaskFinalInfo& fi) noexcept {
  return fi.startup_exit_code.value_or(ExitCode::EC_SPAWN_FAILED);
}

std::pair<uint32_t, bool> TaskManager::ResolveCrunTaskExitStatus(
    const TaskFinalInfo& fi, const TaskExitInfo& raw_exit) noexcept {
  if (fi.cause == TaskFinalizeCause::TASK_SPAWN_FAILED &&
      fi.startup_exit_code.has_value()) {
    return {*fi.startup_exit_code, false};
  }
  uint32_t exit_code = raw_exit.value;
  if (raw_exit.is_terminated_by_signal) {
    exit_code += ExitCode::KCrunExitCodeStatusNum;
  }
  return {exit_code, raw_exit.is_terminated_by_signal};
}

void TaskManager::FinalizeTaskAsync(task_id_t task_id) {
  m_task_finalizing_queue_.enqueue(task_id);
  m_task_finalizing_async_handle_->send();
}

void TaskManager::ResolveFinishedTask_(task_id_t task_id, StepStatus new_status,
                                       uint32_t exit_code,
                                       std::optional<std::string> reason) {
  CRANE_TRACE(
      "[Task #{}] Result before OOM evaluation: {} (exit code: {}, reason: "
      "{}).",
      task_id, new_status, exit_code, reason.value_or(""));

  auto task = m_step_.RemoveTaskInstance(task_id);
  if (task == nullptr) {
    CRANE_DEBUG("[Task #{}] Task not found.", task_id);
    return;
  }

  // One-shot model: nothing to stop, just proceed to cleanup.
  CraneErrCode err;
  {
    CRANE_TRACE_CHILD_NAMED(cleanup_span, m_step_.ExecuteSpan(),
                            "step/task_cleanup");
    cleanup_span.SetAttribute("job_id", m_step_.job_id);
    cleanup_span.SetAttribute("step_id", m_step_.step_id);
    cleanup_span.SetAttribute("task_id", static_cast<int64_t>(task_id));
    err = task->Cleanup();
  }
  if (err != CraneErrCode::SUCCESS) {
    CRANE_WARN("[Task #{}] Failed to cleanup task: {}", task_id,
               static_cast<int>(err));
  }

  m_step_.RecordTaskResult(new_status, exit_code, std::move(reason),
                           *task->GetFinalInfo());
  auto& status = m_step_.final_termination_status;

  if (m_step_.AllTaskFinished()) {
    m_step_.FinalizeOomStatus();
    CRANE_DEBUG("[Step #{}.{}] Final result: {} (exit code: {}, reason: {}).",
                m_step_.job_id, m_step_.step_id,
                status.final_status_on_termination, status.max_exit_code,
                status.final_reason_on_termination);
    m_step_.GotNewStatus(StepStatus::Completing);
    DelTerminationTimer_();
    DelSignalTimers_();
    m_step_.StopCforedClient();

    // End the execute span now that all tasks have finished
    if (m_step_.ExecuteSpan().IsActive()) {
      if (status.final_status_on_termination != StepStatus::Completed)
        m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                        "task_failed");
      m_step_.ExecuteSpan().End();
    }

    {
      CRANE_TRACE_SCOPE_FROM_REMOTE(finish_span, "step/finish",
                                    g_config.Tracing.Traceparent);
      finish_span.SetAttribute("job_id", m_step_.job_id);
      finish_span.SetAttribute("step_id", m_step_.step_id);
      finish_span.SetAttribute("exit_code",
                               static_cast<int64_t>(status.max_exit_code));
      if (status.final_status_on_termination != StepStatus::Completed)
        finish_span.SetStatus(crane::StatusCode::kError, "task_failed");
    }
    g_craned_client->StepStatusChangeAsync(
        StepStatus::Completing, status.max_exit_code,
        status.final_reason_on_termination, status.final_status_on_termination);
    ShutdownSupervisorAsync(status.final_status_on_termination,
                            status.max_exit_code,
                            status.final_reason_on_termination);
  }
}

void TaskManager::CompleteStepBeforeTaskStart_(uint32_t exit_code,
                                               std::string reason) {
  auto step_status = m_step_.GetStatus();
  if (step_status == StepStatus::Completing ||
      IsFinishedStepStatus(step_status)) {
    CRANE_DEBUG("[Step #{}.{}] Pre-start failure ignored because status is {}.",
                m_step_.job_id, m_step_.step_id, step_status);
    return;
  }

  if (step_status == StepStatus::Configuring)
    m_step_.GotNewStatus(StepStatus::Starting);
  m_step_.GotNewStatus(StepStatus::Completing);

  auto& final_status = m_step_.final_termination_status;
  final_status.max_exit_code = exit_code;
  final_status.final_status_on_termination = StepStatus::Failed;
  final_status.final_reason_on_termination = reason;

  if (m_step_.ExecuteSpan().IsActive()) {
    m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError, reason);
    m_step_.ExecuteSpan().End();
  }

  g_craned_client->StepStatusChangeAsync(StepStatus::Completing, exit_code,
                                         reason, StepStatus::Failed);
  ShutdownSupervisorAsync(StepStatus::Failed, exit_code, std::move(reason));
}

std::future<CraneErrCode> TaskManager::ExecuteStepAsync() {
  CRANE_INFO("[Job #{}.{}] Executing step.", m_step_.job_id, m_step_.step_id);

  std::promise<CraneErrCode> ok_promise;
  std::future ok_future = ok_promise.get_future();

  auto elem = ExecuteStepElem{.ok_prom = std::move(ok_promise)};

  m_grpc_execute_step_queue_.enqueue(std::move(elem));
  m_grpc_execute_step_async_handle_->send();
  return ok_future;
}

CraneErrCode TaskManager::LaunchExecution_(ITaskInstance* task) {
  // Prepare/Spawn should not be called for Calloc steps.
  CRANE_ASSERT_MSG(!m_step_.IsCalloc(), "Calloc step should not launch tasks");

  // Prepare for execution
  CRANE_INFO("[Task #{}] Preparing task", task->task_id);
  CraneErrCode err = CraneErrCode::SUCCESS;
  {
    CRANE_TRACE_CHILD_NAMED(prepare_span, m_step_.ExecuteSpan(),
                            "task/prepare");
    prepare_span.SetAttribute("job_id", m_step_.job_id);
    prepare_span.SetAttribute("step_id", m_step_.step_id);
    prepare_span.SetAttribute("task_id", static_cast<int64_t>(task->task_id));
    err = task->Prepare();
    if (err != CraneErrCode::SUCCESS) {
      prepare_span.SetStatus(crane::StatusCode::kError, "task_prepare_failed");
      std::string reason = task->GetFinalInfo()->reason.value_or("");
      if (reason.empty()) {
        reason = std::format("Failed to prepare task, code: {}",
                             static_cast<int>(err));
      }
      FinalizeTaskAsync(task->task_id, TaskFinalizeCause::TASK_PREPARE_FAILED,
                        util::SanitizeStateReason(reason));
      return err;
    }
  }

  CRANE_INFO("[Task #{}] Spawning in task", task->task_id);
  {
    CRANE_TRACE_CHILD_NAMED(spawn_span, m_step_.ExecuteSpan(), "task/spawn");
    spawn_span.SetAttribute("job_id", m_step_.job_id);
    spawn_span.SetAttribute("step_id", m_step_.step_id);
    spawn_span.SetAttribute("task_id", static_cast<int64_t>(task->task_id));
    err = task->Spawn();
    if (err != CraneErrCode::SUCCESS) {
      spawn_span.SetStatus(crane::StatusCode::kError, "task_spawn_failed");
      std::string reason = task->GetFinalInfo()->reason.value_or("");
      if (reason.empty()) {
        reason = std::format("Cannot spawn child process in task, code: {}",
                             static_cast<int>(err));
      }
      FinalizeTaskAsync(task->task_id, TaskFinalizeCause::TASK_SPAWN_FAILED,
                        util::SanitizeStateReason(reason));
      return err;
    }
  }

  return CraneErrCode::SUCCESS;
}

void TaskManager::EvExecuteDaemonPodCb_() {
  // This method is only for pod in daemon step.
  CRANE_ASSERT_MSG(m_step_.IsPod(), "PreparePodTask is called in other cases!");

  ExecuteStepElem ev;
  auto err = CraneErrCode::SUCCESS;
  static bool requested = false;

  while (m_grpc_execute_step_queue_.try_dequeue(ev)) {
    // This should never happen.
    if (requested) {
      CRANE_ERROR(
          "Pod step should only execute once, but got another execute "
          "request. Ignoring this request.");
      ev.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }
    requested = true;

    // CRI-managed steps only have one task whose id is fixed to kCriStepTaskId.
    task_id_t task_id = kCriStepTaskId;
    m_step_.AddTaskInstance(task_id,
                            std::make_unique<PodInstance>(&m_step_, task_id));
    m_step_.task_ids.emplace_back(task_id);
    auto* instance = m_step_.GetTaskInstance(task_id);

    m_step_.pwd.Init(m_step_.uid);
    if (!m_step_.pwd.Valid()) {
      CRANE_ERROR("Failed to look up password entry for uid {}", m_step_.uid);
      SetAllowDaemonShutdown();
      FinalizeTaskAsync(
          task_id, TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED,
          std::format("Failed to look up password entry for uid {}",
                      m_step_.uid));
      ev.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }

    err = m_step_.Prepare();
    if (err != CraneErrCode::SUCCESS) {
      CRANE_ERROR("Failed to prepare pod: {}", static_cast<int>(err));
      SetAllowDaemonShutdown();
      std::string reason =
          m_step_.prepare_error_reason.empty()
              ? std::format("Failed to prepare pod step, code: {}",
                            static_cast<int>(err))
              : m_step_.prepare_error_reason;
      FinalizeTaskAsync(task_id, TaskFinalizeCause::STEP_PREPARE_FAILED,
                        util::SanitizeStateReason(reason));
      ev.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }

    // For pod step, we will use job's cgroup directly.
    // NOTE: This assumes the job's cgroup is created before the pod step
    // starts.
    m_step_.step_user_cg = nullptr;
    // m_step_.InitOomMonitor(); No need to init oom for pod step.

    // Launch execution for pod.
    err = LaunchExecution_(instance);
    if (err != CraneErrCode::SUCCESS) SetAllowDaemonShutdown();
    if (err == CraneErrCode::SUCCESS) {
      auto pod_id = instance->GetExecId().value();
      CRANE_INFO("Pod is running for job #{}.", m_step_.job_id);
      m_exec_id_task_id_map_[pod_id] = task_id;
    }

    ev.ok_prom.set_value(err);
  }
}

std::future<CraneErrCode> TaskManager::ExecutePodInDaemonStepAsync() {
  std::promise<CraneErrCode> ok_promise;
  std::future ok_future = ok_promise.get_future();

  auto elem = ExecuteStepElem{.ok_prom = std::move(ok_promise)};
  m_grpc_execute_step_queue_.enqueue(std::move(elem));
  m_execute_daemon_pod_async_handle_->send();

  return ok_future;
}

std::future<CraneExpected<EnvMap>> TaskManager::QueryStepEnvAsync() {
  std::promise<CraneExpected<EnvMap>> env_promise;
  auto env_future = env_promise.get_future();
  m_grpc_query_step_env_queue_.enqueue(std::move(env_promise));
  m_grpc_query_step_env_async_handle_->send();
  return env_future;
}

std::future<CraneErrCode> TaskManager::ChangeStepTimeConstraintAsync(
    std::optional<int64_t> time_limit, std::optional<int64_t> deadline_time,
    bool suspend_timer, std::string suspend_token) {
  std::promise<CraneErrCode> ok_promise;
  auto ok_future = ok_promise.get_future();

  ChangeStepTimeConstraintQueueElem elem{
      .ok_prom = std::move(ok_promise),
      .time_limit = time_limit,
      .deadline_time = deadline_time,
      .suspend_timer = suspend_timer,
      .suspend_token = std::move(suspend_token)};

  m_step_time_constraint_change_queue_.enqueue(std::move(elem));
  m_change_step_time_constraint_async_handle_->send();
  return ok_future;
}

void TaskManager::TerminateStepAsync(TaskFinalizeCause cause) {
  m_step_terminate_queue_.enqueue(StepTerminateQueueElem{
      .cause = cause,
  });
  m_terminate_step_async_handle_->send();
}

void TaskManager::TerminatePodInDaemonStepAsync() {
  m_daemon_pod_terminate_queue_.enqueue(DaemonPodTerminateQueueElem{});
  m_terminate_daemon_pod_async_handle_->send();
}

void TaskManager::CheckStatusAsync(
    crane::grpc::supervisor::CheckStatusReply* response) {
  std::promise<std::pair<StepStatus, bool>> status_promise;
  auto status_future = status_promise.get_future();
  m_grpc_check_status_queue_.enqueue(std::move(status_promise));
  m_grpc_check_status_async_handle_->send();
  response->set_job_id(g_config.JobId);
  response->set_step_id(g_config.StepId);
  response->set_supervisor_pid(getpid());
  const auto [status, terminating] = status_future.get();
  response->set_status(status);
  response->set_termination_started(terminating);
  response->set_ok(true);
}

std::future<CraneErrCode> TaskManager::MigrateSshProcToCgroupAsync(pid_t pid) {
  CRANE_INFO("Migrating ssh process pid {} to cgroup.", pid);
  std::promise<CraneErrCode> ok_promise;
  auto ok_future = ok_promise.get_future();

  std::pair elem{pid, std::move(ok_promise)};

  m_grpc_migrate_ssh_proc_to_cgroup_queue_.enqueue(std::move(elem));
  m_grpc_migrate_ssh_proc_to_cgroup_async_handle_->send();
  return ok_future;
}

void TaskManager::EvShutdownSupervisorCb_() {
  std::tuple<crane::grpc::JobStatus, uint32_t, std::string> final_status;
  bool got_final_status = false;
  do {
    got_final_status = m_shutdown_status_queue_.try_dequeue(final_status);
    if (!got_final_status) continue;
    if (m_step_.IsDaemon() && !m_allow_daemon_shutdown_.load()) {
      CRANE_WARN("Daemon step not shutting down unless explicitly requested.");
      continue;
    }

    auto& [status, exit_code, reason] = final_status;
    if (m_step_.IsDaemon()) {
      m_step_.GotNewStatus(StepStatus::Completing);
      CRANE_DEBUG("Sending Completing as daemon step (final: {}).", status);
      g_craned_client->StepStatusChangeAsync(StepStatus::Completing, exit_code,
                                             reason, status);
    }

    // Non-daemon step don't need to report the status change in shutting down.
    m_step_.CleanUp();

    g_craned_client->Shutdown();
    g_server->Shutdown();
    this->Shutdown();
  } while (!got_final_status);
}

void TaskManager::EvSigchldCb_() {
  int status;
  pid_t pid;

  while (true) {
    pid = waitpid(-1, &status, WNOHANG
                  /* TODO(More status tracing): | WUNTRACED | WCONTINUED */);

    if (pid > 0) {
      CRANE_TRACE("Receiving SIGCHLD for pid {}", pid);
      m_sigchld_queue_.enqueue({pid, status});
      m_process_sigchld_async_handle_->send();
    } else if (pid == 0) {
      break;
    } else if (pid < 0) {
      if (errno != ECHILD)
        CRANE_DEBUG("waitpid() error: {}, {}", errno, strerror(errno));
      break;
    }
  }
}

void TaskManager::EvSigchldTimerCb_() {
  m_process_sigchld_async_handle_->send();
}

void TaskManager::EvCleanSigchldQueueCb_() {
  std::vector<std::pair<pid_t, int>> not_found_tasks;
  std::pair<pid_t, int> elem;

  while (m_sigchld_queue_.try_dequeue(elem)) {
    auto [pid, status] = elem;
    auto it = m_exec_id_task_id_map_.find(pid);
    if (it == m_exec_id_task_id_map_.end()) {
      not_found_tasks.emplace_back(elem);
      CRANE_TRACE("Cannot find task for pid {}, will check next time.", pid);
      continue;
    }

    auto task_id = it->second;
    CRANE_TRACE("[Task #{}] Receiving SIGCHLD for pid {}", task_id, pid);

    // Only ProcInstance could receive SIGCHLD.
    auto* task = dynamic_cast<ProcInstance*>(m_step_.GetTaskInstance(task_id));
    const auto exit_info = task->HandleSigchld(pid, status);
    if (!exit_info.has_value()) continue;

    CRANE_INFO("Receiving SIGCHLD for pid {}. Signaled: {}, Value: {}", pid,
               exit_info->is_terminated_by_signal, exit_info->value);

    if (m_step_.IsCrun()) {
      // TaskStatusChange of a crun task is triggered in
      // CforedManager.
      const auto [exit_code, signaled] =
          ResolveCrunTaskExitStatus(*task->GetFinalInfo(), *exit_info);
      m_step_.GetCforedClient()->TaskProcessStop(task_id, exit_code, signaled);
    } else /* Batch / Calloc */ {
      FinalizeTaskAsync(task_id);
    }
  }

  // Put not found tasks back to the queue
  for (auto task : not_found_tasks) {
    m_sigchld_queue_.enqueue(task);
  }

  m_step_.CleanResidualProcesses();
}

void TaskManager::EvCleanCriEventQueueCb_() {
  // TODO: Refactor this to Craned.
  CRANE_ASSERT_MSG(
      m_step_.IsPod() || m_step_.IsContainer(),
      "CRI event queue should only be used by pod/container steps");

  cri::api::ContainerStatus status;
  while (m_cri_event_queue_.try_dequeue(status)) {
    // NOTE: a CRI event comes at LEAST once.
    auto* t = m_step_.GetTaskInstance(kCriStepTaskId);
    if (t == nullptr) continue;  // Duplicated event

    if (m_step_.IsPod()) {
      // TODO: This branch is unused as pod doesn't have exit event in
      // containerd currently.
      auto* task = dynamic_cast<PodInstance*>(t);
      const auto& exit_info = task->HandlePodExited();

      CRANE_INFO(
          "Receiving pod exited event for #{}.{}. Signaled: {}, Value: {}",
          m_step_.job_id, m_step_.step_id, exit_info.is_terminated_by_signal,
          exit_info.value);

    } else if (m_step_.IsContainer()) {
      auto* task = dynamic_cast<ContainerInstance*>(t);
      const auto& exit_info = task->HandleContainerExited(status);

      CRANE_INFO(
          "Receiving container exited event for #{}.{}. Signaled: {}, Value: "
          "{}",
          m_step_.job_id, m_step_.step_id, exit_info.is_terminated_by_signal,
          exit_info.value);

    } else {
      std::unreachable();
    }

    FinalizeTaskAsync(kCriStepTaskId);
  }
}

void TaskManager::EvStepTimerCb_(bool is_deadline) {
  std::string log_reason =
      is_deadline ? "reached its deadline" : "exceeded its time limit";
  CRANE_TRACE("Step #{}.{} {}. Terminating it...", g_config.JobId,
              g_config.StepId, log_reason);
  DelTerminationTimer_();
  DelSignalTimers_();

  m_step_terminate_queue_.enqueue(StepTerminateQueueElem{
      .cause = is_deadline ? TaskFinalizeCause::DEADLINE
                           : TaskFinalizeCause::TIMEOUT});
  m_terminate_step_async_handle_->send();
}

void TaskManager::EvCleanFinalizingTaskQueueCb_() {
  // Task epilogs run synchronously on this loop. While terminating, defer
  // them until all main processes exit so an epilog cannot delay SIGKILL
  // for a different task which ignored SIGTERM.
  if ((m_step_.IsTerminating() && !m_step_.HasStartedTermination()) ||
      m_step_.IsWaitingForTermination() ||
      (m_step_.IsTerminating() && !m_step_.AllTaskMainProcessesExited()))
    return;

  task_id_t task_id;
  while (m_task_finalizing_queue_.try_dequeue(task_id)) {
    CRANE_INFO("[Task #{}] Stopped and is doing StepStatusChange...", task_id);

    auto* task = m_step_.GetTaskInstance(task_id);
    if (task == nullptr) {
      CRANE_DEBUG("[Task #{}] Task not found in finalizing. Duplicated event?",
                  task_id);
      continue;
    }

    if (task->GetExecId().has_value())
      m_exec_id_task_id_map_.erase(*task->GetExecId());

    if (!m_step_.GetStep().task_epilog().empty()) {
      CRANE_TRACE("[Task #{}] Running step task_epilog...", task_id);
      CRANE_TRACE_SCOPE_FROM_REMOTE(epilog_span, "step/task_epilog",
                                    g_config.Tracing.Traceparent);
      epilog_span.SetAttribute("job_id", m_step_.job_id);
      epilog_span.SetAttribute("task_id", task_id);

      RunPrologEpilogArgs run_epilog_args{
          .scripts = std::vector<std::string>{m_step_.GetStep().task_epilog()},
          .envs = m_step_.GetTaskEpilogEnv(task_id),
          .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
          .run_uid = task->GetParentStep().uid(),
          .run_gid = task->GetParentStep().gids()[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};

      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_epilog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;

      auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
      if (!result) {
        auto status = result.error();
        CRANE_DEBUG("[Task #{}]: step task_epilog failed status={}:{}", task_id,
                    status.exit_code, status.signal_num);
        epilog_span.SetStatus(crane::StatusCode::kError, "task_epilog_failed");
      } else {
        CRANE_DEBUG("[Task #{}]: task_epilog success", task_id);
      }
    }

    if (!g_config.JobLifecycleHook.TaskEpilogs.empty()) {
      CRANE_TRACE("[Task #{}] Running task_epilog...", task_id);
      CRANE_TRACE_SCOPE_FROM_REMOTE(epilog_span, "step/config_task_epilog",
                                    g_config.Tracing.Traceparent);
      epilog_span.SetAttribute("job_id", m_step_.job_id);
      epilog_span.SetAttribute("task_id", task_id);

      RunPrologEpilogArgs run_epilog_args{
          .scripts = g_config.JobLifecycleHook.TaskEpilogs,
          .envs = m_step_.GetTaskEpilogEnv(task_id),
          .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
          .run_uid = task->GetParentStep().uid(),
          .run_gid = task->GetParentStep().gids()[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};

      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_epilog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;

      auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
      if (!result) {
        auto status = result.error();
        CRANE_DEBUG("[Task #{}]: task_epilog failed status={}:{}", task_id,
                    status.exit_code, status.signal_num);
        epilog_span.SetStatus(crane::StatusCode::kError,
                              "config_task_epilog_failed");
      } else {
        CRANE_DEBUG("[Task #{}]: task_epilog success", task_id);
      }
    }

    auto* fi = task->GetFinalInfo();
    auto raw_exit_code = [](const TaskExitInfo& raw_exit) -> uint32_t {
      if (raw_exit.is_terminated_by_signal)
        return raw_exit.value + ExitCode::kTerminationSignalBase;
      return raw_exit.value;
    };

    switch (fi->cause) {
    case TaskFinalizeCause::TASK_PREPARE_FAILED:
    case TaskFinalizeCause::STEP_PREPARE_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_FILE_NOT_FOUND, fi->reason);
      continue;
    case TaskFinalizeCause::TASK_SPAWN_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ResolveSpawnFailureExitCode(*fi), fi->reason);
      continue;
    case TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_PERMISSION_DENIED, fi->reason);
      continue;
    case TaskFinalizeCause::STEP_CGROUP_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_CGROUP_ERR, fi->reason);
      continue;
    case TaskFinalizeCause::TIMEOUT:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::ExceedTimeLimit,
                           ExitCode::EC_EXCEED_TIME_LIMIT, fi->reason);
      continue;
    case TaskFinalizeCause::CANCELLED_BY_USER: {
      uint32_t exit_code = fi->raw_exit.has_value()
                               ? raw_exit_code(*fi->raw_exit)
                               : ExitCode::EC_TERMINATED;
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Cancelled,
                           exit_code, fi->reason);
      continue;
    }
    case TaskFinalizeCause::CFORED_DISCONNECTED: {
      uint32_t exit_code = fi->raw_exit.has_value()
                               ? raw_exit_code(*fi->raw_exit)
                               : ExitCode::EC_TERMINATED;
      auto reason = fi->reason;
      if (!reason.has_value()) reason = "Cfored connection failure";
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed, exit_code,
                           std::move(reason));
      continue;
    }
    case TaskFinalizeCause::DAEMON_POD_SHUTDOWN_REQUESTED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed, 0,
                           fi->reason);
      continue;
    case TaskFinalizeCause::INTERACTIVE_NO_PROCESS:
      // Releasing an allocation without a local process is a normal completion.
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed, 0,
                           fi->reason);
      continue;
    case TaskFinalizeCause::DEADLINE:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Deadline,
                           ExitCode::EC_REACHED_DEADLINE, fi->reason);
      continue;
    case TaskFinalizeCause::NORMAL:
      break;
    }

    if (!fi->raw_exit.has_value()) {
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_TERMINATED,
                           "Missing raw exit info for natural-exit finalizer");
      continue;
    }

    const auto& raw_exit = fi->raw_exit.value();

    if (!m_step_.IsCalloc()) {
      // Apply OOM evidence after all task results and cgroup cleanup. Preserve
      // the actual wait status here, including exit(0).
      auto status = !raw_exit.is_terminated_by_signal && raw_exit.value == 0
                        ? StepStatus::Completed
                        : StepStatus::Failed;
      ResolveFinishedTask_(task_id, status, raw_exit_code(raw_exit),
                           std::nullopt);
    } else /* Calloc */ {
      // For a COMPLETING Calloc task with a process running,
      // the end of this process means that this task is done.
      if (raw_exit.is_terminated_by_signal)
        ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed,
                             raw_exit_code(raw_exit), std::nullopt);
      else if (raw_exit.value == 0)
        ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed, 0,
                             std::nullopt);
      else
        ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                             raw_exit.value, std::nullopt);
    }
  }
}

void TaskManager::EvCleanTerminateDaemonPodQueueCb_() {
  DaemonPodTerminateQueueElem elem;
  while (m_daemon_pod_terminate_queue_.try_dequeue(elem)) {
    CRANE_TRACE("Receive shutdown request for daemon pod #{}.{}.",
                g_config.JobId, g_config.StepId);

    if (!m_step_.IsDaemon() || !m_step_.IsPod()) {
      CRANE_ERROR(
          "Daemon pod shutdown requested for a non-daemon-pod step #{}.{}.",
          g_config.JobId, g_config.StepId);
      continue;
    }

    auto status = m_step_.GetStatus();
    if (status != StepStatus::Running) {
      CRANE_DEBUG(
          "Daemon pod step #{}.{} is no longer running (status: {}), "
          "shutting down supervisor directly.",
          g_config.JobId, g_config.StepId, status);

      if (IsFinishedStepStatus(status)) {
        ShutdownSupervisorAsync(status);
      } else if (status == StepStatus::Completing) {
        const auto& final_status = m_step_.final_termination_status;
        ShutdownSupervisorAsync(final_status.final_status_on_termination,
                                final_status.max_exit_code,
                                final_status.final_reason_on_termination);
      } else {
        ShutdownSupervisorAsync();
      }
      continue;
    }

    auto shutdown = [&]() -> CraneExpectedRich<void> {
      auto* task = m_step_.GetTaskInstance(kCriStepTaskId);
      if (task == nullptr) {
        CraneRichError rich_err;
        rich_err.set_code(CraneErrCode::ERR_NON_EXISTENT);
        rich_err.set_description("Daemon pod task missing during shutdown");
        return std::unexpected(std::move(rich_err));
      }

      auto* final_info = task->GetFinalInfo();
      final_info->cause = TaskFinalizeCause::DAEMON_POD_SHUTDOWN_REQUESTED;
      final_info->reason = "Daemon pod shutdown requested";

      auto err = task->Kill(SIGTERM);
      if (err != CraneErrCode::SUCCESS) {
        CraneRichError rich_err;
        rich_err.set_code(err);
        rich_err.set_description(
            std::format("Failed to stop/remove daemon pod: {} ({})",
                        CraneErrStr(err), static_cast<int>(err)));
        return std::unexpected(std::move(rich_err));
      }

      FinalizeTaskAsync(kCriStepTaskId);
      return {};
    };

    auto ret = shutdown();
    if (!ret.has_value()) {
      const auto& rich_err = ret.error();
      CRANE_ERROR("Failed to shutdown daemon pod #{}.{}: {}", g_config.JobId,
                  g_config.StepId, rich_err.description());
      ShutdownSupervisorAsync(StepStatus::Failed, ExitCode::EC_RPC_ERR,
                              rich_err.description());
    }
  }
}

void TaskManager::EvCleanTerminateStepQueueCb_() {
  StepTerminateQueueElem elem;
  std::vector<StepTerminateQueueElem> not_ready_elems;
  while (m_step_terminate_queue_.try_dequeue(elem)) {
    CRANE_TRACE("Receive TerminateRunningStep Request for #{}.{}.",
                g_config.JobId, g_config.StepId);

    if (m_step_.IsDaemon()) {
      CRANE_TRACE(
          "Terminate request for daemon step is ignored. Use "
          "ShutdownSupervisor to actively stop a daemon pod.");
      continue;
    }

    auto step_status = m_step_.GetStatus();

    if (step_status == StepStatus::Configuring) {
      not_ready_elems.emplace_back(elem);
      CRANE_DEBUG("Step status {} not cancellable, defer.", step_status);
      continue;
    } else if (step_status == StepStatus::Completing) {
      CRANE_DEBUG("[Step #{}.{}] Terminating a completing step, ignored.",
                  g_config.JobId, g_config.StepId);
      continue;
    } else if (IsFinishedStepStatus(step_status)) {
      CRANE_DEBUG("[Step #{}.{}] Terminating a finished step, ignored.",
                  g_config.JobId, g_config.StepId);
      continue;
    }

    if (step_status == StepStatus::Starting) {
      CRANE_DEBUG(
          "Terminating step at Starting state, completing without launching "
          "tasks...");
      m_step_.GotNewStatus(StepStatus::Completing);

      auto& final_status = m_step_.final_termination_status;
      final_status.max_exit_code = 0U;
      final_status.final_status_on_termination = StepStatus::Cancelled;
      final_status.final_reason_on_termination.clear();

      if (elem.cause != TaskFinalizeCause::NORMAL) {
        g_craned_client->StepStatusChangeAsync(
            StepStatus::Completing, final_status.max_exit_code,
            final_status.final_reason_on_termination,
            final_status.final_status_on_termination);
      }

      g_task_mgr->ShutdownSupervisorAsync(StepStatus::Cancelled, 0U, "");
      continue;
    }

    CRANE_ASSERT(!m_step_.AllTaskFinished());

    if (m_step_.HasStartedTermination()) continue;
    const bool graceful = m_step_.IsTerminating() || UsesKillWait_(elem.cause);
    if (graceful) {
      elem.cause = m_step_.RequestTermination(elem.cause);
      // Register before starting the grace clock so Craned serializes it
      // against suspend, including locally triggered time limits/deadlines.
      if (g_craned_client->PrepareStepTermination() != CraneErrCode::SUCCESS) {
        not_ready_elems.emplace_back(elem);
        break;  // Bound registration to one attempt per event-loop turn.
      }
      DelTerminationTimer_();
      DelSignalTimers_();
      m_step_.BeginTermination(elem.cause, g_config.KillWaitSec,
                               std::chrono::steady_clock::now());
    }
    const int sig = graceful || !m_step_.IsInteractive() ? SIGTERM : SIGHUP;

    CRANE_TRACE("Terminating all running tasks (reason: {})...",
                static_cast<int>(elem.cause));

    for (task_id_t task_id : m_step_.GetTaskIds()) {
      auto* task = m_step_.GetTaskInstance(task_id);
      task->GetFinalInfo()->cause = elem.cause;

      if (auto exec_id = task->GetExecId(); exec_id.has_value()) {
        // BeginTermination owns graceful stop and retries for both task kinds.
        if (!graceful) task->Kill(sig);
      } else if (m_step_.IsInteractive()) {
        // Interactive steps such as calloc may have no local process to kill.
        // Preserve external termination causes (timeout/deadline/cancel) and
        // only collapse natural-exit requests into the synthetic completion
        // cause.
        if (elem.cause == TaskFinalizeCause::NORMAL) {
          FinalizeTaskAsync(task_id, TaskFinalizeCause::INTERACTIVE_NO_PROCESS);
        } else {
          FinalizeTaskAsync(task_id, elem.cause);
        }
      } else {
        CRANE_ASSERT_MSG(false, "Terminating a step without any task");
      }
    }
  }

  m_step_terminate_queue_.enqueue_bulk(
      std::make_move_iterator(not_ready_elems.begin()), not_ready_elems.size());

  // This callback is also driven by the existing periodic termination poll.
  m_step_.CheckTermination(std::chrono::steady_clock::now());
  if (m_step_.IsTerminating() && m_step_.AllTaskMainProcessesExited())
    m_task_finalizing_async_handle_->send();
}

void TaskManager::EvCleanChangeStepTimeConstraintQueueCb_() {
  absl::Time now = absl::Now();

  ChangeStepTimeConstraintQueueElem elem;
  std::vector<ChangeStepTimeConstraintQueueElem> not_ready_elems;
  while (m_step_time_constraint_change_queue_.try_dequeue(elem)) {
    auto status = m_step_.GetStatus();
    if (m_step_.IsTerminating() || status == StepStatus::Completing ||
        IsFinishedStepStatus(status)) {
      CRANE_DEBUG(
          "Change time constraint for a finished or completing step, ignored.");
      elem.ok_prom.set_value(CraneErrCode::SUCCESS);
      continue;
    }

    if (status != StepStatus::Running) {
      not_ready_elems.emplace_back(std::move(elem));
      CRANE_DEBUG(
          "Step is not ready to change time constraint will check next time.");
      continue;
    }

    if (!elem.suspend_token.empty()) {
      if (!elem.suspend_timer) {
        m_aborted_suspend_tokens_.insert(elem.suspend_token);
      } else if (m_aborted_suspend_tokens_.contains(elem.suspend_token)) {
        elem.ok_prom.set_value(CraneErrCode::SUCCESS);
        continue;
      }
    }

    if (elem.suspend_timer) {
      // Suspend is reversible: retain the authoritative constraints so a
      // failed freeze can rearm them without overwriting concurrent updates.
      DelTerminationTimer_();
      DelSignalTimers_();
      elem.ok_prom.set_value(CraneErrCode::SUCCESS);
      continue;
    }

    auto& step = m_step_.GetMutableStep();
    if (elem.time_limit)
      step.mutable_time_limit()->set_seconds(elem.time_limit.value());

    // Resolve omitted fields here, after earlier queued changes have been
    // applied. The RPC thread cannot safely observe the event-loop-owned step.
    std::optional<int64_t> effective_deadline_time = elem.deadline_time;
    if (!effective_deadline_time && step.has_deadline_time())
      effective_deadline_time = step.deadline_time().seconds();
    if (effective_deadline_time)
      step.mutable_deadline_time()->set_seconds(*effective_deadline_time);

    // Delete the old timer.
    DelTerminationTimer_();
    DelSignalTimers_();
    CRANE_TRACE("Delete the old timer.");

    absl::Time start_time = absl::FromUnixSeconds(step.start_time().seconds());
    absl::Duration new_time_limit = absl::Seconds(step.time_limit().seconds());
    absl::Time time_limit_end_time = start_time + new_time_limit;
    bool deadline_reached =
        effective_deadline_time.has_value() &&
        now >= absl::FromUnixSeconds(*effective_deadline_time);
    bool time_limit_reached = now >= time_limit_end_time;

    if (deadline_reached && (!time_limit_reached ||
                             absl::FromUnixSeconds(*effective_deadline_time) <=
                                 time_limit_end_time)) {
      StepTerminateQueueElem ev_step_terminate{.cause =
                                                   TaskFinalizeCause::DEADLINE};
      m_step_terminate_queue_.enqueue(ev_step_terminate);
      m_terminate_step_async_handle_->send();

    } else if (time_limit_reached) {
      StepTerminateQueueElem ev_step_terminate{.cause =
                                                   TaskFinalizeCause::TIMEOUT};
      m_step_terminate_queue_.enqueue(ev_step_terminate);
      m_terminate_step_async_handle_->send();

    } else {
      // If the step hasn't timed out, set up a new timer.
      int64_t new_sec;
      int64_t new_time_limit_sec =
          ToInt64Seconds((new_time_limit - (absl::Now() - start_time)));

      if (effective_deadline_time.has_value()) {
        int64_t deadline_sec =
            *effective_deadline_time - absl::ToUnixSeconds(now);
        if (deadline_sec <= new_time_limit_sec) {
          AddTerminationTimer_(deadline_sec, true);
          new_sec = deadline_sec;
        } else {
          AddTerminationTimer_(new_time_limit_sec, false);
          new_sec = new_time_limit_sec;
        }
      } else {
        AddTerminationTimer_(new_time_limit_sec, false);
        new_sec = new_time_limit_sec;
      }

      for (const auto& signal : step.signals()) {
        if (signal.signal_flag() == crane::grpc::Signal_SignalFlag_BATCH_ONLY &&
            !m_step_.IsPrimary())
          continue;
        if (signal.signal_flag() != crane::grpc::Signal_SignalFlag_BATCH_ONLY &&
            m_step_.IsPrimary())
          continue;
        if (signal.signal_time() >= new_sec) {
          CRANE_TRACE(
              "signal {} time of {}s >= time_limit {}s, ignore this signal.",
              signal.signal_number(), signal.signal_time(), new_sec);
          continue;
        }
        AddSignalTimer_(new_sec - signal.signal_time(), signal.signal_number());
      }
    }

    elem.ok_prom.set_value(CraneErrCode::SUCCESS);
  }

  m_step_time_constraint_change_queue_.enqueue_bulk(
      std::make_move_iterator(not_ready_elems.begin()), not_ready_elems.size());
}

void TaskManager::EvGrpcExecuteStepCb_() {
  CRANE_ASSERT_MSG(!m_step_.IsDaemon(),
                   "Daemon step should never call EvGrpcExecuteTaskCb_");

  ExecuteStepElem elem;
  while (m_grpc_execute_step_queue_.try_dequeue(elem)) {
    auto step_status = m_step_.GetStatus();
    if (step_status == StepStatus::Completing ||
        IsFinishedStepStatus(step_status)) {
      CRANE_DEBUG(
          "[Step #{}.{}] ExecuteStep ignored because step status is {}.",
          m_step_.job_id, m_step_.step_id, step_status);
      elem.ok_prom.set_value(CraneErrCode::SUCCESS);
      continue;
    }

    // ExecuteTaskAsync is only used for executable steps. Reaching here with an
    // empty task list is a fatal error.
    if (m_step_.task_ids.empty()) {
      std::string reason =
          fmt::format("No task ids assigned for executable step #{}.{}",
                      m_step_.job_id, m_step_.step_id);
      CRANE_ERROR("{}", reason);
      CompleteStepBeforeTaskStart_(ExitCode::EC_EXEC_ERR, std::move(reason));
      elem.ok_prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
      continue;
    }

    if (m_step_.IsContainer() && m_step_.task_ids.size() > 1) {
      std::string reason = fmt::format(
          "Container step #{}.{} has {} tasks, but container steps only "
          "support exactly one task",
          m_step_.job_id, m_step_.step_id, m_step_.task_ids.size());
      CRANE_ERROR("{}", reason);
      CompleteStepBeforeTaskStart_(ExitCode::EC_FILE_NOT_FOUND,
                                   std::move(reason));
      elem.ok_prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
      continue;
    }

    m_step_.GotNewStatus(StepStatus::Running);

    CRANE_TRACE_MANUAL_FROM_REMOTE(exec_span, "step/execute",
                                   g_config.Tracing.Traceparent);
    exec_span.SetAttribute("job_id", m_step_.job_id);
    exec_span.SetAttribute("step_id", m_step_.step_id);
    exec_span.SetAttribute("task_count",
                           static_cast<int64_t>(m_step_.task_ids.size()));
    exec_span.SetAttribute("step_type",
                           static_cast<int64_t>(m_step_.GetStep().step_type()));
    m_step_.ExecuteSpan() = std::move(exec_span);

    for (auto task_id : m_step_.task_ids) {
      std::unique_ptr<ITaskInstance> instance;
      if (m_step_.IsPod()) {
        // Pod
        CRANE_ASSERT_MSG(
            false,
            "PodInstance should have been created in EvExecutePodCb_, "
            "unexpected to create it here.");
      } else if (m_step_.IsContainer()) {
        // Container
        instance = std::make_unique<ContainerInstance>(&m_step_, task_id);
      } else {
        // Process
        instance = std::make_unique<ProcInstance>(&m_step_, task_id);
      }
      m_step_.AddTaskInstance(task_id, std::move(instance));
    }

    m_step_.pwd.Init(m_step_.uid);
    if (!m_step_.pwd.Valid()) {
      CRANE_ERROR("Failed to look up password entry for uid {}", m_step_.uid);
      m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                      "uid_lookup_failed");
      for (auto task_id : m_step_.task_ids)
        g_task_mgr->FinalizeTaskAsync(
            task_id, TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED,
            fmt::format("Failed to look up password entry for uid {}",
                        m_step_.uid));
      elem.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }

    {
      CRANE_TRACE_CHILD_NAMED(prep_span, m_step_.ExecuteSpan(), "step/prepare");
      prep_span.SetAttribute("job_id", m_step_.job_id);
      prep_span.SetAttribute("step_id", m_step_.step_id);
      auto err = m_step_.Prepare();
      if (err != CraneErrCode::SUCCESS) {
        CRANE_ERROR("[Step #{}.{}] Failed to prepare step: {}", m_step_.job_id,
                    m_step_.step_id, static_cast<int>(err));
        prep_span.SetStatus(crane::StatusCode::kError, "prepare_failed");
        m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                        "prepare_failed");
        std::string reason =
            m_step_.prepare_error_reason.empty()
                ? std::format("Failed to prepare step, code: {}",
                              static_cast<int>(err))
                : m_step_.prepare_error_reason;
        for (auto task_id : m_step_.task_ids) {
          g_task_mgr->FinalizeTaskAsync(task_id,
                                        TaskFinalizeCause::STEP_PREPARE_FAILED,
                                        util::SanitizeStateReason(reason));
        }
        elem.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
        continue;
      }
    }

    // Add a timer to limit the execution time of a task.
    int64_t time_limit_sec = m_step_.GetStep().time_limit().seconds();
    int64_t sec = time_limit_sec;
    std::string log_timer = "time_limit";
    bool is_deadline = false;
    if (m_step_.GetStep().has_deadline_time()) {
      int64_t deadline_sec = m_step_.GetStep().deadline_time().seconds() -
                             absl::ToUnixSeconds(absl::Now());
      sec = std::min(deadline_sec, time_limit_sec);
      log_timer = deadline_sec <= time_limit_sec ? "deadline" : "time_limit";
      is_deadline = deadline_sec <= time_limit_sec;
    }

    AddTerminationTimer_(sec, is_deadline);
    CRANE_TRACE("Add a {} timer of {} seconds", log_timer, sec);

    for (const auto& signal : m_step_.GetStep().signals()) {
      if (signal.signal_flag() == crane::grpc::Signal_SignalFlag_BATCH_ONLY &&
          !m_step_.IsPrimary())
        continue;
      if (signal.signal_flag() != crane::grpc::Signal_SignalFlag_BATCH_ONLY &&
          m_step_.IsPrimary())
        continue;
      if (signal.signal_time() >= sec) {
        CRANE_TRACE("signal time of {}s > time_limit {}s, ignore this signal.",
                    signal.signal_time(), sec);
        continue;
      }
      AddSignalTimer_(sec - signal.signal_time(), signal.signal_number());
      CRANE_INFO("Add a signal time of {}s for signal {}", signal.signal_time(),
                 signal.signal_number());
    }

    // TODO: We dont need to exec task for a calloc job
    // Calloc tasks have no scripts to run. Just return.
    if (m_step_.IsCalloc()) {
      CRANE_DEBUG("Calloc step, no script to run.");
      // Keep a synthetic running marker so terminate requests for calloc do not
      // get short-circuited by the "no running task" fast path before the
      // interactive no-process finalization logic can run.
      m_exec_id_task_id_map_[0] = 0;
      elem.ok_prom.set_value(CraneErrCode::SUCCESS);
      continue;
    }
    {
      CRANE_TRACE_CHILD_NAMED(cg_span, m_step_.ExecuteSpan(),
                              "step/cgroup_alloc");
      cg_span.SetAttribute("job_id", m_step_.job_id);
      cg_span.SetAttribute("step_id", m_step_.step_id);
      auto cg_expt = CgroupManager::AllocateAndGetCgroup(
          CgroupManager::CgroupStrByStepId(g_config.JobCgStr, m_step_.step_id,
                                           Common::StepSubgroup::User),
          m_step_.GetStep().res(), false, Common::CgConstant::kCgMinMem);
      if (!cg_expt.has_value()) {
        CRANE_ERROR("[Step #{}.{}] Failed to allocate cgroup", m_step_.job_id,
                    m_step_.step_id);
        cg_span.SetStatus(crane::StatusCode::kError, "cgroup_alloc_failed");
        m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                        "cgroup_failed");
        for (auto task_id : m_step_.task_ids) {
          g_task_mgr->FinalizeTaskAsync(task_id,
                                        TaskFinalizeCause::STEP_CGROUP_FAILED,
                                        "Failed to allocate cgroup");
        }
        elem.ok_prom.set_value(CraneErrCode::ERR_CGROUP);
        continue;
      }
      m_step_.step_user_cg = std::move(cg_expt.value());
      cg_span.SetAttribute("cgroup_path",
                           m_step_.step_user_cg->CgroupPath().string());
    }

    m_step_.InitOomMonitor();
    // Single threaded here, it is always safe to ask TaskManager to
    // operate (Like terminate due to cfored conn err for crun task) any task.
    CRANE_TRACE_CHILD_NAMED(launch_span, m_step_.ExecuteSpan(),
                            "step/task_launch");
    launch_span.SetAttribute("job_id", m_step_.job_id);
    launch_span.SetAttribute("step_id", m_step_.step_id);
    launch_span.SetAttribute("task_count",
                             static_cast<int64_t>(m_step_.task_ids.size()));

    CraneErrCode err = CraneErrCode::SUCCESS;
    bool any_task_started = false;
    for (auto task_id : m_step_.task_ids) {
      auto* task = m_step_.GetTaskInstance(task_id);
      // TODO: Maybe we can launch tasks in parallel
      auto task_err = LaunchExecution_(task);
      if (task_err != CraneErrCode::SUCCESS) {
        CRANE_WARN("[task #{}] Failed to launch process.", task_id);
        err = task_err;
      } else {
        auto exec_id = task->GetExecId().value();
        if (std::holds_alternative<pid_t>(exec_id)) {
          CRANE_INFO("[task #{}] Launched execution, pid: {}.", task_id,
                     std::get<pid_t>(exec_id));
        } else {
          CRANE_INFO("[task #{}] Launched container execution.", task_id);
        }
        m_exec_id_task_id_map_[exec_id] = task_id;
        if (task->GetFinalInfo()->cause !=
            TaskFinalizeCause::TASK_SPAWN_FAILED) {
          any_task_started = true;
        }
      }
    }
    launch_span.End();

    if (m_step_.IsCrun()) {
      if (auto* cfored = m_step_.GetCforedClient(); cfored != nullptr) {
        cfored->SetHasStartedTasks(any_task_started);
      }
      m_step_.StartCforedClient();
    }

    elem.ok_prom.set_value(err);
  }
}

void TaskManager::EvGrpcQueryStepEnvCb_() {
  std::promise<CraneExpected<EnvMap>> elem;
  while (m_grpc_query_step_env_queue_.try_dequeue(elem)) {
    elem.set_value(m_step_.GetStepProcessEnv());
  }
}

void TaskManager::EvGrpcCheckStatusCb_() {
  std::promise<std::pair<StepStatus, bool>> elem;
  while (m_grpc_check_status_queue_.try_dequeue(elem)) {
    elem.set_value({m_step_.GetStatus(), m_step_.IsTerminating()});
  }
}

void TaskManager::EvGrpcMigrateSshProcToCgroupCb_() {
  std::pair<pid_t, std::promise<CraneErrCode>> elem;
  while (m_grpc_migrate_ssh_proc_to_cgroup_queue_.try_dequeue(elem)) {
    auto& pid = elem.first;
    auto& prom = elem.second;
    if (!m_step_.IsDaemon()) {
      CRANE_ERROR("Trying to move pid {} to no daemon step", pid);
      prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
      continue;
    }
    if (!m_step_.step_user_cg) {
      auto cg_expt = CgroupManager::AllocateAndGetCgroup(
          CgroupManager::CgroupStrByStepId(g_config.JobCgStr, m_step_.step_id,
                                           Common::StepSubgroup::User),
          m_step_.GetStep().res(), false, Common::CgConstant::kCgMinMem);
      if (!cg_expt.has_value()) {
        CRANE_ERROR("[Step #{}.{}] Failed to allocate cgroup", m_step_.job_id,
                    m_step_.step_id);
        prom.set_value(CraneErrCode::ERR_CGROUP);
        continue;
      }
      m_step_.step_user_cg = std::move(cg_expt.value());
    }
    if (m_step_.step_user_cg->MigrateProcIn(pid)) {
      prom.set_value(CraneErrCode::SUCCESS);
    } else {
      prom.set_value(CraneErrCode::ERR_CGROUP);
    }
  }
}

}  // namespace Craned::Supervisor
