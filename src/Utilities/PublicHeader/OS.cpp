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

#include "crane/OS.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/numbers.h>
#include <grp.h>
#include <pwd.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <climits>
#include <csignal>
#include <cstring>
#include <format>
#include <fstream>
#include <random>
#include <string>
#include <thread>
#include <unordered_set>
#include <uvw.hpp>
#include <vector>

#include "absl/strings/str_split.h"
#include "crane/Logger.h"
#include "re2/re2.h"

#if defined(__linux__) || defined(__unix__)
#  include <sys/stat.h>
#  include <sys/sysinfo.h>
#  include <sys/utsname.h>
#elif defined(_WIN32)
#  error "Win32 Platform is not supported now!"
#else
#  error "Unsupported OS"
#endif

bool ChildExitWatcher::IsOwnedUnreaped_(const WatchHandle& handle,
                                        bool reaper_active) const noexcept {
  if (!handle || handle->pid <= 0) return false;
  if (reaper_active) {
    auto it = waiters_.find(handle->pid);
    return it != waiters_.end() && it->second == handle;
  }
  std::lock_guard<std::mutex> lock(handle->mu);
  return handle->state == State::kDetached;
}

bool ChildExitWatcher::SignalWatched(const WatchHandle& handle,
                                     bool reaper_active, int sig,
                                     bool process_group) const noexcept {
  if (!IsOwnedUnreaped_(handle, reaper_active)) return false;
  if (sig == 0) return true;
  const pid_t pid = handle->pid;
  if (process_group) {
    if (killpg(pid, sig) == 0) return true;
    if (errno == ESRCH) {
      (void)kill(pid, sig);
      return true;
    }
    return false;
  }
  return kill(pid, sig) == 0 || errno == ESRCH;
}

namespace util::os {

std::expected<void, std::string> ValidateJobSignal(int32_t signal_number,
                                                   uint32_t lead_time_seconds) {
  // glibc reserves signals 32 and 33 for NPTL.
  if (signal_number < 1 || signal_number > 64 || signal_number == 32 ||
      signal_number == 33)
    return std::unexpected(
        std::format("number {} (expected 1-31 or 34-64)", signal_number));

  constexpr uint32_t kMaxSignalLeadTimeSeconds = 65535;
  if (lead_time_seconds > kMaxSignalLeadTimeSeconds)
    return std::unexpected(std::format("time {} (expected 0-{} seconds)",
                                       lead_time_seconds,
                                       kMaxSignalLeadTimeSeconds));

  return {};
}

std::expected<void, std::string> ValidateContainerIdentity(
    uint32_t host_uid, std::span<const uint32_t> host_gids, bool userns,
    uint32_t container_uid, uint32_t container_gid) {
  if (host_gids.empty())
    return std::unexpected("effective group list is empty");

  if (userns) {
    if (std::ranges::any_of(host_gids.subspan(1), [&](uint32_t gid) {
          return gid != host_gids.front();
        }))
      return std::unexpected(
          "userns containers do not support supplementary groups; submit "
          "without extra groups or disable userns");
    // Mapping bounds are checked on the execution node after resolving SubIDs.
  } else if (container_uid != host_uid || container_gid != host_gids.front()) {
    return std::unexpected(
        "without userns, container UID/GID must match the submitter's "
        "UID/effective GID");
  }
  return {};
}

namespace {
constexpr size_t kMaxExecutionGroups = 256;

std::expected<std::vector<gid_t>, std::string> GetUserGroups_(uid_t uid) {
  long buffer_size = sysconf(_SC_GETPW_R_SIZE_MAX);
  if (buffer_size <= 0) buffer_size = 16384;
  std::vector<char> buffer(static_cast<size_t>(buffer_size));
  struct passwd pwd{};
  struct passwd* entry = nullptr;
  int rc;
  while ((rc = getpwuid_r(uid, &pwd, buffer.data(), buffer.size(), &entry)) ==
         ERANGE) {
    buffer.resize(buffer.size() * 2);
  }
  if (rc != 0)
    return std::unexpected(
        std::format("user lookup NSS error: {}", std::strerror(rc)));
  if (entry == nullptr) return std::unexpected("user lookup failed: not found");

  int group_count = 16;
  std::vector<gid_t> groups(static_cast<size_t>(group_count));
  for (;;) {
    errno = 0;
    int requested_count = group_count;
    rc = getgrouplist(pwd.pw_name, pwd.pw_gid, groups.data(), &requested_count);
    if (rc >= 0) {
      if (requested_count < 0 ||
          static_cast<size_t>(requested_count) > kMaxExecutionGroups)
        return std::unexpected("user group list exceeds maximum size");
      groups.resize(static_cast<size_t>(requested_count));
      return groups;
    }
    if (static_cast<size_t>(requested_count) > kMaxExecutionGroups)
      return std::unexpected("user group list exceeds maximum size");
    if (requested_count <= group_count)
      return std::unexpected(
          std::format("getgrouplist failed: {}", std::strerror(errno)));
    group_count = requested_count;
    groups.resize(static_cast<size_t>(group_count));
  }
}
}  // namespace

std::expected<std::vector<gid_t>, std::string> ReconcileGroups(
    const std::vector<uint32_t>& requested,
    const std::vector<gid_t>& actual_groups) {
  if (requested.empty())
    return std::unexpected("requested group list is empty");
  if (requested.size() > kMaxExecutionGroups)
    return std::unexpected("requested group list exceeds maximum size");

  std::unordered_set<gid_t> actual(actual_groups.begin(), actual_groups.end());
  if (!actual.contains(requested.front()))
    return std::unexpected(std::format(
        "PRIMARY_GID_NOT_AUTHORIZED: gid {} is absent from node groups",
        requested.front()));

  std::vector<gid_t> result;
  result.reserve(requested.size());
  for (gid_t gid : requested) {
    if (actual.erase(gid) != 0) result.push_back(gid);
  }
  return result;
}

std::expected<std::vector<gid_t>, std::string> ResolveGroups(
    uid_t uid, const std::vector<uint32_t>& requested) {
  auto actual = GetUserGroups_(uid);
  if (!actual) return std::unexpected(actual.error());
  return ReconcileGroups(requested, *actual);
}

bool GetNodeInfo(NodeSpecInfo* info) {
  if (info == nullptr) return false;

  std::array<char, HOST_NAME_MAX + 1> hostname{};
  if (gethostname(hostname.data(), hostname.size()) != 0) {
    int err = errno;
    fmt::print(stderr, "gethostname failed: errno={} ({})\n", err,
               strerror(err));
    return false;
  }

  int64_t cpu_count = sysconf(_SC_NPROCESSORS_ONLN);
  cpu_count = std::max<int64_t>(cpu_count, 1);

  struct sysinfo sys_info{};
  if (sysinfo(&sys_info) != 0) {
    int err = errno;
    fmt::print(stderr, "sysinfo failed: errno={} ({})\n", err, strerror(err));
    return false;
  }

  uint64_t mem_bytes = sys_info.totalram * sys_info.mem_unit;
  double mem_gb = static_cast<double>(mem_bytes) / (1024 * 1024 * 1024);

  info->name = std::string(hostname.data());
  info->cpu = cpu_count;
  info->memory_gb = mem_gb;

  return true;
}

std::expected<std::vector<NumaNodeInfo>, std::string> GetNumaTopology(
    const std::filesystem::path& node_sysfs_path) {
  auto read_ids = [](const std::filesystem::path& path)
      -> std::expected<std::set<uint32_t>, std::string> {
    std::ifstream file(path);
    std::string line;
    if (!std::getline(file, line) || file.bad())
      return std::unexpected(std::format("Cannot read {}", path.string()));

    std::set<uint32_t> ids;
    std::string_view list = absl::StripAsciiWhitespace(line);
    if (list.empty()) return ids;

    for (std::string_view range : absl::StrSplit(list, ',')) {
      const size_t dash = range.find('-');
      uint32_t first, last;
      if (!absl::SimpleAtoi(range.substr(0, dash), &first))
        return std::unexpected(
            std::format("Invalid ID list in {}: {}", path.string(), line));
      last = first;
      if (dash != std::string_view::npos &&
          (!absl::SimpleAtoi(range.substr(dash + 1), &last) || first > last))
        return std::unexpected(
            std::format("Invalid ID list in {}: {}", path.string(), line));
      for (uint32_t id = first;; ++id) {
        ids.insert(id);
        if (id == last) break;
      }
    }
    return ids;
  };

  auto node_ids = read_ids(node_sysfs_path / "online");
  if (!node_ids) return std::unexpected(node_ids.error());
  if (node_ids->empty())
    return std::unexpected(
        std::format("No online NUMA nodes in {}", node_sysfs_path.string()));

  std::vector<NumaNodeInfo> nodes;
  nodes.reserve(node_ids->size());
  for (uint32_t node_id : *node_ids) {
    auto cpu_ids =
        read_ids(node_sysfs_path / std::format("node{}", node_id) / "cpulist");
    if (!cpu_ids) return std::unexpected(cpu_ids.error());
    auto& node = nodes.emplace_back();
    node.numa_id = node_id;
    node.cpu_ids = std::move(*cpu_ids);
  }
  return nodes;
}

bool DeleteFile(std::string const& p) {
  std::error_code ec;
  bool ok = std::filesystem::remove(p, ec);

  if (!ok) CRANE_ERROR("Failed to remove file {}: {}", p, ec.message());

  return ok;
}

bool DeleteFolders(std::string const& p) {
  std::error_code ec;
  std::filesystem::remove_all(p, ec);
  if (ec) {
    CRANE_ERROR("Failed to remove folder {}: {}", p, ec.message());
    return false;
  }

  return true;
}

bool CreateFile(std::string const& p) {
  if (std::filesystem::exists(p)) return true;

  int fd = open(p.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd == -1) {
    CRANE_ERROR("Create file {} failed: {}", p, std::strerror(errno));
    return false;
  }
  close(fd);
  return true;
}

bool CreateFolders(std::string const& p) {
  if (std::filesystem::exists(p)) return true;

  std::error_code ec;
  bool ok = std::filesystem::create_directories(p, ec);

  if (!ok) CRANE_ERROR("Failed to create folder {}: {}", p, ec.message());

  return ok;
}

std::expected<void, std::error_code> EnsureServiceDirectory(
    const std::filesystem::path& path, mode_t permissions) {
  std::string normalized_path = path.string();
  while (normalized_path.size() > 1 && normalized_path.back() == '/')
    normalized_path.pop_back();
  if (normalized_path.empty())
    return std::unexpected(std::make_error_code(std::errc::invalid_argument));

  const std::filesystem::path target{normalized_path};
  const uid_t owner = geteuid();
  const gid_t group = getegid();
  const mode_t ancestor_permissions = 0755;
  std::filesystem::path current;
  for (const auto& component : target) {
    current /= component;
    const bool is_root = current == current.root_path();
    const bool is_target = current == target;
    bool created = false;
    if (!is_root) {
      if (mkdir(current.c_str(),
                is_target ? permissions : ancestor_permissions) == 0) {
        created = true;
      } else if (errno != EEXIST) {
        return std::unexpected(std::error_code(errno, std::generic_category()));
      }
    }

    int open_flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
    if (is_target) open_flags |= O_NOFOLLOW;
    int fd = open(current.c_str(), open_flags);
    if (fd == -1)
      return std::unexpected(std::error_code(errno, std::generic_category()));
    absl::Cleanup close_fd = [fd] { close(fd); };
    if (!is_root && (created || is_target) &&
        (fchown(fd, owner, group) != 0 ||
         fchmod(fd, is_target ? permissions : ancestor_permissions) != 0)) {
      return std::unexpected(std::error_code(errno, std::generic_category()));
    }
  }
  return {};
}

namespace {

bool IsSinglePathComponent(const char* name) {
  if (name == nullptr) return false;
  const std::string_view view{name};
  return !view.empty() && view != "." && view != ".." &&
         view.find('/') == std::string_view::npos;
}

}  // namespace

std::expected<int, std::error_code> OpenServiceDirectoryFd(
    int parent_fd, const char* path, bool require_private_mode) {
  if (path == nullptr) {
    return std::unexpected(std::make_error_code(std::errc::invalid_argument));
  }
  std::string normalized_path{path};
  while (normalized_path.size() > 1 && normalized_path.back() == '/') {
    normalized_path.pop_back();
  }
  if (normalized_path.empty()) {
    return std::unexpected(std::make_error_code(std::errc::invalid_argument));
  }
  int fd = openat(parent_fd, normalized_path.c_str(),
                  O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0) {
    return std::unexpected(std::error_code(errno, std::generic_category()));
  }
  struct stat st{};
  if (fstat(fd, &st) != 0) {
    const int err = errno;
    close(fd);
    return std::unexpected(std::error_code(err, std::generic_category()));
  }
  if (!S_ISDIR(st.st_mode) || st.st_uid != geteuid() ||
      (require_private_mode && (st.st_mode & 0077) != 0)) {
    close(fd);
    return std::unexpected(std::make_error_code(std::errc::permission_denied));
  }
  return fd;
}

std::expected<void, std::string> WritePrivateFileAt(
    int dir_fd, const std::filesystem::path& dir_path, const char* file_name,
    std::string_view content) {
  if (!IsSinglePathComponent(file_name)) {
    return std::unexpected("invalid private file name");
  }
  const auto target_path = dir_path / file_name;

  thread_local std::mt19937_64 rng{std::random_device{}()};
  int fd = -1;
  std::string tmp_name;
  constexpr int kMaxAttempts = 64;
  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    tmp_name = std::format("{}.{:012x}", file_name, rng() & 0xffffffffffffULL);
    fd = openat(dir_fd, tmp_name.c_str(),
                O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd >= 0) break;
    if (errno != EEXIST) {
      const int err = errno;
      return std::unexpected(
          std::format("failed to create temporary private file for {}: {}",
                      target_path.string(), std::strerror(err)));
    }
  }
  if (fd < 0) {
    return std::unexpected(
        std::format("failed to create unique temporary private file for {}",
                    target_path.string()));
  }
  absl::Cleanup cleanup_tmp = [&] {
    if (fd >= 0) close(fd);
    if (!tmp_name.empty()) unlinkat(dir_fd, tmp_name.c_str(), 0);
  };

  std::string_view remaining = content;
  while (!remaining.empty()) {
    ssize_t written = write(fd, remaining.data(), remaining.size());
    if (written < 0) {
      if (errno == EINTR) continue;
      const int err = errno;
      return std::unexpected(std::format("failed to write private file {}: {}",
                                         target_path.string(),
                                         std::strerror(err)));
    }
    if (written == 0) {
      return std::unexpected(
          std::format("failed to write private file {}: short write",
                      target_path.string()));
    }
    remaining.remove_prefix(static_cast<size_t>(written));
  }

  if (fchmod(fd, 0600) != 0) {
    const int err = errno;
    return std::unexpected(
        std::format("failed to set permissions on private file {}: {}",
                    target_path.string(), std::strerror(err)));
  }

  const int close_rc = close(fd);
  fd = -1;
  if (close_rc != 0) {
    const int err = errno;
    return std::unexpected(std::format("failed to close private file {}: {}",
                                       target_path.string(),
                                       std::strerror(err)));
  }

  if (renameat(dir_fd, tmp_name.c_str(), dir_fd, file_name) != 0) {
    const int err = errno;
    return std::unexpected(std::format("failed to publish private file {}: {}",
                                       target_path.string(),
                                       std::strerror(err)));
  }
  tmp_name.clear();
  return {};
}

std::expected<std::optional<std::string>, std::string> ReadPrivateFileAt(
    int dir_fd, const std::filesystem::path& dir_path, const char* file_name,
    size_t max_bytes) {
  if (!IsSinglePathComponent(file_name)) {
    return std::unexpected("invalid private file name");
  }
  const auto target_path = dir_path / file_name;
  int fd =
      openat(dir_fd, file_name, O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
  if (fd < 0) {
    const int err = errno;
    if (err == ENOENT) {
      return std::optional<std::string>{std::nullopt};
    }
    return std::unexpected(std::format("failed to open private file {}: {}",
                                       target_path.string(),
                                       std::strerror(err)));
  }
  absl::Cleanup close_fd = [fd] { close(fd); };

  struct stat st{};
  if (fstat(fd, &st) != 0) {
    const int err = errno;
    return std::unexpected(std::format("failed to stat private file {}: {}",
                                       target_path.string(),
                                       std::strerror(err)));
  }
  if (!S_ISREG(st.st_mode)) {
    return std::unexpected(std::format("private file path {} is not regular",
                                       target_path.string()));
  }
  if (st.st_uid != geteuid() || (st.st_mode & 0077) != 0) {
    return std::unexpected(
        std::format("private file {} has unexpected ownership or permissions",
                    target_path.string()));
  }

  std::string content;
  std::array<char, 4096> buf{};
  while (true) {
    const ssize_t n = read(fd, buf.data(), buf.size());
    if (n > 0) {
      if (static_cast<size_t>(n) > max_bytes - content.size()) {
        return std::unexpected(
            std::format("private file {} exceeds maximum size ({} bytes)",
                        target_path.string(), max_bytes));
      }
      content.append(buf.data(), static_cast<size_t>(n));
      continue;
    }
    if (n == 0) break;
    if (errno == EINTR) continue;
    const int err = errno;
    return std::unexpected(std::format("failed to read private file {}: {}",
                                       target_path.string(),
                                       std::strerror(err)));
  }

  return std::optional<std::string>{std::move(content)};
}

bool CreateFoldersForFile(std::string const& p) {
  try {
    std::filesystem::path log_path{p};
    auto log_dir = log_path.parent_path();
    if (!std::filesystem::exists(log_dir))
      std::filesystem::create_directories(log_dir);
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to create folder for {}: {}", p, e.what());
    return false;
  }

  return true;
}

bool CreateFoldersForFileEx(const std::filesystem::path& file_path, uid_t owner,
                            gid_t group, mode_t permissions) {
  namespace fs = std::filesystem;

  try {
    fs::path dir_path = file_path.parent_path();

    fs::path current_dir;
    for (const auto& part : dir_path) {
      if (part.empty()) continue;
      current_dir /= part;
      if (current_dir == current_dir.root_path() || part == ".") continue;

      if (mkdir(current_dir.c_str(), permissions) == 0) {
        int fd = open(current_dir.c_str(),
                      O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (fd == -1) {
          const int err = errno;
          CRANE_ERROR("Failed to open created directory {}: {}",
                      current_dir.c_str(),
                      std::generic_category().message(err));
          return false;
        }
        absl::Cleanup close_fd = [fd] { close(fd); };
        if (fchown(fd, owner, group) != 0) {
          const int err = errno;
          CRANE_ERROR("Failed to change ownership of directory {}: {}",
                      current_dir.c_str(),
                      std::generic_category().message(err));
          return false;
        }
        continue;
      }

      const int mkdir_errno = errno;
      std::error_code ec;
      if (fs::is_directory(current_dir, ec)) {
        continue;
      }
      if (mkdir_errno == EEXIST) {
        CRANE_WARN("Path {} exists but not a directory", current_dir);
        return false;
      }
      CRANE_ERROR("Failed to create directory {}: {}", current_dir.c_str(),
                  std::generic_category().message(mkdir_errno));
      return false;
    }
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to create folder for {}: {}", file_path.c_str(),
                e.what());
    return false;
  }

  return true;
}

// NOLINTNEXTLINE(misc-use-internal-linkage)
int GetFdOpenMax() { return static_cast<int>(sysconf(_SC_OPEN_MAX)); }

bool SetFdNonBlocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) {
    return false;
  }
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

void CloseFdRange(int fd_begin, int fd_end) {
  int fd_max = std::min(GetFdOpenMax(), fd_end);
  for (int i = fd_begin; i < fd_max; i++) close(i);
}

void CloseFdFrom(int fd_begin) {
  std::set<int> empty;
  if (!CloseFdFromExcept(fd_begin, empty)) {
    int fd_max = GetFdOpenMax();
    for (int i = fd_begin; i < fd_max; i++) close(i);
  }
}

bool CloseFdFromExcept(int fd_begin, const std::set<int>& skip_fds) {
  std::error_code ec;
  std::filesystem::directory_iterator dir_it("/proc/self/fd", ec);
  if (ec) return false;

  std::vector<int> fds_to_close;
  for (const auto& entry : dir_it) {
    int fd = 0;
    auto name = entry.path().filename().string();
    auto [ptr, errc] =
        std::from_chars(name.data(), name.data() + name.size(), fd);
    if (errc != std::errc{}) continue;
    if (fd >= fd_begin && !skip_fds.contains(fd)) {
      fds_to_close.push_back(fd);
    }
  }
  for (int fd : fds_to_close) close(fd);
  return true;
}

void SetCloseOnExecOnFdRange(int fd_begin, int fd_end) {
  int fd_max;
  int flag;

  fd_max = std::min(GetFdOpenMax(), fd_end);
  for (int i = fd_begin; i < fd_max; i++) {
    flag = fcntl(i, F_GETFD);

    if (flag != -1) {
      fcntl(i, F_SETFD, flag | FD_CLOEXEC);
    }
  }
}

void SetCloseOnExecFromFd(int fd_begin) {
  int fd_max;
  int flag;

  fd_max = GetFdOpenMax();
  for (int i = fd_begin; i < fd_max; i++) {
    flag = fcntl(i, F_GETFD);

    if (flag != -1) {
      fcntl(i, F_SETFD, flag | FD_CLOEXEC);
    }
  }
}

bool SetMaxFileDescriptorNumber(uint64_t num) {
  struct rlimit rlim{};
  rlim.rlim_cur = num;
  rlim.rlim_max = num;

  return setrlimit(RLIMIT_NOFILE, &rlim) == 0;
}

bool CheckProxyEnvironmentVariable() {
  bool has_proxy = false;

  // NOLINTBEGIN
  const char* HTTP_PROXY = std::getenv("HTTP_PROXY");
  if (HTTP_PROXY) {
    has_proxy = true;
    CRANE_WARN("HTTP_PROXY is set to {}", HTTP_PROXY);
  }

  const char* http_proxy = std::getenv("http_proxy");
  if (http_proxy) {
    has_proxy = true;
    CRANE_WARN("http_proxy is set to {}", http_proxy);
  }

  const char* HTTPS_PROXY = std::getenv("HTTPS_PROXY");
  if (HTTPS_PROXY) {
    has_proxy = true;
    CRANE_WARN("HTTPS_PROXY is set to {}", HTTPS_PROXY);
  }

  const char* https_proxy = std::getenv("https_proxy");
  if (https_proxy) {
    has_proxy = true;
    CRANE_WARN("https_proxy is set to {}", https_proxy);
  }
  // NOLINTEND

  return has_proxy;
}

bool CheckUserHasPermission(uid_t uid, gid_t gid,
                            std::filesystem::path const& p) {
  // Use lstat to avoid following symlinks (prevent symlink traversal attacks)
  // and get all information in a single syscall
  struct stat st{};
  if (::lstat(p.c_str(), &st) != 0) {
    int e = errno;
    if (e == ENOENT) {
      CRANE_ERROR("Path {} does not exist.", p.c_str());
    } else {
      CRANE_ERROR("lstat({}) failed: {} ({})", p.c_str(), std::strerror(e), e);
    }
    return false;
  }

  const uid_t owner_uid = st.st_uid;
  const gid_t owner_gid = st.st_gid;
  const mode_t mode = st.st_mode;
  const bool is_dir = S_ISDIR(mode);

  if (S_ISLNK(mode)) {
    CRANE_ERROR("Path {} is a symlink and is not allowed.", p.c_str());
    return false;
  }

  if (uid == 0) {
    return true;
  }

  auto user_in_group = [uid, gid](gid_t target_gid) -> bool {
    if (gid == target_gid) {
      return true;
    }

    struct passwd pwd{};
    struct passwd* result = nullptr;
    long buf_size = sysconf(_SC_GETPW_R_SIZE_MAX);
    if (buf_size < 0) {
      buf_size = 16384;
    }
    std::string buf;
    buf.resize(static_cast<size_t>(buf_size));

    int rc = 0;
    while (true) {
      rc = getpwuid_r(uid, &pwd, buf.data(), buf.size(), &result);
      if (rc != ERANGE) {
        break;
      }
      buf.resize(buf.size() * 2);
    }
    if (rc != 0 || result == nullptr) {
      if (rc != 0) {
        CRANE_ERROR("getpwuid_r({}) failed: {} ({})", uid, std::strerror(rc),
                    rc);
      } else {
        CRANE_ERROR("getpwuid_r({}) failed: user not found", uid);
      }
      return false;
    }

    std::vector<gid_t> groups(16);
    int ngroups = static_cast<int>(groups.size());
    int gl_ret = getgrouplist(pwd.pw_name, gid, groups.data(), &ngroups);
    if (gl_ret == -1) {
      if (ngroups <= 0) {
        CRANE_ERROR("getgrouplist({}) failed", pwd.pw_name);
        return false;
      }
      groups.resize(ngroups);
      gl_ret = getgrouplist(pwd.pw_name, gid, groups.data(), &ngroups);
    }
    if (gl_ret == -1) {
      CRANE_ERROR("getgrouplist({}) failed", pwd.pw_name);
      return false;
    }

    for (int i = 0; i < ngroups; ++i) {
      if (groups[i] == target_gid) {
        return true;
      }
    }

    return false;
  };

  auto has_perm_for_class = [is_dir, mode](mode_t read_bit,
                                           mode_t exec_bit) -> bool {
    if (is_dir) {
      // For directory, require both read and exec bits
      return ((mode & read_bit) != 0) && ((mode & exec_bit) != 0);
    } else {  // NOLINT(readability-else-after-return)
      // For file, only require read bit
      return (mode & read_bit) != 0;
    }
  };

  // 5. Check permissions based on POSIX rules:
  //   - If uid matches owner uid, ONLY check owner permissions
  //   - Else if user is in owner group (primary or supplementary), ONLY check
  //     group permissions
  //   - Else ONLY check others permissions
  //   Each category is checked exclusively without fallback to lower privilege
  //   levels.
  if (uid == owner_uid) {
    return has_perm_for_class(S_IRUSR, S_IXUSR);
  } else if (user_in_group(owner_gid)) {
    return has_perm_for_class(S_IRGRP, S_IXGRP);
  } else {
    return has_perm_for_class(S_IROTH, S_IXOTH);
  }
}

bool GetSystemReleaseInfo(SystemRelInfo* info) {
#if defined(__linux__) || defined(__unix__)
  utsname utsname_info{};

  // NOLINTBEGIN(hicpp-no-array-decay)
  if (uname(&utsname_info) != -1) {
    info->name = utsname_info.sysname;
    info->release = utsname_info.release;
    info->version = utsname_info.version;
    return true;
  }
  // NOLINTEND(hicpp-no-array-decay)

  return false;

#else
#  error "Unsupported OS"
#endif
}

std::optional<std::pair<uint32_t, uint32_t>> ParseKernelReleaseMajorMinor(
    std::string_view release) {
  const std::size_t major_end = release.find('.');
  if (major_end == std::string_view::npos) return std::nullopt;

  uint32_t major{};
  if (!absl::SimpleAtoi(release.substr(0, major_end), &major))
    return std::nullopt;

  const std::size_t minor_begin = major_end + 1;
  const std::size_t minor_end =
      release.find_first_not_of("0123456789", minor_begin);

  auto minor_str = release.substr(minor_begin, minor_end - minor_begin);
  uint32_t minor{};
  if (!absl::SimpleAtoi(minor_str, &minor)) return std::nullopt;

  return std::pair{major, minor};
}

absl::Time GetSystemBootTime() {
#if defined(__linux__) || defined(__unix__)
  struct sysinfo system_info{};
  if (sysinfo(&system_info) != 0) {
    CRANE_ERROR("Failed to get sysinfo {}.", strerror(errno));
    return {};
  }

  absl::Time current_time = absl::FromTimeT(time(nullptr));
  absl::Duration uptime = absl::Seconds(system_info.uptime);
  return current_time - uptime;

#else
#  error "Unsupported OS"
#endif
}

CraneExpected<std::string> GetHostname() {
  char hostname[HOST_NAME_MAX + 1];
  if (gethostname(hostname, sizeof(hostname)) != 0) {
    int err = errno;
    CRANE_ERROR("gethostname failed: errno={} ({})\n", err, strerror(err));
    return std::unexpected{CraneErrCode::ERR_SYSTEM_ERR};
  }
  return std::string(hostname);
}

bool IsAbsolutePath(const std::string& path) {
  return std::filesystem::path(path).is_absolute();
}

void KillPg(pid_t pid) {
  killpg(pid, SIGTERM);
  usleep(10000);
  killpg(pid, SIGKILL);
}

/**
 * @brief Execute a sequence of prolog or epilog scripts serially.
 *
 * Each script is forked as a child process whose stdout/stderr are captured
 * via a pipe.  Scripts are run one-by-one: the next script starts only after
 * the previous one exits successfully.  If any script fails or the aggregate
 * wall-time budget is exhausted, execution stops and an error is returned.
 *
 * @param args  Configuration: script paths, timeout, uid/gid, environment
 *              variables, optional fork-and-watch hook, etc.
 * @return      The concatenated stdout/stderr of all scripts on success, or
 *              a RunPrologEpilogStatus describing the first failure.
 */
std::expected<std::string, RunPrologEpilogStatus> RunPrologOrEpiLog(
    const RunPrologEpilogArgs& args) {
  using namespace std::chrono;

  // Record the wall-clock start time so we can enforce an aggregate timeout
  // across all scripts in the sequence.
  const auto start_time = steady_clock::now();
  const auto timeout = duration_cast<milliseconds>(seconds(args.timeout_sec));
  const auto script_deadline = start_time + timeout;
  const int fallback_fd_max = std::clamp<int>(GetFdOpenMax(), 1024, 65536);

  // Accumulated stdout/stderr from every successfully completed script.
  std::string output;

  // Overall function result; initialised to a generic failure so that any
  // early-return path without an explicit assignment still signals an error.
  std::expected<std::string, RunPrologEpilogStatus> result = std::unexpected(
      RunPrologEpilogStatus{.exit_code = 1,
                            .signal_num = 0,
                            .kind = PrologEpilogFailureKind::kLauncherError});

  for (const auto& script : args.scripts) {
    auto launcher_error = [&script]() {
      return std::unexpected(
          RunPrologEpilogStatus{.exit_code = 1,
                                .signal_num = 0,
                                .kind = PrologEpilogFailureKind::kLauncherError,
                                .failed_script = script});
    };

    // Reject relative paths to prevent accidental execution of unintended
    // binaries when the working directory changes.
    if (!IsAbsolutePath(script)) {
      CRANE_ERROR("Script path '{}' is not absolute.", script);
      return launcher_error();
    }

    if (steady_clock::now() >= script_deadline) {
      CRANE_TRACE("Script '{}' timed out before launch.", script);
      return std::unexpected(
          RunPrologEpilogStatus{.kind = PrologEpilogFailureKind::kTimedOut,
                                .failed_script = script});
    }

    // -------------------------------------------------------------------------
    // Create a pipe to capture the child's stdout and stderr.
    //   stdout_pipe[0] – read  end (parent reads script output)
    //   stdout_pipe[1] – write end (child writes its output here)
    // -------------------------------------------------------------------------
    int stdout_pipe[2];
    if (pipe2(stdout_pipe, O_CLOEXEC) != 0) {
      CRANE_ERROR("Failed to create pipe for script '{}': {}", script,
                  strerror(errno));
      return launcher_error();
    }
    int exec_err_pipe[2]{-1, -1};
    if (pipe2(exec_err_pipe, O_CLOEXEC) != 0 ||
        !SetFdNonBlocking(exec_err_pipe[0])) {
      CRANE_ERROR("Failed to create exec error pipe for script '{}': {}",
                  script, strerror(errno));
      close(stdout_pipe[0]);
      close(stdout_pipe[1]);
      if (exec_err_pipe[0] >= 0) close(exec_err_pipe[0]);
      if (exec_err_pipe[1] >= 0) close(exec_err_pipe[1]);
      return launcher_error();
    }
    absl::Cleanup close_exec_err_read = [&exec_err_pipe] {
      if (exec_err_pipe[0] >= 0) close(exec_err_pipe[0]);
    };

    // -------------------------------------------------------------------------
    // Fork the child process.
    //
    // Two modes depending on whether a fork_and_watch_fn hook is provided:
    //
    //  1. With hook (fork_and_watch_fn set):
    //     The hook acquires a mutex BEFORE calling fork(), then immediately
    //     registers the child PID in a ChildExitWatcher.  This eliminates the
    //     TOCTOU race where SIGCHLD could arrive between fork() and Watch().
    //     The hook returns:
    //       nullopt          – fork() failed (pid < 0)
    //       {0, handle}      – child process (immediately execs or _exits)
    //       {pid, handle}    – parent process; handle receives waitpid status
    //
    //  2. Without hook:
    //     Plain fork(); the caller is responsible for reaping via waitpid().
    // -------------------------------------------------------------------------
    pid_t pid = -1;
    ChildExitWatcher::WatchHandle watch_handle;
    bool exclusive_reap_owner = true;

    std::vector<char*> envp;
    std::vector<std::string> env_storage;
    env_storage.reserve(args.envs.size());
    envp.reserve(args.envs.size() + 1);
    for (const auto& [name, value] : args.envs) {
      env_storage.emplace_back(name + "=" + value);
      envp.emplace_back(const_cast<char*>(env_storage.back().c_str()));
    }
    envp.emplace_back(nullptr);

    const char* exec_argv[] = {script.c_str(), nullptr};

    auto do_fork = [&]() -> pid_t {
      pid_t child_pid = fork();
      if (child_pid > 0) (void)setpgid(child_pid, child_pid);
      return child_pid;
    };

    // Keep fork_result alive across the pid == 0 branch so the child never runs
    // WatchHandle destructors before execvpe/_exit.
    std::optional<RunPrologEpilogArgs::ForkAndWatchResult> fork_result;
    if (args.fork_and_watch_fn) {
      fork_result = args.fork_and_watch_fn(do_fork);
      if (!fork_result || fork_result->pid < 0) {
        close(stdout_pipe[0]);
        close(stdout_pipe[1]);
        close(exec_err_pipe[1]);
        return launcher_error();
      }
      pid = fork_result->pid;
      if (pid > 0) {
        watch_handle = std::move(fork_result->watch_handle);
        bool detached = false;
        if (watch_handle) (void)watch_handle->TryTakeStatus(nullptr, &detached);
        exclusive_reap_owner = (!watch_handle || detached);
      }
    } else {
      pid = do_fork();
      if (pid == -1) {
        CRANE_ERROR("Failed to fork for script '{}': {}", script,
                    strerror(errno));
        close(stdout_pipe[0]);
        close(stdout_pipe[1]);
        close(exec_err_pipe[1]);
        return launcher_error();
      }
    }

    // =========================================================================
    // Child process
    // =========================================================================
    bool script_succeeded = false;
    if (pid == 0) {
      auto fail_exec = [](int fd, int err) {
        if (fd >= 0) {
          ssize_t wr = 0;
          do {
            wr = write(fd, &err, sizeof(err));
          } while (wr == -1 && errno == EINTR);
        }
        _exit(EXIT_FAILURE);
      };
      // The child only writes to the pipe; close the read end immediately.
      close(stdout_pipe[0]);
      close(exec_err_pipe[0]);
      int err_fd = exec_err_pipe[1];

      // Redirect both stdout and stderr to the write end of the pipe so the
      // parent can capture all script output through a single fd.
      if (dup2(stdout_pipe[1], STDOUT_FILENO) == -1 ||
          dup2(stdout_pipe[1], STDERR_FILENO) == -1) {
        fail_exec(err_fd, errno != 0 ? errno : EIO);
      }
      if (stdout_pipe[1] == STDOUT_FILENO)
        (void)fcntl(STDOUT_FILENO, F_SETFD, 0);
      if (stdout_pipe[1] == STDERR_FILENO)
        (void)fcntl(STDERR_FILENO, F_SETFD, 0);
      if (stdout_pipe[1] != STDOUT_FILENO && stdout_pipe[1] != STDERR_FILENO) {
        close(stdout_pipe[1]);  // original fd no longer needed after dup2
      }

      if (err_fd != 3) {
        if (dup2(err_fd, 3) == -1 || fcntl(3, F_SETFD, FD_CLOEXEC) == -1) {
          fail_exec(err_fd, errno != 0 ? errno : EIO);
        }
        close(err_fd);
        err_fd = 3;
      }

      // Close every fd >= 4 to avoid leaking parent file descriptors into
      // the script (e.g. sockets, log files, gRPC channels).
#if defined(__linux__) && defined(SYS_close_range)
      if (syscall(SYS_close_range, 4, UINT_MAX, 0) != 0) {
        for (int fd = 4; fd < fallback_fd_max; ++fd) close(fd);
      }
#else
      for (int fd = 4; fd < fallback_fd_max; ++fd) close(fd);
#endif

      // Place the child in its own process group so KillPg() can send
      // signals to the entire group (child + any grandchildren it spawns).
      setpgid(0, 0);

      // Drop to the requested group and user credentials before executing
      // the script.  Group must be dropped first (setgid fails after setuid
      // on most Linux configurations).
      if (setgid(args.run_gid) != 0) {
        fail_exec(err_fd, errno != 0 ? errno : EPERM);
      }
      if (setuid(args.run_uid) != 0) {
        fail_exec(err_fd, errno != 0 ? errno : EPERM);
      }

      // Replace the child image with the script.  execvp searches PATH, but
      // since the script path is absolute, PATH is irrelevant here.
      execvpe(exec_argv[0], const_cast<char* const*>(exec_argv), envp.data());
      fail_exec(err_fd, errno != 0 ? errno : ENOENT);
    } else {
      close(exec_err_pipe[1]);
      // =======================================================================
      // Parent process
      // =======================================================================

      // The parent only reads from the pipe; close the write end so that
      // EOF (end_event) is triggered when the child closes its write end.
      close(stdout_pipe[1]);

      // Create a dedicated libuv event loop for this script.
      // Using a fresh loop per script keeps state isolated and avoids
      // cross-contamination between sequential script executions.
      auto loop = uvw::loop::create();
      auto pipe_handle = loop->uninitialized_resource<uvw::pipe_handle>(false);

      std::string script_output;

      bool child_exited = false;
      bool pipe_ended = false;
      bool child_timed_out = false;
      bool pipe_timed_out = false;
      bool pipe_grace_started = false;
      bool kill_initiated = false;
      bool reap_deadline_started = false;
      bool has_error = false;      // fatal error; suppress normal completion
      int exit_status = 0;         // raw waitpid() status (not just exit code)
      bool loop_stopping = false;  // guard against double-closing handles
      steady_clock::time_point pipe_grace_deadline{};
      steady_clock::time_point reap_deadline{};

      auto send_group_signal = [&](int sig) -> bool {
        if (!exclusive_reap_owner && args.signal_watched_child_fn) {
          return args.signal_watched_child_fn(watch_handle, sig, true);
        }
        if (child_exited) return false;
        if (sig == 0) return true;
        if (killpg(pid, sig) == 0) return true;
        if (errno == ESRCH) {
          (void)kill(pid, sig);
          return true;
        }
        return false;
      };

      auto reap_direct_bounded = [&]() {
        const auto wait_end = steady_clock::now() + milliseconds(500);
        while (exclusive_reap_owner && !child_exited &&
               steady_clock::now() < wait_end) {
          int rc = waitpid(pid, &exit_status, WNOHANG);
          if (rc == pid) {
            child_exited = true;
            if (watch_handle) watch_handle->MarkReapedDirectly();
          } else if (rc == -1 && errno != EINTR) {
            return;
          } else if (rc == 0) {
            std::this_thread::sleep_for(milliseconds(10));
          }
        }
      };

      // Initialise the pipe handle before creating timers so early returns
      // leave no unclosed handles on the local loop.
      int err = pipe_handle->init();
      if (err) {
        CRANE_ERROR("Failed to init pipe_handle for '{}': {}", script,
                    uv_strerror(err));
        (void)send_group_signal(SIGKILL);
        reap_direct_bounded();
        close(stdout_pipe[0]);
        return launcher_error();
      }

      err = pipe_handle->open(stdout_pipe[0]);
      if (err) {
        CRANE_ERROR("Failed to open pipe_handle for '{}': {}", script,
                    uv_strerror(err));
        (void)send_group_signal(SIGKILL);
        reap_direct_bounded();
        close(stdout_pipe[0]);
        if (!pipe_handle->closing()) pipe_handle->close();
        loop->run();
        return launcher_error();
      }

      auto timeout_timer = loop->resource<uvw::timer_handle>();
      auto poll_timer = loop->resource<uvw::timer_handle>();

      auto stop_loop = [&]() {
        if (loop_stopping) return;
        loop_stopping = true;
        if (!pipe_handle->closing()) pipe_handle->close();
        if (!timeout_timer->closing()) timeout_timer->close();
        if (!poll_timer->closing()) poll_timer->close();
      };

      // Proceed once both child_exited and pipe_ended are observed.
      auto try_finish = [&]() {
        if (!child_exited || !pipe_ended) return;
        stop_loop();
        if (has_error) return;

        int child_exec_errno = 0;
        if (exec_err_pipe[0] >= 0) {
          ssize_t n = 0;
          do {
            n = read(exec_err_pipe[0], &child_exec_errno,
                     sizeof(child_exec_errno));
          } while (n == -1 && errno == EINTR);
          const int rd_err = errno;
          close(exec_err_pipe[0]);
          exec_err_pipe[0] = -1;
          if (n == static_cast<ssize_t>(sizeof(child_exec_errno)) &&
              child_exec_errno != 0) {
            CRANE_ERROR("Failed to execute script '{}': {}", script,
                        strerror(child_exec_errno));
            result = launcher_error();
            return;
          }
          if ((n > 0 && n < static_cast<ssize_t>(sizeof(child_exec_errno))) ||
              (n == -1 && rd_err != EAGAIN && rd_err != EWOULDBLOCK)) {
            CRANE_ERROR("Failed to read exec status for script '{}': {}",
                        script, n == -1 ? strerror(rd_err) : "short read");
            result = launcher_error();
            return;
          }
        }

        // Decode the raw waitpid() status using standard POSIX macros.
        int exit_code = 0;
        int signal_num = 0;
        if (WIFEXITED(exit_status)) {
          exit_code = WEXITSTATUS(exit_status);
        } else if (WIFSIGNALED(exit_status)) {
          signal_num = WTERMSIG(exit_status);
        } else {
          exit_code = exit_status;
        }

        if (child_timed_out) {
          CRANE_TRACE("Script '{}' timed out (exit_code={}, signal={}).",
                      script, exit_code, signal_num);
          result = std::unexpected(
              RunPrologEpilogStatus{.exit_code = exit_code,
                                    .signal_num = signal_num,
                                    .kind = PrologEpilogFailureKind::kTimedOut,
                                    .failed_script = script});
        } else if (signal_num != 0) {
          CRANE_TRACE("Script '{}' terminated by signal {}, output: {}.",
                      script, signal_num, script_output);
          result = std::unexpected(
              RunPrologEpilogStatus{.signal_num = signal_num,
                                    .kind = PrologEpilogFailureKind::kSignaled,
                                    .failed_script = script});
        } else if (exit_code != 0) {
          CRANE_TRACE("Script '{}' failed (exit_code={}), output: {}.", script,
                      exit_code, script_output);
          result = std::unexpected(RunPrologEpilogStatus{
              .exit_code = exit_code,
              .kind = PrologEpilogFailureKind::kNonZeroExit,
              .failed_script = script});
        } else if (pipe_timed_out &&
                   !args.decide_from_reaped_status_on_pipe_timeout) {
          CRANE_TRACE("Script '{}' output pipe timed out after exit 0.",
                      script);
          result = std::unexpected(
              RunPrologEpilogStatus{.kind = PrologEpilogFailureKind::kTimedOut,
                                    .failed_script = script});
        } else {
          output += script_output;
          script_succeeded = true;
        }
      };

      auto poll_child_exit = [&]() {
        if (child_exited) return;
        if (!exclusive_reap_owner && watch_handle) {
          bool detached = false;
          if (watch_handle->TryTakeStatus(&exit_status, &detached)) {
            child_exited = true;
            return;
          }
          if (!detached) return;
          exclusive_reap_owner = true;
        }
        int rc = 0;
        do {
          rc = waitpid(pid, &exit_status, WNOHANG);
        } while (rc == -1 && errno == EINTR);
        if (rc == pid) {
          child_exited = true;
          if (watch_handle) watch_handle->MarkReapedDirectly();
        } else if (rc == -1) {
          const int err = errno;
          if (err == ECHILD) {
            child_exited = true;
            exclusive_reap_owner = false;
            if (watch_handle) watch_handle->MarkReapedDirectly();
          }
          CRANE_ERROR("waitpid failed for script '{}' pid={}: {}", script, pid,
                      strerror(err));
          has_error = true;
          result = launcher_error();
        }
      };

      auto advance_state = [&]() {
        if (loop_stopping) return;
        const auto now = steady_clock::now();
        if (!child_exited) {
          poll_child_exit();
          if (has_error) {
            (void)send_group_signal(SIGKILL);
            stop_loop();
            return;
          }
        }
        if (!child_exited && !kill_initiated && now >= script_deadline) {
          CRANE_TRACE("Script '{}' timed out; killing process group {}.",
                      script, pid);
          child_timed_out = true;
          kill_initiated = true;
          (void)send_group_signal(SIGKILL);
          reap_deadline_started = true;
          reap_deadline = now + milliseconds(2000);
        }
        if (child_exited && !pipe_ended && !pipe_grace_started) {
          pipe_grace_started = true;
          pipe_grace_deadline =
              args.decide_from_reaped_status_on_pipe_timeout
                  ? now + milliseconds(100)
                  : std::max(script_deadline, now + milliseconds(100));
        }
        if (pipe_grace_started && !pipe_ended && now >= pipe_grace_deadline) {
          CRANE_WARN(
              "Script '{}' exited while output pipe remained open past flush "
              "grace; closing pipe.",
              script);
          if (!pipe_handle->closing()) pipe_handle->close();
          pipe_ended = true;
          pipe_timed_out = true;
        }
        if (child_exited && pipe_ended) {
          try_finish();
          return;
        }
        if (reap_deadline_started && now >= reap_deadline) {
          if (!pipe_ended) {
            if (!pipe_handle->closing()) pipe_handle->close();
            pipe_ended = true;
          }
          poll_child_exit();
          if (child_exited) {
            try_finish();
            return;
          }
          CRANE_ERROR(
              "Script '{}' pid={} did not finish within bounded reap wait.",
              script, pid);
          result = std::unexpected(RunPrologEpilogStatus{
              .exit_code = child_timed_out ? 0 : 1,
              .kind = child_timed_out ? PrologEpilogFailureKind::kTimedOut
                                      : PrologEpilogFailureKind::kLauncherError,
              .failed_script = script});
          stop_loop();
        }
      };

      // -----------------------------------------------------------------------
      // Pipe: data event
      // Append incoming bytes to script_output, honouring the caller-supplied
      // size cap.  Excess bytes are silently discarded to bound memory use.
      // -----------------------------------------------------------------------
      pipe_handle->on<uvw::data_event>([&](const uvw::data_event& event,
                                           uvw::pipe_handle&) {
        if (event.length > 0) {
          const size_t remain = args.output_size > script_output.size()
                                    ? args.output_size - script_output.size()
                                    : 0;
          if (remain > 0)
            script_output.append(event.data.get(),
                                 std::min<size_t>(event.length, remain));
        }
      });

      // -----------------------------------------------------------------------
      // Pipe: end event (EOF)
      // The kernel delivers this only after the child has closed its write end
      // (i.e., after it has exited or explicitly closed stdout/stderr).
      // All data_event callbacks for this pipe have already been delivered by
      // the time end_event fires, so script_output is complete here.
      // -----------------------------------------------------------------------
      pipe_handle->on<uvw::end_event>(
          [&](const uvw::end_event&, uvw::pipe_handle& h) {
            if (!h.closing()) h.close();
            pipe_ended = true;
            advance_state();
          });

      // -----------------------------------------------------------------------
      // Pipe: error event
      // Any I/O error on the read end is treated as a fatal failure.
      // All handles are closed so the event loop terminates promptly.
      // -----------------------------------------------------------------------
      pipe_handle->on<uvw::error_event>(
          [&](uvw::error_event& e, uvw::pipe_handle&) {
            CRANE_WARN("Pipe error for script '{}'({}): {}.", script, pid,
                       e.what());
            has_error = true;
            (void)send_group_signal(SIGKILL);
            reap_direct_bounded();
            result = launcher_error();
            stop_loop();  // also closes timeout_timer and poll_timer
          });

      pipe_handle->read();

      timeout_timer->on<uvw::timer_event>(
          [&](const uvw::timer_event&, uvw::timer_handle& h) {
            if (!h.closing()) h.close();
            advance_state();
          });

      poll_timer->on<uvw::timer_event>(
          [&](const uvw::timer_event&, uvw::timer_handle&) {
            advance_state();
          });

      const auto now = steady_clock::now();
      const auto remaining =
          now < script_deadline
              ? duration_cast<milliseconds>(script_deadline - now) +
                    milliseconds(1)
              : milliseconds(0);
      timeout_timer->start(remaining, milliseconds(0));
      poll_timer->start(milliseconds(20), milliseconds(20));

      // Block until all handles have been closed (i.e., stop_loop() was called
      // or every handle reached its natural end state).
      loop->run();
    }

    if (!script_succeeded) return result;
  }

  return output;
}

void ApplyPrologOutputToEnvAndStdout(
    const std::string& output,
    std::unordered_map<std::string, std::string>* env_map, int job_stdout_fd) {
  static const LazyRE2 export_re = {
      R"(^export\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$)"};
  static const LazyRE2 unset_re = {R"(^unset\s+([A-Za-z_][A-Za-z0-9_]*)\s*$)"};
  static const LazyRE2 print_re = {R"(^print\s+(.*)$)"};

  for (std::string_view line : absl::StrSplit(output, '\n')) {
    std::string name, value, to_print;
    if (RE2::FullMatch(line, *export_re, &name, &value)) {
      (*env_map)[name] = value;
    } else if (RE2::FullMatch(line, *unset_re, &name)) {
      env_map->erase(name);
    } else if (RE2::FullMatch(line, *print_re, &to_print)) {
      write(job_stdout_fd, to_print.data(), to_print.size());
      write(job_stdout_fd, "\n", 1);
    }
  }
}

}  // namespace util::os
