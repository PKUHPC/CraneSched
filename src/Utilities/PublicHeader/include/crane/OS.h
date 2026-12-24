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

#pragma once

#include <absl/time/time.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <expected>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crane/Logger.h"

struct SystemRelInfo {
  std::string name;
  std::string release;
  std::string version;
};

struct NodeSpecInfo {
  std::string name;
  int64_t cpu;
  double memory_gb;
};

// prolog or epilog
enum class PrologEpilogFailureKind {
  kNone = 0,
  kNonZeroExit,
  kTimedOut,
  kSignaled,
  kLauncherError,
};

struct RunPrologEpilogStatus {
  int exit_code{0};
  int signal_num{0};
  PrologEpilogFailureKind kind{PrologEpilogFailureKind::kNone};
  std::string failed_script;
};

class ChildExitWatcher {
 public:
  enum class State { kWatching, kDelivered, kDetached, kReapedDirectly };

  struct WatchSlot {
    std::mutex mu;
    pid_t pid{-1};
    State state{State::kWatching};
    int status{0};

    bool TryTakeStatus(int* status_out, bool* detached_out) noexcept {
      std::lock_guard<std::mutex> lock(mu);
      if (state == State::kDelivered) {
        if (status_out) *status_out = status;
        if (detached_out) *detached_out = false;
        return true;
      }
      if (detached_out) *detached_out = (state == State::kDetached);
      return false;
    }

    void MarkReapedDirectly() noexcept {
      std::lock_guard<std::mutex> lock(mu);
      state = State::kReapedDirectly;
    }
  };

  using WatchHandle = std::shared_ptr<WatchSlot>;

  WatchHandle PrepareWatch() {
    auto slot = std::make_shared<WatchSlot>();
    waiters_.reserve(waiters_.size() + 1);
    return slot;
  }

  void AttachPrepared(pid_t pid, const WatchHandle& handle) {
    if (!handle) return;
    handle->pid = pid;
    waiters_.insert_or_assign(pid, handle);
  }

  WatchHandle Watch(pid_t pid) {
    auto h = PrepareWatch();
    AttachPrepared(pid, h);
    return h;
  }

  bool TryDeliver(pid_t pid, int status) noexcept {
    auto it = waiters_.find(pid);
    if (it == waiters_.end()) return false;
    auto slot = std::move(it->second);
    waiters_.erase(it);
    std::lock_guard<std::mutex> lock(slot->mu);
    slot->status = status;
    slot->state = State::kDelivered;
    return true;
  }

  void DetachAll() noexcept {
    for (auto& [pid, slot] : waiters_) {
      std::lock_guard<std::mutex> lock(slot->mu);
      if (slot->state == State::kWatching) slot->state = State::kDetached;
    }
    waiters_.clear();
  }

  bool Cancel(const WatchHandle& handle) noexcept {
    if (!handle) return false;
    auto it = waiters_.find(handle->pid);
    if (it == waiters_.end() || it->second != handle) return false;
    waiters_.erase(it);
    return true;
  }

  bool SignalWatched(const WatchHandle& handle, bool reaper_active, int sig,
                     bool process_group) const noexcept;

 private:
  bool IsOwnedUnreaped_(const WatchHandle& handle,
                        bool reaper_active) const noexcept;
  absl::flat_hash_map<pid_t, WatchHandle> waiters_;
};

struct RunPrologEpilogArgs {
  std::vector<std::string> scripts;
  std::unordered_map<std::string, std::string> envs;
  uint32_t timeout_sec{60};
  uid_t run_uid;
  gid_t run_gid;
  uint64_t output_size;
  struct ForkAndWatchResult {
    pid_t pid{-1};
    ChildExitWatcher::WatchHandle watch_handle;
  };
  std::function<std::optional<ForkAndWatchResult>(std::function<pid_t()>)>
      fork_and_watch_fn;
  std::function<bool(const ChildExitWatcher::WatchHandle&, int, bool)>
      signal_watched_child_fn;
  bool decide_from_reaped_status_on_pipe_timeout{false};
};

namespace util::os {

// Check a Linux signal number and Crane's lead time for job signals.
std::expected<void, std::string> ValidateJobSignal(int32_t signal_number,
                                                   uint32_t lead_time_seconds);

// Check Crane's container identity restrictions. The first host GID is the
// effective GID. These checks do not query NSS or validate SubID mappings.
std::expected<void, std::string> ValidateContainerIdentity(
    uint32_t host_uid, std::span<const uint32_t> host_gids, bool userns,
    uint32_t container_uid, uint32_t container_gid);

// Query and authorize the ordered execution groups for a host UID. Call before
// fork: lookup may invoke NSS. The result keeps the effective GID first.
std::expected<std::vector<gid_t>, std::string> ResolveGroups(
    uid_t uid, const std::vector<uint32_t>& requested);

// Require the effective GID to be authorized, intersect supplementary groups,
// and preserve request order while removing duplicates.
std::expected<std::vector<gid_t>, std::string> ReconcileGroups(
    const std::vector<uint32_t>& requested, const std::vector<gid_t>& actual);

bool GetNodeInfo(NodeSpecInfo* info);

std::expected<std::vector<NumaNodeInfo>, std::string> GetNumaTopology(
    const std::filesystem::path& node_sysfs_path = "/sys/devices/system/node");

bool DeleteFile(std::string const& p);

bool DeleteFolders(std::string const& p);

bool CreateFile(std::string const& p);

bool CreateFolders(std::string const& p);

// Create or repair a service-owned directory, including existing permissions.
// Ancestors must be trusted; the final component must not be a symlink.
std::expected<void, std::error_code> EnsureServiceDirectory(
    const std::filesystem::path& path, mode_t permissions);

// Open a directory relative to parent_fd and verify st_uid == geteuid() (and
// (st_mode & 0077) == 0 when require_private_mode is true; owner bits are not
// constrained to exact 0700). Ancestors of multi-component paths must be
// trusted; trailing slashes are stripped and O_NOFOLLOW constrains the final
// component. Caller owns the returned fd.
std::expected<int, std::error_code> OpenServiceDirectoryFd(
    int parent_fd, const char* path, bool require_private_mode = true);

// Atomically publish a 0600 regular file inside an already-verified directory
// fd via openat(O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC) + fchmod + renameat.
// file_name must be a single path component; dir_path is used only for
// diagnostics.
std::expected<void, std::string> WritePrivateFileAt(
    int dir_fd, const std::filesystem::path& dir_path, const char* file_name,
    std::string_view content);

// Read a regular file inside an already-verified directory fd without blocking
// on non-regular entries or following symlinks, verifying st_uid == geteuid(),
// (st_mode & 0077) == 0 (owner bits are not constrained to exact 0600), and
// maximum byte size. Returns std::nullopt when the entry does not exist.
// file_name must be a single path component; dir_path is used only for
// diagnostics.
std::expected<std::optional<std::string>, std::string> ReadPrivateFileAt(
    int dir_fd, const std::filesystem::path& dir_path, const char* file_name,
    size_t max_bytes);

bool CreateFoldersForFile(std::string const& p);

bool CreateFoldersForFileEx(const std::filesystem::path& file_path, uid_t owner,
                            gid_t group, mode_t permissions = 0755);

bool SetFdNonBlocking(int fd);

// Close file descriptors within [fd_begin, fd_end)
void CloseFdRange(int fd_begin, int fd_end);

// Close file descriptors from fd_begin to the max fd.
// This may be slow if fd_max is too large.
void CloseFdFrom(int fd_begin);

// Close file descriptors from fd_begin to the max fd except for `skip_fds`.
// Returns false if /proc/self/fd cannot be read.
bool CloseFdFromExcept(int fd_begin, const std::set<int>& skip_fds);

// Set close-on-exec flag on [fd_begin, fd_end).
void SetCloseOnExecOnFdRange(int fd_begin, int fd_end);

// Set close-on-exec flag from fd_begin to the max fd.
// This may be slow if fd_max is too large.
void SetCloseOnExecFromFd(int fd_begin);

bool SetMaxFileDescriptorNumber(uint64_t num);

bool GetSystemReleaseInfo(SystemRelInfo* info);

std::optional<std::pair<uint32_t, uint32_t>> ParseKernelReleaseMajorMinor(
    std::string_view release);

bool CheckProxyEnvironmentVariable();

bool CheckUserHasPermission(uid_t uid, gid_t gid,
                            std::filesystem::path const& p);

absl::Time GetSystemBootTime();

CraneExpected<std::string> GetHostname();

bool IsAbsolutePath(const std::string& path);

void KillPg(pid_t pid);

std::expected<std::string, RunPrologEpilogStatus> RunPrologOrEpiLog(
    const RunPrologEpilogArgs& args);

void ApplyPrologOutputToEnvAndStdout(
    const std::string& output,
    std::unordered_map<std::string, std::string>* env_map, int job_stdout_fd);

}  // namespace util::os
