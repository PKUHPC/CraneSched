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
#include <future>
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
struct RunPrologEpilogArgs {
  std::vector<std::string> scripts;
  std::unordered_map<std::string, std::string> envs;
  uint32_t timeout_sec{60};
  uid_t run_uid;
  gid_t run_gid;
  uint64_t output_size;
  using ForkAndWatchFn =
      std::function<std::optional<std::pair<pid_t, std::future<int>>>(
          std::function<pid_t()> do_fork)>;
  ForkAndWatchFn fork_and_watch_fn;
};

struct RunPrologEpilogStatus {
  int exit_code;
  int signal_num;
};

class ChildExitWatcher {
 public:
  std::future<int> Watch(pid_t pid) {
    auto& p = waiters_[pid];
    return p.get_future();
  }

  bool TryDeliver(pid_t pid, int status) {
    if (auto it = waiters_.find(pid); it != waiters_.end()) {
      it->second.set_value(status);
      waiters_.erase(it);
      return true;
    }
    return false;
  }

  bool Cancel(pid_t pid) { return waiters_.erase(pid) > 0; }

 private:
  absl::flat_hash_map<pid_t, std::promise<int>> waiters_;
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
