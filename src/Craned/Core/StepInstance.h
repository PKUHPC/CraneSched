/**
 * Copyright (c) 2025 Peking University and Peking University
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

#include "CranedPublicDefs.h"
// Precompiled header comes first.

#include "SupervisorStub.h"
#include "crane/Tracing.h"

namespace Craned {

struct StepInstance {
  enum class PrepareFailureKind {
    kNone,
    kInvalidContainerIdentity,
    kGroupResolutionFailed,
    kCgroupError,
  };

  enum class SpawnFailureKind {
    kNone,
    kMissingNodeEndpoint,
    kInvalidCniGres,
    kPipeFailed,
    kForkFailed,
    kInitSendFailed,
    kSupervisorNotReady,
  };

  job_id_t job_id;
  step_id_t step_id;

  std::atomic<pid_t> supv_pid{0};
  mutable std::mutex supv_watch_mtx;
  ChildExitWatcher::WatchHandle supv_watch_handle;

  void SetSupvWatchHandle(ChildExitWatcher::WatchHandle handle) {
    std::lock_guard<std::mutex> lk(supv_watch_mtx);
    supv_watch_handle = std::move(handle);
  }
  ChildExitWatcher::WatchHandle GetSupvWatchHandle() const {
    std::lock_guard<std::mutex> lk(supv_watch_mtx);
    return supv_watch_handle;
  }

  crane::grpc::StepToD step_to_d;
  // Keep the submitted and node-authorized group lists separate. The
  // submitted list is used for diagnostics; only resolved_gids is forwarded
  // to the supervisor and execution paths.
  std::vector<uint32_t> requested_gids;
  std::vector<gid_t> resolved_gids;
  gid_t primary_gid{0};
  std::string prepare_error_reason;
  PrepareFailureKind prepare_failure_kind{PrepareFailureKind::kNone};
  SpawnFailureKind spawn_failure_kind{SpawnFailureKind::kNone};
  std::string
      traceparent;  // W3C traceparent from JobToD for distributed tracing

  std::atomic_bool err_before_supv_start{false};
  bool launch_in_progress{false};
  bool terminal_cleaning{false};
  std::optional<crane::grpc::TerminateSource> pending_terminate_source;
  std::optional<int64_t> pending_time_limit_seconds;
  std::optional<int64_t> pending_deadline_time;
  // Stored when Completing is received from Daemon supervisor, or when a
  // non-Daemon terminal status arrives while launch_in_progress is still true.
  struct PendingTerminalStatus {
    crane::grpc::JobStatus final_status;
    uint32_t exit_code;
    std::string reason;
    google::protobuf::Timestamp timestamp;
    bool mpi_failure{false};
    bool node_launch_fault{false};
    std::string node_drain_reason;
  };
  std::optional<PendingTerminalStatus> pending_terminal_status;
  std::optional<PendingTerminalStatus> deferred_terminal_status;

  // When true, status changes from this step are NOT forwarded to CraneCtld.
  // Used for invalid steps (not tracked by CraneCtld) that need local cleanup.
  std::atomic_bool silent_cleanup{false};
  std::chrono::steady_clock::time_point silent_cleanup_started_at{};

  std::atomic<StepStatus> status{StepStatus::Invalid};
  std::shared_ptr<SupervisorStub> supervisor_stub{nullptr};

  // job_id/step_id/system group
  std::unique_ptr<CgroupInterface> crane_cgroup{nullptr};

  // Cgroup str for this step's system cgroup (w/o "crane/" prefix).
  // e.g. "job_1/step_0/system" (v1) or "overflow/job_1/step_0/system" (v2).
  std::string cg_str;

  // Job's cgroup path info (for constructing child paths and cpuset migration).
  Common::CgroupPathInfo job_path_info;

  struct DaemonJobCleanupCtx {
    crane::grpc::ResourceInNodeV3 resource;
    EnvMap epilog_env;
    std::unique_ptr<CgroupInterface> job_cgroup;
    bool cpu_pool_claimed{false};
  };
  std::optional<DaemonJobCleanupCtx> daemon_job_cleanup;

  explicit StepInstance(const crane::grpc::StepToD& step_to_d);
  // For step recovery
  explicit StepInstance(const crane::grpc::StepToD& step_to_d, pid_t supv_pid,
                        StepStatus status,
                        std::shared_ptr<SupervisorStub> supervisor_stub);
  ~StepInstance() = default;
  void CleanUp(bool async = true);

  [[nodiscard]] bool IsDaemonStep() const noexcept {
    return step_to_d.step_type() == crane::grpc::StepType::DAEMON;
  }

  [[nodiscard]] bool IsContainer() const noexcept {
    return step_to_d.has_container_meta();
  }

  [[nodiscard]] bool IsRunning() const noexcept {
    return status == StepStatus::Running;
  }

  [[nodiscard]] std::string StepIdString() const noexcept {
    return std::format("{}.{}", job_id, step_id);
  }

  CraneErrCode Prepare(const Common::CgroupPathInfo& job_path_info);

  const std::string& PrepareErrorReason() const noexcept {
    return prepare_error_reason;
  }

  PrepareFailureKind PrepareFailure() const noexcept {
    return prepare_failure_kind;
  }

  SpawnFailureKind SpawnFailure() const noexcept { return spawn_failure_kind; }

  using ForkAndWatchFn =
      std::function<std::optional<RunPrologEpilogArgs::ForkAndWatchResult>(
          std::function<pid_t()>)>;
  using SignalWatchedFn =
      std::function<bool(const ChildExitWatcher::WatchHandle&, int, bool)>;

  CraneErrCode SpawnSupervisor(const EnvMap& job_env_map,
                               bool initially_suspended = false,
                               const ForkAndWatchFn& fork_and_watch_fn = {},
                               const SignalWatchedFn& signal_watched_fn = {});

  void GotNewStatus(const StepStatus& new_status);
};
}  // namespace Craned
