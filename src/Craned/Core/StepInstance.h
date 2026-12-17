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

  struct PendingTerminalStatus {
    crane::grpc::JobStatus final_status;
    uint32_t exit_code;
    std::string reason;
    google::protobuf::Timestamp timestamp;
    bool node_launch_fault{false};
    std::string node_drain_reason;
  };

  struct DaemonJobCleanupCtx {
    crane::grpc::ResourceInNodeV3 resource;
    EnvMap epilog_env;
    std::unique_ptr<CgroupInterface> job_cgroup;
  };

  job_id_t job_id;
  step_id_t step_id;

  pid_t supv_pid;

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

  crane::ManualSpan wait_execute_span;

  std::shared_ptr<SupervisorStub> supervisor_stub{nullptr};

  // job_id/step_id/system group
  std::unique_ptr<CgroupInterface> crane_cgroup{nullptr};

  // Cgroup str for this step's system cgroup (w/o "crane/" prefix).
  // e.g. "job_1/step_0/system" (v1) or "overflow/job_1/step_0/system" (v2).
  std::string cg_str;

  // Job's cgroup path info (for constructing child paths and cpuset migration).
  Common::CgroupPathInfo job_path_info;

  std::optional<DaemonJobCleanupCtx> daemon_job_cleanup;

  explicit StepInstance(const crane::grpc::StepToD& step_to_d);
  // For step recovery
  explicit StepInstance(const crane::grpc::StepToD& step_to_d, pid_t supv_pid,
                        StepStatus status,
                        std::shared_ptr<SupervisorStub> supervisor_stub,
                        bool termination_started = false);
  ~StepInstance() = default;
  void CleanUp(bool async = true);

  [[nodiscard]] bool IsDaemonStep() const noexcept {
    return step_to_d.step_type() == crane::grpc::StepType::DAEMON;
  }

  [[nodiscard]] bool IsContainer() const noexcept {
    return step_to_d.has_container_meta();
  }

  [[nodiscard]] StepStatus Status() const noexcept { return status_; }

  // Status reported to Ctld during reconnect reconciliation. Preserves a
  // recovered terminal outcome (e.g. Failed) so Ctld records it before
  // starting cleanup, while ordinary Completing steps still report Completing.
  [[nodiscard]] StepStatus SyncStatus() const noexcept {
    if (recovered_terminal_ && terminal_status_.has_value()) {
      return terminal_status_->final_status;
    }
    return status_;
  }

  [[nodiscard]] bool IsInitializing() const noexcept { return initializing_; }

  [[nodiscard]] bool IsConfiguring() const noexcept {
    return !initializing_ && status_ == StepStatus::Configuring;
  }

  [[nodiscard]] bool IsCompletingOrCleaning() const noexcept {
    return !initializing_ && status_ == StepStatus::Completing;
  }

  [[nodiscard]] bool IsCleaning() const noexcept { return cleaning_; }

  [[nodiscard]] bool HasSupervisor() const noexcept { return supv_pid > 0; }

  [[nodiscard]] bool IsFreeRequested() const noexcept {
    return free_requested_;
  }

  [[nodiscard]] std::optional<crane::grpc::TerminateSource> CancelSource()
      const noexcept {
    return cancel_source_;
  }

  [[nodiscard]] bool HasNonNormalCancel() const noexcept {
    return cancel_source_.has_value() &&
           *cancel_source_ != crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;
  }

  [[nodiscard]] bool HasStopIntent() const noexcept {
    return free_requested_ || cancel_source_.has_value();
  }

  [[nodiscard]] bool IsSilentCleanup() const noexcept {
    return silent_cleanup_;
  }

  [[nodiscard]] bool IsTerminationStarted() const noexcept {
    return termination_started_;
  }

  [[nodiscard]] bool CanExecute() const noexcept {
    return !initializing_ && status_ == StepStatus::Starting &&
           !HasStopIntent();
  }

  [[nodiscard]] bool HasAuthoritativeTerminal() const noexcept {
    return terminal_authoritative_;
  }

  [[nodiscard]] const std::optional<PendingTerminalStatus>& TerminalStatus()
      const noexcept {
    return terminal_status_;
  }

  [[nodiscard]] bool HasTerminalStatus() const noexcept {
    return terminal_status_.has_value();
  }

  void CompleteInitialization();
  bool ApplyStatusUpdate(StepStatus new_status);
  void RequestFree() noexcept { free_requested_ = true; }
  void RequestCancel(crane::grpc::TerminateSource source);
  void MarkTerminationStarted() noexcept { termination_started_ = true; }
  void MarkSilentCleanup() noexcept { silent_cleanup_ = true; }
  void BeginCleaning() noexcept {
    if (!initializing_) {
      cleaning_ = true;
      status_ = StepStatus::Completing;
    }
  }
  void RecordTerminalStatus(PendingTerminalStatus terminal);
  void RecordFallbackTerminalStatus(PendingTerminalStatus terminal);
  [[nodiscard]] std::optional<PendingTerminalStatus>
  ResolveFinalTerminalStatus() const {
    return silent_cleanup_ ? std::nullopt : terminal_status_;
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

  CraneErrCode SpawnSupervisor(const EnvMap& job_env_map,
                               absl::Mutex& publish_mtx,
                               std::mutex& fork_reap_mu,
                               ChildExitWatcher& exit_watcher,
                               std::optional<int>* early_exit_status = nullptr);

  void ExecuteStepAsync();

  // Not implemented yet.
  CraneExpected<void> TerminateStep(
      crane::grpc::TerminateSource terminate_source);

 private:
  StepStatus status_{StepStatus::Configuring};
  bool initializing_{true};
  bool cleaning_{false};
  bool free_requested_{false};
  std::optional<crane::grpc::TerminateSource> cancel_source_;
  bool silent_cleanup_{false};
  bool termination_started_{false};
  std::optional<PendingTerminalStatus> terminal_status_;
  bool terminal_authoritative_{false};
  bool recovered_terminal_{false};
};
}  // namespace Craned
