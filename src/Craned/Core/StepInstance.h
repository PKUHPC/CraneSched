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
  enum class Phase : uint8_t {
    Initializing,
    Configuring,
    Starting,
    Running,
    Completing,
    Cleaning,
  };

  struct PendingTerminalStatus {
    crane::grpc::JobStatus final_status;
    uint32_t exit_code;
    std::string reason;
    google::protobuf::Timestamp timestamp;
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

  [[nodiscard]] Phase CurrentPhase() const noexcept { return phase_; }

  [[nodiscard]] StepStatus Status() const noexcept {
    switch (phase_) {
    case Phase::Initializing:
      return init_reported_status_.value_or(StepStatus::Configuring);
    case Phase::Configuring:
      return StepStatus::Configuring;
    case Phase::Starting:
      return StepStatus::Starting;
    case Phase::Running:
      return StepStatus::Running;
    case Phase::Completing:
    case Phase::Cleaning:
      return StepStatus::Completing;
    }
    std::unreachable();
  }

  // Status reported to Ctld during reconnect reconciliation. Preserves a
  // recovered terminal outcome (e.g. Failed) so Ctld records it before
  // starting cleanup, while ordinary Completing steps still report Completing.
  [[nodiscard]] StepStatus SyncStatus() const noexcept {
    if (IsCompletingOrCleaning() && recovered_terminal_fallback_.has_value()) {
      if (const auto& terminal = TerminalStatus(); terminal.has_value()) {
        return terminal->final_status;
      }
    }
    return Status();
  }

  [[nodiscard]] bool IsInitializing() const noexcept {
    return phase_ == Phase::Initializing;
  }

  [[nodiscard]] bool IsConfiguring() const noexcept {
    return phase_ == Phase::Configuring;
  }

  [[nodiscard]] bool IsCompletingOrCleaning() const noexcept {
    return phase_ == Phase::Completing || phase_ == Phase::Cleaning;
  }

  [[nodiscard]] bool IsCleaning() const noexcept {
    return phase_ == Phase::Cleaning;
  }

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
    return phase_ == Phase::Starting && !HasStopIntent();
  }

  [[nodiscard]] const std::optional<PendingTerminalStatus>& PendingTerminal()
      const noexcept {
    return pending_terminal_status_;
  }

  [[nodiscard]] const std::optional<PendingTerminalStatus>& TerminalStatus()
      const noexcept {
    if (pending_terminal_status_.has_value()) return pending_terminal_status_;
    if (recovered_terminal_fallback_.has_value()) {
      return recovered_terminal_fallback_;
    }
    return fallback_terminal_status_;
  }

  [[nodiscard]] bool HasTerminalStatus() const noexcept {
    return TerminalStatus().has_value();
  }

  [[nodiscard]] bool HasDaemonJobCleanup() const noexcept {
    return daemon_job_cleanup_.has_value();
  }

  void CompleteInitialization();
  bool ApplyStatusUpdate(StepStatus new_status);
  bool TryBeginExecute();
  void RequestFree();
  void RequestCancel(crane::grpc::TerminateSource source);
  void MarkTerminationStarted();
  void MarkSilentCleanup();
  void RecordTerminalStatus(PendingTerminalStatus terminal);
  void RecordFallbackTerminalStatus(PendingTerminalStatus terminal);
  void RecordDaemonFailure(PendingTerminalStatus failure);
  [[nodiscard]] std::optional<PendingTerminalStatus>
  ResolveFinalTerminalStatus() const;
  void BeginCleaning();
  void SetDaemonJobCleanup(DaemonJobCleanupCtx&& ctx);
  std::optional<DaemonJobCleanupCtx> TakeDaemonJobCleanup();

  [[nodiscard]] std::string StepIdString() const noexcept {
    return std::format("{}.{}", job_id, step_id);
  }

  CraneErrCode Prepare(const Common::CgroupPathInfo& job_path_info);

  const std::string& PrepareErrorReason() const noexcept {
    return prepare_error_reason;
  }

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
  Phase phase_{Phase::Initializing};
  std::optional<StepStatus> init_reported_status_;
  bool free_requested_{false};
  std::optional<crane::grpc::TerminateSource> cancel_source_;
  bool silent_cleanup_{false};
  bool termination_started_{false};
  std::optional<PendingTerminalStatus> pending_terminal_status_;
  std::optional<PendingTerminalStatus> recovered_terminal_fallback_;
  std::optional<PendingTerminalStatus> fallback_terminal_status_;
  std::optional<PendingTerminalStatus> daemon_failure_;
  std::optional<DaemonJobCleanupCtx> daemon_job_cleanup_;
};
}  // namespace Craned
