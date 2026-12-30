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

#include "CranedPublicDefs.h"
// Precompiled header comes first.

#include <protos/Supervisor.grpc.pb.h>

namespace Craned {

struct ExecuteStepRpcResult {
  CraneErrCode code{CraneErrCode::SUCCESS};
  grpc::StatusCode grpc_status{grpc::StatusCode::OK};
  std::string error_message;

  [[nodiscard]] bool Ok() const {
    return code == CraneErrCode::SUCCESS && grpc_status == grpc::StatusCode::OK;
  }
};

class SupervisorStub {
 public:
  SupervisorStub(job_id_t job_id, step_id_t step_id);
  SupervisorStub(const std::string& endpoint);
  struct SupervisorRecoverInfo {
    pid_t pid;
    StepStatus status;
    std::shared_ptr<SupervisorStub> supervisor_stub;
  };
  /**
   * @brief Query all existing supervisor for steps they hold.
   * @return job_id and pid from supervisors. Error when socket file
   * scanning fails, supervisors are unreachable, or step status queries fail
   * with specific error codes.
   */
  [[nodiscard]] static CraneExpected<absl::flat_hash_map<
      std::pair<job_id_t, step_id_t>, SupervisorRecoverInfo>>
  InitAndGetRecoveredMap();
  struct DetailedStatus {
    job_id_t job_id{0};
    step_id_t step_id{0};
    pid_t pid{0};
    StepStatus status{StepStatus::Invalid};
  };

  CraneErrCode ExecuteStep();
  ExecuteStepRpcResult ExecuteStepWithStatus();
  CraneExpected<EnvMap> QueryStepEnv();
  CraneExpected<DetailedStatus> CheckStatus();

  CraneErrCode TerminateStep(crane::grpc::TerminateSource terminate_source);
  CraneErrCode ChangeStepTimeConstraint(
      std::optional<int64_t> time_limit_seconds,
      std::optional<int64_t> deadline_time,
      std::optional<std::chrono::system_clock::time_point> deadline =
          std::nullopt,
      std::optional<int64_t> time_limit_remaining_ms = std::nullopt,
      std::optional<int64_t> deadline_remaining_ms = std::nullopt);
  CraneErrCode SetStepSuspended(
      bool suspended,
      std::optional<std::chrono::system_clock::time_point> deadline =
          std::nullopt);
  CraneErrCode MigrateSshProcToCg(pid_t pid);
  CraneErrCode ShutdownSupervisor();
  CraneErrCode ReceiveMpiEndpoints(
      const crane::grpc::mpi::ReceiveMpiEndpointsRequest& request);

 private:
  void InitChannelAndStub_(const std::string& endpoint);
  std::shared_ptr<grpc::Channel> m_channel_;

  std::unique_ptr<crane::grpc::supervisor::Supervisor::Stub> m_stub_;
};
}  // namespace Craned
