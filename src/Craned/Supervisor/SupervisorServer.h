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

#include "SupervisorPublicDefs.h"
// Precompiled header comes first.

#include "protos/Supervisor.grpc.pb.h"
#include "protos/Supervisor.pb.h"

namespace Craned::Supervisor {
using grpc::Channel;
using grpc::Server;
using grpc::ServerContext;
using grpc::ServerReaderWriter;
using grpc::Status;

using crane::grpc::supervisor::Supervisor;
class SupervisorServiceImpl : public Supervisor::Service {
 public:
  SupervisorServiceImpl() = default;
  grpc::Status ExecuteStep(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::StepExecutionRequest* request,
      crane::grpc::supervisor::StepExecutionReply* response) override;

  grpc::Status QueryEnvMap(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::QueryStepEnvRequest* request,
      crane::grpc::supervisor::QueryStepEnvReply* response) override;

  grpc::Status CheckStatus(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::CheckStatusRequest* request,
      crane::grpc::supervisor::CheckStatusReply* response) override;

  grpc::Status ChangeStepTimeConstraint(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::ChangeStepTimeConstraintRequest* request,
      crane::grpc::supervisor::ChangeStepTimeConstraintReply* response)
      override;

  grpc::Status SetStepSuspended(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::SetStepSuspendedRequest* request,
      crane::grpc::supervisor::SetStepSuspendedReply* response) override;

  grpc::Status TerminateStep(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::TerminateStepRequest* request,
      crane::grpc::supervisor::TerminateStepReply* response) override;

  grpc::Status MigrateSshProcToCgroup(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::MigrateSshProcToCgroupRequest* request,
      crane::grpc::supervisor::MigrateSshProcToCgroupReply* response) override;

  grpc::Status ShutdownSupervisor(
      grpc::ServerContext* context,
      const crane::grpc::supervisor::ShutdownSupervisorRequest* request,
      crane::grpc::supervisor::ShutdownSupervisorReply* response) override;

  grpc::Status ReceiveMpiEndpoints(
      grpc::ServerContext* context,
      const crane::grpc::mpi::ReceiveMpiEndpointsRequest* request,
      crane::grpc::mpi::ReceiveMpiEndpointsReply* response) override;
};

class SupervisorServer {
 public:
  explicit SupervisorServer();

  void Shutdown() { m_server_->Shutdown(); }

  void Wait() { m_server_->Wait(); }

 private:
  std::unique_ptr<SupervisorServiceImpl> m_service_impl_;
  std::unique_ptr<Server> m_server_;

  friend class SupervisorServiceImpl;
};

}  // namespace Craned::Supervisor

inline std::unique_ptr<Craned::Supervisor::SupervisorServer> g_server;