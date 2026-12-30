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

#include "SupervisorServer.h"

#include "CranedClient.h"
#include "TaskManager.h"

namespace Craned::Supervisor {

grpc::Status SupervisorServiceImpl::ExecuteStep(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::StepExecutionRequest* request,
    crane::grpc::supervisor::StepExecutionReply* response) {
  CRANE_ASSERT(g_config.StepSpec.step_type() != crane::grpc::StepType::DAEMON);
  g_task_mgr->ExecuteStepAsync();
  response->set_code(CraneErrCode::SUCCESS);

  return Status::OK;
}

grpc::Status SupervisorServiceImpl::QueryEnvMap(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::QueryStepEnvRequest* request,
    crane::grpc::supervisor::QueryStepEnvReply* response) {
  response->set_ok(false);
  auto env_future = g_task_mgr->QueryStepEnvAsync();
  std::expected env_expt = env_future.get();
  if (env_expt.has_value()) {
    response->set_ok(true);
    auto* grep_env = response->mutable_env();
    for (auto& [key, value] : env_expt.value()) {
      (*grep_env)[key] = value;
    }
  }
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::CheckStatus(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::CheckStatusRequest* request,
    crane::grpc::supervisor::CheckStatusReply* response) {
  response->set_job_id(g_config.JobId);
  response->set_step_id(g_config.StepId);
  response->set_supervisor_pid(getpid());
  if (g_task_mgr->IsExiting()) {
    response->set_ok(false);
    return Status::OK;
  }
  response->set_status(g_task_mgr->GetStepStatus());
  response->set_ok(true);
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::ChangeStepTimeConstraint(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::ChangeStepTimeConstraintRequest* request,
    crane::grpc::supervisor::ChangeStepTimeConstraintReply* response) {
  std::optional<int64_t> time_limit_seconds =
      request->has_time_limit_seconds()
          ? std::optional<int64_t>(request->time_limit_seconds())
          : std::nullopt;
  std::optional<int64_t> deadline_time =
      request->has_deadline_time()
          ? std::optional<int64_t>(request->deadline_time())
          : std::nullopt;
  std::optional<int64_t> time_limit_remaining_ms =
      request->has_time_limit_remaining_ms()
          ? std::optional<int64_t>(request->time_limit_remaining_ms())
          : std::nullopt;
  std::optional<int64_t> deadline_remaining_ms =
      request->has_deadline_remaining_ms()
          ? std::optional<int64_t>(request->deadline_remaining_ms())
          : std::nullopt;

  auto ok = g_task_mgr->ChangeStepTimeConstraintAsync(
      time_limit_seconds, deadline_time, context, time_limit_remaining_ms,
      deadline_remaining_ms);
  response->set_ok(ok.get() == CraneErrCode::SUCCESS);
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::SetStepSuspended(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::SetStepSuspendedRequest* request,
    crane::grpc::supervisor::SetStepSuspendedReply* response) {
  auto fut = g_task_mgr->SetStepSuspendedAsync(request->suspended(), context);
  auto code = fut.get();
  response->set_code(code);
  if (code != CraneErrCode::SUCCESS) {
    response->set_reason(CraneErrStr(code));
  }
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::TerminateStep(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::TerminateStepRequest* request,
    crane::grpc::supervisor::TerminateStepReply* response) {
  TaskFinalizeCause cause;
  switch (request->terminate_source()) {
  case crane::grpc::TERMINATE_SOURCE_MPI_FAILURE:
    cause = TaskFinalizeCause::MPI_FAILURE;
    break;
  case crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION:
    cause = TaskFinalizeCause::NORMAL;
    break;
  case crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT:
    cause = TaskFinalizeCause::CFORED_DISCONNECTED;
    break;
  case crane::grpc::TERMINATE_SOURCE_USER_CANCEL:
  default:
    cause = TaskFinalizeCause::CANCELLED_BY_USER;
    break;
  }
  g_task_mgr->TerminateStepAsync(cause);
  response->set_ok(true);
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::ReceiveMpiEndpoints(
    grpc::ServerContext*,
    const crane::grpc::mpi::ReceiveMpiEndpointsRequest* request,
    crane::grpc::mpi::ReceiveMpiEndpointsReply* response) {
  response->set_ok(g_task_mgr->ReceiveMpiEndpoints(*request));
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::MigrateSshProcToCgroup(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::MigrateSshProcToCgroupRequest* request,
    crane::grpc::supervisor::MigrateSshProcToCgroupReply* response) {
  auto code_fut = g_task_mgr->MigrateSshProcToCgroupAsync(request->pid());
  auto code = code_fut.get();
  response->set_err_code(code);
  return Status::OK;
}

grpc::Status SupervisorServiceImpl::ShutdownSupervisor(
    grpc::ServerContext* context,
    const crane::grpc::supervisor::ShutdownSupervisorRequest* request,
    crane::grpc::supervisor::ShutdownSupervisorReply* response) {
  CRANE_INFO("Daemon step is requested to shutdown.");

  if (g_config.StepSpec.step_type() == crane::grpc::StepType::DAEMON &&
      g_config.StepSpec.has_pod_meta()) {
    // Route every daemon-pod shutdown (including during Configuring) through
    // TaskManager so any started Pod is cleaned up before CRI client teardown
    // and any in-flight initialization failure status is preserved.
    g_task_mgr->TerminatePodInDaemonStepAsync();
    return Status::OK;
  }

  // Set actively shutdown flag so that non-pod daemon steps can exit.
  g_task_mgr->SetAllowDaemonShutdown();

  // In any other case, we can shutdown directly.
  auto status = g_task_mgr->GetStepStatus();
  if (g_config.StepSpec.step_type() == crane::grpc::StepType::DAEMON &&
      status == StepStatus::Completing) {
    auto final_status = g_task_mgr->GetFinalTerminationStatus();
    g_task_mgr->ShutdownSupervisorAsync(
        final_status.final_status_on_termination, final_status.max_exit_code,
        final_status.final_reason_on_termination);
  } else if (g_config.StepSpec.step_type() == crane::grpc::StepType::DAEMON &&
             IsFinishedStepStatus(status)) {
    g_task_mgr->ShutdownSupervisorAsync(status);
  } else {
    // Shutdown with default completed status.
    g_task_mgr->ShutdownSupervisorAsync();
  }
  return Status::OK;
}

SupervisorServer::SupervisorServer() {
  m_service_impl_ = std::make_unique<SupervisorServiceImpl>();

  auto unix_socket_path =
      fmt::format("unix://{}", g_config.SupervisorUnixSockPath);
  grpc::ServerBuilder builder;
  ServerBuilderAddUnixInsecureListeningPort(&builder, unix_socket_path);
  builder.RegisterService(m_service_impl_.get());

  chmod(g_config.SupervisorUnixSockPath.c_str(), 0600);
  m_server_ = builder.BuildAndStart();
}
}  // namespace Craned::Supervisor
