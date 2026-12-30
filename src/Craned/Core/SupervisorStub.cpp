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
#include "SupervisorStub.h"

#include <protos/Supervisor.grpc.pb.h>

namespace {

std::filesystem::path SupervisorUnixSockDir() {
  return Craned::g_config.CraneBaseDir / kDefaultSupervisorUnixSockDir;
}

void ConfigureRpcContext(grpc::ClientContext& context,
                         std::optional<std::chrono::system_clock::time_point>
                             deadline = std::nullopt,
                         bool wait_for_ready = true) {
  if (wait_for_ready) {
    context.set_wait_for_ready(true);
  }
  const auto default_deadline =
      std::chrono::system_clock::now() +
      std::chrono::seconds(Craned::kCranedRpcTimeoutSeconds);
  context.set_deadline(deadline ? std::min(*deadline, default_deadline)
                                : default_deadline);
}

}  // namespace

namespace Craned {
using grpc::ClientContext;

SupervisorStub::SupervisorStub(job_id_t job_id, step_id_t step_id) {
  auto sock_path =
      SupervisorUnixSockDir() / fmt::format("step_{}.{}.sock", job_id, step_id);
  InitChannelAndStub_(fmt::format("unix://{}", sock_path.string()));
}

SupervisorStub::SupervisorStub(const std::string& endpoint) {
  InitChannelAndStub_(endpoint);
}

CraneExpected<absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                                  SupervisorStub::SupervisorRecoverInfo>>
SupervisorStub::InitAndGetRecoveredMap() {
  static constexpr LazyRE2 supervisor_sock_pattern(
      R"(step_(\d+)\.(\d+)\.sock$)");
  try {
    std::filesystem::path path = SupervisorUnixSockDir();
    if (!std::filesystem::exists(path) ||
        !std::filesystem::is_directory(path)) {
      CRANE_WARN("Supervisor socket dir does not exist. Skip recovery.");
      return {};
    }

    std::vector<std::filesystem::path> files;
    for (const auto& it : std::filesystem::directory_iterator(path)) {
      if (std::filesystem::is_socket(it.path()) &&
          RE2::PartialMatch(it.path().c_str(), *supervisor_sock_pattern))
        files.emplace_back(it.path());
    }

    absl::flat_hash_map<std::pair<job_id_t, step_id_t>, SupervisorRecoverInfo>
        supervisor_status_map;
    supervisor_status_map.reserve(files.size());
    std::latch latch(files.size());
    absl::Mutex mtx;
    for (const auto& file : files) {
      g_thread_pool->detach_task([file, &latch, &mtx, &supervisor_status_map] {
        auto sock_path = fmt::format("unix://{}", file.string());
        std::shared_ptr stub = std::make_shared<SupervisorStub>(sock_path);

        auto supv_status = stub->CheckStatus();
        if (!supv_status) {
          CRANE_ERROR("CheckStepStatus for {} failed, removing it.",
                      file.string());
          std::error_code ec;
          std::filesystem::remove(file, ec);
          if (ec) {
            CRANE_ERROR("Failed to remove socket file {}: {}", file.string(),
                        ec.message());
          }
          latch.count_down();
          return;
        }
        CRANE_DEBUG("[Step #{}.{}] Supervisor socket {} recovered, pid: {}",
                    supv_status->job_id, supv_status->step_id, file.string(),
                    supv_status->pid);
        absl::MutexLock lock(&mtx);
        supervisor_status_map.emplace(
            std::make_pair(supv_status->job_id, supv_status->step_id),
            SupervisorRecoverInfo{supv_status->pid, supv_status->status, stub});

        latch.count_down();
      });
    }

    latch.wait();
    return supervisor_status_map;

  } catch (const std::exception& e) {
    CRANE_ERROR("An error occurred when recovering supervisor: {}", e.what());
    return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
  }
}

CraneErrCode SupervisorStub::ExecuteStep() {
  return ExecuteStepWithStatus().code;
}

ExecuteStepRpcResult SupervisorStub::ExecuteStepWithStatus() {
  ClientContext context;
  ConfigureRpcContext(context);
  crane::grpc::supervisor::StepExecutionRequest request;
  crane::grpc::supervisor::StepExecutionReply reply;

  auto ok = m_stub_->ExecuteStep(&context, request, &reply);
  if (!ok.ok()) {
    CRANE_ERROR("ExecuteStep failed: reply {},{}, code: {}", ok.ok(),
                ok.error_message(), static_cast<int>(ok.error_code()));
    return ExecuteStepRpcResult{.code = CraneErrCode::ERR_RPC_FAILURE,
                                .grpc_status = ok.error_code(),
                                .error_message = ok.error_message()};
  }

  return ExecuteStepRpcResult{.code = static_cast<CraneErrCode>(reply.code()),
                              .grpc_status = grpc::StatusCode::OK};
}

CraneExpected<EnvMap> SupervisorStub::QueryStepEnv() {
  ClientContext context;
  ConfigureRpcContext(context);
  crane::grpc::supervisor::QueryStepEnvRequest request;
  crane::grpc::supervisor::QueryStepEnvReply reply;

  auto ok = m_stub_->QueryEnvMap(&context, request, &reply);
  if (ok.ok() && reply.ok()) {
    return std::unordered_map(reply.env().begin(), reply.env().end());
  }

  CRANE_ERROR("QueryStepEnv failed: reply {},{}", reply.ok(),
              ok.error_message());
  return std::unexpected(CraneErrCode::ERR_NON_EXISTENT);
}

CraneExpected<SupervisorStub::DetailedStatus> SupervisorStub::CheckStatus() {
  ClientContext context;
  ConfigureRpcContext(context);
  crane::grpc::supervisor::CheckStatusRequest request;
  crane::grpc::supervisor::CheckStatusReply reply;

  auto ok = m_stub_->CheckStatus(&context, request, &reply);
  if (ok.ok() && reply.ok()) {
    return DetailedStatus{
        .job_id = reply.job_id(),
        .step_id = reply.step_id(),
        .pid = reply.supervisor_pid(),
        .status = reply.status(),
    };
  }

  CRANE_WARN("CheckStatus failed: reply {},{}", reply.ok(), ok.error_message());
  return std::unexpected(CraneErrCode::ERR_RPC_FAILURE);
}

CraneErrCode SupervisorStub::TerminateStep(
    crane::grpc::TerminateSource terminate_source) {
  ClientContext context;
  ConfigureRpcContext(context);
  crane::grpc::supervisor::TerminateStepRequest request;
  crane::grpc::supervisor::TerminateStepReply reply;

  request.set_terminate_source(terminate_source);

  auto ok = m_stub_->TerminateStep(&context, request, &reply);
  if (ok.ok() && reply.ok()) {
    return CraneErrCode::SUCCESS;
  }
  CRANE_ERROR("TerminateStep failed: reply {},{}", reply.ok(),
              ok.error_message());

  CRANE_WARN("TerminateStep failed: reply {},{}", reply.ok(),
             ok.error_message());
  return CraneErrCode::ERR_RPC_FAILURE;
}

CraneErrCode SupervisorStub::ChangeStepTimeConstraint(
    std::optional<int64_t> time_limit_seconds,
    std::optional<int64_t> deadline_time,
    std::optional<std::chrono::system_clock::time_point> deadline,
    std::optional<int64_t> time_limit_remaining_ms,
    std::optional<int64_t> deadline_remaining_ms) {
  ClientContext context;
  ConfigureRpcContext(context, deadline);
  crane::grpc::supervisor::ChangeStepTimeConstraintRequest request;
  crane::grpc::supervisor::ChangeStepTimeConstraintReply reply;

  if (time_limit_seconds) {
    request.set_time_limit_seconds(time_limit_seconds.value());
  }

  if (deadline_time) {
    request.set_deadline_time(deadline_time.value());
  }

  if (time_limit_remaining_ms) {
    request.set_time_limit_remaining_ms(time_limit_remaining_ms.value());
  }

  if (deadline_remaining_ms) {
    request.set_deadline_remaining_ms(deadline_remaining_ms.value());
  }

  auto ok = m_stub_->ChangeStepTimeConstraint(&context, request, &reply);
  if (ok.ok() && reply.ok()) return CraneErrCode::SUCCESS;

  CRANE_WARN("ChangeStepTimeConstraint failed: reply {},{}", reply.ok(),
             ok.error_message());
  return CraneErrCode::ERR_RPC_FAILURE;
}

CraneErrCode SupervisorStub::SetStepSuspended(
    bool suspended,
    std::optional<std::chrono::system_clock::time_point> deadline) {
  ClientContext context;
  ConfigureRpcContext(context, deadline);
  crane::grpc::supervisor::SetStepSuspendedRequest request;
  request.set_suspended(suspended);
  crane::grpc::supervisor::SetStepSuspendedReply reply;

  auto ok = m_stub_->SetStepSuspended(&context, request, &reply);
  if (!ok.ok()) {
    CRANE_WARN("SetStepSuspended(suspended={}) RPC failed: {}", suspended,
               ok.error_message());
    return CraneErrCode::ERR_RPC_FAILURE;
  }
  return static_cast<CraneErrCode>(reply.code());
}

CraneErrCode SupervisorStub::MigrateSshProcToCg(pid_t pid) {
  ClientContext context;
  ConfigureRpcContext(context);
  crane::grpc::supervisor::MigrateSshProcToCgroupRequest request;
  crane::grpc::supervisor::MigrateSshProcToCgroupReply reply;
  request.set_pid(pid);
  auto ok = m_stub_->MigrateSshProcToCgroup(&context, request, &reply);
  if (ok.ok())
    return reply.err_code();
  else {
    CRANE_ERROR("MigrateSshProcToCg failed: {}", ok.error_message());
    return CraneErrCode::ERR_RPC_FAILURE;
  }
}

CraneErrCode SupervisorStub::ShutdownSupervisor() {
  ClientContext context;
  ConfigureRpcContext(context);
  crane::grpc::supervisor::ShutdownSupervisorRequest request;
  crane::grpc::supervisor::ShutdownSupervisorReply reply;

  auto ok = m_stub_->ShutdownSupervisor(&context, request, &reply);
  if (ok.ok()) return CraneErrCode::SUCCESS;

  CRANE_WARN("ShutdownSupervisor failed: ok,{}", ok.error_message());
  return CraneErrCode::ERR_RPC_FAILURE;
}

CraneErrCode SupervisorStub::ReceiveMpiEndpoints(
    const crane::grpc::mpi::ReceiveMpiEndpointsRequest& request) {
  ClientContext context;
  ConfigureRpcContext(context, std::nullopt, /*wait_for_ready=*/false);
  crane::grpc::mpi::ReceiveMpiEndpointsReply reply;
  auto status = m_stub_->ReceiveMpiEndpoints(&context, request, &reply);
  return status.ok() && reply.ok() ? CraneErrCode::SUCCESS
                                   : CraneErrCode::ERR_RPC_FAILURE;
}

void SupervisorStub::InitChannelAndStub_(const std::string& endpoint) {
  m_channel_ = CreateUnixInsecureChannel(endpoint);
  // std::unique_ptr will automatically release the dangling stub.
  m_stub_ = crane::grpc::supervisor::Supervisor::NewStub(m_channel_);
}

}  // namespace Craned
