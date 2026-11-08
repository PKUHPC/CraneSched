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

#include "CranedServer.h"

#include <yaml-cpp/yaml.h>

#include <chrono>

#include "CgroupManager.h"
#include "CranedPublicDefs.h"
#include "CtldClient.h"
#include "JobManager.h"
#include "crane/CriClient.h"
#include "crane/String.h"
#include "crane/TraceConfigProto.h"
#include "crane/Tracing.h"

namespace Craned {

grpc::Status CranedServiceImpl::Configure(
    grpc::ServerContext *context,
    const crane::grpc::ConfigureCranedRequest *request,
    google::protobuf::Empty *response) {
  bool ok = g_ctld_client_sm->EvRecvConfigFromCtld(*request);

  CRANE_TRACE("Recv Configure RPC from Ctld. Configuration result: {}", ok);
  return ok ? Status::OK
            : Status{grpc::StatusCode::FAILED_PRECONDITION,
                     "Stale or invalid craned configuration"};
}

grpc::Status CranedServiceImpl::UpdateTraceConfig(
    grpc::ServerContext *context,
    const crane::grpc::UpdateTraceConfigRequest *request,
    crane::grpc::UpdateTraceConfigReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    response->set_ok(false);
    response->set_reason("CranedServer is not ready");
    crane::FillRuntimeTraceConfigProto(response->mutable_config());
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  auto applied_config = crane::ApplyRuntimeTraceConfig(request->config());
  g_config.Tracing.Enabled = applied_config.enabled;
  g_config.Tracing.Level = applied_config.runtime_level;
  if (applied_config.clamped) {
    CRANE_WARN(
        "Tracing runtime level {} exceeds compiled max level {}; effective "
        "level is {}.",
        crane::TraceLevelToString(applied_config.runtime_level),
        crane::TraceLevelToString(applied_config.compiled_max_level),
        crane::TraceLevelToString(applied_config.effective_level));
  }
  response->set_ok(true);
  crane::FillRuntimeTraceConfigProto(response->mutable_config(),
                                     applied_config);
  return Status::OK;
}

grpc::Status CranedServiceImpl::ExecuteSteps(
    grpc::ServerContext *context,
    const crane::grpc::ExecuteStepsRequest *request,
    crane::grpc::ExecuteStepsReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_steps_map;
  for (const auto &[job_id, steps] : request->job_step_ids_map()) {
    job_steps_map[job_id].insert(steps.steps().begin(), steps.steps().end());
  }

  // Mark RPC receive for latency measurement
  for (const auto &[job_id, tp] : request->job_traceparents()) {
    CRANE_TRACE_SCOPE_FROM_REMOTE(recv_span, "step/rpc_receive", tp);
    recv_span.SetAttribute("job_id", job_id);
  }

  // Build traceparent map for downstream tracing
  std::unordered_map<job_id_t, std::string> traceparents;
  for (const auto &[job_id, tp] : request->job_traceparents()) {
    traceparents[job_id] = tp;
  }

  CRANE_INFO("Receive ExecuteSteps for steps [{}]",
             util::JobStepsToString(job_steps_map));
  g_job_mgr->ExecuteStepAsync(std::move(job_steps_map),
                              std::move(traceparents));

  return Status::OK;
}

grpc::Status CranedServiceImpl::TerminateSteps(
    grpc::ServerContext *context,
    const crane::grpc::TerminateStepsRequest *request,
    crane::grpc::TerminateStepsReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    response->set_reason("CranedServer is not ready");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_steps_map;
  for (const auto &[job_id, steps] : request->job_step_ids_map()) {
    job_steps_map[job_id].insert(steps.steps().begin(), steps.steps().end());
  }
  CRANE_TRACE("Receive TerminateSteps for steps [{}]",
              util::JobStepsToString(job_steps_map));
  auto terminate_source = request->terminate_source();

  for (const auto [job_id, steps] : job_steps_map)
    for (const auto step_id : steps)
      g_job_mgr->TerminateStepAsync(job_id, step_id, terminate_source);
  response->set_ok(true);

  return Status::OK;
}

// TerminateOrphanedStep removed: all cleanup goes through FreeJobs.

grpc::Status CranedServiceImpl::QueryStepFromPort(
    grpc::ServerContext *context,
    const crane::grpc::QueryStepFromPortRequest *request,
    crane::grpc::QueryStepFromPortReply *response) {
  if (!g_server->ReadyFor(RequestSource::PAM)) {
    CRANE_ERROR("CranedServer is not ready.");
    response->set_ok(false);
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  CRANE_TRACE("Receive QueryStepFromPort RPC from {}: port: {}",
              context->peer(), request->port());

  ino_t inode;
  bool inode_found = false;

  // find inode
  // 1._find_match_in_tcp_file
  inode_found =
      crane::FindTcpInodeByPort("/proc/net/tcp", request->port(), &inode);
  if (!inode_found) {
    CRANE_TRACE(
        "Inode num for port {} is not found in /proc/net/tcp, try "
        "/proc/net/tcp6.",
        request->port());
    inode_found =
        crane::FindTcpInodeByPort("/proc/net/tcp6", request->port(), &inode);
  }

  if (!inode_found) {
    CRANE_TRACE("Inode num for port {} is not found.", request->port());
    response->set_ok(false);
    return Status::OK;
  }

  // 2.find_pid_by_inode
  pid_t pid_i = -1;
  std::filesystem::path proc_path{"/proc"};
  for (auto const &dir_entry : std::filesystem::directory_iterator(proc_path)) {
    if (isdigit(dir_entry.path().filename().string()[0])) {
      std::string pid_s = dir_entry.path().filename().string();
      std::string proc_fd_path =
          fmt::format("{}/{}/fd", proc_path.string(), pid_s);
      if (!std::filesystem::exists(proc_fd_path)) {
        continue;
      }
      for (auto const &fd_dir_entry :
           std::filesystem::directory_iterator(proc_fd_path)) {
        struct stat statbuf{};
        std::string fdpath = fmt::format(
            "{}/{}", proc_fd_path, fd_dir_entry.path().filename().string());
        const char *fdchar = fdpath.c_str();
        if (stat(fdchar, &statbuf) != 0) {
          continue;
        }
        if (statbuf.st_ino == inode) {
          pid_i = std::stoi(pid_s);
          CRANE_TRACE("Pid for the process that owns port {} is {}",
                      request->port(), pid_i);
          break;
        }
      }
    }
    if (pid_i != -1) {
      break;
    }
  }
  if (pid_i == -1) {
    CRANE_TRACE("Pid for the process that owns port {} is not found.",
                request->port());
    response->set_ok(false);
    return Status::OK;
  }

  // 3. pid2jobid
  do {
    auto pid_to_ids_expt = CgroupManager::GetIdsByPid(pid_i);
    if (pid_to_ids_expt.has_value()) {
      const auto &job_id_opt =
          std::get<Common::CgConstant::kParsedJobIdIdx>(*pid_to_ids_expt);

      // FIXME: Use step_id_opt after multi-step is supported.
      CRANE_ASSERT_MSG(job_id_opt.has_value(),
                       "Job ID always has value when RE2 matches.");

      response->set_ok(true);
      response->set_job_id(job_id_opt.value());
      return Status::OK;
    }

    std::string proc_dir = fmt::format("/proc/{}/status", pid_i);
    YAML::Node proc_details = YAML::LoadFile(proc_dir);
    if (proc_details["PPid"]) {
      pid_t ppid = std::stoi(proc_details["PPid"].as<std::string>());
      CRANE_TRACE("Pid {} not found in TaskManager. Checking ppid {}", pid_i,
                  ppid);
      pid_i = ppid;
    } else {
      CRANE_TRACE(
          "Pid {} not found in TaskManager. "
          "However ppid is 1. Break the loop.",
          pid_i);
      pid_i = 1;
    }

  } while (pid_i > 1);

  response->set_ok(false);
  return Status::OK;
}

grpc::Status CranedServiceImpl::AllocJobs(
    grpc::ServerContext *context, const crane::grpc::AllocJobsRequest *request,
    crane::grpc::AllocJobsReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  const auto handler_begin = std::chrono::steady_clock::now();
  const int job_count = request->jobs_size();
  const job_id_t first_job_id = job_count == 0 ? 0 : request->jobs(0).job_id();
  const job_id_t last_job_id =
      job_count == 0 ? 0 : request->jobs(job_count - 1).job_id();
  const auto deadline_remaining_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          context->deadline() - std::chrono::system_clock::now())
          .count();
  CRANE_TRACE(
      "AllocJobsServerDiag event=handler_enter job_count={} first_job_id={} "
      "last_job_id={} deadline_remaining_ms={}",
      job_count, first_job_id, last_job_id, deadline_remaining_ms);

  std::vector<JobInD> jobs;
  const auto vector_begin = std::chrono::steady_clock::now();
  for (const auto &job_to_d : request->jobs()) {
    CRANE_INFO("Allocating job #{}, uid {}", job_to_d.job_id(), job_to_d.uid());
    jobs.emplace_back(job_to_d);
  }
  const auto vector_end = std::chrono::steady_clock::now();

  const auto job_mgr_begin = std::chrono::steady_clock::now();
  g_job_mgr->AllocJobs(std::move(jobs), response);
  const auto job_mgr_end = std::chrono::steady_clock::now();
  if (!response->failed_job_ids().empty()) {
    CRANE_ERROR("Failed to alloc jobs [{}].",
                absl::StrJoin(response->failed_job_ids(), ","));
  }

  const auto handler_end = std::chrono::steady_clock::now();
  const auto vector_build_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(vector_end -
                                                            vector_begin)
          .count();
  const auto job_mgr_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              job_mgr_end - job_mgr_begin)
                              .count();
  const auto total_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            handler_end - handler_begin)
                            .count();
  if (total_ms > 1000 || job_mgr_ms > 1000) {
    CRANE_WARN(
        "AllocJobsServerDiag event=handler_exit job_count={} first_job_id={} "
        "last_job_id={} deadline_remaining_ms={} vector_build_ms={} "
        "job_mgr_ms={} total_ms={}",
        job_count, first_job_id, last_job_id, deadline_remaining_ms,
        vector_build_ms, job_mgr_ms, total_ms);
  } else {
    CRANE_TRACE(
        "AllocJobsServerDiag event=handler_exit job_count={} first_job_id={} "
        "last_job_id={} deadline_remaining_ms={} vector_build_ms={} "
        "job_mgr_ms={} total_ms={}",
        job_count, first_job_id, last_job_id, deadline_remaining_ms,
        vector_build_ms, job_mgr_ms, total_ms);
  }

  return Status::OK;
}

grpc::Status CranedServiceImpl::AllocSteps(
    grpc::ServerContext *context, const crane::grpc::AllocStepsRequest *request,
    crane::grpc::AllocStepsReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  g_job_mgr->AllocSteps(request->steps() | std::ranges::to<std::vector>(),
                        response);
  if (!response->failed_job_step_ids_map().empty()) {
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>> failed_steps;
    for (const auto &[job_id, steps] : response->failed_job_step_ids_map()) {
      failed_steps[job_id].insert(steps.steps().begin(), steps.steps().end());
    }
    CRANE_ERROR("Failed to alloc steps [{}].",
                util::JobStepsToString(failed_steps));
  }
  return Status::OK;
}

grpc::Status CranedServiceImpl::FreeSteps(
    grpc::ServerContext *context, const crane::grpc::FreeStepsRequest *request,
    crane::grpc::FreeStepsReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_steps_map;
  for (const auto &[job_id, steps] : request->job_step_ids_map()) {
    job_steps_map[job_id].insert(steps.steps().begin(), steps.steps().end());
  }
  CRANE_TRACE("Receive FreeSteps RPC for [{}]",
              util::JobStepsToString(job_steps_map));
  g_job_mgr->FreeSteps(std::move(job_steps_map));

  return Status::OK;
}

grpc::Status CranedServiceImpl::FreeJobs(
    grpc::ServerContext *context, const crane::grpc::FreeJobsRequest *request,
    crane::grpc::FreeJobsReply *response) {
  auto handler_begin = std::chrono::steady_clock::now();
  auto deadline_remaining_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          context->deadline() - std::chrono::system_clock::now())
          .count();
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  CRANE_TRACE("Receive FreeJobs RPC for Job [{}]",
              absl::StrJoin(request->job_id_list(), ","));

  auto enqueue_begin = std::chrono::steady_clock::now();
  g_job_mgr->FreeJobs(
      std::set(request->job_id_list().begin(), request->job_id_list().end()));
  auto enqueue_elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - enqueue_begin)
          .count();
  auto handler_elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - handler_begin)
          .count();
  if (deadline_remaining_ms < 1000 || handler_elapsed_ms > 1000 ||
      enqueue_elapsed_ms > 1000) {
    CRANE_WARN(
        "FreeJobsServerDiag job_count={} deadline_remaining_ms={} "
        "handler_elapsed_ms={} enqueue_elapsed_ms={}",
        request->job_id_list_size(), deadline_remaining_ms, handler_elapsed_ms,
        enqueue_elapsed_ms);
  } else {
    CRANE_TRACE(
        "FreeJobsServerDiag job_count={} deadline_remaining_ms={} "
        "handler_elapsed_ms={} enqueue_elapsed_ms={}",
        request->job_id_list_size(), deadline_remaining_ms, handler_elapsed_ms,
        enqueue_elapsed_ms);
  }

  return Status::OK;
}

grpc::Status CranedServiceImpl::QuerySshStepEnvVariables(
    grpc::ServerContext *context,
    const ::crane::grpc::QuerySshStepEnvVariablesRequest *request,
    crane::grpc::QuerySshStepEnvVariablesReply *response) {
  response->set_ok(false);
  if (!g_server->ReadyFor(RequestSource::PAM)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  auto job_env_map =
      g_job_mgr->QuerySshStepEnvVariables(request->job_id(), kDaemonStepId);
  if (!job_env_map) {
    CRANE_ERROR("Failed to get step env of job #{}", request->job_id());
    return Status::OK;
  }
  for (const auto &[name, value] : job_env_map.value())
    response->mutable_env_map()->emplace(name, value);
  response->set_ok(true);

  return Status::OK;
}

grpc::Status CranedServiceImpl::ChangeJobTimeConstraint(
    grpc::ServerContext *context,
    const crane::grpc::ChangeJobTimeConstraintRequest *request,
    crane::grpc::ChangeJobTimeConstraintReply *response) {
  response->set_ok(false);
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  std::optional<int64_t> time_limit_seconds =
      request->has_time_limit_seconds()
          ? std::optional<int64_t>(request->time_limit_seconds())
          : std::nullopt;

  std::optional<int64_t> deadline_time =
      request->has_deadline_time()
          ? std::optional<int64_t>(request->deadline_time())
          : std::nullopt;

  auto err = g_job_mgr->ChangeStepTimeConstraint(
      request->job_id(), kPrimaryStepId, time_limit_seconds, deadline_time);
  if (!err) {
    CRANE_ERROR("[Step #{}.{}] Failed to change job time constraint",
                request->job_id(), kPrimaryStepId);
    return Status::OK;
  }
  response->set_ok(true);
  return Status::OK;
}

grpc::Status CranedServiceImpl::SuspendJobs(
    grpc::ServerContext *context,
    const crane::grpc::SuspendJobsRequest *request,
    crane::grpc::SuspendJobsReply *response) {
  response->set_ok(false);
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  bool all_ok = true;
  std::vector<std::string> failure_reasons;
  for (auto job_id : request->job_id_list()) {
    auto err = g_job_mgr->SuspendJobByCgroup(job_id);
    if (err != CraneErrCode::SUCCESS) {
      std::string reason = fmt::format("[Job #{}] Failed to suspend: {}",
                                       job_id, CraneErrStr(err));
      CRANE_ERROR("{}", reason);
      failure_reasons.push_back(reason);
      all_ok = false;
    }
  }

  response->set_ok(all_ok);
  if (!all_ok) {
    response->set_reason(absl::StrJoin(failure_reasons, "; "));
  }
  return Status::OK;
}

grpc::Status CranedServiceImpl::ResumeJobs(
    grpc::ServerContext *context, const crane::grpc::ResumeJobsRequest *request,
    crane::grpc::ResumeJobsReply *response) {
  response->set_ok(false);
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_ERROR("CranedServer is not ready.");
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  bool all_ok = true;
  std::vector<std::string> failure_reasons;
  for (auto job_id : request->job_id_list()) {
    auto err = g_job_mgr->ResumeJobByCgroup(job_id);
    if (err != CraneErrCode::SUCCESS) {
      std::string reason = fmt::format("[Job #{}] Failed to resume: {}", job_id,
                                       CraneErrStr(err));
      CRANE_ERROR("{}", reason);
      failure_reasons.push_back(reason);
      all_ok = false;
    }
  }

  response->set_ok(all_ok);
  if (!all_ok) {
    response->set_reason(absl::StrJoin(failure_reasons, "; "));
  }
  return Status::OK;
}

grpc::Status CranedServiceImpl::AttachContainerStep(
    grpc::ServerContext *context,
    const crane::grpc::AttachContainerStepRequest *request,
    crane::grpc::AttachContainerStepReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_DEBUG("CranedServer is not ready.");
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_RPC_FAILURE);
    err->set_description("CranedServer is not ready.");
    response->set_ok(false);
    return {grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  if (!g_config.Container.Enabled || g_cri_client == nullptr) {
    // Should never happen.
    CRANE_ERROR(
        "AttachContainerStep request received but Container is not enabled.");
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_GENERIC_FAILURE);
    err->set_description("Container feature is not enabled.");
    response->set_ok(false);
    return Status::OK;
  }

  // TODO: After we move CriEventStreaming to Craned, we can get container_id
  // directly.
  std::unordered_map<std::string, std::string> label_selector{
      {std::string(cri::kCriDefaultLabel), "true"},
      {std::string(cri::kCriJobIdKey), std::to_string(request->job_id())},
      {std::string(cri::kCriStepIdKey), std::to_string(request->step_id())},
      {std::string(cri::kCriUidKey), std::to_string(request->uid())},
  };
  auto container_expt = g_cri_client->GetContainerId(label_selector);
  if (!container_expt) {
    const auto &rich_err = container_expt.error();
    CRANE_ERROR("Failed to find container for step #{} in job #{}: {}",
                request->step_id(), request->job_id(), rich_err.description());

    // NOTE: This could because the container is creating/starting.
    // The caller should retry later.
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_CRI_CONTAINER_NOT_READY);
    err->set_description(
        std::format("Container not found, possibly initializing or exited: {}",
                    rich_err.description()));
    response->set_ok(false);
    return Status::OK;
  }

  const auto &container_id = container_expt.value();
  auto url_expt =
      g_cri_client->Attach(container_id, request->tty(), request->stdin(),
                           request->stdout(), request->stderr());

  if (!url_expt) {
    const auto &rich_err = url_expt.error();
    CRANE_ERROR("Failed to attach to container for step #{} in job #{}: {}",
                request->step_id(), request->job_id(), rich_err.description());
    auto *err = response->mutable_status();
    err->CopyFrom(rich_err);  // Directly copy RichError with detailed info
    response->set_ok(false);
    return Status::OK;
  }

  response->set_ok(true);
  response->set_url(url_expt.value());

  return Status::OK;
}

grpc::Status CranedServiceImpl::ExecInContainerStep(
    grpc::ServerContext *context,
    const crane::grpc::ExecInContainerStepRequest *request,
    crane::grpc::ExecInContainerStepReply *response) {
  if (!g_server->ReadyFor(RequestSource::CTLD)) {
    CRANE_DEBUG("CranedServer is not ready.");
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_RPC_FAILURE);
    err->set_description("CranedServer is not ready.");
    response->set_ok(false);
    return {grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }

  if (!g_config.Container.Enabled || g_cri_client == nullptr) {
    // Should never happen.
    CRANE_ERROR(
        "ExecInContainerStep request received but Container is not enabled.");
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_GENERIC_FAILURE);
    err->set_description("Container feature is not enabled.");
    response->set_ok(false);
    return Status::OK;
  }

  // Validate command
  if (request->command_size() == 0) {
    CRANE_ERROR("ExecInContainerStep request has empty command.");
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description("Command cannot be empty.");
    response->set_ok(false);
    return Status::OK;
  }

  // TODO: After we move CriEventStreaming to Craned, we can get container_id
  // directly.
  std::unordered_map<std::string, std::string> label_selector{
      {std::string(cri::kCriDefaultLabel), "true"},
      {std::string(cri::kCriJobIdKey), std::to_string(request->job_id())},
      {std::string(cri::kCriStepIdKey), std::to_string(request->step_id())},
      {std::string(cri::kCriUidKey), std::to_string(request->uid())},
  };
  auto container_expt = g_cri_client->GetContainerId(label_selector);
  if (!container_expt) {
    const auto &rich_err = container_expt.error();
    CRANE_ERROR("Failed to find container for step #{} in job #{}: {}",
                request->step_id(), request->job_id(), rich_err.description());

    // NOTE: This could because the container is creating/starting.
    // The caller should retry later. Fix this after we add CONFIGURING state.
    auto *err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_CRI_CONTAINER_NOT_READY);
    err->set_description(
        std::format("Container not found, possibly initializing or exited: {}",
                    rich_err.description()));
    response->set_ok(false);
    return Status::OK;
  }

  const auto &container_id = container_expt.value();

  // Convert command from protobuf to vector
  std::vector<std::string> command;
  command.reserve(request->command_size());
  for (const auto &cmd : request->command()) {
    command.push_back(cmd);
  }

  auto url_expt = g_cri_client->Exec(container_id, command, request->tty(),
                                     request->stdin(), request->stdout(),
                                     request->stderr());

  if (!url_expt) {
    const auto &rich_err = url_expt.error();
    CRANE_ERROR("Failed to exec in container for step #{} in job #{}: {}",
                request->step_id(), request->job_id(), rich_err.description());
    auto *err = response->mutable_status();
    err->CopyFrom(rich_err);  // Directly copy RichError with detailed info
    response->set_ok(false);
    return Status::OK;
  }

  response->set_ok(true);
  response->set_url(url_expt.value());

  return Status::OK;
}

grpc::Status CranedServiceImpl::PrepareStepTermination(
    grpc::ServerContext *context,
    const crane::grpc::PrepareStepTerminationRequest *request,
    crane::grpc::PrepareStepTerminationReply *response) {
  if (!g_server->ReadyFor(RequestSource::SUPERVISOR))
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  response->set_code(
      g_job_mgr->PrepareStepTermination(request->job_id(), request->step_id()));
  return Status::OK;
}

grpc::Status CranedServiceImpl::StepStatusChange(
    grpc::ServerContext *context,
    const crane::grpc::StepStatusChangeRequest *request,
    crane::grpc::StepStatusChangeReply *response) {
  CRANE_TRACE_SCOPE_NAMED(recv_span, "status_change/craned_receive");
  recv_span.SetAttribute("job_id", request->job_id());
  recv_span.SetAttribute("step_id", request->step_id());
  recv_span.SetAttribute("new_status",
                         static_cast<int64_t>(request->new_status()));
  recv_span.SetAttribute("exit_code",
                         static_cast<int64_t>(request->exit_code()));
  recv_span.SetAttribute("has_final_status", request->has_final_status());
  if (request->has_final_status()) {
    recv_span.SetAttribute("final_status",
                           static_cast<int64_t>(request->final_status()));
  }
  if (!g_server->ReadyFor(RequestSource::SUPERVISOR)) {
    CRANE_DEBUG("CranedServer is not ready.");
    response->set_ok(false);
    return Status{grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready"};
  }
  std::optional<crane::grpc::JobStatus> final_status;
  if (request->has_final_status()) final_status = request->final_status();
  g_job_mgr->StepStatusChangeAsync(request->job_id(), request->step_id(),
                                   request->new_status(), request->exit_code(),
                                   request->reason(), final_status,
                                   request->timestamp());
  response->set_ok(true);
  return Status::OK;
}

grpc::Status CranedServiceImpl::BroadcastPmixPort(
    grpc::ServerContext *context,
    const crane::grpc::BroadcastPmixPortRequest *request,
    crane::grpc::BroadcastPmixPortReply *response) {
  if (!g_server->ReadyFor(RequestSource::SUPERVISOR)) {
    CRANE_DEBUG("CranedServer is not ready.");
    response->set_ok(false);
    return Status(grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready");
  }

  g_ctld_client->BroadcastPmixPort(*request, response);

  return Status::OK;
}

grpc::Status CranedServiceImpl::BroadcastPmi2Port(
    grpc::ServerContext *context,
    const crane::grpc::BroadcastPmi2PortRequest *request,
    crane::grpc::BroadcastPmi2PortReply *response) {
  if (!g_server->ReadyFor(RequestSource::SUPERVISOR)) {
    CRANE_DEBUG("CranedServer is not ready.");
    response->set_ok(false);
    return Status(grpc::StatusCode::UNAVAILABLE, "CranedServer is not ready");
  }

  g_ctld_client->BroadcastPmi2Port(*request, response);

  return Status::OK;
}

grpc::Status CranedServiceImpl::ReceivePmixPort(
    grpc::ServerContext *context,
    const crane::grpc::ReceivePmixPortRequest *request,
    crane::grpc::ReceivePmixPortReply *response) {
  std::vector<std::pair<CranedId, std::string>> pmix_ports;
  for (const auto &pmix_port : request->pmix_ports()) {
    if (pmix_port.craned_id() == g_config.CranedIdOfThisNode) {
      CRANE_TRACE(
          "[Step{}.{}] ReceivePmixPort: Ignore pmix port {} for self craned id "
          "{}",
          request->job_id(), request->step_id(), pmix_port.port(),
          pmix_port.craned_id());
      continue;
    }
    pmix_ports.emplace_back(pmix_port.craned_id(), pmix_port.port());
  }

  CRANE_TRACE("[Step{}.{}] Delivering {} pmix ports to supervisor",
              request->job_id(), request->step_id(), pmix_ports.size());
  bool ok = g_job_mgr->ReceivePmixPort(pmix_ports, request->job_id(),
                                       request->step_id());
  response->set_ok(ok);

  return Status::OK;
}

grpc::Status CranedServiceImpl::ReceivePmi2Port(
    grpc::ServerContext *context,
    const crane::grpc::ReceivePmi2PortRequest *request,
    crane::grpc::ReceivePmi2PortReply *response) {
  std::vector<std::pair<CranedId, std::string>> pmi2_ports;
  for (const auto &pmi2_port : request->pmi2_ports()) {
    if (pmi2_port.craned_id() == g_config.CranedIdOfThisNode) {
      CRANE_TRACE(
          "[Step{}.{}] ReceivePmi2Port: Ignore pmi2 port {} for self craned id "
          "{}",
          request->job_id(), request->step_id(), pmi2_port.port(),
          pmi2_port.craned_id());
      continue;
    }
    pmi2_ports.emplace_back(pmi2_port.craned_id(), pmi2_port.port());
  }

  CRANE_TRACE("[Step{}.{}] Delivering {} pmi2 ports to supervisor",
              request->job_id(), request->step_id(), pmi2_ports.size());
  bool ok = g_job_mgr->ReceivePmi2Port(pmi2_ports, request->job_id(),
                                       request->step_id());
  response->set_ok(ok);

  return Status::OK;
}

CranedServer::CranedServer(const Config::CranedListenConf &listen_conf) {
  m_service_impl_ = std::make_unique<CranedServiceImpl>();

  grpc::ServerBuilder builder;
  ServerBuilderSetKeepAliveArgs(&builder);

  if (g_config.CompressedRpc) ServerBuilderSetCompression(&builder);

  std::string craned_listen_addr = listen_conf.CranedListenAddr;
  if (listen_conf.TlsConfig.Enabled) {
    ServerBuilderAddTcpTlsListeningPortForInternal(
        &builder, craned_listen_addr, listen_conf.CranedListenPort,
        listen_conf.TlsConfig.TlsCerts, listen_conf.TlsConfig.CaContent);
  } else {
    ServerBuilderAddTcpInsecureListeningPort(&builder, craned_listen_addr,
                                             listen_conf.CranedListenPort);
  }
  // Add the Unix socket after TCP so a duplicate craned fails before gRPC
  // unlinks the existing socket path.
  ServerBuilderAddUnixInsecureListeningPort(&builder,
                                            listen_conf.UnixSocketListenAddr);

  builder.RegisterService(m_service_impl_.get());

  m_server_ = builder.BuildAndStart();
  if (!m_server_) {
    CRANE_CRITICAL("Cannot start Craned gRPC server on [{}, {}:{}].",
                   listen_conf.UnixSocketListenAddr, craned_listen_addr,
                   listen_conf.CranedListenPort);
    std::exit(1);
  }

  if (chmod(g_config.CranedUnixSockPath.c_str(), 0600) != 0) {
    CRANE_CRITICAL("Failed to chmod Craned Unix socket {}: {}.",
                   g_config.CranedUnixSockPath, strerror(errno));
    m_server_->Shutdown();
    std::exit(1);
  }

  CRANE_INFO("Craned is listening on [{}, {}:{}]",
             listen_conf.UnixSocketListenAddr, craned_listen_addr,
             listen_conf.CranedListenPort);
}

}  // namespace Craned
