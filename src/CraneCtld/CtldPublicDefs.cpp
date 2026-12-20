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

#include "CtldPublicDefs.h"

#include "Array.h"
#include "Database/EmbeddedDbClient.h"
#include "JobScheduler.h"
#include "crane/AccountingTime.h"

namespace Ctld {
namespace {

void CancelPendingSteps_(JobInCtld* job, absl::Time cancel_time,
                         StepStatusChangeContext* context) {
  std::vector<step_id_t> pending_step_ids;
  for (const auto& [step_id, comm_step] : job->Steps()) {
    if (comm_step->Status() != crane::grpc::JobStatus::Pending) continue;
    comm_step->SetStatus(crane::grpc::Cancelled);
    comm_step->SetStartTime(cancel_time);
    comm_step->SetEndTime(cancel_time);
    if (comm_step->ia_meta.has_value()) {
      auto& meta = comm_step->ia_meta.value();
      if (!meta.has_been_cancelled_on_front_end) {
        meta.has_been_cancelled_on_front_end = true;
        meta.cb_step_cancel({.job_id = comm_step->job_id,
                             .step_id = comm_step->StepId(),
                             .final_status = crane::grpc::Cancelled,
                             .final_exit_code = ExitCode::EC_TERMINATED});
      }
      meta.cb_step_completed({.job_id = comm_step->job_id,
                              .step_id = comm_step->StepId(),
                              .send_completion_ack = true,
                              .cfored_name = meta.cfored_name,
                              .final_status = crane::grpc::Cancelled,
                              .final_exit_code = ExitCode::EC_TERMINATED});
    }
    pending_step_ids.push_back(step_id);
  }
  for (step_id_t step_id : pending_step_ids) {
    auto pd_step = job->EraseStep(step_id);
    context->step_raw_ptrs.insert(pd_step.get());
    context->step_ptrs.insert(std::move(pd_step));
  }
}

bool CascadeTerminateStepsForDaemonFailure_(JobInCtld* job,
                                            absl::Time event_time,
                                            StepStatusChangeContext* context) {
  CancelPendingSteps_(job, event_time, context);

  if (auto* daemon = job->DaemonStep();
      daemon != nullptr && job->PrimaryStep() != nullptr &&
      !job->CancelRequested() &&
      (daemon->Status() == crane::grpc::JobStatus::Failed ||
       daemon->PendingFinalStatus() == crane::grpc::JobStatus::Failed)) {
    daemon->MarkCascadedFailureToPrimary();
  }

  auto terminate_step = [job, context](CommonStepInCtld* step) {
    if (step == nullptr || IsFinishedStepStatus(step->Status()) ||
        step->Status() == crane::grpc::JobStatus::Completing ||
        step->Status() == crane::grpc::JobStatus::Configuring) {
      return;
    }
    if (step->RecordMpiCancellation()) {
      context->rn_step_raw_ptrs.insert(step);
    }
    if (auto cancel_args = step->TakeInteractiveDaemonFailureCancelArgs();
        cancel_args.has_value()) {
      step->ia_meta->cb_step_cancel(*cancel_args);
    }
    for (const auto& node : step->ExecutionNodes()) {
      context->craned_cancel_steps[node][job->JobId()].insert(step->StepId());
    }
  };

  for (const auto& comm_step : job->Steps() | std::views::values) {
    terminate_step(comm_step.get());
  }
  terminate_step(job->PrimaryStep());

  return job->HasActiveNonDaemonSteps();
}

void SetStepToDNodelist(const std::vector<CranedId>& craned_ids,
                        crane::grpc::StepToD* step_to_d) {
  auto nodes = g_meta_container->GetCranedMetaMapConstPtr();
  for (const auto& craned_id : craned_ids) {
    step_to_d->add_nodelist(craned_id);

    auto node_it = nodes->find(craned_id);
    if (node_it == nodes->end()) continue;
    auto node = node_it->second.GetExclusivePtr();

    auto& endpoint = (*step_to_d->mutable_node_endpoints())[craned_id];
    endpoint.set_hostname(node->static_meta.node_hostname);
    endpoint.set_addr(node->static_meta.node_addr);
  }
}

}  // namespace

PodMetaInJob::PodMetaInJob(const crane::grpc::PodJobAdditionalMeta& rhs)
    : name(rhs.name()),
      labels(rhs.labels().begin(), rhs.labels().end()),
      annotations(rhs.annotations().begin(), rhs.annotations().end()),
      userns(rhs.userns()),
      run_as_user(rhs.run_as_user()),
      run_as_group(rhs.run_as_group()),
      dns_servers(rhs.dns_servers().begin(), rhs.dns_servers().end()) {
  const auto& ns = rhs.namespace_();
  namespace_option.network = ns.network();
  namespace_option.pid = ns.pid();
  namespace_option.ipc = ns.ipc();
  namespace_option.target_id = ns.target_id();

  for (const auto& port : rhs.ports()) {
    port_mappings.emplace_back(
        PortMapping{.protocol = port.protocol(),
                    .container_port = port.container_port(),
                    .host_port = port.host_port(),
                    .host_ip = port.host_ip()});
  }
}

PodMetaInJob::operator crane::grpc::PodJobAdditionalMeta() const {
  crane::grpc::PodJobAdditionalMeta result;
  result.set_name(this->name);
  result.mutable_labels()->insert(this->labels.begin(), this->labels.end());
  result.mutable_annotations()->insert(this->annotations.begin(),
                                       this->annotations.end());

  auto* ns = result.mutable_namespace_();
  ns->set_network(this->namespace_option.network);
  ns->set_pid(this->namespace_option.pid);
  ns->set_ipc(this->namespace_option.ipc);
  ns->set_target_id(this->namespace_option.target_id);

  result.set_userns(this->userns);
  result.set_run_as_user(this->run_as_user);
  result.set_run_as_group(this->run_as_group);

  for (const auto& pm : port_mappings) {
    auto* ports = result.add_ports();
    ports->set_protocol(pm.protocol);
    ports->set_container_port(pm.container_port);
    ports->set_host_port(pm.host_port);
    ports->set_host_ip(pm.host_ip);
  }
  for (const auto& dns_server : dns_servers) result.add_dns_servers(dns_server);

  return result;
}

ContainerMetaInJob::ContainerMetaInJob(
    const crane::grpc::ContainerJobAdditionalMeta& rhs)
    : name(rhs.name()),
      labels(rhs.labels().begin(), rhs.labels().end()),
      annotations(rhs.annotations().begin(), rhs.annotations().end()),
      image_info{.image = rhs.image().image(),
                 .username = rhs.image().username(),
                 .password = rhs.image().password(),
                 .server_address = rhs.image().server_address(),
                 .pull_policy = rhs.image().pull_policy(),
                 .pull_timeout_sec =
                     rhs.image().has_pull_timeout_sec()
                         ? std::optional(rhs.image().pull_timeout_sec())
                         : std::nullopt},
      command(rhs.command()),
      args(rhs.args().begin(), rhs.args().end()),
      workdir(rhs.workdir()),
      env(rhs.env().begin(), rhs.env().end()),
      detached(rhs.detached()),
      tty(rhs.tty()),
      stdin(rhs.stdin()),
      stdin_once(rhs.stdin_once()),
      mounts(rhs.mounts().begin(), rhs.mounts().end()) {}

ContainerMetaInJob::operator crane::grpc::ContainerJobAdditionalMeta() const {
  crane::grpc::ContainerJobAdditionalMeta result;

  auto* image = result.mutable_image();
  image->set_image(this->image_info.image);
  image->set_username(this->image_info.username);
  image->set_password(this->image_info.password);
  image->set_server_address(this->image_info.server_address);
  image->set_pull_policy(this->image_info.pull_policy);
  if (this->image_info.pull_timeout_sec.has_value()) {
    image->set_pull_timeout_sec(this->image_info.pull_timeout_sec.value());
  }

  result.set_name(this->name);

  auto* labels_map = result.mutable_labels();
  for (const auto& label : this->labels) {
    (*labels_map)[label.first] = label.second;
  }

  auto* annotations_map = result.mutable_annotations();
  for (const auto& annotation : this->annotations) {
    (*annotations_map)[annotation.first] = annotation.second;
  }

  result.set_command(this->command);
  for (const auto& arg : this->args) {
    result.add_args(arg);
  }
  result.set_workdir(this->workdir);

  auto* env_map = result.mutable_env();
  for (const auto& env_var : this->env) {
    (*env_map)[env_var.first] = env_var.second;
  }

  result.set_detached(this->detached);
  result.set_tty(this->tty);
  result.set_stdin(this->stdin);
  result.set_stdin_once(this->stdin_once);

  auto* mounts_map = result.mutable_mounts();
  for (const auto& mount : this->mounts) {
    (*mounts_map)[mount.first] = mount.second;
  }

  return result;
}

void DependenciesInJob::update(job_id_t job_id, absl::Time event_time) {
  auto it = deps.find(job_id);
  if (it == deps.end()) {
    CRANE_ERROR("Dependency for job {} not found", job_id);
    return;
  }
  const auto& [dep_type, delay_seconds] = it->second;

  absl::Time dep_ready_time = event_time + absl::Seconds(delay_seconds);
  if (is_or) {
    ready_time = std::min(ready_time, dep_ready_time);
  } else {
    ready_time = std::max(ready_time, dep_ready_time);
  }
  deps.erase(it);
}

void StepInCtld::SetStepType(crane::grpc::StepType type) {
  step_type = type;
  this->m_runtime_attr_.set_step_type(type);
}

crane::grpc::StepType StepInCtld::StepType() const { return step_type; }

const crane::grpc::StepToCtld& StepInCtld::StepToCtld() const {
  return m_step_to_ctld_;
}
crane::grpc::StepToCtld* StepInCtld::MutableStepToCtld() {
  return &m_step_to_ctld_;
}

void StepInCtld::SetStepId(step_id_t id) {
  m_step_id_ = id;
  this->m_runtime_attr_.set_step_id(id);
}
void StepInCtld::SetStepDbId(step_db_id_t id) {
  m_step_db_id_ = id;
  this->m_runtime_attr_.set_step_db_id(id);
}

void StepInCtld::SetRequeueCount(std::int32_t count) {
  this->m_requeue_count_ = count;
  this->m_runtime_attr_.set_requeue_count(count);
}

void StepInCtld::SetAllocatedRes(const ResourceV3& res) {
  this->m_allocated_res_ = res;
  *this->m_runtime_attr_.mutable_allocated_res() =
      static_cast<crane::grpc::ResourceV3>(res);
}

void StepInCtld::SetCranedIds(const std::vector<CranedId>& craned_list) {
  this->m_craned_ids_ = craned_list;
  this->m_runtime_attr_.mutable_craned_ids()->Assign(craned_list.begin(),
                                                     craned_list.end());
}

void StepInCtld::SetExecutionNodes(const std::unordered_set<CranedId>& nodes) {
  this->m_execute_nodes_ = nodes;
  this->m_runtime_attr_.mutable_execution_nodes()->Assign(nodes.begin(),
                                                          nodes.end());
}

void StepInCtld::SetConfiguringNodes(
    const std::unordered_set<CranedId>& nodes) {
  this->m_configuring_nodes_ = nodes;
  this->m_runtime_attr_.mutable_configuring_nodes()->Assign(nodes.begin(),
                                                            nodes.end());
}

void StepInCtld::NodeConfigured(const CranedId& node) {
  this->m_configuring_nodes_.erase(node);
  this->m_runtime_attr_.mutable_configuring_nodes()->Assign(
      m_configuring_nodes_.begin(), m_configuring_nodes_.end());
}

void StepInCtld::NodeConfiguredWithCleanupIntent(const CranedId& node) {
  this->m_configuring_nodes_.erase(node);
  this->m_runtime_attr_.mutable_configuring_nodes()->Assign(
      m_configuring_nodes_.begin(), m_configuring_nodes_.end());
  this->StepOnNodeCompleting(node);
}

bool StepInCtld::NodeConfiguredWithTerminal(
    const CranedId& node, const google::protobuf::Timestamp& timestamp,
    bool is_synthetic) {
  this->NodeConfiguredWithCleanupIntent(node);
  return this->StepOnNodeFinish(node, timestamp, is_synthetic);
}

void StepInCtld::SetRunningNodes(const std::unordered_set<CranedId>& nodes) {
  this->m_running_nodes_ = nodes;
  this->m_runtime_attr_.mutable_running_nodes()->Assign(nodes.begin(),
                                                        nodes.end());
}

bool StepInCtld::StepOnNodeFinish(const CranedId& node) {
  const bool removed = this->m_running_nodes_.erase(node) > 0;
  if (removed) {
    this->m_runtime_attr_.mutable_running_nodes()->Assign(
        m_running_nodes_.begin(), m_running_nodes_.end());
  }
  return removed;
}

bool StepInCtld::StepOnNodeFinish(const CranedId& node,
                                  const google::protobuf::Timestamp& timestamp,
                                  bool is_synthetic) {
  const bool first_report = StepOnNodeFinish(node);
  if (!first_report) {
    // Only a real exit may replace a provisional report for a finished node.
    if (is_synthetic ||
        !m_runtime_attr_.mutable_synthetic_node_end_times()->erase(node))
      return false;
  }

  const int64_t seconds = ToUnixSeconds(
      util::accounting::Normalize(absl::FromUnixSeconds(timestamp.seconds()) +
                                  absl::Nanoseconds(timestamp.nanos())));
  if (is_synthetic) {
    (*m_runtime_attr_.mutable_synthetic_node_end_times())[node] = seconds;
  } else if (!m_runtime_attr_.has_confirmed_node_end_time() ||
             seconds > m_runtime_attr_.confirmed_node_end_time().seconds()) {
    m_runtime_attr_.mutable_confirmed_node_end_time()->set_seconds(seconds);
  }
  return true;
}

void StepInCtld::StepOnNodeCompleting(const CranedId& node) {
  this->m_completing_nodes_.insert(node);
  this->m_runtime_attr_.mutable_completing_nodes()->Assign(
      m_completing_nodes_.begin(), m_completing_nodes_.end());
}

bool StepInCtld::AllNodesCompleting() const {
  return !m_completing_nodes_.empty() &&
         m_completing_nodes_.size() == m_execute_nodes_.size() &&
         m_completing_nodes_ == m_execute_nodes_;
}

void StepInCtld::SetSubmitTime(absl::Time submit_time) {
  m_submit_time_ = submit_time;
  this->m_runtime_attr_.mutable_submit_time()->set_seconds(
      ToUnixSeconds(submit_time));
}
void StepInCtld::SetStartTime(absl::Time start_time) {
  m_start_time_ = util::accounting::Normalize(start_time);
  this->m_runtime_attr_.mutable_start_time()->set_seconds(
      ToUnixSeconds(m_start_time_));
  this->m_runtime_attr_.mutable_start_time()->set_nanos(0);
}
void StepInCtld::SetEndTime(absl::Time end_time) {
  const absl::Time reported_end = util::accounting::Normalize(end_time);
  m_end_time_ = util::accounting::ClampEnd(m_start_time_, reported_end);
  if (m_end_time_ != reported_end) {
    CRANE_WARN(
        "[Step #{}.{}] Corrected reported_end_time={} start_time={} "
        "effective_end_time={} reason=before_start.",
        job_id, StepId(), absl::ToUnixSeconds(reported_end),
        absl::ToUnixSeconds(m_start_time_), absl::ToUnixSeconds(m_end_time_));
  }
  this->m_runtime_attr_.mutable_end_time()->set_seconds(
      ToUnixSeconds(m_end_time_));
  this->m_runtime_attr_.mutable_end_time()->set_nanos(0);
}

void StepInCtld::FinalizeEndTime_(const google::protobuf::Timestamp& timestamp,
                                  StepStatusChangeContext* context) {
  const auto& estimates = m_runtime_attr_.synthetic_node_end_times();
  int64_t latest = m_runtime_attr_.confirmed_node_end_time().seconds();
  if (!m_runtime_attr_.has_confirmed_node_end_time() && estimates.empty())
    latest = timestamp.seconds();
  for (const auto& [_, seconds] : estimates) latest = std::max(latest, seconds);

  SetEndTime(absl::FromUnixSeconds(latest));
  if (job->RecordStepEndTime(EndTime())) context->rn_job_raw_ptrs.insert(job);
}

void StepInCtld::SetPendingFinalStatus(
    crane::grpc::JobStatus pending_final_status) {
  CRANE_ASSERT_MSG(pending_final_status == crane::grpc::JobStatus::Invalid ||
                       IsFinishedStepStatus(pending_final_status),
                   std::format("Invalid pending final step status: {}",
                               StepStatusToString(pending_final_status)));
  m_pending_final_status_ = pending_final_status;
  if (pending_final_status == crane::grpc::JobStatus::Invalid) {
    m_has_supervisor_unexpected_exit_ = false;
    this->m_runtime_attr_.set_supervisor_unexpected_exit(false);
  }
  this->m_runtime_attr_.set_pending_final_status(pending_final_status);
}

void StepInCtld::SetPendingFinalExitCode(uint32_t exit_code) {
  m_pending_final_exit_code_ = exit_code;
  this->m_runtime_attr_.set_pending_final_exit_code(exit_code);
}

bool StepInCtld::SetPendingFinalResultIfUnset(crane::grpc::JobStatus status,
                                              uint32_t exit_code) {
  if (PendingFinalStatus().has_value()) return false;

  SetPendingFinalStatus(status);
  SetPendingFinalExitCode(exit_code);
  return true;
}

bool StepInCtld::SetPendingFinalResultForSupervisorUnexpectedExit(
    crane::grpc::JobStatus status, uint32_t exit_code, bool cancel_requested) {
  const bool first_unexpected_exit = !m_has_supervisor_unexpected_exit_;
  m_has_supervisor_unexpected_exit_ = true;
  this->m_runtime_attr_.set_supervisor_unexpected_exit(true);
  if (cancel_requested) {
    // Explicit cancellation takes precedence even if no node has reported its
    // terminal status yet; keep the unexpected-exit marker so cascade retries
    // remain eligible if a peer RPC fails.
    return SetPendingFinalResultIfUnset(crane::grpc::JobStatus::Cancelled,
                                        ExitCode::EC_TERMINATED);
  }
  if (!first_unexpected_exit) return false;

  SetPendingFinalStatus(status);
  SetPendingFinalExitCode(exit_code);
  return true;
}

void StepInCtld::SetStatus(crane::grpc::JobStatus new_status) {
  this->m_status_ = new_status;
  this->m_runtime_attr_.set_status(new_status);
}

void StepInCtld::SetExitCode(uint32_t exit_code) {
  this->m_exit_code_ = exit_code;
  this->m_runtime_attr_.set_exit_code(exit_code);
}

void StepInCtld::SetHeld(bool held) {
  this->m_held_ = held;
  this->m_runtime_attr_.set_held(held);
}

void StepInCtld::RecoverFromDb(
    const JobInCtld& job, crane::grpc::StepInEmbeddedDb const& step_in_db) {
  const auto& step_to_ctld = step_in_db.step_to_ctld();
  const auto& runtime_attr = step_in_db.runtime_attr();

  this->job = const_cast<JobInCtld*>(&job);

  type = step_to_ctld.type();
  job_id = step_to_ctld.job_id();
  uid = step_to_ctld.uid();
  gids = {step_to_ctld.gids().begin(), step_to_ctld.gids().end()};

  name = step_to_ctld.name();
  cwd = step_to_ctld.cwd();
  extra_attr = step_to_ctld.extra_attr();

  ntasks_per_node_max = step_to_ctld.ntasks_per_node();

  requeue_if_failed = step_to_ctld.requeue_if_failed();
  get_user_env = step_to_ctld.get_user_env();
  env = step_to_ctld.env() | std::ranges::to<std::unordered_map>();

  if (job.IsContainer()) {
    if (runtime_attr.step_type() == crane::grpc::StepType::DAEMON) {
      // For daemon step, only recover pod_meta.
      pod_meta = job.pod_meta;
    } else if (step_to_ctld.has_container_meta()) {
      // For common step, recover both container_meta and pod_meta.
      container_meta =
          static_cast<ContainerMetaInJob>(step_to_ctld.container_meta());
      pod_meta = job.pod_meta;
    }
  }

  time_limit = absl::Seconds(step_to_ctld.time_limit().seconds());
  node_num = step_to_ctld.node_num();
  ntasks = step_to_ctld.ntasks();

  req_node_res_view.SetToZero();
  req_task_res_view.SetToZero();

  if (step_to_ctld.has_mem_per_node()) {
    req_node_res_view.SetMemoryBytes(step_to_ctld.mem_per_node());
    req_node_res_view.SetMemorySwBytes(step_to_ctld.mem_per_node());
  }
  if (step_to_ctld.has_gres_per_node()) {
    req_node_res_view.GetGresMap() =
        FromGrpcGresMap(step_to_ctld.gres_per_node());
  }

  if (step_to_ctld.has_cpus_per_task()) {
    req_task_res_view.SetCpuCount(cpu_t(step_to_ctld.cpus_per_task()));

    if (step_to_ctld.has_mem_per_cpu()) {
      uint64_t mem_per_task =
          static_cast<uint64_t>(step_to_ctld.cpus_per_task()) *
          step_to_ctld.mem_per_cpu();
      req_task_res_view.SetMemoryBytes(mem_per_task);
      req_task_res_view.SetMemorySwBytes(mem_per_task);
    }
  } else {
    req_task_res_view.SetCpuCount(cpu_t(1));
  }

  SetReqTotalResView(req_node_res_view * node_num + req_task_res_view * ntasks);
  deadline_time =
      step_to_ctld.has_deadline_time()
          ? absl::FromUnixSeconds(step_to_ctld.deadline_time().seconds())
          : absl::FromUnixSeconds(kJobMaxTimeStampSec);

  SetStepDbId(runtime_attr.step_db_id());
  SetStepId(runtime_attr.step_id());
  SetStepType(runtime_attr.step_type());

  SetRequeueCount(runtime_attr.requeue_count());
  SetAllocatedRes(static_cast<ResourceV3>(runtime_attr.allocated_res()));

  SetCranedIds(
      {runtime_attr.craned_ids().begin(), runtime_attr.craned_ids().end()});
  SetExecutionNodes({runtime_attr.execution_nodes().begin(),
                     runtime_attr.execution_nodes().end()});
  SetConfiguringNodes({runtime_attr.configuring_nodes().begin(),
                       runtime_attr.configuring_nodes().end()});
  SetRunningNodes({runtime_attr.running_nodes().begin(),
                   runtime_attr.running_nodes().end()});
  m_completing_nodes_ = {runtime_attr.completing_nodes().begin(),
                         runtime_attr.completing_nodes().end()};

  SetSubmitTime(absl::FromUnixSeconds(runtime_attr.submit_time().seconds()));
  SetStartTime(absl::FromUnixSeconds(runtime_attr.start_time().seconds()));
  SetEndTime(absl::FromUnixSeconds(runtime_attr.end_time().seconds()));

  SetPendingFinalStatus(runtime_attr.pending_final_status());
  SetPendingFinalExitCode(runtime_attr.pending_final_exit_code());
  m_has_supervisor_unexpected_exit_ = runtime_attr.supervisor_unexpected_exit();
  m_cancel_requested_ = runtime_attr.cancel_requested();
  SetStatus(runtime_attr.status());
  SetExitCode(runtime_attr.exit_code());
  SetHeld(runtime_attr.held());

  m_step_to_ctld_ = step_to_ctld;
  m_runtime_attr_ = runtime_attr;
}

void StepInCtld::SetFieldsOfStepInfo(
    crane::grpc::StepInfo* step_info) const noexcept {
  step_info->set_type(type);
  step_info->set_step_type(step_type);

  step_info->set_job_id(job_id);
  step_info->set_step_id(m_step_id_);

  if (StepToCtld().has_io_meta())
    *step_info->mutable_io_meta() = StepToCtld().io_meta();
  if (StepToCtld().has_cpus_per_task())
    step_info->set_cpus_per_task(StepToCtld().cpus_per_task());
  if (StepToCtld().has_gres_per_node())
    *step_info->mutable_gres_per_node() = StepToCtld().gres_per_node();
  step_info->set_name(name);
  step_info->set_cwd(cwd);
  step_info->set_extra_attr(extra_attr);

  step_info->set_uid(uid);
  step_info->mutable_gid()->Assign(gids.begin(), gids.end());

  step_info->mutable_time_limit()->set_seconds(ToInt64Seconds(time_limit));
  step_info->mutable_submit_time()->CopyFrom(m_runtime_attr_.submit_time());
  step_info->mutable_start_time()->CopyFrom(m_runtime_attr_.start_time());
  step_info->mutable_end_time()->CopyFrom(m_runtime_attr_.end_time());
  step_info->clear_deadline_time();
  if (deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
    step_info->mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(deadline_time));
  }

  step_info->set_node_num(node_num);
  step_info->set_ntasks(ntasks);

  *step_info->mutable_req_total_res_view() =
      static_cast<crane::grpc::ResourceView>(req_total_res_view);
  step_info->mutable_req_nodes()->Assign(included_nodes.begin(),
                                         included_nodes.end());
  step_info->mutable_exclude_nodes()->Assign(excluded_nodes.begin(),
                                             excluded_nodes.end());

  if (container_meta.has_value()) {
    step_info->mutable_container_meta()->CopyFrom(
        crane::grpc::ContainerJobAdditionalMeta(container_meta.value()));
  }
  step_info->set_held(m_held_);
  step_info->set_status(m_status_);
  step_info->set_exit_code(m_exit_code_);
  // oneof pending_reason_or_craned_list {
  // string pending_reason = 35;

  step_info->mutable_execution_node()->Assign(m_execute_nodes_.begin(),
                                              m_execute_nodes_.end());
  // ResourceView allocated_res_view = 40;
}

void DaemonStepInCtld::InitFromJob(const JobInCtld& job) {
  /* Fields in StepInCtld */
  this->job = const_cast<JobInCtld*>(&job);
  type = job.type;

  job_id = job.JobId();
  name = job.name;
  cwd = job.cwd;

  uid = job.uid;
  gids = job.gids;

  requeue_if_failed = job.requeue_if_failed;
  get_user_env = job.get_user_env;
  env = job.env;

  time_limit = job.time_limit;
  extra_attr = job.extra_attr;

  ntasks = job.ntasks;
  ntasks_per_node_min = job.ntasks_per_node_min;
  ntasks_per_node_max = job.ntasks_per_node_max;

  req_node_res_view = job.req_node_res_view;
  req_task_res_view = job.req_task_res_view;
  SetReqTotalResView(job.req_total_res_view);
  node_num = job.node_num;
  included_nodes = job.included_nodes;
  excluded_nodes = job.excluded_nodes;

  // If this is a container job, set pod_meta to launch pod in daemon step.
  if (job.IsContainer()) pod_meta = job.pod_meta;

  SetStepType(crane::grpc::StepType::DAEMON);

  SetRequeueCount(job.RequeueCount());
  SetAllocatedRes(job.AllocatedRes());

  SetCranedIds({job.CranedIds().begin(), job.CranedIds().end()});
  auto node_set = job.CranedIds() | std::ranges::to<std::unordered_set>();
  SetExecutionNodes(node_set);
  SetConfiguringNodes(node_set);
  SetRunningNodes(node_set);

  SetSubmitTime(job.SubmitTime());
  SetStartTime(job.StartTime());
  SetEndTime(job.EndTime());

  SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
  SetPendingFinalExitCode(0U);
  SetStatus(crane::grpc::JobStatus::Configuring);
  SetHeld(false);

  /* Fields in DaemonStepInCtld */
  partition = job.partition_id;
  account = job.account;
  qos = job.qos;

  /* Field of StepToCtld proto */
  crane::grpc::StepToCtld step;
  step.mutable_time_limit()->CopyFrom(
      google::protobuf::util::TimeUtil::MillisecondsToDuration(
          ToInt64Milliseconds(time_limit)));
  step.set_job_id(job.JobId());

  if (job.JobToCtld().has_mem_per_node()) {
    step.set_mem_per_node(job.JobToCtld().mem_per_node());
  }
  if (job.JobToCtld().has_gres_per_node()) {
    *step.mutable_gres_per_node() = job.JobToCtld().gres_per_node();
  }
  if (job.JobToCtld().has_cpus_per_task()) {
    step.set_cpus_per_task(job.JobToCtld().cpus_per_task());
  }
  if (job.JobToCtld().has_mem_per_cpu()) {
    step.set_mem_per_cpu(job.JobToCtld().mem_per_cpu());
  }

  step.set_type(job.type);
  step.set_name(name);

  step.set_cwd(cwd);
  step.set_extra_attr(extra_attr);

  step.set_requeue_if_failed(requeue_if_failed);

  step.set_uid(uid);
  step.mutable_gids()->Assign(gids.begin(), gids.end());

  // No batch/ia/io meta need to set
  // No script to set
  step.set_node_num(node_num);
  step.set_ntasks(ntasks);
  step.set_ntasks_per_node(ntasks_per_node_max);

  step.set_get_user_env(get_user_env);
  step.mutable_env()->insert(env.begin(), env.end());
  step.set_excludes(job.JobToCtld().excludes());
  step.set_nodelist(job.JobToCtld().nodelist());

  step.set_task_prolog(job.JobToCtld().task_prolog());
  step.set_task_epilog(job.JobToCtld().task_epilog());

  *MutableStepToCtld() = std::move(step);
}

crane::grpc::JobToD DaemonStepInCtld::GetJobToD(
    const CranedId& craned_id) const {
  crane::grpc::JobToD job_to_d;
  job_to_d.set_name(job->name);
  job_to_d.set_job_id(job_id);
  job_to_d.set_uid(uid);
  job_to_d.set_account(job->account);
  job_to_d.set_qos(job->qos);
  job_to_d.set_partition(job->partition_id);
  *job_to_d.mutable_res() = static_cast<crane::grpc::ResourceInNodeV3>(
      m_allocated_res_.At(craned_id));
  if (!job->Traceparent().empty()) job_to_d.set_traceparent(job->Traceparent());
  if (auto identity = job->GetArrayTaskIdentity(); identity.has_value()) {
    auto* array_task = job_to_d.mutable_array_task();
    array_task->set_array_job_id(identity->array_job_id);
    array_task->set_task_id(identity->task_id);
  }
  return job_to_d;
}

crane::grpc::StepToD DaemonStepInCtld::GetStepToD(
    const CranedId& craned_id) const {
  crane::grpc::StepToD step_to_d;
  auto* mutable_res_in_node = step_to_d.mutable_res();
  *mutable_res_in_node = static_cast<crane::grpc::ResourceInNodeV3>(
      m_allocated_res_.At(craned_id));

  step_to_d.set_type(this->type);
  step_to_d.set_step_type(this->step_type);

  step_to_d.set_job_id(this->job_id);
  step_to_d.set_requeue_count(job->RequeueCount());
  step_to_d.set_step_id(this->m_step_id_);
  step_to_d.set_name(this->name);
  step_to_d.set_cwd(this->cwd);

  step_to_d.set_node_num(this->node_num);

  step_to_d.set_uid(uid);
  step_to_d.mutable_gids()->Assign(this->gids.begin(), this->gids.end());
  // No need to set batch/ia/io meta and script
  step_to_d.mutable_env()->insert(this->env.begin(), this->env.end());
  step_to_d.set_get_user_env(this->get_user_env);
  step_to_d.set_extra_attr(extra_attr);

  SetStepToDNodelist(this->m_craned_ids_, &step_to_d);

  step_to_d.mutable_task_node_list()->CopyFrom(
      job->RuntimeAttr().task_node_list());

  step_to_d.mutable_start_time()->set_seconds(
      ToUnixSeconds(this->m_start_time_));
  step_to_d.mutable_submit_time()->set_seconds(
      ToUnixSeconds(this->m_submit_time_));
  step_to_d.mutable_time_limit()->set_seconds(ToInt64Seconds(this->time_limit));

  if (this->pod_meta.has_value())
    step_to_d.mutable_pod_meta()->CopyFrom(
        crane::grpc::PodJobAdditionalMeta(pod_meta.value()));

  step_to_d.set_submit_hostname(job->JobToCtld().submit_hostname());
  ResourceView res_view_in_node;
  res_view_in_node += m_allocated_res_.At(craned_id);
  step_to_d.set_total_gpus(res_view_in_node.GpuCount());
  step_to_d.set_cwd(this->job->cwd);
  step_to_d.set_ntasks(this->job->ntasks);
  step_to_d.set_ntasks_per_node(this->job->ntasks_per_node_max);
  step_to_d.set_cpus_per_task(this->job->req_task_res_view.CpuCountDouble());
  step_to_d.set_submit_dir(this->job->JobToCtld().submit_dir());
  if (auto identity = job->GetArrayTaskIdentity(); identity.has_value()) {
    auto* array_task = step_to_d.mutable_array_task();
    array_task->set_array_job_id(identity->array_job_id);
    array_task->set_task_id(identity->task_id);
  }

  return step_to_d;
}

std::optional<std::pair<crane::grpc::JobStatus, uint32_t>>
DaemonStepInCtld::StepStatusChange(
    crane::grpc::JobStatus new_status, uint32_t exit_code,
    const std::string& reason, const CranedId& craned_id,
    const google::protobuf::Timestamp& timestamp,
    StepStatusChangeContext* context, bool is_synthetic, bool node_launch_fault,
    const std::string& node_drain_reason, bool supervisor_unexpected_exit,
    std::optional<crane::grpc::JobStatus> final_status) {
  if (IsFinishedStepStatus(Status())) return std::nullopt;
  const bool is_ctld_prolog_event = craned_id == kCtldPrologInternalNodeIndex;
  if (!is_ctld_prolog_event && !m_execute_nodes_.contains(craned_id)) {
    CRANE_WARN("[Step #{}.{}] Ignoring status {} from non-execution node {}.",
               job_id, this->StepId(), util::StepStatusToString(new_status),
               craned_id);
    return std::nullopt;
  }

  const bool has_non_completed_final =
      !is_ctld_prolog_event && !supervisor_unexpected_exit &&
      new_status == crane::grpc::JobStatus::Completing &&
      final_status.has_value() && IsFinishedStepStatus(*final_status) &&
      *final_status != crane::grpc::JobStatus::Completed;
  if (has_non_completed_final) {
    if (job->CancelRequested() || this->CancelRequested()) {
      this->SetPendingFinalResultIfUnset(crane::grpc::JobStatus::Cancelled,
                                         ExitCode::EC_TERMINATED);
    } else {
      this->SetPendingFinalResultIfUnset(*final_status, exit_code);
    }
  }

  enum class DaemonStepAction {
    None,
    StartCleanup,
    ReleaseAndReturnFinalStatus,
  };

  enum class DaemonCleanupReason {
    None,
    ConfiguringFinished,
    AllDaemonNodesCompleting,
    UnexpectedSupervisorExit,
  };

  DaemonStepAction action{DaemonStepAction::None};
  DaemonCleanupReason cleanup_reason{DaemonCleanupReason::None};
  bool allow_release_on_terminal{false};
  bool cleanup_requested_while_configuring{false};

  CRANE_TRACE("[Step #{}.{}] current status {}, got new status {} from {}",
              job_id, this->StepId(), this->Status(), new_status, craned_id);

  switch (this->Status()) {
  case crane::grpc::JobStatus::Configuring:
    cleanup_requested_while_configuring =
        new_status == crane::grpc::JobStatus::Completing;
    // Configuring -> Running / Completing / terminal
    if (craned_id == kCtldPrologInternalNodeIndex) [[unlikely]] {
      // CraneCtld Prolog completion event.
      this->SetCtldPrologPending(false);
    }

    switch (new_status) {
    case crane::grpc::JobStatus::Running:
      if (craned_id != kCtldPrologInternalNodeIndex) [[likely]] {
        this->NodeConfigured(craned_id);
      }
      break;

    case crane::grpc::JobStatus::Completing:
      if (craned_id != kCtldPrologInternalNodeIndex) [[likely]] {
        if (supervisor_unexpected_exit) {
          this->SetPendingFinalResultForSupervisorUnexpectedExit(
              crane::grpc::JobStatus::Failed, exit_code,
              job->CancelRequested() || this->CancelRequested());
          CRANE_ERROR(
              "[Step #{}.{}] Daemon supervisor exited unexpectedly during "
              "Configuring on node {} (exit_code={}, reason={}).",
              job_id, this->StepId(), craned_id, exit_code, reason);
        }
        this->NodeConfiguredWithCleanupIntent(craned_id);
        context->rn_step_raw_ptrs.insert(this);
      }
      break;

    case crane::grpc::JobStatus::Failed:
    case crane::grpc::JobStatus::Cancelled:
      if (supervisor_unexpected_exit) {
        this->SetPendingFinalResultForSupervisorUnexpectedExit(
            crane::grpc::JobStatus::Failed, exit_code,
            job->CancelRequested() || this->CancelRequested());
        CRANE_ERROR(
            "[Step #{}.{}] Daemon supervisor terminated unexpectedly during "
            "Configuring on node {} (status={}, exit_code={}, reason={}).",
            job_id, this->StepId(), craned_id, new_status, exit_code, reason);
      } else {
        this->SetPendingFinalResultIfUnset(new_status, exit_code);
      }
      [[fallthrough]];
    case crane::grpc::JobStatus::Completed:
      if (craned_id != kCtldPrologInternalNodeIndex) [[likely]] {
        this->NodeConfiguredWithTerminal(craned_id, timestamp, is_synthetic);
        context->rn_step_raw_ptrs.insert(this);
      }
      break;

    [[unlikely]] default:
      CRANE_ERROR("Invalid daemon step status transition, current: {}, new: {}",
                  util::StepStatusToString(this->Status()),
                  util::StepStatusToString(new_status));
      return std::nullopt;
    }

    if (this->AllNodesConfigured() && this->PrologComplete()) {
      if (this->PendingFinalStatus()) {
        action = DaemonStepAction::StartCleanup;
        cleanup_reason = DaemonCleanupReason::ConfiguringFinished;
      } else if (job->CancelRequested()) {
        // User cancelled the job while daemon step was being configured.
        // Treat it as a user-initiated cancellation rather than transitioning
        // to Running and creating the primary step.
        CRANE_INFO(
            "[Step #{}.{}] Cancel was requested during Configuring. "
            "Finishing as Cancelled.",
            job_id, this->StepId());
        this->SetPendingFinalStatus(crane::grpc::JobStatus::Cancelled);
        this->SetPendingFinalExitCode(ExitCode::EC_TERMINATED);
        action = DaemonStepAction::StartCleanup;
        cleanup_reason = DaemonCleanupReason::ConfiguringFinished;
      } else if (cleanup_requested_while_configuring ||
                 !m_completing_nodes_.empty()) {
        action = DaemonStepAction::StartCleanup;
        cleanup_reason = DaemonCleanupReason::ConfiguringFinished;
      } else {
        CRANE_TRACE("[Step #{}.{}] CONFIGURING->RUNNING", job_id,
                    this->StepId());

        this->SetStatus(crane::grpc::JobStatus::Running);
        this->SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
        this->SetPendingFinalExitCode(0U);

        // After all daemon steps running, create the primary step from the
        // submitted job.
        context->rn_step_raw_ptrs.insert(this);
        std::unique_ptr primary_step = std::make_unique<CommonStepInCtld>();
        primary_step->InitPrimaryStepFromJob(*job);
        primary_step->SetStepId(kPrimaryStepId);

        if (primary_step->type == crane::grpc::Interactive) {
          const auto& meta = primary_step->ia_meta.value();
          auto arg = StepInteractiveMeta::StepResAllocArgs{
              .job_id = primary_step->job_id,
              .step_id = primary_step->StepId(),
              .res_allocate_expt{
                  StepInteractiveMeta::StepResAllocArgs::ResAllocInfo{
                      .allocated_craned_regex = job->allocated_craneds_regex,
                      .allocated_craned_ids = job->CranedIds(),
                      .craned_task_map = primary_step->craned_task_map,
                      .ntasks_total = static_cast<uint32_t>(
                          primary_step->task_res_map.size())}}};
          meta.cb_step_res_allocated(arg);
        }

        job->SetPrimaryStep(std::move(primary_step));
        for (const auto& node_id : job->PrimaryStep()->ExecutionNodes()) {
          context->craned_step_alloc_map[node_id].emplace_back(
              job->PrimaryStep()->GetStepToD(node_id));
        }

        // Defer DB persistence to batch after the main loop
        context->pending_append_steps_jobs.push_back(job);
      }
    }

    break;

  case crane::grpc::JobStatus::Running:
  case crane::grpc::JobStatus::Completing:
    if (new_status == crane::grpc::JobStatus::Completing) {
      // First report: processes dead, supervisor exiting.
      // Track completing nodes and trigger daemon cleanup only after every
      // daemon node has reached Completing, unless a daemon supervisor exited
      // unexpectedly and must cascade-terminate active job steps first.
      this->StepOnNodeCompleting(craned_id);
      context->rn_step_raw_ptrs.insert(this);
      const bool cleanup_already_requested =
          this->Status() == crane::grpc::JobStatus::Completing;
      if (supervisor_unexpected_exit) {
        this->SetPendingFinalResultForSupervisorUnexpectedExit(
            crane::grpc::JobStatus::Failed, exit_code,
            job->CancelRequested() || this->CancelRequested());
        CRANE_ERROR(
            "[Step #{}.{}] Daemon supervisor exited unexpectedly on node {} "
            "(exit_code={}, reason={}).",
            job_id, this->StepId(), craned_id, exit_code, reason);
      }
      if (!cleanup_already_requested) {
        if (supervisor_unexpected_exit) {
          const absl::Time event_time =
              absl::FromUnixSeconds(timestamp.seconds()) +
              absl::Nanoseconds(timestamp.nanos());
          if (!CascadeTerminateStepsForDaemonFailure_(job, event_time,
                                                      context)) {
            action = DaemonStepAction::StartCleanup;
            cleanup_reason = DaemonCleanupReason::UnexpectedSupervisorExit;
          }
        } else if (this->AllNodesCompleting() ||
                   (has_non_completed_final &&
                    job->HasActiveNonDaemonSteps())) {
          const absl::Time event_time =
              absl::FromUnixSeconds(timestamp.seconds()) +
              absl::Nanoseconds(timestamp.nanos());
          if (!CascadeTerminateStepsForDaemonFailure_(job, event_time,
                                                      context) &&
              this->AllNodesCompleting()) {
            action = DaemonStepAction::StartCleanup;
            cleanup_reason = DaemonCleanupReason::AllDaemonNodesCompleting;
          }
        }
      }
      break;
    }

    if (!IsFinishedStepStatus(new_status)) {
      CRANE_WARN("Node {} reported step status {} which is not a valid status.",
                 craned_id, util::StepStatusToString(new_status));
      return std::nullopt;
    }
    // Terminal report: cleanup done on this node.
    if (supervisor_unexpected_exit) {
      this->SetPendingFinalResultForSupervisorUnexpectedExit(
          crane::grpc::JobStatus::Failed, exit_code,
          job->CancelRequested() || this->CancelRequested());
    } else if (new_status != crane::grpc::JobStatus::Completed) {
      this->SetPendingFinalResultIfUnset(new_status, exit_code);
    }

    if (this->Status() == crane::grpc::JobStatus::Running) {
      this->StepOnNodeCompleting(craned_id);
      this->StepOnNodeFinish(craned_id, timestamp, is_synthetic);
      context->rn_step_raw_ptrs.insert(this);
      if (supervisor_unexpected_exit) {
        CRANE_ERROR(
            "[Step #{}.{}] Daemon supervisor terminated unexpectedly on node "
            "{} (status={}, exit_code={}, reason={}).",
            job_id, this->StepId(), craned_id, new_status, exit_code, reason);
        const absl::Time event_time =
            absl::FromUnixSeconds(timestamp.seconds()) +
            absl::Nanoseconds(timestamp.nanos());
        if (!CascadeTerminateStepsForDaemonFailure_(job, event_time, context)) {
          if (this->AllNodesFinished()) {
            allow_release_on_terminal = true;
            action = DaemonStepAction::ReleaseAndReturnFinalStatus;
          } else {
            action = DaemonStepAction::StartCleanup;
            cleanup_reason = DaemonCleanupReason::UnexpectedSupervisorExit;
          }
        } else if (this->AllNodesFinished()) {
          // All daemon nodes already reported terminal cleanup; finalize the
          // daemon checkpoint without sending FreeSteps(0), and retain it
          // until the remaining non-daemon steps finish.
          allow_release_on_terminal = true;
          action = DaemonStepAction::ReleaseAndReturnFinalStatus;
        }
      } else if (this->AllNodesCompleting() ||
                 (new_status != crane::grpc::JobStatus::Completed &&
                  job->HasActiveNonDaemonSteps())) {
        const absl::Time event_time =
            absl::FromUnixSeconds(timestamp.seconds()) +
            absl::Nanoseconds(timestamp.nanos());
        if (!CascadeTerminateStepsForDaemonFailure_(job, event_time, context)) {
          if (this->AllNodesCompleting()) {
            action = DaemonStepAction::StartCleanup;
            cleanup_reason = DaemonCleanupReason::AllDaemonNodesCompleting;
          }
        } else if (this->AllNodesFinished()) {
          allow_release_on_terminal = true;
          action = DaemonStepAction::ReleaseAndReturnFinalStatus;
        }
      } else {
        CRANE_WARN(
            "[Step #{}.{}] got daemon terminal {} from {} before cleanup "
            "intent, waiting for {} more nodes to reach Completing.",
            job_id, this->StepId(), new_status, craned_id,
            this->ExecutionNodes().size() - m_completing_nodes_.size());
      }
    } else {
      // Terminal report while Completing: cleanup done on this node.
      const bool changed =
          this->StepOnNodeFinish(craned_id, timestamp, is_synthetic);
      allow_release_on_terminal = true;
      if (this->AllNodesFinished()) {
        action = DaemonStepAction::ReleaseAndReturnFinalStatus;
      } else {
        if (changed) {
          context->rn_step_raw_ptrs.insert(this);
        }
        CRANE_DEBUG(
            "[Step #{}.{}] got a finish status, waiting for {} status change.",
            job_id, this->StepId(), this->RunningNodes().size());
      }
    }
    break;

  default: {
    CRANE_ASSERT_MSG(
        false, std::format("Invalid step status, current: {}, new status: {}",
                           StepStatusToString(this->Status()),
                           StepStatusToString(new_status)));
    std::unreachable();
  }
  }

  if (!is_ctld_prolog_event && node_launch_fault &&
      (new_status == crane::grpc::JobStatus::Completing ||
       new_status == crane::grpc::JobStatus::Failed)) {
    std::string drain_reason =
        !node_drain_reason.empty()
            ? node_drain_reason
            : (reason.empty()
                   ? "Step 0 launch failed"
                   : fmt::format("Step 0 launch failed: {}", reason));
    context->node_launch_fault_drains.try_emplace(craned_id,
                                                  std::move(drain_reason));
  }

  if (action == DaemonStepAction::ReleaseAndReturnFinalStatus &&
      !allow_release_on_terminal)
    return std::nullopt;

  switch (action) {
  case DaemonStepAction::None:
    return std::nullopt;

  case DaemonStepAction::StartCleanup: {
    const absl::Time cleanup_time = absl::FromUnixSeconds(timestamp.seconds()) +
                                    absl::Nanoseconds(timestamp.nanos());
    if (cleanup_reason == DaemonCleanupReason::ConfiguringFinished) {
      this->SetEndTime(cleanup_time);
      CRANE_INFO(
          "[Step #{}.{}] Configuring failed with status {}, triggering "
          "daemon cleanup.",
          job_id, this->StepId(),
          this->PendingFinalStatus().value_or(crane::grpc::JobStatus::Failed));
    } else if (cleanup_reason ==
               DaemonCleanupReason::UnexpectedSupervisorExit) {
      CRANE_INFO(
          "[Step #{}.{}] Daemon supervisor exited unexpectedly with status {}, "
          "triggering daemon cleanup across all nodes.",
          job_id, this->StepId(),
          this->PendingFinalStatus().value_or(crane::grpc::JobStatus::Failed));
    } else {
      CRANE_INFO(
          "[Step #{}.{}] all daemon nodes completing, triggering "
          "daemon cleanup.",
          job_id, this->StepId());
    }
    CancelPendingSteps_(job, cleanup_time, context);

    this->SetStatus(crane::grpc::JobStatus::Completing);
    for (const auto& node_id : this->ExecutionNodes()) {
      context->craned_step_free_map[node_id][job->JobId()].insert(
          kDaemonStepId);
    }
    context->rn_step_raw_ptrs.insert(this);
    // InteractiveMeta callbacks are moved from job->meta to the
    // PrimaryStep during InitPrimaryStepFromJob. If PrimaryStep was
    // created, it handles frontend notification in its own
    // StepStatusChange before being released. Only early Configuring
    // failures (before PrimaryStep creation) still have valid callbacks
    // in job->meta.
    if (job->IsInteractive()) {
      auto& meta = std::get<InteractiveMeta>(job->meta);
      if (meta.cb_step_cancel) {
        const auto final_status =
            this->PendingFinalStatus().value_or(crane::grpc::JobStatus::Failed);
        const uint32_t final_exit_code = this->PendingFinalStatus().has_value()
                                             ? this->PendingFinalExitCode()
                                             : ExitCode::EC_TERMINATED;
        if (!meta.has_been_cancelled_on_front_end) {
          meta.has_been_cancelled_on_front_end = true;
          meta.cb_step_cancel({.job_id = job_id,
                               .step_id = kPrimaryStepId,
                               .final_status = final_status,
                               .final_exit_code = final_exit_code});
          meta.cb_step_completed({.job_id = job_id,
                                  .step_id = kPrimaryStepId,
                                  .send_completion_ack = false,
                                  .cfored_name = meta.cfored_name,
                                  .final_status = final_status,
                                  .final_exit_code = final_exit_code});
        } else {
          meta.cb_step_completed({.job_id = job_id,
                                  .step_id = kPrimaryStepId,
                                  .send_completion_ack = true,
                                  .cfored_name = meta.cfored_name,
                                  .final_status = final_status,
                                  .final_exit_code = final_exit_code});
        }
      }
    }
    return std::nullopt;
  }

  case DaemonStepAction::ReleaseAndReturnFinalStatus: {
    FinalizeEndTime_(timestamp, context);
    context->step_raw_ptrs.insert(this);

    if (std::optional pending_final_status = this->PendingFinalStatus();
        pending_final_status) {
      this->SetStatus(pending_final_status.value());
      this->SetExitCode(this->PendingFinalExitCode());
    } else {
      this->SetStatus(crane::grpc::JobStatus::Completed);
      this->SetExitCode(0U);
    }

    CRANE_INFO("[Step #{}.{}] finished with status {}.", job_id, this->StepId(),
               this->Status());
    CancelPendingSteps_(job, EndTime(), context);
    // Keep the terminal daemon on the allocation while another step still
    // owns cleanup work. Its checkpoint must survive a controller restart.
    if (!job->AllStepsFinished()) return std::nullopt;
    auto final_result = job->ResolveFinalJobResult();
    context->step_ptrs.emplace(job->ReleaseDaemonStep());
    return final_result;
  }
  }

  return std::nullopt;
}

void DaemonStepInCtld::RequestCleanupFromPrimaryFinish(
    StepStatusChangeContext* context,
    const google::protobuf::Timestamp* timestamp) {
  if (job != nullptr && job->HasActiveNonDaemonSteps()) {
    CRANE_DEBUG(
        "[Step #{}.{}] deferring daemon cleanup while non-daemon steps are "
        "still active.",
        job_id, this->StepId());
    return;
  }

  if (IsFinishedStepStatus(this->Status())) {
    CRANE_DEBUG("[Step #{}.{}] daemon cleanup already finished, status {}.",
                job_id, this->StepId(), this->Status());
    return;
  }

  if (this->AllNodesFinished()) {
    google::protobuf::Timestamp fallback_ts;
    if (timestamp != nullptr) {
      fallback_ts = *timestamp;
    } else {
      fallback_ts.set_seconds(absl::ToUnixSeconds(absl::Now()));
    }
    FinalizeEndTime_(fallback_ts, context);
    if (std::optional pending_final_status = this->PendingFinalStatus();
        pending_final_status) {
      this->SetStatus(pending_final_status.value());
      this->SetExitCode(this->PendingFinalExitCode());
    } else {
      this->SetStatus(crane::grpc::JobStatus::Completed);
      this->SetExitCode(0U);
    }
    context->step_raw_ptrs.insert(this);
    CRANE_INFO(
        "[Step #{}.{}] all daemon nodes already finished when primary "
        "completed; finalizing daemon with status {}.",
        job_id, this->StepId(), this->Status());
    return;
  }

  if (this->Status() == crane::grpc::JobStatus::Completing) {
    CRANE_DEBUG("[Step #{}.{}] daemon cleanup already requested, status {}.",
                job_id, this->StepId(), this->Status());
    return;
  }

  if (this->Status() != crane::grpc::JobStatus::Running) {
    CRANE_WARN(
        "[Step #{}.{}] primary finished while daemon status is {}. Requesting "
        "daemon cleanup anyway.",
        job_id, this->StepId(), this->Status());
  }

  this->SetStatus(crane::grpc::JobStatus::Completing);
  for (const auto& node : this->ExecutionNodes()) {
    context->craned_step_free_map[node][job->JobId()].insert(kDaemonStepId);
  }
  context->rn_step_raw_ptrs.insert(this);
}

bool DaemonStepInCtld::HasPendingCleanup() const {
  return (job != nullptr && IsFinishedStepStatus(job->PrimaryStepStatus())) ||
         HasSupervisorUnexpectedExit() || AllNodesCompleting() ||
         PendingFinalStatus().has_value();
}

std::optional<std::pair<crane::grpc::JobStatus, uint32_t>>
DaemonStepInCtld::CascadeFailureResult() const {
  if (!HasSupervisorUnexpectedExit() && !CascadedFailureToPrimary()) {
    return std::nullopt;
  }
  if (Status() == crane::grpc::JobStatus::Failed) {
    return std::pair{Status(), ExitCode()};
  }
  if (PendingFinalStatus() == crane::grpc::JobStatus::Failed) {
    return std::pair{PendingFinalStatus().value(), PendingFinalExitCode()};
  }
  return std::nullopt;
}

void DaemonStepInCtld::RecoverFromDb(
    const JobInCtld& job, const crane::grpc::StepInEmbeddedDb& step_in_db) {
  StepInCtld::RecoverFromDb(job, step_in_db);
  partition = job.partition_id;
  account = job.account;
  qos = job.qos;
}

void DaemonStepInCtld::SetFieldsOfStepInfo(
    crane::grpc::StepInfo* step_info) const noexcept {
  StepInCtld::SetFieldsOfStepInfo(step_info);
  step_info->set_cmd_line("");
  step_info->set_craned_list(job->allocated_craneds_regex);
  *step_info->mutable_allocated_res_view() =
      static_cast<crane::grpc::ResourceView>(job->allocated_res_view);
}

void CommonStepInCtld::InitPrimaryStepFromJob(JobInCtld& job) {
  bool is_container_batch_primary =
      job.IsContainer() && job.JobToCtld().has_batch_meta();

  /* Fields in StepInCtld */
  this->job = const_cast<JobInCtld*>(&job);
  type = job.type;
  job_id = job.JobId();
  name = job.name;
  cwd = job.cwd;

  uid = job.uid;
  gids = job.gids;

  ntasks_per_node_min = job.ntasks_per_node_min;
  ntasks_per_node_max = job.ntasks_per_node_max;
  ntasks = job.ntasks;

  requeue_if_failed = job.requeue_if_failed;
  get_user_env = job.get_user_env;
  env = job.env;

  time_limit = job.time_limit;
  extra_attr = job.extra_attr;

  req_node_res_view = job.req_node_res_view;
  req_task_res_view = job.req_task_res_view;
  SetReqTotalResView(job.req_total_res_view);
  node_num = job.node_num;
  included_nodes = job.included_nodes;
  excluded_nodes = job.excluded_nodes;
  deadline_time = job.deadline_time;

  if (job.IsContainer()) {
    // NOTE: job is Container doesn't necessarily mean the step has
    // container_meta as we can submit batch/crun steps inside a container job.
    pod_meta = job.pod_meta;
    if (std::holds_alternative<ContainerMetaInJob>(job.meta))
      container_meta = std::get<ContainerMetaInJob>(job.meta);
  }

  SetStepType(crane::grpc::StepType::PRIMARY);

  SetRequeueCount(job.RequeueCount());
  SetAllocatedRes(job.AllocatedRes());

  SetCranedIds({job.CranedIds().begin(), job.CranedIds().end()});
  SetExecutionNodes(job.executing_craned_ids |
                    std::ranges::to<std::unordered_set>());
  SetConfiguringNodes(ExecutionNodes());
  SetRunningNodes(ExecutionNodes());

  SetSubmitTime(job.SubmitTime());
  SetStartTime(job.StartTime());
  SetEndTime(job.EndTime());

  SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
  SetPendingFinalExitCode(0U);
  SetStatus(crane::grpc::JobStatus::Configuring);
  SetHeld(false);

  /*Fields in CommonStepInCtld*/
  cmd_line = job.cmd_line;

  if (job.IsInteractive()) {
    ia_meta = std::move(std::get<InteractiveMeta>(job.meta));
  }

  allocated_craneds_regex = job.allocated_craneds_regex;
  task_prolog = job.JobToCtld().task_prolog();
  task_epilog = job.JobToCtld().task_epilog();
  // Per-node scheduler task counts are not persisted. Reconstruct the same
  // minimum-first distribution from the job constraints and allocated slots.
  task_id_t cur_task_id = 0;
  if (job.IsBatch() || job.IsCalloc() || is_container_batch_primary) {
    // Batch-like primary steps only launch one orchestration task on one node.
    // For cbatch --pod we intentionally keep job.StepResAvail() untouched so
    // that appended container steps can reuse the job allocation.
    craned_task_map[job.executing_craned_ids.front()].insert(cur_task_id);
    task_res_map[cur_task_id] =
        job.AllocatedRes().At(job.executing_craned_ids.front());
  } else if (external_launcher) {
    // Slurm's external launcher step does not consume the job allocation.
    // Give one launcher task per allocated node access to that node's full
    // allocation; Hydra will fork the actual MPI ranks from this process.
    CRANE_ASSERT(job.CranedIds().size() == job.node_num);
    for (const auto& craned_id : job.CranedIds()) {
      craned_task_map[craned_id].insert(cur_task_id);
      task_res_map[cur_task_id] = job.AllocatedRes().At(craned_id);
      ++cur_task_id;
    }
  } else {
    CRANE_ASSERT(job.CranedIds().size() == job.node_num);
    const uint64_t minimum_task_count =
        static_cast<uint64_t>(job.CranedIds().size()) * job.ntasks_per_node_min;
    CRANE_ASSERT(minimum_task_count <= job.ntasks);

    uint32_t remaining_tasks =
        job.ntasks - static_cast<uint32_t>(minimum_task_count);
    ResourceV3 primary_allocated_res;

    for (const auto& craned_id : job.CranedIds()) {
      const ResourceInNodeV3& res_avail = job.StepResAvail().At(craned_id);
      ResourceInNodeV3 feasible_res;
      bool feasible =
          req_node_res_view.GetFeasibleResourceInNode(res_avail, &feasible_res);
      CRANE_ASSERT_MSG(
          feasible,
          fmt("Primary step of job #{} cannot allocate per-node resources on "
              "craned {}",
              job.JobId(), craned_id));
      job.AllocateStepResource(craned_id, feasible_res);
      primary_allocated_res.AddResourceInNode(craned_id, feasible_res);

      const auto* affinity = job.GetAffinityManager(craned_id);
      uint32_t tasks_on_node = 0;
      for (; tasks_on_node < job.ntasks_per_node_min; ++tasks_on_node) {
        feasible = req_task_res_view.GetFeasibleResourceInNode(
            res_avail, &feasible_res, affinity);
        CRANE_ASSERT_MSG(feasible,
                         fmt("Primary step of job #{} cannot allocate "
                             "ntasks_per_node_min tasks on craned {}",
                             job.JobId(), craned_id));
        job.AllocateStepResource(craned_id, feasible_res);
        primary_allocated_res.AddResourceInNode(craned_id, feasible_res);
        craned_task_map[craned_id].insert(cur_task_id);
        task_res_map[cur_task_id] = feasible_res;
        ++cur_task_id;
      }

      while (remaining_tasks > 0 && tasks_on_node < job.ntasks_per_node_max &&
             req_task_res_view.GetFeasibleResourceInNode(
                 res_avail, &feasible_res, affinity)) {
        job.AllocateStepResource(craned_id, feasible_res);
        primary_allocated_res.AddResourceInNode(craned_id, feasible_res);
        craned_task_map[craned_id].insert(cur_task_id);
        task_res_map[cur_task_id] = feasible_res;
        ++cur_task_id;
        ++tasks_on_node;
        --remaining_tasks;
      }
    }
    CRANE_ASSERT_MSG(remaining_tasks == 0,
                     fmt("Primary step of job #{} lacks capacity for {} tasks",
                         job.JobId(), remaining_tasks));
    CRANE_ASSERT(cur_task_id == job.ntasks);
    SetAllocatedRes(primary_allocated_res);
  }

  /* Field of StepToCtld proto */
  crane::grpc::StepToCtld step;

  step.mutable_time_limit()->CopyFrom(
      google::protobuf::util::TimeUtil::MillisecondsToDuration(
          ToInt64Milliseconds(time_limit)));
  step.set_job_id(job.JobId());

  if (job.JobToCtld().has_mem_per_node()) {
    step.set_mem_per_node(job.JobToCtld().mem_per_node());
  }
  if (job.JobToCtld().has_gres_per_node()) {
    *step.mutable_gres_per_node() = job.JobToCtld().gres_per_node();
  }
  if (job.JobToCtld().has_cpus_per_task()) {
    step.set_cpus_per_task(job.JobToCtld().cpus_per_task());
  }
  if (job.JobToCtld().has_mem_per_cpu()) {
    step.set_mem_per_cpu(job.JobToCtld().mem_per_cpu());
  }

  step.set_type(job.type);
  step.set_uid(uid);
  step.set_name(name);
  step.set_node_num(node_num);
  step.set_ntasks(ntasks);
  step.set_ntasks_per_node(ntasks_per_node_max);

  step.set_requeue_if_failed(requeue_if_failed);
  step.set_get_user_env(get_user_env);
  step.mutable_gids()->Assign(gids.begin(), gids.end());

  if (job.type == crane::grpc::Batch) {
    step.mutable_batch_meta()->CopyFrom(job.JobToCtld().batch_meta());
  } else if (job.IsInteractive()) {
    step.mutable_interactive_meta()->CopyFrom(
        job.JobToCtld().interactive_meta());
  } else if (job.IsContainer()) {
    // Primary step of a container job comes from ccon/cbatch.
    if (job.JobToCtld().has_batch_meta()) {
      // cbatch has batch_meta.
      step.mutable_batch_meta()->CopyFrom(job.JobToCtld().batch_meta());
    }
    if (job.JobToCtld().has_container_meta()) {
      // ccon has container_meta.
      step.mutable_container_meta()->CopyFrom(job.JobToCtld().container_meta());
    }
  }
  if (job.JobToCtld().has_io_meta()) {
    step.mutable_io_meta()->CopyFrom(job.JobToCtld().io_meta());
  }
  step.set_sh_script(job.JobToCtld().sh_script());
  step.mutable_cpu_binding()->CopyFrom(job.JobToCtld().cpu_binding());

  step.set_extra_attr(job.extra_attr);
  step.set_cmd_line(job.cmd_line);
  step.set_cwd(job.cwd);
  step.mutable_env()->insert(env.begin(), env.end());
  step.set_excludes(job.JobToCtld().excludes());
  step.set_nodelist(job.JobToCtld().nodelist());
  step.set_task_prolog(job.JobToCtld().task_prolog());
  step.set_task_epilog(job.JobToCtld().task_epilog());

  if (deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
    step.mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(deadline_time));
  }
  *MutableStepToCtld() = std::move(step);
}

bool CommonStepInCtld::IsPrimaryStep() const noexcept {
  return step_type == crane::grpc::StepType::PRIMARY;
}

std::pair<crane::grpc::JobStatus, uint32_t>
CommonStepInCtld::ResolveInteractiveFinalResult() const {
  auto final_status =
      PendingFinalStatus().value_or(crane::grpc::JobStatus::Completed);
  uint32_t final_exit_code =
      PendingFinalStatus().has_value() ? PendingFinalExitCode() : 0U;
  if (IsPrimaryStep() && final_status == crane::grpc::JobStatus::Cancelled &&
      job != nullptr && !job->CancelRequested() &&
      job->DaemonStep() != nullptr) {
    if (auto daemon_fail = job->DaemonStep()->CascadeFailureResult();
        daemon_fail.has_value()) {
      return *daemon_fail;
    }
  }
  return {final_status, final_exit_code};
}

std::optional<StepInteractiveMeta::StepCancelArgs>
CommonStepInCtld::TakeInteractiveDaemonFailureCancelArgs() {
  if (!IsPrimaryStep() || !ia_meta.has_value()) return std::nullopt;
  auto& meta = ia_meta.value();
  if (meta.has_been_cancelled_on_front_end || !meta.cb_step_cancel) {
    return std::nullopt;
  }
  meta.has_been_cancelled_on_front_end = true;
  StepInteractiveMeta::StepCancelArgs cancel_args{.job_id = job_id,
                                                  .step_id = StepId()};
  if (job != nullptr && !job->CancelRequested() &&
      job->DaemonStep() != nullptr) {
    if (auto daemon_fail = job->DaemonStep()->CascadeFailureResult();
        daemon_fail.has_value()) {
      cancel_args.final_status = daemon_fail->first;
      cancel_args.final_exit_code = daemon_fail->second;
    }
  }
  return cancel_args;
}

void CommonStepInCtld::SetFieldsByStepToCtld(
    const crane::grpc::StepToCtld& step_to_ctld) {
  /*Fields in StepInCtld*/
  type = step_to_ctld.type();
  job_id = step_to_ctld.job_id();
  name = step_to_ctld.name();

  cmd_line = step_to_ctld.cmd_line();
  cwd = step_to_ctld.cwd();

  uid = step_to_ctld.uid();
  gids = step_to_ctld.gids() | std::ranges::to<std::vector>();

  requeue_if_failed = step_to_ctld.requeue_if_failed();

  get_user_env = step_to_ctld.get_user_env();
  env = step_to_ctld.env() | std::ranges::to<std::unordered_map>();

  extra_attr = step_to_ctld.extra_attr();

  time_limit = absl::Seconds(step_to_ctld.time_limit().seconds());
  node_num = step_to_ctld.node_num();
  ntasks_per_node_max = step_to_ctld.ntasks_per_node();
  ntasks = step_to_ctld.ntasks();
  external_launcher = step_to_ctld.external_launcher();

  req_node_res_view.SetToZero();
  req_task_res_view.SetToZero();

  if (step_to_ctld.has_mem_per_node()) {
    req_node_res_view.SetMemoryBytes(step_to_ctld.mem_per_node());
    req_node_res_view.SetMemorySwBytes(step_to_ctld.mem_per_node());
  }
  if (step_to_ctld.has_gres_per_node()) {
    req_node_res_view.GetGresMap() =
        FromGrpcGresMap(step_to_ctld.gres_per_node());
  }

  if (step_to_ctld.has_cpus_per_task()) {
    req_task_res_view.SetCpuCount(cpu_t(step_to_ctld.cpus_per_task()));
  } else {
    req_task_res_view.SetCpuCount(cpu_t(1));
  }

  if (step_to_ctld.has_mem_per_cpu()) {
    uint64_t mem_per_task =
        static_cast<double>(req_task_res_view.GetCpuCount()) *
        step_to_ctld.mem_per_cpu();
    req_task_res_view.SetMemoryBytes(mem_per_task);
    req_task_res_view.SetMemorySwBytes(mem_per_task);
  }

  {
    std::list<std::string> included_list{};
    util::ParseHostList(step_to_ctld.nodelist(), &included_list);
    included_nodes = included_list | std::ranges::to<std::unordered_set>();
  }

  {
    std::list<std::string> excluded_list{};
    util::ParseHostList(step_to_ctld.excludes(), &excluded_list);
    excluded_nodes = excluded_list | std::ranges::to<std::unordered_set>();
  }

  if (step_to_ctld.type() == crane::grpc::JobType::Container)
    container_meta =
        static_cast<ContainerMetaInJob>(step_to_ctld.container_meta());

  SetStepType(crane::grpc::StepType::COMMON);

  SetRequeueCount(0);
  SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
  SetPendingFinalExitCode(0U);
  SetStatus(crane::grpc::JobStatus::Pending);
  SetHeld(false);
  SetStartTime(absl::Now());

  task_prolog = step_to_ctld.task_prolog();
  task_epilog = step_to_ctld.task_epilog();

  *MutableStepToCtld() = step_to_ctld;
  if (!StepToCtld().has_cpu_binding())
    MutableStepToCtld()->mutable_cpu_binding()->set_mode(
        crane::grpc::CpuBinding::THREADS);
}

crane::grpc::StepToD CommonStepInCtld::GetStepToD(
    const CranedId& craned_id) const {
  crane::grpc::StepToD step_to_d;

  auto* mutable_res_in_node = step_to_d.mutable_res();
  *mutable_res_in_node = static_cast<crane::grpc::ResourceInNodeV3>(
      m_allocated_res_.At(craned_id));

  // Set type
  step_to_d.set_type(this->type);
  step_to_d.set_step_type(this->step_type);

  step_to_d.set_job_id(this->job_id);
  step_to_d.set_requeue_count(job->RequeueCount());
  step_to_d.set_step_id(m_step_id_);
  step_to_d.set_name(this->name);

  step_to_d.set_node_num(this->node_num);
  step_to_d.set_ntasks(this->ntasks);
  step_to_d.set_ntasks_per_node(this->ntasks_per_node_max);
  step_to_d.set_cpus_per_task(this->req_task_res_view.CpuCountDouble());
  step_to_d.set_external_launcher(this->external_launcher);
  if (StepToCtld().has_cpu_binding())
    step_to_d.mutable_cpu_binding()->CopyFrom(StepToCtld().cpu_binding());

  step_to_d.set_uid(uid);
  step_to_d.mutable_gids()->Assign(this->gids.begin(), this->gids.end());

  auto* task_res_map = step_to_d.mutable_task_res_map();
  auto task_it = this->craned_task_map.find(craned_id);
  if (task_it != this->craned_task_map.end()) {
    for (auto task_id : task_it->second) {
      auto& res = this->task_res_map.at(task_id);
      task_res_map->emplace(task_id,
                            static_cast<crane::grpc::ResourceInNodeV3>(res));
    }
  }

  step_to_d.mutable_env()->insert(this->env.begin(), this->env.end());

  step_to_d.set_cwd(this->cwd);
  step_to_d.set_get_user_env(this->get_user_env);
  step_to_d.set_extra_attr(extra_attr);

  step_to_d.set_get_user_env(this->get_user_env);

  SetStepToDNodelist(this->m_craned_ids_, &step_to_d);

  // Build task_node_list: task_node_list[task_id] = node_idx in nodelist.
  // This provides the authoritative task_id -> node mapping for PMIx.
  uint32_t total_task_num = 0;
  for (const auto& [node_name, task_ids] : craned_task_map) {
    total_task_num += task_ids.size();
  }
  step_to_d.mutable_task_node_list()->Resize(total_task_num, 0);
  uint32_t node_index = 0;
  for (const auto& node_name : m_craned_ids_) {
    auto it = this->craned_task_map.find(node_name);
    if (it != this->craned_task_map.end()) {
      for (const auto& task_id : it->second) {
        step_to_d.mutable_task_node_list()->Set(task_id, node_index);
      }
    }
    ++node_index;
  }

  step_to_d.mutable_start_time()->set_seconds(
      ToUnixSeconds(this->m_start_time_));
  step_to_d.mutable_submit_time()->set_seconds(
      ToUnixSeconds(this->m_submit_time_));
  step_to_d.mutable_time_limit()->set_seconds(ToInt64Seconds(this->time_limit));
  if (this->deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
    step_to_d.mutable_deadline_time()->set_seconds(
        ToUnixSeconds(this->deadline_time));
  }

  switch (this->type) {
  case crane::grpc::Batch:
    step_to_d.mutable_batch_meta()->CopyFrom(StepToCtld().batch_meta());
    break;
  case crane::grpc::Interactive:
    step_to_d.mutable_interactive_meta()->CopyFrom(
        StepToCtld().interactive_meta());
    break;
  case crane::grpc::Container:
    if (pod_meta.has_value()) {
      step_to_d.mutable_pod_meta()->CopyFrom(
          crane::grpc::PodJobAdditionalMeta(pod_meta.value()));
    }
    if (container_meta.has_value()) {
      step_to_d.mutable_container_meta()->CopyFrom(
          StepToCtld().container_meta());
    } else if (StepToCtld().has_batch_meta()) {
      // cbatch --pod primary step runs batch script under container job
      step_to_d.mutable_batch_meta()->CopyFrom(StepToCtld().batch_meta());
    }
    break;
  default:
    std::unreachable();
  }

  step_to_d.mutable_signals()->CopyFrom(job->JobToCtld().signals());

  step_to_d.set_task_prolog(task_prolog);
  step_to_d.set_task_epilog(task_epilog);
  if (StepToCtld().has_io_meta()) {
    auto* mutable_meta = step_to_d.mutable_io_meta();
    mutable_meta->CopyFrom(StepToCtld().io_meta());
  }
  step_to_d.set_sh_script(StepToCtld().sh_script());
  if (auto identity = job->GetArrayTaskIdentity(); identity.has_value()) {
    auto* array_task = step_to_d.mutable_array_task();
    array_task->set_array_job_id(identity->array_job_id);
    array_task->set_task_id(identity->task_id);
  }

  return step_to_d;
}

bool CommonStepInCtld::RecordMpiCancellation() {
  // Cancelling one node may break another node's Fence before it receives
  // its own cancellation. Preserve whichever cause the controller saw first.
  return Status() == crane::grpc::Running && (IsPmi2() || IsPmix()) &&
         SetPendingFinalResultIfUnset(crane::grpc::Cancelled,
                                      ExitCode::EC_TERMINATED);
}

std::optional<std::pair<crane::grpc::JobStatus, uint32_t>>
CommonStepInCtld::StepStatusChange(
    crane::grpc::JobStatus new_status, uint32_t exit_code,
    const std::string& reason, const CranedId& craned_id,
    const google::protobuf::Timestamp& timestamp,
    StepStatusChangeContext* context,
    std::optional<crane::grpc::JobStatus> final_status, bool mpi_failure,
    bool is_synthetic, bool node_launch_fault,
    const std::string& node_drain_reason, bool supervisor_unexpected_exit) {
  if (IsFinishedStepStatus(Status())) return std::nullopt;
  if (!m_execute_nodes_.contains(craned_id)) {
    CRANE_WARN("[Step #{}.{}] Ignoring status {} from non-execution node {}.",
               job_id, this->StepId(), util::StepStatusToString(new_status),
               craned_id);
    return std::nullopt;
  }

  /**
   * Step final status
   * finished: step configured successfully, got all step execution status
   * change
   * configure_failed: step failed to configure, terminate the step
   * For both status, job finish if primary step.
   */
  auto step_id = this->StepId();

  // Replace the provisional cancellation code with the actual process status.
  if ((new_status == crane::grpc::Cancelled ||
       (new_status == crane::grpc::Completing &&
        final_status == crane::grpc::Cancelled)) &&
      PendingFinalStatus() == crane::grpc::Cancelled &&
      PendingFinalExitCode() == ExitCode::EC_TERMINATED &&
      exit_code < ExitCode::kCraneExitCodeBase && (IsPmi2() || IsPmix()))
    SetPendingFinalExitCode(exit_code);

  // A task-level MPI failure is a step failure. Record it once and let the
  // scheduler dispatch the same failure cause to every execution node after
  // the state-machine lock is released.
  if ((exit_code == ExitCode::EC_MPI_ERR ||
       (mpi_failure && final_status == crane::grpc::Failed)) &&
      (new_status == crane::grpc::JobStatus::Completing ||
       new_status == crane::grpc::JobStatus::Failed) &&
      this->SetPendingFinalResultIfUnset(crane::grpc::JobStatus::Failed,
                                         exit_code)) {
    CRANE_WARN("[Step #{}.{}] MPI failure from {}; terminating the whole step.",
               job_id, step_id, craned_id);
    for (const auto& node : this->ExecutionNodes()) {
      if (node != craned_id && !m_completing_nodes_.contains(node))
        context->craned_mpi_failure_steps[node][job->JobId()].insert(step_id);
    }
  }

  if (!supervisor_unexpected_exit &&
      new_status == crane::grpc::JobStatus::Completing &&
      final_status.has_value() && IsFinishedStepStatus(*final_status) &&
      *final_status != crane::grpc::JobStatus::Completed) {
    this->SetPendingFinalResultIfUnset(*final_status, exit_code);
  }

  bool step_finished{false};
  bool step_all_completing{false};
  bool allow_release_on_terminal{false};

  CRANE_TRACE("[Step #{}.{}] current status {}, got new status {} from {}",
              job_id, step_id, this->Status(), new_status, craned_id);

  switch (this->Status()) {
  case crane::grpc::JobStatus::Configuring:
    // Configuring -> Starting / Completing / terminal
    if (new_status == crane::grpc::JobStatus::Starting) {
      this->NodeConfigured(craned_id);
    } else if (new_status == crane::grpc::JobStatus::Completing) {
      if (supervisor_unexpected_exit) {
        this->SetPendingFinalResultForSupervisorUnexpectedExit(
            crane::grpc::JobStatus::Failed, exit_code,
            job->CancelRequested() || this->CancelRequested());
        CRANE_ERROR(
            "[Step #{}.{}] Supervisor exited unexpectedly during Configuring "
            "on node {} (exit_code={}, reason={}).",
            job_id, step_id, craned_id, exit_code, reason);
      }
      this->NodeConfiguredWithCleanupIntent(craned_id);
      context->rn_step_raw_ptrs.insert(this);
    } else if (IsFinishedStepStatus(new_status)) {
      if (supervisor_unexpected_exit) {
        this->SetPendingFinalResultForSupervisorUnexpectedExit(
            crane::grpc::JobStatus::Failed, exit_code,
            job->CancelRequested() || this->CancelRequested());
      } else if (new_status != crane::grpc::JobStatus::Completed) {
        this->SetPendingFinalResultIfUnset(new_status, exit_code);
      }
      this->NodeConfiguredWithTerminal(craned_id, timestamp, is_synthetic);
      context->rn_step_raw_ptrs.insert(this);
    } else {
      CRANE_ERROR("Invalid step status transition, current: {}, new: {}",
                  util::StepStatusToString(this->Status()),
                  util::StepStatusToString(new_status));
      return std::nullopt;
    }
    if (this->AllNodesConfigured()) {
      if (this->PendingFinalStatus().has_value()) {
        // Configure failed: enter completing flow.
        // Failed node counts as completing. Cancel other nodes and wait
        // for them to also complete.
        CRANE_INFO("[Step #{}.{}] CONFIGURE_FAILED, entering completing flow.",
                   job_id, step_id);
        this->SetStatus(crane::grpc::JobStatus::Completing);
        // Cancel nodes that have not already reported Completing/terminal.
        for (const auto& node : this->ExecutionNodes()) {
          if (!m_completing_nodes_.contains(node))
            context->craned_cancel_steps[node][job->JobId()].insert(step_id);
        }
        step_all_completing = this->AllNodesCompleting();
        if (step_all_completing) step_finished = this->AllNodesFinished();
      } else if (!m_completing_nodes_.empty()) {
        // A synthetic or recovery path can report Completing while the step is
        // still Configuring. Treat it as cleanup intent, not as readiness to
        // execute.
        CRANE_INFO("[Step #{}.{}] CONFIGURE_COMPLETING, entering cleanup flow.",
                   job_id, step_id);
        this->SetStatus(crane::grpc::JobStatus::Completing);
        for (const auto& node : this->ExecutionNodes()) {
          if (!m_completing_nodes_.contains(node))
            context->craned_cancel_steps[node][job->JobId()].insert(step_id);
        }
        step_all_completing = this->AllNodesCompleting();
        if (step_all_completing) step_finished = this->AllNodesFinished();
      } else {
        // Configuring -> Running
        // All supervisor ready without failure, start execution.
        CRANE_INFO("[Step #{}.{}] is ready to run.", job_id, step_id);
        // No need to set to Configured, make it running and process failed
        // cases by step status change
        this->SetStatus(crane::grpc::JobStatus::Running);
        this->SetPendingFinalStatus(crane::grpc::JobStatus::Invalid);
        this->SetPendingFinalExitCode(0U);
        this->SetRunningNodes(this->ExecutionNodes());

        // Primary: Update job status when primary step is Running.
        if (this->IsPrimaryStep()) {
          job->SetStatus(crane::grpc::JobStatus::Running);
          context->rn_job_raw_ptrs.insert(job);
        }

        if (!job->IsAcceptingNewSteps()) {
          if (this->IsPrimaryStep() && !job->CancelRequested()) {
            if (auto* daemon = job->DaemonStep();
                daemon != nullptr &&
                (daemon->Status() == crane::grpc::JobStatus::Failed ||
                 daemon->PendingFinalStatus() ==
                     crane::grpc::JobStatus::Failed)) {
              daemon->MarkCascadedFailureToPrimary();
            }
          }
          CRANE_INFO(
              "[Step #{}.{}] Cancel or allocation teardown was recorded during "
              "Configuring. Cancelling without launching step execution.",
              job_id, step_id);
          this->SetPendingFinalStatus(crane::grpc::JobStatus::Cancelled);
          this->SetPendingFinalExitCode(ExitCode::EC_TERMINATED);
          for (const auto& node : this->ExecutionNodes())
            context->craned_cancel_steps[node][job_id].insert(step_id);
        } else {
          // Launch step execution
          for (const auto& node : this->ExecutionNodes())
            context->craned_step_exec_map[node][job_id].insert(step_id);
        }

        context->rn_step_raw_ptrs.insert(this);
      }
    }
    break;
  case crane::grpc::JobStatus::Running:
  case crane::grpc::JobStatus::Completing: {
    auto cancel_remaining_nodes = [&] {
      for (const auto& node : this->ExecutionNodes()) {
        if (!m_completing_nodes_.contains(node)) {
          context->craned_cancel_steps[node][job_id].insert(step_id);
        }
      }
    };
    if (new_status == crane::grpc::JobStatus::Completing) {
      this->StepOnNodeCompleting(craned_id);
      context->rn_step_raw_ptrs.insert(this);
      if (supervisor_unexpected_exit) {
        this->SetPendingFinalResultForSupervisorUnexpectedExit(
            crane::grpc::JobStatus::Failed, exit_code,
            job->CancelRequested() || this->CancelRequested());
        CRANE_ERROR(
            "[Step #{}.{}] Supervisor exited unexpectedly on node {} "
            "(exit_code={}, reason={}).",
            job_id, step_id, craned_id, exit_code, reason);
      }
      step_all_completing = this->AllNodesCompleting();
      if (!step_all_completing) {
        if (supervisor_unexpected_exit) {
          cancel_remaining_nodes();
        } else {
          CRANE_DEBUG(
              "[Step #{}.{}] got Completing, waiting for {} more nodes.",
              job_id, step_id,
              this->ExecutionNodes().size() - m_completing_nodes_.size());
        }
      }
    } else {
      if (!IsFinishedStepStatus(new_status)) {
        CRANE_WARN(
            "Node {} reported step status {} which is not a valid status.",
            craned_id, util::StepStatusToString(new_status));
        return std::nullopt;
      }
      if (supervisor_unexpected_exit) {
        this->SetPendingFinalResultForSupervisorUnexpectedExit(
            crane::grpc::JobStatus::Failed, exit_code,
            job->CancelRequested() || this->CancelRequested());
      } else if (new_status != crane::grpc::JobStatus::Completed) {
        this->SetPendingFinalResultIfUnset(new_status, exit_code);
      }
      if (this->Status() == crane::grpc::JobStatus::Running) {
        // Terminal before CTLD observes Completing means the final result is
        // known, but step-level cleanup has not been requested yet.
        this->StepOnNodeCompleting(craned_id);
        this->StepOnNodeFinish(craned_id, timestamp, is_synthetic);
        context->rn_step_raw_ptrs.insert(this);
        step_all_completing = this->AllNodesCompleting();
        if (step_all_completing) step_finished = this->AllNodesFinished();
        if (!step_all_completing) {
          if (supervisor_unexpected_exit) {
            CRANE_ERROR(
                "[Step #{}.{}] Supervisor terminated unexpectedly on node {} "
                "(status={}, exit_code={}, reason={}); cancelling remaining "
                "nodes.",
                job_id, step_id, craned_id, new_status, exit_code, reason);
            cancel_remaining_nodes();
          } else {
            CRANE_WARN(
                "[Step #{}.{}] got terminal {} from {} before cleanup intent, "
                "waiting for {} more nodes to reach Completing.",
                job_id, step_id, new_status, craned_id,
                this->ExecutionNodes().size() - m_completing_nodes_.size());
          }
        }
      } else {
        // Terminal report while Completing: cleanup done on this node.
        const bool changed =
            this->StepOnNodeFinish(craned_id, timestamp, is_synthetic);
        step_finished = this->AllNodesFinished();
        allow_release_on_terminal = true;
        if (!step_finished) {
          if (changed) {
            context->rn_step_raw_ptrs.insert(this);
          }
          CRANE_DEBUG("[Step #{}.{}] got terminal, waiting for {} more nodes.",
                      job_id, step_id, this->RunningNodes().size());
        }
      }
    }
    break;
  }
  default:
    std::unreachable();
    CRANE_ASSERT_MSG(
        false, fmt::format("Invalid step status, current: {}, new status: {}",
                           StepStatusToString(Status()),
                           StepStatusToString(new_status)));
  }

  if (node_launch_fault && (new_status == crane::grpc::JobStatus::Completing ||
                            new_status == crane::grpc::JobStatus::Failed)) {
    std::string drain_reason =
        !node_drain_reason.empty()
            ? node_drain_reason
            : (reason.empty() ? "Step launch failed"
                              : fmt::format("Step launch failed: {}", reason));
    context->node_launch_fault_drains.try_emplace(craned_id,
                                                  std::move(drain_reason));
  }

  // AllNodesCompleting: trigger FreeSteps for step-level cleanup.
  // User proc stopped but step is NOT released — terminal will arrive after
  // cleanup.
  if (step_all_completing) {
    CRANE_INFO("[Step #{}.{}] Status :{},last status:{}, triggering cleanup.",
               job_id, step_id, crane::grpc::JobStatus::Completing,
               this->Status());
    this->SetStatus(crane::grpc::JobStatus::Completing);

    // Notify frontend (interactive steps)
    if (this->ia_meta.has_value()) {
      auto& meta = this->ia_meta.value();
      const auto [step_final_status, step_final_exit_code] =
          this->ResolveInteractiveFinalResult();
      if (!meta.has_been_cancelled_on_front_end) {
        meta.has_been_cancelled_on_front_end = true;
        meta.cb_step_cancel({.job_id = job_id,
                             .step_id = step_id,
                             .final_status = step_final_status,
                             .final_exit_code = step_final_exit_code});
        // Completion ack will send in grpc server triggered by step complete
        // req
        meta.cb_step_completed({.job_id = job_id,
                                .step_id = step_id,
                                .send_completion_ack = false,
                                .cfored_name = meta.cfored_name,
                                .final_status = step_final_status,
                                .final_exit_code = step_final_exit_code});
      } else {
        // Send Completion Ack only after the frontend's intent was persisted.
        meta.cb_step_completed(
            {.job_id = job_id,
             .step_id = step_id,
             .send_completion_ack = !this->completion_persistence_pending,
             .cfored_name = meta.cfored_name,
             .final_status = step_final_status,
             .final_exit_code = step_final_exit_code});
      }
    }

    // FreeSteps for ALL execution nodes (step-level cleanup)
    for (const auto& node : this->ExecutionNodes()) {
      context->craned_step_free_map[node][job_id].insert(step_id);
    }

    // Primary step: also cancel other running common steps
    if (this->IsPrimaryStep()) {
      CRANE_DEBUG("[Job #{}] primary step completing, terminating other steps.",
                  job_id);
      const absl::Time cancel_time =
          absl::FromUnixSeconds(timestamp.seconds()) +
          absl::Nanoseconds(timestamp.nanos());
      CancelPendingSteps_(job, cancel_time, context);
      for (const auto& comm_step : job->Steps() | std::views::values) {
        if (IsFinishedStepStatus(comm_step->Status()) ||
            comm_step->Status() == crane::grpc::JobStatus::Completing) {
          continue;
        }
        if (comm_step->RecordMpiCancellation())
          context->rn_step_raw_ptrs.insert(comm_step.get());
        for (const auto& node : comm_step->ExecutionNodes()) {
          context->craned_cancel_steps[node][comm_step->job_id].emplace(
              comm_step->StepId());
        }
      }
    }
    context->rn_step_raw_ptrs.insert(this);
  }

  // AllNodesFinished (terminal from all nodes = step-level cleanup done).
  // Release step. Primary additionally triggers daemon cleanup.
  if (step_finished && allow_release_on_terminal) {
    FinalizeEndTime_(timestamp, context);
    if (this->PendingFinalStatus().has_value()) {
      this->SetStatus(this->PendingFinalStatus().value());
      this->SetExitCode(this->PendingFinalExitCode());
    } else {
      this->SetStatus(crane::grpc::JobStatus::Completed);
      this->SetExitCode(exit_code);
    }
    CRANE_INFO("[Step #{}.{}] FINISHED with status {}.", job_id, step_id,
               this->Status());

    // A crun step leaves the live query as soon as it finishes. Keep its
    // process outcome on the allocation before releasing the step.
    if ((!IsPrimaryStep() || job->IsCrun()) &&
        job->RecordStepExitStatus(Status(), ExitCode()))
      context->rn_job_raw_ptrs.insert(job);

    // Release step
    context->step_raw_ptrs.insert(this);
    if (this->IsPrimaryStep()) {
      job->SetPrimaryStepStatus(this->Status());
      job->SetPrimaryStepExitCode(this->ExitCode());
      context->rn_job_raw_ptrs.insert(job);
      context->step_ptrs.emplace(job->ReleasePrimaryStep());
    } else {
      context->step_ptrs.insert(job->EraseStep(step_id));
    }
    if (IsFinishedStepStatus(job->PrimaryStepStatus())) {
      CancelPendingSteps_(job, this->EndTime(), context);
    }

    // Trigger daemon FreeSteps only after every non-daemon step has finished
    // so strict step cleanup order (non-daemon -> daemon) always holds.
    if (auto* daemon_step = job->DaemonStep(); daemon_step != nullptr) {
      const bool non_daemon_empty = !job->HasActiveNonDaemonSteps();
      const bool daemon_cleanup_needed = daemon_step->HasPendingCleanup();
      if (non_daemon_empty && daemon_cleanup_needed) {
        daemon_step->RequestCleanupFromPrimaryFinish(context, &timestamp);
      } else if (!non_daemon_empty && daemon_cleanup_needed &&
                 daemon_step->Status() == crane::grpc::JobStatus::Running) {
        // Track deferred daemon teardown so periodic retries keep terminating
        // remaining active non-daemon steps if an earlier cancel RPC was lost.
        context->rn_step_raw_ptrs.insert(daemon_step);
      }
    }

    if (this->IsPmi2() || this->IsPmix())
      g_job_scheduler->GetMpiEndpointsMap().erase({job_id, step_id});
  }

  if (job->AllStepsFinished())
    return job->ResolveFinalJobResult();
  else
    return std::nullopt;
}

void CommonStepInCtld::RecoverFromDb(
    const JobInCtld& job, const crane::grpc::StepInEmbeddedDb& step_in_db) {
  StepInCtld::RecoverFromDb(job, step_in_db);

  // Common steps inherit the job deadline. Older records may not have the
  // effective deadline copied into StepToCtld before they were persisted.
  if (!step_in_db.step_to_ctld().has_deadline_time())
    deadline_time = job.deadline_time;

  /* Fields only in CommonStepInCtld */
  cmd_line = StepToCtld().cmd_line();
  external_launcher = StepToCtld().external_launcher();

  allocated_craneds_regex =
      util::HostNameListToStr(step_in_db.runtime_attr().craned_ids());
}

void CommonStepInCtld::SetFieldsOfStepInfo(
    crane::grpc::StepInfo* step_info) const noexcept {
  StepInCtld::SetFieldsOfStepInfo(step_info);

  /* Fields only in CommonStepInCtld */
  step_info->set_cmd_line(cmd_line);
  step_info->set_craned_list(allocated_craneds_regex);
  *step_info->mutable_allocated_res_view() =
      static_cast<crane::grpc::ResourceView>(m_allocated_res_.View());
}

bool JobInCtld::IsAllocationCleaningUp() const {
  const auto completing = [](const StepInCtld* step) {
    return step && step->Status() == crane::grpc::Completing;
  };
  return completing(PrimaryStep()) || completing(DaemonStep()) ||
         IsFinishedStepStatus(PrimaryStepStatus());
}

bool JobInCtld::IsAcceptingNewSteps() const {
  if (IsAllocationCleaningUp() || CancelRequested()) return false;
  if (const auto* primary = PrimaryStep();
      primary != nullptr && primary->PendingFinalStatus().has_value()) {
    return false;
  }
  const auto* daemon = DaemonStep();
  return daemon == nullptr || (!daemon->HasCompletingNodes() &&
                               !daemon->PendingFinalStatus().has_value() &&
                               !IsFinishedStepStatus(daemon->Status()));
}

std::optional<std::unordered_set<CranedId>> JobInCtld::AllocationCleanupNodes()
    const {
  if (!IsAllocationCleaningUp()) return std::nullopt;

  std::unordered_set<CranedId> nodes;
  const auto append = [&nodes](const StepInCtld* step) {
    if (step && !IsFinishedStepStatus(step->Status()))
      nodes.insert(step->RunningNodes().begin(), step->RunningNodes().end());
  };
  append(DaemonStep());
  append(PrimaryStep());
  for (const auto& [id, step] : m_steps_) append(step.get());
  return nodes;
}

bool JobInCtld::IsX11() const {
  if (!IsInteractive()) return false;
  auto const& ia_meta = this->job_to_ctld.interactive_meta();
  return ia_meta.x11();
}

bool JobInCtld::IsX11WithPty() const {
  if (!IsX11()) return false;
  auto const& ia_meta = this->job_to_ctld.interactive_meta();
  return ia_meta.pty();
}

bool JobInCtld::ShouldLaunchOnAllNodes() const {
  if (IsBatch()) {
    // For cbatch jobs whose --node > 1,
    // only execute the command at the first allocated node.
    return false;

  } else if (IsInteractive()) {
    const auto& ia_meta = JobToCtld().interactive_meta();
    // For calloc jobs we still need to execute a dummy empty job to
    // set up a timer.
    if (ia_meta.interactive_type() == crane::grpc::Calloc) return false;

    // Crun job with pty only launch on first node
    if (ia_meta.pty()) return false;

    // For crun jobs with regular I/O, execute jobs on all allocated nodes.
    return true;

  } else if (IsContainer()) {
    // For container jobs, there is two cases:
    // 1. ccon jobs: always launch on all nodes.
    // 2. cbatch jobs with container support: only launch on the first node.
    return JobToCtld().has_container_meta();

  } else {
    std::unreachable();
  }
}

void JobInCtld::SetJobId(job_id_t id) {
  job_id = id;
  runtime_attr.set_job_id(id);
}

void JobInCtld::SetJobDbId(job_db_id_t id) {
  job_db_id = id;
  runtime_attr.set_job_db_id(id);
}

void JobInCtld::SetUsername(std::string const& val) {
  username = val;
  runtime_attr.set_username(val);
}

void JobInCtld::SetCranedIds(std::vector<CranedId>&& val) {
  runtime_attr.mutable_craned_ids()->Assign(val.begin(), val.end());
  craned_ids = std::move(val);
}

void JobInCtld::CranedIdsClear() {
  craned_ids.clear();
  runtime_attr.mutable_craned_ids()->Clear();
}

void JobInCtld::CranedIdsAdd(CranedId const& i) {
  craned_ids.emplace_back(i);
  *runtime_attr.mutable_craned_ids()->Add() = i;
}

void JobInCtld::SetTaskNodeList(
    const std::unordered_map<CranedId, uint32_t>& task_num_by_craned) {
  auto* task_node_list = runtime_attr.mutable_task_node_list();
  task_node_list->Clear();
  uint32_t node_index = 0;
  for (const auto& craned_id : craned_ids) {
    for (uint32_t i = 0; i < task_num_by_craned.at(craned_id); ++i)
      task_node_list->Add(node_index);
    ++node_index;
  }
}

void JobInCtld::SetPrimaryStepStatus(crane::grpc::JobStatus val) {
  primary_status = val;
  runtime_attr.set_primary_step_status(val);
}

void JobInCtld::SetStatus(crane::grpc::JobStatus val) {
  status = val;
  runtime_attr.set_status(val);
}

void JobInCtld::SetPrimaryStepExitCode(uint32_t val) {
  primary_exit_code = val;
  runtime_attr.set_primary_step_exit_code(val);
}

std::pair<crane::grpc::JobStatus, uint32_t> JobInCtld::ResolveFinalJobResult()
    const {
  const auto* daemon = DaemonStep();
  if (!IsFinishedStepStatus(PrimaryStepStatus())) {
    if (daemon != nullptr) return {daemon->Status(), daemon->ExitCode()};
    return {Status(), ExitCode()};
  }
  if (daemon != nullptr &&
      PrimaryStepStatus() == crane::grpc::JobStatus::Cancelled &&
      !CancelRequested() &&
      (daemon->HasSupervisorUnexpectedExit() ||
       daemon->CascadedFailureToPrimary()) &&
      daemon->Status() == crane::grpc::JobStatus::Failed) {
    return {daemon->Status(), daemon->ExitCode()};
  }
  return {PrimaryStepStatus(), PrimaryStepExitCode()};
}

void JobInCtld::SetExitCode(uint32_t val) {
  exit_code = val;
  runtime_attr.set_exit_code(val);
}

void JobInCtld::SetSubmitTime(absl::Time const& val) {
  submit_time = val;
  runtime_attr.mutable_submit_time()->set_seconds(ToUnixSeconds(submit_time));
}

void JobInCtld::SetSubmitTimeByUnixSecond(uint64_t val) {
  submit_time = absl::FromUnixSeconds(val);
  runtime_attr.mutable_submit_time()->set_seconds(val);
}

void JobInCtld::SetStartTime(absl::Time const& val) {
  start_time = util::accounting::Normalize(val);
  runtime_attr.mutable_start_time()->set_seconds(ToUnixSeconds(start_time));
  runtime_attr.mutable_start_time()->set_nanos(0);
}

void JobInCtld::SetStartTimeByUnixSecond(uint64_t val) {
  val = std::min<uint64_t>(val, kJobMaxTimeStampSec);
  SetStartTime(absl::FromUnixSeconds(static_cast<int64_t>(val)));
}

void JobInCtld::SetEndTime(absl::Time const& val) {
  const absl::Time reported_end = util::accounting::Normalize(val);
  end_time = util::accounting::ClampEnd(start_time, reported_end);
  if (end_time != reported_end) {
    CRANE_WARN(
        "[Job #{}] Corrected reported_end_time={} start_time={} "
        "effective_end_time={} reason=before_start.",
        job_id, absl::ToUnixSeconds(reported_end),
        absl::ToUnixSeconds(start_time), absl::ToUnixSeconds(end_time));
  }
  runtime_attr.mutable_end_time()->set_seconds(ToUnixSeconds(end_time));
  runtime_attr.mutable_end_time()->set_nanos(0);
}

void JobInCtld::SetEndTimeByUnixSecond(uint64_t val) {
  val = std::min<uint64_t>(val, kJobMaxTimeStampSec);
  SetEndTime(absl::FromUnixSeconds(static_cast<int64_t>(val)));
}

bool JobInCtld::RecordStepEndTime(absl::Time end_time) {
  const absl::Time normalized = util::accounting::Normalize(end_time);
  if (normalized > last_step_end_time) {
    last_step_end_time = normalized;
    runtime_attr.mutable_last_step_end_time()->set_seconds(
        ToUnixSeconds(last_step_end_time));
    runtime_attr.mutable_last_step_end_time()->set_nanos(0);
    return true;
  }
  return false;
}

void JobInCtld::SetSuspendTime(absl::Time const& val) {
  suspend_time = val;
  // Use 0 to represent "not suspended" (InfinitePast) in the proto,
  // since a valid suspend timestamp is always > 0.
  if (val == absl::InfinitePast()) {
    runtime_attr.mutable_suspend_time()->set_seconds(0);
  } else {
    runtime_attr.mutable_suspend_time()->set_seconds(ToUnixSeconds(val));
  }
}

void JobInCtld::SetAccumulatedSuspendedDuration(absl::Duration val) {
  if (val < absl::ZeroDuration()) val = absl::ZeroDuration();
  accumulated_suspended_duration = val;
  int64_t secs = absl::ToInt64Seconds(val);
  int32_t nanos =
      static_cast<int32_t>(absl::ToInt64Nanoseconds(val - absl::Seconds(secs)));
  runtime_attr.mutable_accumulated_suspended_duration()->set_seconds(secs);
  runtime_attr.mutable_accumulated_suspended_duration()->set_nanos(nanos);
}

void JobInCtld::SetActualLicenses(
    std::unordered_map<LicenseId, uint32_t>&& actual_licenses) {
  auto* mutable_map = runtime_attr.mutable_actual_licenses();
  mutable_map->clear();
  for (const auto& [id, count] : actual_licenses) {
    mutable_map->insert({id, count});
  }
  licenses_count = std::move(actual_licenses);
}

void JobInCtld::SetHeld(bool val, bool by_admin, std::string_view reason) {
  if (!val && held && pending_reason == HoldReason()) pending_reason.clear();
  held = val;
  runtime_attr.set_held(held);
  runtime_attr.set_held_by_admin(val && by_admin);
  if (val && !reason.empty())
    runtime_attr.set_hold_reason(reason);
  else
    runtime_attr.clear_hold_reason();
}

void JobInCtld::HoldForDeletedReservation() {
  reservation.clear();
  job_to_ctld.clear_reservation();
  runtime_attr.set_reservation("");
  SetReservationCreationOrder(0);
  SetHeld(true, held && runtime_attr.held_by_admin(), "ReservationDeleted");
}

std::string_view JobInCtld::HoldReason() const {
  if (!held) return {};
  if (!runtime_attr.hold_reason().empty()) return runtime_attr.hold_reason();
  return runtime_attr.held_by_admin() ? "JobHeldAdmin" : "JobHeldUser";
}

bool JobInCtld::RecordStepExitStatus(crane::grpc::JobStatus step_status,
                                     uint32_t code) {
  if (!runtime_attr.has_max_step_wait_status()) return false;

  // Scheduler failures have no process wait status. Recovery of old jobs
  // likewise cannot reconstruct outcomes for previously removed steps.
  if ((step_status == crane::grpc::Failed && code == 0) ||
      step_status == crane::grpc::JobStatus::OutOfMemory ||
      code == ExitCode::kTerminationSignalBase ||
      code >= ExitCode::kCraneExitCodeBase) {
    runtime_attr.clear_max_step_wait_status();
    return true;
  }
  const uint32_t wait_status = code < ExitCode::kExitStatusNum
                                   ? code << 8
                                   : code - ExitCode::kTerminationSignalBase;
  if (wait_status <= runtime_attr.max_step_wait_status()) return false;
  runtime_attr.set_max_step_wait_status(wait_status);
  return true;
}

crane::grpc::JobStatus JobInCtld::QueryState(absl::Time now) const {
  if (IsArrayParent()) {
    return ArrayMaterializationComplete() ? Status() : crane::grpc::Pending;
  }
  if ((Status() == crane::grpc::Running ||
       Status() == crane::grpc::Configuring) &&
      EndTime() < now)
    return crane::grpc::Completing;
  return Status();
}

std::vector<step_db_id_t> StepStatusChangeContext::FinishStepArchive(
    bool steps_archived, bool jobs_checkpointed) const {
  std::vector<step_db_id_t> ids;
  if (!steps_archived) return ids;
  for (auto* step : step_raw_ptrs) {
    if (step->StepType() == crane::grpc::DAEMON)
      static_cast<DaemonStepInCtld*>(step)->archive_confirmed = true;
  }
  if (!jobs_checkpointed) return ids;
  // Released steps belong to this batch. A retained daemon belongs to its
  // job and becomes purgeable only in the batch that finishes that job.
  for (const auto& step : step_ptrs) ids.push_back(step->StepDbId());
  const auto add_daemon = [&](const JobInCtld* job) {
    if (auto* daemon = job->DaemonStep(); daemon && daemon->archive_confirmed)
      ids.push_back(daemon->StepDbId());
  };
  for (const auto* job : job_raw_ptrs) add_daemon(job);
  for (const auto& job : requeue_jobs) add_daemon(job.get());
  return ids;
}

bool JobInCtld::RecoverTerminalStepOutcomes(
    const std::vector<crane::grpc::StepInEmbeddedDb>& steps) {
  const crane::grpc::RuntimeAttrOfStep* daemon = nullptr;
  bool active_peer = false;
  bool changed = false;
  for (const auto& step : steps) {
    const auto& attr = step.runtime_attr();
    if (attr.requeue_count() != RequeueCount()) continue;
    if (!IsFinishedStepStatus(attr.status())) {
      if ((attr.step_type() == crane::grpc::COMMON ||
           attr.step_type() == crane::grpc::PRIMARY) &&
          attr.status() != crane::grpc::Pending)
        active_peer = true;
      continue;
    }
    const absl::Time step_end =
        absl::FromUnixSeconds(attr.end_time().seconds());
    changed |= RecordStepEndTime(step_end);
    if (attr.step_type() == crane::grpc::DAEMON) {
      daemon = &attr;
      continue;
    }
    if (attr.step_type() == crane::grpc::PRIMARY &&
        (PrimaryStepStatus() != attr.status() ||
         PrimaryStepExitCode() != attr.exit_code())) {
      SetPrimaryStepStatus(attr.status());
      SetPrimaryStepExitCode(attr.exit_code());
      changed = true;
    }
    if (attr.step_type() == crane::grpc::COMMON ||
        (attr.step_type() == crane::grpc::PRIMARY && IsCrun()))
      changed |= RecordStepExitStatus(attr.status(), attr.exit_code());
  }
  if (!daemon) return changed;
  const bool primary_finished = IsFinishedStepStatus(PrimaryStepStatus());
  if (active_peer) return changed;

  // The daemon reports the allocation result if the primary never finished,
  // or if an unexpected daemon supervisor exit cancelled the primary step.
  if (primary_finished &&
      !(PrimaryStepStatus() == crane::grpc::JobStatus::Cancelled &&
        !CancelRequested() && daemon->supervisor_unexpected_exit() &&
        daemon->status() == crane::grpc::JobStatus::Failed)) {
    SetStatus(PrimaryStepStatus());
    SetExitCode(PrimaryStepExitCode());
  } else {
    SetStatus(daemon->status());
    SetExitCode(daemon->exit_code());
  }
  SetEndTime(LastStepEndTime());
  if (ShouldRequeue()) SetRequeueRequested(true);
  return true;
}

bool JobInCtld::RequeueEligible() const {
  return type == crane::grpc::Batch && !job_to_ctld.no_requeue() &&
         (g_config.CtldConf.JobRequeue || requeue_if_failed);
}

bool JobInCtld::ShouldRequeue() const {
  if (!RequeueEligible()) return false;
  if (requeue_requested) return true;

  // System-level failures trigger requeue if the cluster default allows
  // requeue or the job explicitly requested it.
  if (exit_code == ExitCode::EC_CRANED_DOWN ||
      exit_code == ExitCode::EC_RPC_ERR)
    return true;

  // Step 0 (DAEMON) node-level launch failures occur before the primary user
  // workload step finishes (or is even created); requeue onto a healthy node.
  if (!IsFinishedStepStatus(PrimaryStepStatus()) &&
      status == crane::grpc::Failed &&
      (exit_code == ExitCode::EC_SPAWN_FAILED ||
       exit_code == ExitCode::EC_CGROUP_ERR))
    return true;

  return requeue_if_failed && status != crane::grpc::Completed &&
         status != crane::grpc::Cancelled;
}

void JobInCtld::ResetForRequeue() {
  requeue_count++;
  runtime_attr.set_requeue_count(requeue_count);

  requeue_requested = false;
  runtime_attr.set_requeue_requested(false);
  SetCancelRequested(false);

  m_daemon_step_.reset();
  m_primary_step_.reset();
  m_steps_.clear();
  while (!pending_step_ids_.empty()) pending_step_ids_.pop();
  SetStepResAvail(ResourceV3{});

  CranedIdsClear();
  executing_craned_ids.clear();
  allocated_craneds_regex.clear();
  nodes_alloc = 0;
  SetAllocatedRes(ResourceV3{});
  allocated_res_view = ResourceView{};
  pending_reason.clear();

  licenses_count.clear();
  runtime_attr.mutable_actual_licenses()->clear();
  runtime_attr.mutable_task_node_list()->Clear();

  SetStatus(crane::grpc::Pending);
  SetExitCode(0);
  SetPrimaryStepStatus(crane::grpc::JobStatus{});
  SetPrimaryStepExitCode(0);
  SetSubmitTime(absl::Now());
  SetStartTimeByUnixSecond(0);
  SetEndTimeByUnixSecond(0);
  runtime_attr.mutable_suspend_time()->Clear();
  suspend_time = absl::InfinitePast();
  runtime_attr.clear_last_step_end_time();
  last_step_end_time = absl::InfinitePast();
  runtime_attr.clear_accumulated_suspended_duration();
  accumulated_suspended_duration = absl::ZeroDuration();
  legacy_time_constraints_need_resync = false;
}

bool JobInCtld::ArrayMaterializationComplete() const {
  return runtime_attr.has_array_children_expanded() &&
         runtime_attr.array_children_expanded();
}

void JobInCtld::SetArrayMaterializationComplete(bool complete) {
  if (complete) {
    runtime_attr.set_array_children_expanded(true);
  } else {
    runtime_attr.clear_array_children_expanded();
  }
}

void JobInCtld::SetArrayTaskIdentity(job_id_t val, array_task_id_t task_id) {
  auto* array_task = runtime_attr.mutable_array_task();
  array_task->set_array_job_id(val);
  array_task->set_task_id(task_id);
}

std::optional<JobInCtld::ArrayTaskIdentity> JobInCtld::GetArrayTaskIdentity()
    const {
  if (!runtime_attr.has_array_task()) {
    return std::nullopt;
  }
  return ArrayTaskIdentity{runtime_attr.array_task().array_job_id(),
                           runtime_attr.array_task().task_id()};
}

RunPrologEpilogArgs JobInCtld::GetControllerHookArgs(bool is_epilog) const {
  // Never copy the submitted environment into a service-account process.
  // Even variables named CRANE_* or SLURM_* can be supplied by a job user.
  std::unordered_map<std::string, std::string> hook_env;
  auto add = [&](std::string_view suffix, std::string value) {
    hook_env.emplace(fmt::format("CRANE_{}", suffix), value);
    if (g_config.EnableSlurmCompatibleEnv)
      hook_env.emplace(fmt::format("SLURM_{}", suffix), std::move(value));
  };

  add("CLUSTER_NAME", g_config.CraneClusterName);
  add("JOB_ID", std::to_string(job_id));
  add("JOB_UID", std::to_string(uid));
  add("JOB_GID", std::to_string(gid));
  if (!username.empty()) add("JOB_USER", username);

  add("JOB_NAME", name);
  add("JOB_ACCOUNT", account);
  add("JOB_PARTITION", partition_id);
  add("JOB_QOS", qos);
  add("JOB_NUM_NODES", std::to_string(craned_ids.size()));
  hook_env.emplace("CRANE_JOB_NODELIST", absl::StrJoin(craned_ids, ";"));
  add("JOB_WORK_DIR", cwd);
  hook_env.emplace("CRANE_WORKING_DIR", cwd);
  if (g_config.EnableSlurmCompatibleEnv) {
    hook_env.emplace("SLURM_JOBID", std::to_string(job_id));
    hook_env.emplace("SLURM_JOB_NODELIST", absl::StrJoin(craned_ids, ","));
  }
  if (auto identity = GetArrayTaskIdentity()) {
    add("ARRAY_JOB_ID", std::to_string(identity->array_job_id));
    add("ARRAY_TASK_ID", std::to_string(identity->task_id));
  }

  const auto& hooks = g_config.JobLifecycleHook;
  return RunPrologEpilogArgs{
      .scripts = is_epilog ? hooks.CranectldEpilogs : hooks.CranectldPrologs,
      .envs = std::move(hook_env),
      .timeout_sec =
          hooks.PrologEpilogTimeout > 0
              ? hooks.PrologEpilogTimeout
              : (is_epilog ? hooks.EpilogTimeout : hooks.PrologTimeout),
      .run_uid = geteuid(),
      .run_gid = getegid(),
      .output_size = hooks.MaxOutputSize};
}

void JobInCtld::SetCachedPriority(double val) {
  cached_priority = val;
  runtime_attr.set_cached_priority(val);
}

void JobInCtld::SetAllocatedRes(ResourceV3&& val) {
  *runtime_attr.mutable_allocated_res() =
      static_cast<crane::grpc::ResourceV3>(val);
  allocated_res = std::move(val);
  m_node_affinities_.clear();
}

void JobInCtld::SetDependency(const crane::grpc::Dependencies& grpc_deps) {
  if (grpc_deps.is_or()) {
    dependencies.is_or = true;
    dependencies.ready_time = absl::InfiniteFuture();
  } else {
    dependencies.is_or = false;
    dependencies.ready_time = absl::InfinitePast();
  }
  for (const auto& dep : grpc_deps.deps()) {
    dependencies.deps[dep.job_id()] = {dep.type(), dep.delay_seconds()};
  }
}

void JobInCtld::UpdateDependency(job_id_t dep_job_id, absl::Time event_time) {
  dependencies.update(dep_job_id, event_time);
}

void JobInCtld::AddDependent(crane::grpc::DependencyType dep_type,
                             job_id_t dep_job_id) {
  if (dep_type == crane::grpc::DependencyType::AFTER &&
      status != crane::grpc::JobStatus::Pending) {
    // already satisfied
    g_job_scheduler->AddDependencyEvent(dep_job_id, job_id, start_time);
  } else {
    dependents[dep_type].push_back(dep_job_id);
  }
}

void JobInCtld::TriggerDependencyEvents(
    const crane::grpc::DependencyType& dep_type, absl::Time event_time) {
  for (job_id_t dependent_id : dependents[dep_type]) {
    g_job_scheduler->AddDependencyEvent(dependent_id, job_id, event_time);
  }
}

absl::Time TerminalDependencyEventTime(crane::grpc::DependencyType type,
                                       crane::grpc::JobStatus status,
                                       uint32_t exit_code,
                                       absl::Time end_time) {
  // An OOM-killed child can leave its batch shell's exit code at zero.
  const bool success = status == crane::grpc::Completed && exit_code == 0;
  switch (type) {
  case crane::grpc::AFTER_ANY:
    return end_time;
  case crane::grpc::AFTER_OK:
    return success ? end_time : absl::InfiniteFuture();
  case crane::grpc::AFTER_NOT_OK:
    return success ? absl::InfiniteFuture() : end_time;
  default:
    return absl::InfiniteFuture();
  }
}

void JobInCtld::TriggerTerminalDependencyEvents(absl::Time end_time) {
  for (auto type : {crane::grpc::AFTER_ANY, crane::grpc::AFTER_OK,
                    crane::grpc::AFTER_NOT_OK})
    TriggerDependencyEvents(type, TerminalDependencyEventTime(
                                      type, Status(), ExitCode(), end_time));
}

void JobInCtld::SetMemoryPerCpu(uint64_t bytes, uint64_t partition_max) {
  if (partition_max != 0) bytes = std::min(bytes, partition_max);
  effective_memory_per_cpu = bytes;
  uint64_t per_task = req_task_res_view.CpuCountDouble() * bytes;
  req_task_res_view.SetMemoryBytes(per_task);
  req_task_res_view.SetMemorySwBytes(per_task);
}

void JobInCtld::SetFieldsByJobToCtld(crane::grpc::JobToCtld const& val) {
  job_to_ctld = val;
  runtime_attr.set_max_step_wait_status(0);

  partition_id = (val.partition_name().empty()) ? g_config.DefaultPartition
                                                : val.partition_name();

  SetTimeLimit(absl::Seconds(val.time_limit().seconds()));

  type = val.type();

  if (IsContainer()) {
    if (val.has_pod_meta()) pod_meta = PodMetaInJob(val.pod_meta());
    if (val.has_container_meta()) {
      meta.emplace<ContainerMetaInJob>(
          ContainerMetaInJob(val.container_meta()));
    } else {
      meta.emplace<std::monostate>();
    }
  }

  node_num_min = val.node_num_min();
  node_num_max = std::max(node_num_min, val.node_num_max());
  node_num = node_num_min == node_num_max ? node_num_min : 0;
  ntasks = val.ntasks();
  ntasks_per_node_max = val.ntasks_per_node();

  req_node_res_view.SetToZero();
  req_task_res_view.SetToZero();

  if (val.has_mem_per_node()) {
    req_node_res_view.SetMemoryBytes(val.mem_per_node());
    req_node_res_view.SetMemorySwBytes(val.mem_per_node());
  }
  if (val.has_gres_per_node()) {
    req_node_res_view.GetGresMap() = FromGrpcGresMap(val.gres_per_node());
  }

  if (val.has_cpus_per_task()) {
    req_task_res_view.SetCpuCount(cpu_t(val.cpus_per_task()));
  } else {
    req_task_res_view.SetCpuCount(cpu_t(1));
  }

  effective_memory_per_cpu.reset();
  if (val.has_mem_per_cpu()) SetMemoryPerCpu(val.mem_per_cpu());

  uid = val.uid();
  password_entry = std::make_unique<PasswordEntry>(uid);
  if (password_entry && password_entry->Valid()) {
    SetUsername(password_entry->Username());
  }

  // The first requested GID is the effective execution group. It may differ
  // from the passwd primary group and is kept as the scalar projection below.
  gids = {val.gids().begin(), val.gids().end()};
  gid = gids.empty() ? 0 : gids.front();

  account = val.account();
  name = val.name();
  SetQos(val.qos());

  cmd_line = val.cmd_line();
  cwd = val.cwd();

  for (const auto& [k, v] : val.env()) env[k] = v;

  get_user_env = val.get_user_env();
  requeue_if_failed = val.requeue_if_failed();

  extra_attr = val.extra_attr();

  reservation = val.reservation();

  if (val.has_begin_time()) {
    begin_time = absl::FromUnixSeconds(val.begin_time().seconds());
  }

  exclusive = val.exclusive();

  submit_hostname = val.submit_hostname();

  if (val.has_deadline_time()) {
    deadline_time = absl::FromUnixSeconds(val.deadline_time().seconds());
  } else {
    deadline_time = absl::FromUnixSeconds(kJobMaxTimeStampSec);
  }

  SetHeld(val.hold());

  SetDependency(val.dependencies());
}

void JobInCtld::SetFieldsByRuntimeAttrOfJob(
    crane::grpc::RuntimeAttrOfJob const& val) {
  runtime_attr = val;

  job_id = runtime_attr.job_id();
  job_db_id = runtime_attr.job_db_id();
  username = runtime_attr.username();

  requeue_count = runtime_attr.requeue_count();
  requeue_requested = runtime_attr.requeue_requested();
  cancel_requested = runtime_attr.cancel_requested();

  primary_status = runtime_attr.primary_step_status();
  status = runtime_attr.status();
  primary_exit_code = runtime_attr.primary_step_exit_code();
  exit_code = runtime_attr.exit_code();

  held = runtime_attr.held();
  pending_reason = HoldReason();
  cached_priority = runtime_attr.cached_priority();

  if (runtime_attr.has_reservation()) {
    reservation = runtime_attr.reservation();
    job_to_ctld.set_reservation(reservation);
  }

  if (status != crane::grpc::JobStatus::Pending) {
    craned_ids.assign(runtime_attr.craned_ids().begin(),
                      runtime_attr.craned_ids().end());
    allocated_craneds_regex = util::HostNameListToStr(craned_ids);

    if (ShouldLaunchOnAllNodes()) {
      for (auto const& craned_id : craned_ids)
        executing_craned_ids.emplace_back(craned_id);
    } else {
      executing_craned_ids.emplace_back(craned_ids.front());
    }

    allocated_res = static_cast<ResourceV3>(runtime_attr.allocated_res());
    allocated_res_view.SetToZero();
    allocated_res_view += allocated_res;
  }

  nodes_alloc = craned_ids.size();
  start_time = absl::FromUnixSeconds(runtime_attr.start_time().seconds());
  end_time = absl::FromUnixSeconds(runtime_attr.end_time().seconds());
  submit_time = absl::FromUnixSeconds(runtime_attr.submit_time().seconds());
  licenses_count = std::unordered_map{runtime_attr.actual_licenses().begin(),
                                      runtime_attr.actual_licenses().end()};

  int64_t suspend_sec = runtime_attr.suspend_time().seconds();
  if (suspend_sec > 0) {
    suspend_time = absl::FromUnixSeconds(suspend_sec);
  } else {
    suspend_time = absl::InfinitePast();
  }

  if (runtime_attr.has_last_step_end_time() &&
      runtime_attr.last_step_end_time().seconds() > 0) {
    last_step_end_time =
        absl::FromUnixSeconds(runtime_attr.last_step_end_time().seconds());
  } else {
    last_step_end_time = absl::InfinitePast();
  }

  if (runtime_attr.has_accumulated_suspended_duration()) {
    const auto& dur = runtime_attr.accumulated_suspended_duration();
    absl::Duration parsed =
        absl::Seconds(dur.seconds()) + absl::Nanoseconds(dur.nanos());
    accumulated_suspended_duration =
        parsed > absl::ZeroDuration() ? parsed : absl::ZeroDuration();
  } else {
    // Recover a lower bound for prior suspension time from legacy records
    // before any deadline-clipped write overwrites end_time.
    absl::Duration inferred = absl::ZeroDuration();
    if (start_time > absl::UnixEpoch() && end_time > absl::UnixEpoch()) {
      inferred = end_time - (start_time + time_limit);
      if (inferred < absl::ZeroDuration()) inferred = absl::ZeroDuration();
    }
    accumulated_suspended_duration = inferred;
  }
  // A recovered running/suspended job may have had an unacknowledged
  // time-constraint update (or a pre-upgrade clipped node limit) before
  // restart, so force a full constraint sync on its next edit.
  legacy_time_constraints_need_resync =
      (status != crane::grpc::JobStatus::Pending);
}

void JobInCtld::SetFieldsOfJobInfo(crane::grpc::JobInfo* job_info) const {
  job_info->set_type(type);
  job_info->set_job_id(job_id);
  job_info->set_name(name);

  job_info->set_account(account);
  job_info->set_partition(partition_id);
  job_info->set_qos(qos);

  job_info->mutable_time_limit()->set_seconds(ToInt64Seconds(time_limit));
  job_info->mutable_submit_time()->CopyFrom(runtime_attr.submit_time());
  job_info->mutable_start_time()->CopyFrom(runtime_attr.start_time());
  job_info->mutable_end_time()->CopyFrom(runtime_attr.end_time());
  job_info->clear_deadline_time();
  if (deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
    job_info->mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(deadline_time));
  }

  job_info->set_uid(uid);
  job_info->set_gid(gid);
  job_info->set_username(username);
  job_info->set_node_num(node_num);
  job_info->set_cmd_line(cmd_line);
  job_info->set_cwd(cwd);
  job_info->mutable_req_nodes()->Assign(included_nodes.begin(),
                                        included_nodes.end());
  job_info->mutable_exclude_nodes()->Assign(excluded_nodes.begin(),
                                            excluded_nodes.end());

  job_info->set_extra_attr(extra_attr);
  job_info->set_reservation(reservation);

  job_info->set_submit_hostname(submit_hostname);
  if (job_to_ctld.has_io_meta())
    *job_info->mutable_io_meta() = job_to_ctld.io_meta();
  if (job_to_ctld.has_cpus_per_task())
    job_info->set_cpus_per_task(job_to_ctld.cpus_per_task());
  if (job_to_ctld.has_submitted_size())
    *job_info->mutable_submitted_size() = job_to_ctld.submitted_size();
  if (job_to_ctld.batch_meta().has_script_path())
    job_info->set_script_path(job_to_ctld.batch_meta().script_path());
  job_info->set_requeue_eligible(RequeueEligible());
  if (runtime_attr.has_max_step_wait_status())
    job_info->set_max_step_wait_status(runtime_attr.max_step_wait_status());
  if (effective_memory_per_cpu)
    job_info->set_memory_per_cpu(*effective_memory_per_cpu);
  if (job_to_ctld.has_gres_per_node())
    *job_info->mutable_gres_per_node() = job_to_ctld.gres_per_node();
  if (Status() == crane::grpc::Pending)
    job_info->mutable_scheduled_nodes()->Assign(scheduled_nodes.begin(),
                                                scheduled_nodes.end());
  if (!job_to_ctld.licenses_count().empty()) {
    auto* request = job_info->mutable_requested_licenses();
    *request->mutable_entries() = job_to_ctld.licenses_count();
    request->set_any_of(job_to_ctld.is_licenses_or());
  }
  *job_info->mutable_licenses_count() = runtime_attr.actual_licenses();

  if (const auto* array_spec = GetArraySpec(); array_spec != nullptr) {
    *job_info->mutable_array_spec() = *array_spec;
  }

  if (auto identity = GetArrayTaskIdentity(); identity.has_value()) {
    auto* array_task = job_info->mutable_array_task();
    array_task->set_array_job_id(identity->array_job_id);
    array_task->set_task_id(identity->task_id);
  }

  // Only pass container meta if it's a container step
  // This is because ccon command requires more info than cqueue/cacct.
  if (IsContainer()) {
    if (pod_meta.has_value()) {
      job_info->mutable_pod_meta()->CopyFrom(
          static_cast<crane::grpc::PodJobAdditionalMeta>(pod_meta.value()));
    } else {
      CRANE_ERROR("Container job #{} missing pod info!", job_info->job_id());
    }
  }

  // Dynamic fields
  if (!dependencies.deps.empty() ||
      dependencies.ready_time != absl::InfinitePast()) {
    auto* dep_status = job_info->mutable_dependency_status();
    dep_status->set_is_or(dependencies.is_or);

    for (const auto& [dep_job_id, dep_info] : dependencies.deps) {
      const auto& [dep_type, delay_seconds] = dep_info;
      auto* dep_cond = dep_status->add_pending();
      dep_cond->set_job_id(dep_job_id);
      dep_cond->set_type(dep_type);
      dep_cond->set_delay_seconds(delay_seconds);
    }

    if (dependencies.ready_time == absl::InfiniteFuture()) {
      dep_status->set_infinite_future(true);
    } else if (dependencies.ready_time == absl::InfinitePast()) {
      dep_status->set_infinite_past(true);
    } else {
      dep_status->mutable_ready_time()->set_seconds(
          absl::ToUnixSeconds(dependencies.ready_time));
    }
  }

  job_info->set_held(held);
  job_info->mutable_execution_node()->Assign(executing_craned_ids.begin(),
                                             executing_craned_ids.end());

  *job_info->mutable_req_total_res_view() =
      static_cast<crane::grpc::ResourceView>(req_total_res_view);

  job_info->set_exit_code(runtime_attr.exit_code());
  job_info->set_priority(cached_priority);  // FIXME: A BUG?

  auto job_status = Status();
  job_info->set_status(job_status);
  if (job_status == crane::grpc::Pending) {
    *job_info->mutable_pending_reason() = held ? HoldReason() : pending_reason;
  } else {
    job_info->set_craned_list(allocated_craneds_regex);
  }
  job_info->set_exclusive(job_to_ctld.exclusive());

  *job_info->mutable_allocated_res_view() =
      static_cast<crane::grpc::ResourceView>(allocated_res_view);

  std::string wckey_info;
  if (using_default_wckey) wckey_info += "*";
  if (!wckey.empty()) wckey_info += wckey;
  job_info->set_wckey(wckey_info);

  auto* mutable_env = job_info->mutable_env();
  for (auto const& [k, v] : env) {
    (*mutable_env)[k] = v;
  }
  job_info->set_ntasks(ntasks);
  job_info->set_requeue_count(requeue_count);
  job_info->set_requeue_if_failed(requeue_if_failed);
}

void JobInCtld::InitAffinityManager(
    const CranedId& craned_id,
    const std::shared_ptr<const CpuNumaMap>& cpu_numa_map) {
  if (m_node_affinities_.contains(craned_id) || !cpu_numa_map ||
      cpu_numa_map->empty() ||
      allocated_res.At(craned_id).GetCpuSet().core_ids.size() <= 1)
    return;
  m_node_affinities_.emplace(
      craned_id,
      std::make_unique<AffinityManager>(
          cpu_numa_map, step_res_avail_.At(craned_id).GetCpuSet().core_ids));
}

const AffinityManager* JobInCtld::GetAffinityManager(
    const CranedId& craned_id) const {
  if (auto it = m_node_affinities_.find(craned_id);
      it != m_node_affinities_.end())
    return it->second.get();

  return nullptr;
}

void JobInCtld::AllocateStepResource(const CranedId& craned_id,
                                     const ResourceInNodeV3& res) {
  step_res_avail_.At(craned_id) -= res;
  if (auto it = m_node_affinities_.find(craned_id);
      it != m_node_affinities_.end())
    it->second->AllocateCpus(res.GetCpuSet().core_ids);
}

std::unique_ptr<CommonStepInCtld> JobInCtld::EraseStep(step_id_t step_id) {
  if (m_steps_.contains(step_id)) {
    auto step =
        std::unique_ptr<CommonStepInCtld>(m_steps_.at(step_id).release());
    if (!step->external_launcher) {
      step_res_avail_ += step->AllocatedRes();
      for (const auto& [craned_id, res] :
           step->AllocatedRes().EachNodeResMap()) {
        if (auto it = m_node_affinities_.find(craned_id);
            it != m_node_affinities_.end())
          it->second->ReleaseCpus(res.GetCpuSet().core_ids);
      }
    }
    m_steps_.erase(step_id);
    return step;
  }
  return nullptr;
}

uint32_t JobInCtld::SchedulePendingSteps(
    std::vector<CommonStepInCtld*>* scheduled_steps) {
  uint32_t popped_count = 0;
  auto now = absl::Now();
  const bool can_schedule =
      IsAcceptingNewSteps() && m_daemon_step_ != nullptr &&
      m_daemon_step_->Status() == crane::grpc::JobStatus::Running;
  while (!pending_step_ids_.empty()) {
    const step_id_t& step_id = pending_step_ids_.front();
    const auto& step = GetStep(step_id);
    if (step == nullptr) {
      // step has been removed
      ++popped_count;
      pending_step_ids_.pop();
      continue;
    }

    // Hold all COMMON steps until DAEMON finishes Configuring (node/controller
    // prologs and pod setup) and enters Running, and stop dispatching once
    // allocation teardown or any DAEMON node completion begins.
    if (!can_schedule) {
      break;
    }

    if (step->external_launcher) {
      // Slurm external-launcher steps overlap the job allocation and do not
      // consume StepResAvail. Each launcher task receives its node's full job
      // allocation; the launcher owns any descendants it later starts.
      ResourceV3 step_alloc_res;
      task_id_t task_id = 0;
      for (const auto& craned_id : CranedIds()) {
        step_alloc_res.AddResourceInNode(craned_id,
                                         AllocatedRes().At(craned_id));
        step->craned_task_map[craned_id].insert(task_id);
        step->task_res_map[task_id] = AllocatedRes().At(craned_id);
        ++task_id;
      }
      step->SetAllocatedRes(step_alloc_res);
      step->SetCranedIds(CranedIds());
      step->allocated_craneds_regex =
          util::HostNameListToStr(step->CranedIds());
      const auto node_set = CranedIds() | std::ranges::to<std::unordered_set>();
      step->SetConfiguringNodes(node_set);
      step->SetExecutionNodes(node_set);
      step->SetStartTime(now);
      step->SetStatus(crane::grpc::JobStatus::Configuring);
      step->deadline_time = deadline_time;
      if (step->ia_meta.has_value()) {
        const auto& meta = step->ia_meta.value();
        meta.cb_step_res_allocated(StepInteractiveMeta::StepResAllocArgs{
            .job_id = step->job_id,
            .step_id = step->StepId(),
            .res_allocate_expt{
                StepInteractiveMeta::StepResAllocArgs::ResAllocInfo{
                    .allocated_craned_regex = step->allocated_craneds_regex,
                    .allocated_craned_ids = step->CranedIds(),
                    .craned_task_map = step->craned_task_map,
                    .ntasks_total = step->ntasks}}});
      }
      pending_step_ids_.pop();
      ++popped_count;
      scheduled_steps->push_back(step);
      continue;
    }

    auto max_ntask_per_node = step->ntasks_per_node_max;
    auto min_ntask_per_node = step->ntasks_per_node_min;
    ResourceV3 step_alloc_res;

    struct NodeInfo {
      uint32_t ntasks_on_node;
      const CranedId* craned_id;
      bool operator<(const NodeInfo& other) const {
        return ntasks_on_node > other.ntasks_on_node;
      }
    };
    std::priority_queue<NodeInfo> candidates;

    uint32_t sum_ntasks = 0;
    for (auto const& craned_id :
         step_res_avail_.EachNodeResMap() | std::views::keys) {
      if (step->excluded_nodes.contains(craned_id)) {
        continue;
      }
      if (!step->included_nodes.empty() &&
          !step->included_nodes.contains(craned_id)) {
        continue;
      }
      ResourceInNodeV3 feasible_res;
      if (!step->req_node_res_view.GetFeasibleResourceInNode(
              step_res_avail_.At(craned_id), &feasible_res)) {
        continue;
      }
      ResourceInNodeV3 res_avail = step_res_avail_.At(craned_id);
      res_avail -= feasible_res;
      uint32_t ntasks_on_node = 0;
      while (ntasks_on_node < max_ntask_per_node &&
             step->req_task_res_view.GetFeasibleResourceInNode(res_avail,
                                                               &feasible_res)) {
        ++ntasks_on_node;
        res_avail -= feasible_res;
      }
      if (ntasks_on_node < min_ntask_per_node) {
        continue;
      }
      candidates.push(
          NodeInfo{.ntasks_on_node = ntasks_on_node, .craned_id = &craned_id});
      sum_ntasks += ntasks_on_node;
      if (candidates.size() > step->node_num) {
        sum_ntasks -= candidates.top().ntasks_on_node;
        candidates.pop();
      }
      if (candidates.size() == step->node_num && sum_ntasks >= step->ntasks) {
        break;
      }
    }
    if (candidates.size() < step->node_num || sum_ntasks < step->ntasks) {
      break;
    }
    uint32_t rest_ntasks =
        step->ntasks - step->node_num * step->ntasks_per_node_min;
    task_id_t cur_task_id = 0;
    while (!candidates.empty()) {
      const auto& info = candidates.top();
      const ResourceInNodeV3& res_avail = step_res_avail_.At(*info.craned_id);
      const auto* affinity = GetAffinityManager(*info.craned_id);
      ResourceInNodeV3 feasible_res;
      step->req_node_res_view.GetFeasibleResourceInNode(res_avail,
                                                        &feasible_res);
      AllocateStepResource(*info.craned_id, feasible_res);
      step_alloc_res.AddResourceInNode(*info.craned_id, feasible_res);
      uint32_t ntasks_on_node =
          step->ntasks_per_node_min +
          std::min(rest_ntasks,
                   info.ntasks_on_node - step->ntasks_per_node_min);
      for (uint32_t i = 0; i < ntasks_on_node; ++i) {
        step->req_task_res_view.GetFeasibleResourceInNode(
            res_avail, &feasible_res, affinity);
        AllocateStepResource(*info.craned_id, feasible_res);
        step->craned_task_map[*info.craned_id].insert(cur_task_id);
        step->task_res_map[cur_task_id] = feasible_res;
        step_alloc_res.AddResourceInNode(*info.craned_id, feasible_res);
        ++cur_task_id;
      }
      rest_ntasks -= ntasks_on_node - step->ntasks_per_node_min;
      candidates.pop();
    }
    CRANE_ASSERT(rest_ntasks == 0);
    CRANE_ASSERT(cur_task_id == step->ntasks);
    std::vector<CranedId> step_craned_ids = step_alloc_res.EachNodeResMap() |
                                            std::views::keys |
                                            std::ranges::to<std::vector>();
    step->SetAllocatedRes(step_alloc_res);
    step->SetCranedIds(step_craned_ids);
    step->allocated_craneds_regex = util::HostNameListToStr(step->CranedIds());
    step->SetConfiguringNodes({step_craned_ids.begin(), step_craned_ids.end()});
    step->SetExecutionNodes({step_craned_ids.begin(), step_craned_ids.end()});
    step->SetStartTime(now);
    step->SetStatus(crane::grpc::JobStatus::Configuring);

    if (step->ia_meta.has_value()) {
      const auto& meta = step->ia_meta.value();
      meta.cb_step_res_allocated(StepInteractiveMeta::StepResAllocArgs{
          .job_id = step->job_id,
          .step_id = step->StepId(),
          .res_allocate_expt{
              StepInteractiveMeta::StepResAllocArgs::ResAllocInfo{
                  .allocated_craned_regex = step->allocated_craneds_regex,
                  .allocated_craned_ids = step->CranedIds(),
                  .craned_task_map = step->craned_task_map,
                  .ntasks_total = step->ntasks}}});
    }
    step->deadline_time = deadline_time;
    pending_step_ids_.pop();
    ++popped_count;
    scheduled_steps->push_back(step);
  }
  return popped_count;
}

}  // namespace Ctld
