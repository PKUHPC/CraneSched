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

#include "JobManager.h"

#include <absl/cleanup/cleanup.h>
#include <pty.h>
#include <sys/wait.h>

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <latch>
#include <new>
#include <set>
#include <utility>

#include "CranedPublicDefs.h"
#include "CtldClient.h"
#include "crane/CriClient.h"
#include "crane/PluginClient.h"
#include "crane/String.h"
#include "crane/Tracing.h"
#include "protos/PublicDefs.pb.h"
#include "protos/Supervisor.pb.h"

namespace Craned {

using Common::kStepRequestCheckIntervalMs;
using namespace std::chrono_literals;

namespace {

constexpr int kUnexpectedSupervisorExitGraceRetryCount = 10;

// Called by the completion timer under m_free_job_step_mtx_. Keep cleanup
// progress separate from the execution result already reported by Supervisor.
bool CheckSupervisorCompletion_(
    CompletingStepState& state, std::chrono::steady_clock::time_point now,
    const StepInstance::SignalWatchedFn& signal_watched_fn = {}) {
  auto* step = state.step;
  if (step == nullptr ||
      step->err_before_supv_start.load(std::memory_order_acquire)) {
    return true;
  }

  const job_id_t job_id = step->job_id;
  const step_id_t step_id = step->step_id;
  const pid_t pid = step->supv_pid.load(std::memory_order_acquire);
  const auto timeout =
      std::chrono::seconds{g_config.CranedConf.SupervisorCompletionTimeoutSec};
  const auto watch_handle = step->GetSupvWatchHandle();
  const bool alive = (signal_watched_fn && watch_handle)
                         ? signal_watched_fn(watch_handle, 0, /*pg=*/false)
                         : (pid > 0 && kill(pid, 0) == 0);
  if (alive) {
    if (!state.sigkill_sent && now - state.completion_started_at >= timeout) {
      CRANE_WARN(
          "[Step #{}.{}] Supervisor is still running after {} seconds of "
          "step completion, sending SIGKILL.",
          job_id, step_id, timeout.count());
      if (signal_watched_fn && watch_handle) {
        signal_watched_fn(watch_handle, SIGKILL, /*pg=*/true);
      } else {
        kill(pid, SIGKILL);
      }
      // A cleanup timeout does not invalidate a known execution result. In
      // particular, replacing Completed/0 with EC_RPC_ERR would requeue a
      // successfully completed batch job when JobRequeue is enabled.
      if (!step->pending_terminal_status.has_value()) {
        step->pending_terminal_status = StepInstance::PendingTerminalStatus{
            .final_status = StepStatus::Failed,
            .exit_code = ExitCode::EC_RPC_ERR,
            .reason = "Supervisor not responding during step completion",
            .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
      }
      state.sigkill_sent = true;
    }
    return false;
  }

  // Supervisor exited. The Completing message may still be in the status
  // change queue; give it time to arrive before declaring the result lost.
  if (!step->pending_terminal_status.has_value() && !step->silent_cleanup) {
    state.status_wait_count++;
    if (state.status_wait_count >= kMaxStatusWaitRetryCount) {
      CRANE_ERROR(
          "[Step #{}.{}] Timed out waiting for pending_terminal_status "
          "after supervisor exit. Forcing Failed.",
          job_id, step_id);
      step->pending_terminal_status = StepInstance::PendingTerminalStatus{
          .final_status = StepStatus::Failed,
          .exit_code = ExitCode::EC_RPC_ERR,
          .reason =
              "Timed out waiting for terminal status after supervisor exit",
          .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
    } else {
      CRANE_TRACE(
          "[Step #{}.{}] Supervisor exited but pending_terminal_status "
          "not set, waiting for next tick.",
          job_id, step_id);
      return false;
    }
  }
  return true;
}

std::optional<std::pair<uint32_t, std::string>>
BuildUnexpectedSupervisorExitInfo_(pid_t pid, int status) {
  if (WIFSIGNALED(status)) {
    int signal = WTERMSIG(status);
    return std::make_pair(
        static_cast<uint32_t>(ExitCode::kTerminationSignalBase + signal),
        fmt::format("Supervisor pid {} exited unexpectedly due to signal {}.",
                    pid, signal));
  }

  if (WIFEXITED(status)) {
    int exit_code = WEXITSTATUS(status);
    return std::make_pair(
        static_cast<uint32_t>(exit_code),
        fmt::format("Supervisor pid {} exited unexpectedly with code {}.", pid,
                    exit_code));
  }

  return std::nullopt;
}

}  // namespace

EnvMap JobInD::GetJobEnvMap() {
  auto env_map = CgroupManager::GetResourceEnvMapByResInNode(job_to_d.res());

  auto daemon_it = step_map.find(kDaemonStepId);
  if (daemon_it == step_map.end() || !daemon_it->second) {
    return env_map;
  }
  auto& daemon_step_to_d = daemon_it->second->step_to_d;
  auto nodelist = daemon_step_to_d.nodelist();
  const auto crane_nodelist = absl::StrJoin(nodelist, ";");
  const auto slurm_nodelist = absl::StrJoin(nodelist, ",");
  auto node_id_to_str = [nodelist]() -> std::string {
    auto it = std::ranges::find(nodelist, g_config.CranedIdOfThisNode);
    if (it == nodelist.end()) {
      return "-1";
    }
    return std::to_string(static_cast<uint32_t>(it - nodelist.begin()));
  };

  ResourceInNodeV3 step_res_v3(daemon_step_to_d.res());
  auto mem_in_node =
      step_res_v3.GetMemoryBytes() / (static_cast<uint64_t>(1024 * 1024));

  cpu_t cpus_on_node = step_res_v3.GetCpuSet().cpu_count;
  const auto cpus_on_node_str =
      fmt::format("{}", static_cast<double>(cpus_on_node));
  auto mem_per_cpu = (cpus_on_node > cpu_t{0})
                         ? (static_cast<double>(mem_in_node) /
                            static_cast<double>(cpus_on_node))
                         : 0.0;

  std::vector<uint32_t> task_counts(daemon_step_to_d.nodelist_size(), 0);
  for (uint32_t node_index : daemon_step_to_d.task_node_list())
    ++task_counts[node_index];
  const auto task_counts_str = absl::StrJoin(task_counts, ",");

  env_map.emplace("CRANE_JOB_ACCOUNT", job_to_d.account());
  env_map.emplace("CRANE_JOB_UID", std::to_string(job_to_d.uid()));
  env_map.emplace("CRANE_JOB_GID", std::to_string(daemon_step_to_d.gids(0)));

  auto time_limit_dur =
      std::chrono::seconds(daemon_step_to_d.time_limit().seconds()) +
      std::chrono::nanoseconds(daemon_step_to_d.time_limit().nanos());
  env_map.emplace(
      "CRANE_JOB_END_TIME",
      std::to_string((std::chrono::system_clock::now() + time_limit_dur)
                         .time_since_epoch()
                         .count()));
  env_map.emplace("CRANE_JOB_START_TIME",
                  std::to_string(daemon_step_to_d.start_time().seconds()));
  env_map.emplace("CRANE_JOB_ID", std::to_string(job_id));
  env_map.emplace("CRANE_JOB_NAME", daemon_step_to_d.name());
  env_map.emplace("CRANE_JOB_NODELIST", crane_nodelist);
  env_map.emplace("CRANE_NODELIST", crane_nodelist);
  env_map.emplace("CRANE_JOB_NUM_NODES",
                  std::to_string(daemon_step_to_d.node_num()));
  env_map.emplace("CRANE_JOB_PARTITION", job_to_d.partition());
  env_map.emplace("CRANE_JOB_QOS", job_to_d.qos());
  env_map.emplace("CRANE_SUBMIT_DIR", daemon_step_to_d.submit_dir());
  env_map.emplace("CRANE_WORKING_DIR", daemon_step_to_d.cwd());
  env_map.emplace("CRANE_CPUS_PER_TASK",
                  std::format("{:.2f}", daemon_step_to_d.cpus_per_task()));
  env_map.emplace("CRANE_JOB_CPUS_PER_NODE", cpus_on_node_str);
  env_map.insert_or_assign("CRANE_MEM_PER_NODE",
                           std::format("{}M", mem_in_node));
  env_map.emplace("CRANE_NTASKS_PER_NODE",
                  std::to_string(daemon_step_to_d.ntasks_per_node()));
  env_map.emplace("CRANE_TASKS_PER_NODE", task_counts_str);
  env_map.emplace("CRANE_GPUS", std::to_string(daemon_step_to_d.total_gpus()));
  env_map.emplace("CRANE_MEM_PER_CPU", std::format("{:.2f}", mem_per_cpu));
  env_map.emplace("CRANE_NTASKS", std::to_string(daemon_step_to_d.ntasks()));
  env_map.emplace("CRANE_CLUSTER_NAME", g_config.CraneClusterName);
  env_map.emplace("CRANE_CPUS_ON_NODE",
                  std::format("{:.2f}", static_cast<double>(cpus_on_node)));
  env_map.emplace("CRANE_NODEID", node_id_to_str());
  env_map.emplace("CRANED_NODENAME", g_config.CranedIdOfThisNode);
  env_map.emplace("CRANE_SUBMIT_HOST", daemon_step_to_d.submit_hostname());
  if (job_to_d.has_array_task()) {
    const auto& array_task = job_to_d.array_task();
    env_map.emplace("CRANE_ARRAY_JOB_ID",
                    std::to_string(array_task.array_job_id()));
    env_map.emplace("CRANE_ARRAY_TASK_ID",
                    std::to_string(array_task.task_id()));
  }

  // SLURM
  if (g_config.EnableSlurmCompatibleEnv) {
    env_map.insert_or_assign("SLURM_CLUSTER_NAME", g_config.CraneClusterName);
    env_map.insert_or_assign("SLURM_JOBID", std::to_string(job_id));
    env_map.insert_or_assign("SLURM_JOB_ID", std::to_string(job_id));
    env_map.insert_or_assign("SLURM_JOB_NAME", daemon_step_to_d.name());
    env_map.insert_or_assign("SLURM_JOB_ACCOUNT", job_to_d.account());
    env_map.insert_or_assign("SLURM_JOB_PARTITION", job_to_d.partition());
    env_map.insert_or_assign("SLURM_ACCOUNT", job_to_d.account());
    env_map.insert_or_assign("SLURM_PARTITION", job_to_d.partition());
    env_map.insert_or_assign("SLURM_JOB_QOS", job_to_d.qos());
    env_map.insert_or_assign("SLURM_JOB_UID", std::to_string(job_to_d.uid()));
    env_map.insert_or_assign("SLURM_JOB_GID",
                             std::to_string(daemon_step_to_d.gids(0)));
    env_map.insert_or_assign("SLURM_JOB_NUM_NODES",
                             std::to_string(daemon_step_to_d.node_num()));
    env_map.insert_or_assign("SLURM_JOB_NODES",
                             std::to_string(daemon_step_to_d.node_num()));
    env_map.insert_or_assign("SLURM_NNODES",
                             std::to_string(daemon_step_to_d.node_num()));
    env_map.insert_or_assign("SLURM_NTASKS",
                             std::to_string(daemon_step_to_d.ntasks()));
    env_map.insert_or_assign("SLURM_NPROCS",
                             std::to_string(daemon_step_to_d.ntasks()));
    env_map.insert_or_assign(
        "SLURM_NTASKS_PER_NODE",
        std::to_string(daemon_step_to_d.ntasks_per_node()));
    env_map.insert_or_assign("SLURM_CPUS_ON_NODE", cpus_on_node_str);
    env_map.insert_or_assign("SLURM_JOB_CPUS_PER_NODE", cpus_on_node_str);
    env_map.insert_or_assign(
        "SLURM_CPUS_PER_TASK",
        fmt::format("{}", daemon_step_to_d.cpus_per_task()));
    env_map.insert_or_assign("SLURM_MEM_PER_NODE", std::to_string(mem_in_node));
    if (daemon_step_to_d.total_gpus() > 0) {
      env_map.insert_or_assign("SLURM_GPUS_ON_NODE",
                               std::to_string(daemon_step_to_d.total_gpus()));
    }
    env_map.insert_or_assign(
        "SLURM_JOB_START_TIME",
        std::to_string(daemon_step_to_d.start_time().seconds()));
    env_map.insert_or_assign("SLURM_SUBMIT_DIR", daemon_step_to_d.submit_dir());
    env_map.insert_or_assign("SLURM_SUBMIT_HOST",
                             daemon_step_to_d.submit_hostname());
    env_map.insert_or_assign("SLURM_NODEID", node_id_to_str());
    env_map.insert_or_assign("SLURMD_NODENAME", g_config.CranedIdOfThisNode);
    env_map.insert_or_assign("SLURM_WORKING_DIR", daemon_step_to_d.cwd());
    env_map.insert_or_assign("SLURM_JOB_NODELIST", slurm_nodelist);
    env_map.insert_or_assign("SLURM_NODELIST", slurm_nodelist);

    env_map.insert_or_assign("SLURM_TASKS_PER_NODE", task_counts_str);
    if (job_to_d.has_array_task()) {
      const auto& array_task = job_to_d.array_task();
      env_map.insert_or_assign("SLURM_ARRAY_JOB_ID",
                               std::to_string(array_task.array_job_id()));
      env_map.insert_or_assign("SLURM_ARRAY_TASK_ID",
                               std::to_string(array_task.task_id()));
    }
  }

  return env_map;
}

JobManager::JobManager() {
  m_uvw_loop_ = uvw::loop::create();

  m_sigchld_handle_ = m_uvw_loop_->resource<uvw::signal_handle>();
  m_sigchld_handle_->on<uvw::signal_event>(
      [this](const uvw::signal_event&, uvw::signal_handle&) {
        EvSigchldCb_();
      });

  if (int rc = m_sigchld_handle_->start(SIGCHLD); rc != 0) {
    CRANE_ERROR("Failed to start the SIGCHLD handle: {}", uv_err_name(rc));
  } else {
    m_sigchld_started_ = true;
  }

  m_sigint_handle_ = m_uvw_loop_->resource<uvw::signal_handle>();
  m_sigint_handle_->on<uvw::signal_event>(
      [this](const uvw::signal_event&, uvw::signal_handle&) { EvSigintCb_(); });
  if (int rc = m_sigint_handle_->start(SIGINT); rc != 0) {
    CRANE_ERROR("Failed to start the SIGINT handle: {}", uv_err_name(rc));
  }

  m_sigterm_handle_ = m_uvw_loop_->resource<uvw::signal_handle>();
  m_sigterm_handle_->on<uvw::signal_event>(
      [this](const uvw::signal_event&, uvw::signal_handle&) { EvSigintCb_(); });
  if (int rc = m_sigterm_handle_->start(SIGTERM); rc != 0) {
    CRANE_ERROR("Failed to start the SIGTERM handle: {}", uv_err_name(rc));
  }

  m_check_supervisor_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_check_supervisor_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle& handle) {
        EvCheckSupervisorRunning_();
      });
  m_check_supervisor_timer_handle_->start(std::chrono::milliseconds{0ms},
                                          std::chrono::milliseconds{200ms});

  // gRPC Alloc step Event
  m_grpc_alloc_step_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_alloc_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanGrpcAllocStepsQueueCb_();
      });

  // Step Status Change Event
  m_step_status_change_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_step_status_change_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanStepStatusChangeQueueCb_();
      });
  m_step_status_change_timer_handle_ =
      m_uvw_loop_->resource<uvw::timer_handle>();
  m_step_status_change_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        EvCleanStepStatusChangeQueueCb_();
      });
  m_step_status_change_timer_handle_->start(
      std::chrono::milliseconds{kStepRequestCheckIntervalMs},
      std::chrono::milliseconds{kStepRequestCheckIntervalMs});

  m_free_jobs_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_free_jobs_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanFreeJobsQueueCb_();
      });
}

void JobManager::Start(std::function<void()> sigint_cb) {
  if (m_uvw_thread_.joinable() || m_is_ending_now_) return;
  m_sigint_cb_ = std::move(sigint_cb);
  {
    std::lock_guard<std::mutex> lock(m_fork_reap_mu_);
    m_sigchld_reaper_active_ = m_sigchld_started_;
  }
  absl::Cleanup reset_active = [this] {
    std::lock_guard<std::mutex> lock(m_fork_reap_mu_);
    m_sigchld_reaper_active_ = false;
  };
  m_uvw_thread_ = std::thread([this]() {
    struct SigchldReaperGuard {
      JobManager* self;
      ~SigchldReaperGuard() noexcept {
        std::lock_guard<std::mutex> lock(self->m_fork_reap_mu_);
        self->m_sigchld_reaper_active_ = false;
        self->m_exit_watcher_.DetachAll();
      }
    } reaper_guard{this};

    util::SetCurrentThreadName("JobMgrLoopThr");
    auto idle_handle = m_uvw_loop_->resource<uvw::idle_handle>();
    idle_handle->on<uvw::idle_event>(
        [this](const uvw::idle_event&, uvw::idle_handle& h) {
          if (m_is_ending_now_) {
            absl::MutexLock lk(&m_free_job_step_mtx_);
            m_cleanup_waiters_closed_ = true;
            h.parent().walk([](auto&& h) { h.close(); });
            return;
          }
          std::this_thread::sleep_for(50ms);
        });
    if (idle_handle->start() != 0) {
      CRANE_ERROR("Failed to start the idle event in JobManager loop.");
    }
    m_uvw_loop_->run();
    AbortPendingCleanupWaitersOnShutdown_();
  });
  std::move(reset_active).Cancel();
}

CraneErrCode JobManager::Recover(
    std::unordered_map<job_id_t, JobInD>&& job_map,
    absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                        std::unique_ptr<StepInstance>>&& step_map) {
  CRANE_INFO("Job allocation [{}] recovered.",
             absl::StrJoin(job_map | std::views::keys, ","));

  for (auto&& job : job_map | std::views::values) {
    job_id_t job_id = job.job_id;
    uid_t uid = job.Uid();
    if (!job.ctrl_ctx) job.ctrl_ctx = std::make_shared<JobControlContext>();
    m_job_map_.Emplace(job_id, std::move(job));

    auto uid_map = m_uid_to_job_ids_map_.GetMapExclusivePtr();
    if (uid_map->contains(uid)) {
      uid_map->at(uid).RawPtr()->emplace(job_id);
    } else {
      uid_map->emplace(uid, absl::flat_hash_set<job_id_t>({job_id}));
    }
  }

  for (auto&& elem : step_map) {
    job_id_t job_id = elem.first.first;
    step_id_t step_id = elem.first.second;
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    CRANE_ASSERT(job);
    absl::MutexLock lk(job->step_map_mtx.get());
    job->step_map.emplace(step_id, std::move(elem.second));
    CRANE_TRACE("[Step #{}.{}] was recovered.", job_id, step_id);
  }
  std::vector<std::pair<job_id_t, crane::grpc::ResourceInNodeV3>>
      invalid_cpu_pool_jobs;
  std::vector<job_id_t> invalid_jobs;
  for (auto& [job_id, job] : *m_job_map_.GetMapExclusivePtr()) {
    if (job.RawPtr()->step_map.empty()) {
      CRANE_WARN("Job #{} has no step after recovery.", job_id);
      if (std::exchange(job.RawPtr()->cpu_pool_claimed, false)) {
        invalid_cpu_pool_jobs.emplace_back(job_id,
                                           job.RawPtr()->job_to_d.res());
      }
      invalid_jobs.push_back(job_id);
    }
  }
  for (auto job_id : invalid_jobs) {
    m_job_map_.Erase(job_id);
  }
  for (const auto& [job_id, res] : invalid_cpu_pool_jobs) {
    CgroupManager::ReleaseJobCpuPool(job_id, res);
  }
  return CraneErrCode::SUCCESS;
}

JobManager::~JobManager() {
  CRANE_DEBUG("JobManager is being destroyed.");
  m_is_ending_now_ = true;
  Wait();
  if (m_uvw_loop_->alive()) {
    m_uvw_loop_->walk([](auto&& handle) { handle.close(); });
    m_uvw_loop_->run();
  }
}

void JobManager::AllocJobs(std::vector<JobInD>&& jobs,
                           crane::grpc::AllocJobsReply* reply) {
  if (m_is_ending_now_.load(std::memory_order_acquire)) {
    CRANE_TRACE("JobManager is ending now, rejecting AllocJobs request.");
    for (const auto& job : jobs) reply->add_failed_job_ids(job.job_id);
    return;
  }
  const auto total_begin = std::chrono::steady_clock::now();
  const size_t job_count = jobs.size();
  const job_id_t first_job_id = jobs.empty() ? 0 : jobs.front().job_id;
  const job_id_t last_job_id = jobs.empty() ? 0 : jobs.back().job_id;

  const auto job_map_lock_begin = std::chrono::steady_clock::now();

  auto job_map_ptr = m_job_map_.GetMapExclusivePtr();
  const auto job_map_lock_end = std::chrono::steady_clock::now();
  const auto uid_map_lock_begin = std::chrono::steady_clock::now();
  auto uid_map_ptr = m_uid_to_job_ids_map_.GetMapExclusivePtr();
  const auto uid_map_lock_end = std::chrono::steady_clock::now();
  absl::flat_hash_set<job_id_t> failed_job_id_set;

  for (const auto& job : jobs) {
    job_id_t job_id = job.job_id;
    if (!job_map_ptr->contains(job_id)) continue;

    auto* old_job = job_map_ptr->at(job_id).RawPtr();
    bool old_job_freeable = false;
    {
      absl::MutexLock lk(old_job->step_map_mtx.get());
      old_job_freeable =
          old_job->step_map.empty() && old_job->cgroup == nullptr;
    }

    if (!old_job_freeable) {
      CRANE_ERROR(
          "[Job #{}] Allocation rejected because the previous job record is "
          "still active or cleaning.",
          job_id);
      reply->add_failed_job_ids(job_id);
      failed_job_id_set.emplace(job_id);
    }
  }

  const auto insert_begin = std::chrono::steady_clock::now();
  for (auto& job : jobs) {
    job_id_t job_id = job.job_id;
    if (failed_job_id_set.contains(job_id)) continue;

    CRANE_TRACE_SCOPE_FROM_REMOTE(alloc_span, "job/alloc",
                                  job.job_to_d.traceparent());
    alloc_span.SetAttribute("job_id", job_id);
    alloc_span.SetAttribute("crane.dimension", "lifecycle");

    uid_t uid = job.Uid();
    if (job_map_ptr->contains(job_id)) {
      CRANE_INFO("[Job #{}] Reclaiming freeable stale job record.", job_id);
      if (auto reclaimed = FreeJobInfoNoLock_(job_id, job_map_ptr, uid_map_ptr);
          reclaimed.has_value() &&
          std::exchange(reclaimed->cpu_pool_claimed, false)) {
        CgroupManager::ReleaseJobCpuPool(job_id, reclaimed->job_to_d.res());
      }
    }

    job_map_ptr->emplace(job_id, std::move(job));
    if (uid_map_ptr->contains(uid)) {
      uid_map_ptr->at(uid).RawPtr()->emplace(job_id);
    } else {
      uid_map_ptr->emplace(uid, absl::flat_hash_set<job_id_t>({job_id}));
    }
  }
  const auto insert_end = std::chrono::steady_clock::now();
  const auto total_end = std::chrono::steady_clock::now();

  const auto job_map_lock_wait_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(job_map_lock_end -
                                                            job_map_lock_begin)
          .count();
  const auto uid_map_lock_wait_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(uid_map_lock_end -
                                                            uid_map_lock_begin)
          .count();
  const auto insert_loop_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(insert_end -
                                                            insert_begin)
          .count();
  const auto total_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                            total_end - total_begin)
                            .count();
  if (job_map_lock_wait_ms > 1000 || uid_map_lock_wait_ms > 1000 ||
      total_ms > 1000) {
    CRANE_WARN(
        "JobManagerAllocJobsDiag job_count={} first_job_id={} "
        "last_job_id={} job_map_lock_wait_ms={} uid_map_lock_wait_ms={} "
        "insert_loop_ms={} total_ms={}",
        job_count, first_job_id, last_job_id, job_map_lock_wait_ms,
        uid_map_lock_wait_ms, insert_loop_ms, total_ms);
  } else {
    CRANE_TRACE(
        "JobManagerAllocJobsDiag job_count={} first_job_id={} "
        "last_job_id={} job_map_lock_wait_ms={} uid_map_lock_wait_ms={} "
        "insert_loop_ms={} total_ms={}",
        job_count, first_job_id, last_job_id, job_map_lock_wait_ms,
        uid_map_lock_wait_ms, insert_loop_ms, total_ms);
  }
}

bool JobManager::FreeJobs(std::set<job_id_t>&& job_ids) {
  if (m_is_ending_now_.load(std::memory_order_acquire)) {
    CRANE_TRACE("JobManager is ending now, ignoring FreeJobs request.");
    return false;
  }

  auto begin_time = std::chrono::steady_clock::now();
  int64_t free_job_info_ms = 0;
  int64_t queue_len = 0;
  bool any_freed = false;
  auto job_map_ptr = m_job_map_.GetMapExclusivePtr();
  auto uid_map_ptr = m_uid_to_job_ids_map_.GetMapExclusivePtr();
  for (job_id_t job_id : job_ids) {
    auto free_info_begin = std::chrono::steady_clock::now();
    if (!job_map_ptr->contains(job_id)) {
      CRANE_DEBUG("[Job #{}] FreeJobs ignored because job is not found.",
                  job_id);
      free_job_info_ms +=
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::now() - free_info_begin)
              .count();
      continue;
    }

    auto* job_ptr = job_map_ptr->at(job_id).RawPtr();
    bool freeable = false;
    size_t step_count = 0;
    bool has_job_cgroup = job_ptr->cgroup != nullptr;
    {
      absl::MutexLock lk(job_ptr->step_map_mtx.get());
      step_count = job_ptr->step_map.size();
      freeable = step_count == 0 && !has_job_cgroup;
    }

    if (!freeable) {
      CRANE_DEBUG(
          "[Job #{}] FreeJobs ignored because job is active or cleaning. "
          "step_count={}, has_job_cgroup={}",
          job_id, step_count, has_job_cgroup);
      free_job_info_ms +=
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::now() - free_info_begin)
              .count();
      continue;
    }

    auto job = FreeJobInfoNoLock_(job_id, job_map_ptr, uid_map_ptr);
    free_job_info_ms += std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - free_info_begin)
                            .count();
    if (!job.has_value()) {
      CRANE_DEBUG("[Job #{}] FreeJobs ignored because job is not found.",
                  job_id);
      continue;
    }

    {
      CRANE_TRACE_SCOPE_FROM_REMOTE(span, "job/free",
                                    job->job_to_d.traceparent());
      span.SetAttribute("job_id", job_id);
    }

    m_free_jobs_queue_.enqueue(FreeJobElem{
        .job = std::move(job.value()),
        .enqueue_time = std::chrono::steady_clock::now(),
        .queue_len_at_enqueue =
            static_cast<int64_t>(m_free_jobs_queue_.size_approx() + 1)});
    queue_len = static_cast<int64_t>(m_free_jobs_queue_.size_approx());
    any_freed = true;
  }

  if (any_freed) m_free_jobs_async_handle_->send();
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - begin_time)
                        .count();
  if (elapsed_ms > 1000 || free_job_info_ms > 1000 || queue_len > 1000) {
    CRANE_WARN(
        "JobManagerFreeJobsDiag phase=enqueue request_job_count={} "
        "free_job_info_ms={} queue_len={} elapsed_ms={}",
        job_ids.size(), free_job_info_ms, queue_len, elapsed_ms);
  } else {
    CRANE_TRACE(
        "JobManagerFreeJobsDiag phase=enqueue request_job_count={} "
        "free_job_info_ms={} queue_len={} elapsed_ms={}",
        job_ids.size(), free_job_info_ms, queue_len, elapsed_ms);
  }
  return true;
}

void JobManager::AllocateStep(
    std::vector<StepToD>&& steps,
    std::unordered_map<job_id_t, std::string> traceparents,
    crane::grpc::AllocateStepReply* reply) {
  auto fail_step = [reply](job_id_t job_id, step_id_t step_id,
                           uint32_t exit_code, std::string reason,
                           bool node_launch_fault = false,
                           std::string node_drain_reason = {}) {
    auto* failure = reply->add_step_failures();
    failure->set_job_id(job_id);
    failure->set_step_id(step_id);
    failure->set_exit_code(exit_code);
    failure->set_reason(std::move(reason));
    failure->set_node_launch_fault(node_launch_fault);
    if (!node_drain_reason.empty()) {
      failure->set_node_drain_reason(std::move(node_drain_reason));
    }
  };

  if (m_is_ending_now_.load(std::memory_order_acquire)) {
    CRANE_TRACE("JobManager is ending now, rejecting AllocateStep request.");
    for (const auto& step : steps) {
      fail_step(step.job_id(), step.step_id(), ExitCode::EC_RPC_ERR,
                "Craned is shutting down");
    }
    return;
  }

  CRANE_TRACE("Allocating step [{}].",
              absl::StrJoin(steps | std::views::transform(GetStepIdStr), ","));

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> accepted_steps;
  bool accepted_any_step = false;
  for (auto& step : steps) {
    job_id_t job_id = step.job_id();
    step_id_t step_id = step.step_id();
    if (accepted_steps[job_id].contains(step_id)) {
      CRANE_WARN("[Step #{}.{}] Duplicate step in AllocateStep request.",
                 job_id, step_id);
      continue;
    }

    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr) {
      CRANE_WARN("Try to allocate step for nonexistent job#{}, ignoring it.",
                 job_id);
      fail_step(job_id, step_id, ExitCode::EC_RPC_ERR,
                "Job allocation not found on craned");
      continue;
    }

    {
      absl::MutexLock lk(job_ptr->step_map_mtx.get());
      if (job_ptr->terminated_step_ids.contains(step_id) ||
          job_ptr->step_map.contains(step_id)) {
        CRANE_DEBUG(
            "[Step #{}.{}] Idempotently ignoring duplicate/late AllocateStep "
            "(already active or terminated).",
            job_id, step_id);
        accepted_steps[job_id].insert(step_id);
        continue;
      }
      if (job_ptr->daemon_closing) {
        CRANE_WARN(
            "[Step #{}.{}] Rejecting AllocateStep because job is closing.",
            job_id, step_id);
        fail_step(job_id, step_id, ExitCode::EC_TERMINATED,
                  "Job is already closing on craned");
        continue;
      }
    }

    const std::vector<uint32_t> requested(step.gids().begin(),
                                          step.gids().end());
    // Check the submitted identity before NSS can discard extra groups.
    if (step.has_pod_meta()) {
      const auto& pod = step.pod_meta();
      auto valid = util::os::ValidateContainerIdentity(
          step.uid(), requested, pod.userns(), pod.run_as_user(),
          pod.run_as_group());
      if (!valid) {
        CRANE_ERROR(
            "[Step #{}.{}] Container identity validation failed during "
            "allocation: {}",
            job_id, step_id, valid.error());
        fail_step(job_id, step_id, ExitCode::EC_PERMISSION_DENIED,
                  valid.error());
        continue;
      }
    }

    // Resolve groups synchronously while acknowledging AllocateStep.
    auto resolved = util::os::ResolveGroups(step.uid(), requested);
    if (!resolved) {
      CRANE_ERROR("[Step #{}.{}] Group validation failed during allocation: {}",
                  job_id, step_id, resolved.error());
      if (IsNodeNssLookupFailure_(resolved.error())) {
        const bool should_drain =
            RecordNssLookupResult_(false, resolved.error());
        std::string drain_reason =
            should_drain
                ? fmt::format("NSS lookup failed: {}", resolved.error())
                : std::string{};
        fail_step(job_id, step_id, ExitCode::EC_SPAWN_FAILED, resolved.error(),
                  should_drain, std::move(drain_reason));
      } else {
        fail_step(job_id, step_id, ExitCode::EC_PERMISSION_DENIED,
                  resolved.error());
      }
      continue;
    }
    RecordNssLookupResult_(true, {});
    if (std::ranges::any_of(requested, [&resolved](gid_t gid) {
          return std::ranges::find(*resolved, gid) == resolved->end();
        })) {
      CRANE_WARN(
          "[Step #{}.{}] Some requested supplementary groups were "
          "removed because they are unavailable on this node.",
          job_id, step_id);
    }

    auto step_inst = std::make_unique<StepInstance>(step);
    step_inst->requested_gids = requested;
    step_inst->resolved_gids = std::move(*resolved);
    step_inst->primary_gid = step_inst->resolved_gids.front();
    step.mutable_gids()->Assign(step_inst->resolved_gids.begin(),
                                step_inst->resolved_gids.end());
    step_inst->step_to_d = std::move(step);
    step_inst->launch_in_progress = true;
    auto tp_it = traceparents.find(job_id);
    step_inst->traceparent =
        (tp_it != traceparents.end() && !tp_it->second.empty())
            ? tp_it->second
            : job_ptr->job_to_d.traceparent();
    std::string traceparent = step_inst->traceparent;

    bool need_run_prolog = false;
    EnvMap job_env;
    {
      absl::MutexLock lk(job_ptr->step_map_mtx.get());
      if (job_ptr->terminated_step_ids.contains(step_id) ||
          job_ptr->step_map.contains(step_id)) {
        accepted_steps[job_id].insert(step_id);
        continue;
      }
      if (job_ptr->daemon_closing) {
        fail_step(job_id, step_id, ExitCode::EC_TERMINATED,
                  "Job is already closing on craned");
        continue;
      }
      if (step_id != kDaemonStepId) {
        need_run_prolog = !job_ptr->is_prolog_run;
        job_env = job_ptr->GetJobEnvMap();
        job_ptr->is_prolog_run = true;
      }
      job_ptr->step_map.emplace(step_id, std::move(step_inst));
    }

    m_grpc_alloc_step_queue_.enqueue(
        EvQueueAllocateStepElem{.job_id = job_id,
                                .step_id = step_id,
                                .need_run_prolog = need_run_prolog,
                                .job_env = std::move(job_env),
                                .traceparent = std::move(traceparent)});
    accepted_steps[job_id].insert(step_id);
    accepted_any_step = true;
  }
  if (accepted_any_step) m_grpc_alloc_step_async_handle_->send();
}

StepCleanupFutureMap JobManager::TerminateStep(
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>>&& steps,
    crane::grpc::TerminateSource terminate_source, bool silent) {
  StepCleanupFutureMap futures;
  std::vector<std::pair<StepKey, StepCleanupPromise>> waiters;
  for (const auto& [job_id, step_ids] : steps) {
    for (step_id_t step_id : step_ids) {
      auto promise = std::make_shared<std::promise<CraneErrCode>>();
      futures[job_id].emplace(step_id, promise->get_future());
      waiters.emplace_back(StepKey{job_id, step_id}, std::move(promise));
    }
  }

  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    if (m_is_ending_now_.load(std::memory_order_acquire) ||
        m_cleanup_waiters_closed_) {
      CRANE_TRACE("JobManager is ending now, ignoring TerminateStep request.");
      for (auto& [_, promise] : waiters) {
        promise->set_value(CraneErrCode::ERR_SHUTTING_DOWN);
      }
      return futures;
    }
    for (auto& [key, promise] : waiters) {
      m_step_cleanup_waiters_[key].emplace_back(std::move(promise));
    }
  }

  struct NonDaemonTerminateRpc {
    job_id_t job_id;
    step_id_t step_id;
    std::shared_ptr<SupervisorStub> stub;
    crane::grpc::TerminateSource source;
  };
  std::vector<NonDaemonTerminateRpc> non_daemon_rpcs;
  DaemonCleanupDispatch daemon_dispatch;
  std::vector<StepKey> immediate_waiters;

  auto make_synthetic_terminal =
      [terminate_source](job_id_t job_id, step_id_t step_id,
                         std::string reason) -> StepStatusChangeQueueElem {
    const bool normal =
        terminate_source == crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;
    return StepStatusChangeQueueElem{
        .job_id = job_id,
        .step_id = step_id,
        .new_status = normal ? StepStatus::Completed : StepStatus::Cancelled,
        .exit_code = normal ? 0U : ExitCode::EC_TERMINATED,
        .reason = std::move(reason),
        .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
  };

  for (const auto& [job_id, step_ids] : steps) {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr) {
      for (step_id_t step_id : step_ids) {
        CRANE_DEBUG(
            "[Step #{}.{}] TerminateStep for nonexistent job, reporting "
            "synthetic terminal.",
            job_id, step_id);
        if (!silent && g_ctld_client) {
          g_ctld_client->StepStatusChangeAsync(make_synthetic_terminal(
              job_id, step_id, "Terminated non-existent job."));
        }
        immediate_waiters.emplace_back(job_id, step_id);
      }
      continue;
    }

    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    for (step_id_t step_id : step_ids) {
      const StepKey key{job_id, step_id};
      if (step_id == kDaemonStepId) {
        job_ptr->daemon_closing = true;
        if (!job_ptr->daemon_terminate_source.has_value()) {
          job_ptr->daemon_terminate_source = terminate_source;
        }
        if (silent) {
          job_ptr->daemon_silent_cleanup = true;
          if (auto it = job_ptr->step_map.find(kDaemonStepId);
              it != job_ptr->step_map.end() && it->second) {
            it->second->silent_cleanup = true;
          }
        }
        TryStartDaemonCleanupLocked_(job_ptr.get(), &daemon_dispatch);
        continue;
      }

      // Non-Daemon step
      if (job_ptr->terminated_step_ids.contains(step_id)) {
        CRANE_DEBUG(
            "[Step #{}.{}] TerminateStep idempotent hit on "
            "terminated_step_ids.",
            job_id, step_id);
        immediate_waiters.push_back(key);
        continue;
      }

      auto step_it = job_ptr->step_map.find(step_id);
      if (step_it == job_ptr->step_map.end() || !step_it->second) {
        // T0: TerminateStep arrived before AllocateStep. Enqueue synthetic
        // terminal and record tombstone under step_map_mtx.
        CRANE_DEBUG(
            "[Step #{}.{}] TerminateStep arrived before AllocateStep (T0); "
            "recording tombstone.",
            job_id, step_id);
        if (!silent && g_ctld_client) {
          g_ctld_client->StepStatusChangeAsync(make_synthetic_terminal(
              job_id, step_id, "Terminated before step allocation."));
        }
        job_ptr->RecordTerminatedStepId(step_id);
        immediate_waiters.push_back(key);
        continue;
      }

      auto* step = step_it->second.get();
      if (silent) {
        step->silent_cleanup = true;
        if (step->silent_cleanup_started_at ==
            std::chrono::steady_clock::time_point{}) {
          step->silent_cleanup_started_at = std::chrono::steady_clock::now();
        }
      }
      if (step->terminal_cleaning) {
        // Already finalizing; waiter will be resolved when finalize finishes.
        continue;
      }
      if (!step->pending_terminate_source.has_value()) {
        step->pending_terminate_source = terminate_source;
      }
      if (!step->launch_in_progress && step->supervisor_stub) {
        non_daemon_rpcs.push_back(
            NonDaemonTerminateRpc{.job_id = job_id,
                                  .step_id = step_id,
                                  .stub = step->supervisor_stub,
                                  .source = *step->pending_terminate_source});
      }
    }
  }

  for (const auto& key : immediate_waiters) {
    ResolveStepCleanupWaiters_(key, CraneErrCode::SUCCESS);
  }
  ExecuteDaemonCleanupDispatch_(std::move(daemon_dispatch));

  for (auto& rpc : non_daemon_rpcs) {
    g_thread_pool->detach_task([rpc = std::move(rpc)]() {
      auto err = rpc.stub->TerminateStep(rpc.source);
      if (err != CraneErrCode::SUCCESS) {
        CRANE_WARN("[Step #{}.{}] Supervisor TerminateStep RPC failed: {}",
                   rpc.job_id, rpc.step_id, CraneErrStr(err));
      }
    });
  }

  return futures;
}

CraneErrCode JobManager::WaitStepCleanupFutures(
    StepCleanupFutureMap&& futures) {
  CraneErrCode result = CraneErrCode::SUCCESS;
  for (auto& [job_id, step_futures] : futures) {
    for (auto& [step_id, future] : step_futures) {
      try {
        auto step_result = future.get();
        if (step_result != CraneErrCode::SUCCESS &&
            result == CraneErrCode::SUCCESS) {
          result = step_result;
        }
      } catch (const std::exception& ex) {
        CRANE_ERROR("[Step #{}.{}] Cleanup future failed: {}", job_id, step_id,
                    ex.what());
        if (result == CraneErrCode::SUCCESS)
          result = CraneErrCode::ERR_SYSTEM_ERR;
      }
    }
  }
  return result;
}

JobCleanupFutureMap JobManager::FreeInvalidJobs(std::set<job_id_t>&& job_ids) {
  JobCleanupFutureMap futures;
  for (job_id_t job_id : job_ids) {
    auto promise = std::make_shared<std::promise<CraneErrCode>>();
    futures.emplace(job_id, promise->get_future());

    {
      absl::MutexLock lk(&m_free_job_step_mtx_);
      if (m_is_ending_now_.load(std::memory_order_acquire) ||
          m_cleanup_waiters_closed_) {
        CRANE_TRACE(
            "JobManager is ending now, ignoring FreeInvalidJobs request.");
        promise->set_value(CraneErrCode::ERR_SHUTTING_DOWN);
        continue;
      }
      ++m_active_invalid_job_cleanups_;
    }

    auto cleanup_job = [this, job_id, promise = std::move(promise)]() mutable {
      util::SetCurrentThreadName("InvJobCleanup");
      absl::Cleanup end_inv_cleanup = [this] {
        absl::MutexLock lk(&m_free_job_step_mtx_);
        if (m_active_invalid_job_cleanups_ > 0) {
          --m_active_invalid_job_cleanups_;
        }
      };

      std::unordered_set<step_id_t> non_daemon_steps;
      std::unordered_set<step_id_t> daemon_steps;
      {
        auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
        if (!job_ptr) {
          CRANE_DEBUG("[Job #{}] Invalid job cleanup skipped; job not found.",
                      job_id);
          promise->set_value(CraneErrCode::SUCCESS);
          return;
        }

        absl::MutexLock lk(job_ptr->step_map_mtx.get());
        for (auto& [step_id, step] : job_ptr->step_map) {
          if (!step) continue;
          step->silent_cleanup = true;
          if (step_id == kDaemonStepId)
            daemon_steps.insert(step_id);
          else
            non_daemon_steps.insert(step_id);
        }
      }

      {
        absl::MutexLock lk(&m_free_job_step_mtx_);
        if (auto it = m_daemon_cleanup_map_.find(job_id);
            it != m_daemon_cleanup_map_.end() && it->second.step != nullptr) {
          it->second.step->silent_cleanup = true;
          daemon_steps.insert(kDaemonStepId);
        }
      }

      CraneErrCode result = CraneErrCode::SUCCESS;
      if (!non_daemon_steps.empty()) {
        std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
            steps_to_free;
        steps_to_free[job_id] = std::move(non_daemon_steps);
        result = WaitStepCleanupFutures(TerminateStep(
            std::move(steps_to_free),
            crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION, /*silent=*/true));
      }

      if (result == CraneErrCode::SUCCESS && !daemon_steps.empty()) {
        std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
            steps_to_free;
        steps_to_free[job_id] = std::move(daemon_steps);
        result = WaitStepCleanupFutures(TerminateStep(
            std::move(steps_to_free),
            crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION, /*silent=*/true));
      }

      if (result == CraneErrCode::SUCCESS) {
        std::optional<StepInstance::DaemonJobCleanupCtx> fallback_cleanup_ctx;
        bool release_job_record = false;
        {
          auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
          if (job_ptr) {
            size_t remaining_steps = 0;
            {
              absl::MutexLock lk(job_ptr->step_map_mtx.get());
              remaining_steps = job_ptr->step_map.size();
            }

            if (remaining_steps != 0) {
              CRANE_ERROR(
                  "[Job #{}] Invalid job cleanup failed; {} steps remain.",
                  job_id, remaining_steps);
              result = CraneErrCode::ERR_SYSTEM_ERR;
            } else {
              const bool cpu_pool_claimed =
                  std::exchange(job_ptr->cpu_pool_claimed, false);
              if (job_ptr->cgroup || cpu_pool_claimed) {
                CRANE_WARN(
                    "[Job #{}] Invalid job has job cgroup or claimed INT CPU "
                    "pool without daemon cleanup context; cleaning up "
                    "directly.",
                    job_id);
                fallback_cleanup_ctx.emplace(StepInstance::DaemonJobCleanupCtx{
                    .resource = job_ptr->job_to_d.res(),
                    .epilog_env = EnvMap{},
                    .job_cgroup = std::move(job_ptr->cgroup),
                    .cpu_pool_claimed = cpu_pool_claimed});
              }

              release_job_record = true;
            }
          }
        }

        if (fallback_cleanup_ctx.has_value()) {
          CleanUpJobEnvironment_(job_id, std::move(*fallback_cleanup_ctx),
                                 false);
        }

        if (result == CraneErrCode::SUCCESS && release_job_record &&
            !FreeJobInfo_(job_id).has_value()) {
          CRANE_DEBUG(
              "[Job #{}] Invalid job record disappeared before release.",
              job_id);
        }
      }

      promise->set_value(result);
    };

    try {
      std::thread(std::move(cleanup_job)).detach();
    } catch (...) {
      absl::MutexLock lk(&m_free_job_step_mtx_);
      if (m_active_invalid_job_cleanups_ > 0) {
        --m_active_invalid_job_cleanups_;
      }
      throw;
    }
  }

  return futures;
}

void JobManager::RecordUnexpectedSupervisorExit_(
    pid_t pid, int status,
    const ChildExitWatcher::WatchHandle& delivered_handle) {
  auto exit_info = BuildUnexpectedSupervisorExitInfo_(pid, status);
  if (!exit_info.has_value()) {
    CRANE_TRACE("Ignoring non-terminal child status {} for pid {}", status,
                pid);
    return;
  }

  auto job_map_ptr = m_job_map_.GetMapSharedPtr();
  for (auto& [job_id, job] : *job_map_ptr) {
    auto* job_ptr = job.RawPtr();
    absl::MutexLock step_lock(job_ptr->step_map_mtx.get());
    for (const auto& [step_id, step] : job_ptr->step_map) {
      if (step == nullptr) continue;
      const auto step_handle = step->GetSupvWatchHandle();
      if (delivered_handle) {
        if (step_handle != delivered_handle) continue;
      } else {
        if (step_handle ||
            step->supv_pid.load(std::memory_order_acquire) != pid) {
          continue;
        }
      }

      const StepStatus step_status =
          step->status.load(std::memory_order_acquire);
      if (step->err_before_supv_start.load(std::memory_order_acquire) ||
          step->daemon_job_cleanup.has_value() ||
          (step->IsDaemonStep() && step_status == StepStatus::Completing) ||
          step->terminal_cleaning || IsFinishedStepStatus(step_status) ||
          step->deferred_terminal_status.has_value()) {
        CRANE_TRACE(
            "[Step #{}.{}] Supervisor pid {} exited after step reached status "
            "{} (terminal_cleaning={}), ignoring.",
            job_id, step_id, pid, step_status, step->terminal_cleaning);
        if (delivered_handle) return;
        continue;
      }

      {
        absl::MutexLock unexpected_lock(&m_unexpected_supervisor_exit_mtx_);
        m_unexpected_supervisor_exit_map_[{job_id, step_id}] = {
            .exit_code = exit_info->first,
            .reason = exit_info->second,
            .retry_count = 0};
      }

      CRANE_WARN(
          "[Step #{}.{}] Supervisor pid {} exited unexpectedly; waiting "
          "briefly for an in-flight final status update before forcing "
          "Failed.",
          job_id, step_id, pid);
      return;
    }
  }

  CRANE_TRACE("Child pid {} exited but is not a tracked supervisor.", pid);
}

void JobManager::HandleUnexpectedSupervisorExits_() {
  struct PendingFailure {
    job_id_t job_id;
    step_id_t step_id;
    uint32_t exit_code;
    std::string reason;
  };

  struct PendingSnapshot {
    StepKey key;
    uint32_t exit_code;
    std::string reason;
    int retry_count;
  };

  std::vector<PendingSnapshot> pending;
  {
    absl::MutexLock unexpected_lock(&m_unexpected_supervisor_exit_mtx_);
    pending.reserve(m_unexpected_supervisor_exit_map_.size());
    for (const auto& [key, info] : m_unexpected_supervisor_exit_map_) {
      pending.emplace_back(PendingSnapshot{.key = key,
                                           .exit_code = info.exit_code,
                                           .reason = info.reason,
                                           .retry_count = info.retry_count});
    }
  }

  std::vector<PendingFailure> failures;
  std::vector<StepKey> resolved_keys;
  std::vector<StepKey> retry_keys;

  for (const auto& entry : pending) {
    const auto& [job_id, step_id] = entry.key;
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr) {
      resolved_keys.emplace_back(entry.key);
      continue;
    }

    bool resolved = false;
    {
      absl::MutexLock step_lock(job_ptr->step_map_mtx.get());
      auto step_it = job_ptr->step_map.find(step_id);
      if (step_it == job_ptr->step_map.end() || step_it->second == nullptr) {
        resolved = true;
      } else {
        auto* step = step_it->second.get();
        const StepStatus step_status =
            step->status.load(std::memory_order_acquire);
        resolved =
            step->err_before_supv_start.load(std::memory_order_acquire) ||
            step->daemon_job_cleanup.has_value() ||
            (step->IsDaemonStep() && step_status == StepStatus::Completing) ||
            step->terminal_cleaning || IsFinishedStepStatus(step_status) ||
            step->deferred_terminal_status.has_value();
      }
    }

    if (resolved) {
      resolved_keys.emplace_back(entry.key);
      continue;
    }

    if (entry.retry_count + 1 < kUnexpectedSupervisorExitGraceRetryCount) {
      retry_keys.emplace_back(entry.key);
      continue;
    }

    failures.emplace_back(PendingFailure{.job_id = job_id,
                                         .step_id = step_id,
                                         .exit_code = entry.exit_code,
                                         .reason = entry.reason});
    resolved_keys.emplace_back(entry.key);
  }

  {
    absl::MutexLock unexpected_lock(&m_unexpected_supervisor_exit_mtx_);
    for (const auto& key : retry_keys) {
      auto it = m_unexpected_supervisor_exit_map_.find(key);
      if (it != m_unexpected_supervisor_exit_map_.end())
        ++it->second.retry_count;
    }
    for (const auto& key : resolved_keys) {
      m_unexpected_supervisor_exit_map_.erase(key);
    }
  }

  for (auto& failure : failures) {
    CRANE_WARN(
        "[Step #{}.{}] Supervisor exited without reporting a final step "
        "status. Marking step Failed.",
        failure.job_id, failure.step_id);
    if (failure.step_id == kDaemonStepId) {
      SendCompletingAndTerminal_(failure.job_id, failure.step_id,
                                 StepStatus::Failed, failure.exit_code,
                                 std::move(failure.reason));
      continue;
    }

    // Non-Daemon step unexpected exit: clean up CRI containers + step cgroup
    // tree, then atomically enqueue Failed/EC_EXEC_ERR and remove from
    // step_map.
    std::string job_cg_str;
    bool is_container = false;
    uid_t uid = 0;
    bool proceed_cleanup = false;
    {
      auto job_ptr = m_job_map_.GetValueExclusivePtr(failure.job_id);
      if (!job_ptr) continue;
      absl::MutexLock step_lock(job_ptr->step_map_mtx.get());
      auto step_it = job_ptr->step_map.find(failure.step_id);
      if (step_it == job_ptr->step_map.end() || !step_it->second) continue;
      auto* step = step_it->second.get();
      if (step->terminal_cleaning || IsFinishedStepStatus(step->status) ||
          step->deferred_terminal_status.has_value()) {
        continue;
      }
      if (step->launch_in_progress) {
        step->deferred_terminal_status = StepInstance::PendingTerminalStatus{
            .final_status = StepStatus::Failed,
            .exit_code = ExitCode::EC_EXEC_ERR,
            .reason = std::move(failure.reason),
            .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
        continue;
      }
      step->terminal_cleaning = true;
      step->GotNewStatus(StepStatus::Completing);
      job_cg_str = job_ptr->path_info.cg_str;
      is_container = step->IsContainer();
      uid = step->step_to_d.uid();
      proceed_cleanup = true;
    }

    if (proceed_cleanup) {
      StepStatusChangeQueueElem terminal_elem{
          .job_id = failure.job_id,
          .step_id = failure.step_id,
          .new_status = StepStatus::Failed,
          .exit_code = ExitCode::EC_EXEC_ERR,
          .reason = std::move(failure.reason),
          .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
      g_thread_pool->detach_task([this, job_id = failure.job_id,
                                  step_id = failure.step_id,
                                  job_cg_str = std::move(job_cg_str),
                                  terminal_elem = std::move(terminal_elem),
                                  is_container, uid]() mutable {
        FinalizeNonDaemonTerminal_(job_id, step_id, std::move(job_cg_str),
                                   std::move(terminal_elem), is_container, uid);
      });
    }
  }
}

void JobManager::CheckSilentCleanupTimeouts_() {
  struct TimedOutSilentStep {
    job_id_t job_id;
    step_id_t step_id;
    pid_t pid;
    ChildExitWatcher::WatchHandle watch_handle;
    std::string job_cg_str;
    bool is_container{false};
    uid_t uid{0};
  };

  std::vector<TimedOutSilentStep> timed_out;
  const auto now = std::chrono::steady_clock::now();
  const auto timeout =
      std::chrono::seconds{g_config.CranedConf.SupervisorCompletionTimeoutSec};
  {
    auto job_map_ptr = m_job_map_.GetMapSharedPtr();
    for (auto& [job_id, job] : *job_map_ptr) {
      auto* job_ptr = job.RawPtr();
      absl::MutexLock lk(job_ptr->step_map_mtx.get());
      for (const auto& [step_id, step] : job_ptr->step_map) {
        if (!step || step->IsDaemonStep() || !step->silent_cleanup ||
            step->launch_in_progress || step->terminal_cleaning) {
          continue;
        }
        if (step->silent_cleanup_started_at ==
            std::chrono::steady_clock::time_point{}) {
          step->silent_cleanup_started_at = now;
          continue;
        }
        if (now - step->silent_cleanup_started_at < timeout) continue;

        step->terminal_cleaning = true;
        timed_out.push_back(TimedOutSilentStep{
            .job_id = job_id,
            .step_id = step_id,
            .pid = step->supv_pid.load(std::memory_order_acquire),
            .watch_handle = step->GetSupvWatchHandle(),
            .job_cg_str = job_ptr->path_info.cg_str,
            .is_container = step->IsContainer(),
            .uid = step->step_to_d.uid()});
      }
    }
  }

  auto signal_watched = MakeSignalWatchedFn_();
  for (auto& item : timed_out) {
    CRANE_WARN(
        "[Step #{}.{}] Silent cleanup timed out after {}s; forcing SIGKILL "
        "and local teardown.",
        item.job_id, item.step_id, timeout.count());
    if (item.watch_handle) {
      signal_watched(item.watch_handle, SIGKILL, /*pg=*/true);
    }
    g_thread_pool->detach_task(
        [this, job_id = item.job_id, step_id = item.step_id,
         job_cg_str = std::move(item.job_cg_str),
         is_container = item.is_container, uid = item.uid]() mutable {
          FinalizeNonDaemonTerminal_(job_id, step_id, std::move(job_cg_str),
                                     std::nullopt, is_container, uid);
        });
  }
}

bool JobManager::EvCheckSupervisorRunning_() {
  struct DaemonCleanupRequest {
    job_id_t job_id;
    step_id_t step_id;
    std::optional<StepStatusChangeQueueElem> terminal;
  };

  std::vector<DaemonCleanupRequest> daemon_cleanup_requests;
  {
    HandleUnexpectedSupervisorExits_();
    CheckSilentCleanupTimeouts_();

    std::vector<job_id_t> exit_jobs;
    auto signal_watched = MakeSignalWatchedFn_();
    absl::MutexLock lk(&m_free_job_step_mtx_);
    const auto now = std::chrono::steady_clock::now();
    for (auto& [job_id, state] : m_daemon_cleanup_map_) {
      if (CheckSupervisorCompletion_(state, now, signal_watched))
        exit_jobs.push_back(job_id);
    }
    for (job_id_t job_id : exit_jobs) {
      auto completing_it = m_daemon_cleanup_map_.find(job_id);
      if (completing_it == m_daemon_cleanup_map_.end()) continue;
      auto* step = completing_it->second.step;
      m_daemon_cleanup_map_.erase(completing_it);
      if (step == nullptr) continue;

      std::optional<StepStatusChangeQueueElem> terminal = std::nullopt;
      if (step->pending_terminal_status.has_value() && !step->silent_cleanup) {
        auto& pt = step->pending_terminal_status.value();
        terminal = StepStatusChangeQueueElem{
            .job_id = step->job_id,
            .step_id = step->step_id,
            .new_status = pt.final_status,
            .exit_code = pt.exit_code,
            .reason = pt.reason,
            .timestamp = pt.timestamp,
            .node_launch_fault = pt.node_launch_fault,
            .node_drain_reason = pt.node_drain_reason};
      }
      daemon_cleanup_requests.emplace_back(
          DaemonCleanupRequest{.job_id = step->job_id,
                               .step_id = step->step_id,
                               .terminal = std::move(terminal)});
    }
  }

  for (auto& request : daemon_cleanup_requests) {
    g_thread_pool->detach_task([this, request = std::move(request)]() mutable {
      StepInstance* step = nullptr;
      std::optional<StepInstance::DaemonJobCleanupCtx> cleanup_ctx;
      CraneErrCode cleanup_result = CraneErrCode::SUCCESS;
      {
        auto job_ptr = m_job_map_.GetValueExclusivePtr(request.job_id);
        if (!job_ptr) {
          CRANE_WARN("[Step #{}.{}] Job not found during daemon cleanup.",
                     request.job_id, request.step_id);
        } else {
          absl::MutexLock lk(job_ptr->step_map_mtx.get());
          auto step_it = job_ptr->step_map.find(request.step_id);
          if (step_it == job_ptr->step_map.end()) {
            CRANE_WARN("[Step #{}.{}] Step not found during daemon cleanup.",
                       request.job_id, request.step_id);
          } else {
            step = step_it->second.get();
            if (step->daemon_job_cleanup.has_value()) {
              cleanup_ctx.emplace(std::move(*step->daemon_job_cleanup));
            } else {
              CRANE_WARN("[Step #{}.{}] Daemon cleanup context not found.",
                         request.job_id, request.step_id);
              cleanup_result = CraneErrCode::ERR_SYSTEM_ERR;
            }
          }
        }
      }

      if (step != nullptr) step->CleanUp(false);
      if (cleanup_ctx.has_value()) {
        CleanUpJobEnvironment_(request.job_id, std::move(*cleanup_ctx));
      }

      {
        auto job_ptr = m_job_map_.GetValueExclusivePtr(request.job_id);
        if (job_ptr) {
          absl::MutexLock lk(job_ptr->step_map_mtx.get());
          if (request.terminal.has_value() && !job_ptr->daemon_silent_cleanup &&
              !job_ptr->daemon_terminal_reported) {
            CRANE_INFO(
                "[Step #{}.{}] Daemon cleanup completed, sending terminal "
                "status {}.",
                request.job_id, request.step_id, request.terminal->new_status);
            if (g_ctld_client) {
              g_ctld_client->StepStatusChangeAsync(
                  std::move(request.terminal.value()));
            }
          }
          job_ptr->daemon_terminal_reported = true;
          job_ptr->step_map.erase(request.step_id);
        } else if (request.terminal.has_value() && g_ctld_client) {
          g_ctld_client->StepStatusChangeAsync(
              std::move(request.terminal.value()));
        }
      }

      ResolveStepCleanupWaiters_(StepKey{request.job_id, request.step_id},
                                 cleanup_result);
    });
  }

  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    return m_daemon_cleanup_map_.empty();
  }
}

// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
void JobManager::EvSigchldCb_() {
  struct ReapedChild {
    pid_t pid;
    int status;
    ChildExitWatcher::WatchHandle handle;
  };
  std::vector<ReapedChild> reaped_children;
  {
    std::unique_lock<std::mutex> lock(m_fork_reap_mu_);
    int status;
    pid_t pid;
    while (true) {
      pid = waitpid(-1, &status, WNOHANG
                    /* TODO(More status tracing): | WUNTRACED | WCONTINUED */);

      if (pid > 0) {
        auto handle = m_exit_watcher_.TryDeliverAndTake(pid, status);
        reaped_children.push_back({pid, status, std::move(handle)});
      } else if (pid == 0) {
        // There's no child that needs reaping.
        break;
      } else if (pid < 0) {
        if (errno == EINTR) continue;
        if (errno != ECHILD)
          CRANE_ERROR("waitpid() error: {}, {}", errno, strerror(errno));
        break;
      }
    }
  }

  for (const auto& child : reaped_children) {
    RecordUnexpectedSupervisorExit_(child.pid, child.status, child.handle);
  }
}

void JobManager::EvSigintCb_() {
  CRANE_TRACE("Triggering exit event...");
  if (m_sigint_cb_) m_sigint_cb_();
  m_is_ending_now_ = true;
}

void JobManager::EvCleanGrpcAllocStepsQueueCb_() {
  EvQueueAllocateStepElem elem;
  bool has_int_job = false;

  while (m_grpc_alloc_step_queue_.try_dequeue(elem)) {
    const job_id_t job_id = elem.job_id;
    const step_id_t step_id = elem.step_id;

    std::shared_ptr<JobControlContext> ctrl_ctx;
    {
      auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
      if (!job_ptr) {
        CRANE_ERROR("[Step #{}.{}] Failed to find a job allocation for step",
                    job_id, step_id);
        continue;
      }
      ctrl_ctx = job_ptr->ctrl_ctx;
      if (!job_ptr->cgroup && !job_ptr->cpu_pool_claimed) {
        ResourceInNodeV3 res_v3(job_ptr->job_to_d.res());
        if (res_v3.GetCpuSet().IsInteger()) {
          CgroupManager::ClaimCoresForIntJob(res_v3.GetCpuSet().core_ids);
          job_ptr->cpu_pool_claimed = true;
          has_int_job = true;
        }
      }
    }

    g_thread_pool->detach_task([this, job_id, step_id,
                                need_run_prolog = elem.need_run_prolog,
                                job_env = std::move(elem.job_env),
                                traceparent = std::move(elem.traceparent),
                                ctrl_ctx = std::move(ctrl_ctx)] {
      if (need_run_prolog) {
        CRANE_TRACE_SCOPE_FROM_REMOTE(prolog_span, "step/prolog", traceparent);
        prolog_span.SetAttribute("job_id", job_id);
        prolog_span.SetAttribute("step_id", step_id);
        if (!RunPrologWhenAllocSteps_(job_id, step_id, job_env)) {
          prolog_span.SetStatus(crane::StatusCode::kError, "prolog_failed");
          FinishFailedLaunch_(
              job_id, step_id, ctrl_ctx, ExitCode::EC_PROLOG_ERR,
              fmt::format("Failed to run prolog for job#{} ", job_id));
          return;
        }
      }

      LaunchStepMt_(job_id, step_id);
    });
  }

  if (has_int_job) CgroupManager::WriteOverflowCpuset();
}

void JobManager::AbortPendingCleanupWaitersOnShutdown_() {
  absl::flat_hash_map<StepKey, std::vector<StepCleanupPromise>> pending;
  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    m_cleanup_waiters_closed_ = true;
    pending.swap(m_step_cleanup_waiters_);
  }
  for (auto& [_, waiters] : pending) {
    for (auto& waiter : waiters) {
      waiter->set_value(CraneErrCode::ERR_SHUTTING_DOWN);
    }
  }
}

void JobManager::Wait() {
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
  AbortPendingCleanupWaitersOnShutdown_();
  absl::MutexLock lk(&m_free_job_step_mtx_);
  auto done = +[](size_t* active) { return *active == 0; };
  m_free_job_step_mtx_.Await(
      absl::Condition(done, &m_active_invalid_job_cleanups_));
}

CraneExpected<void> JobManager::ChangeStepTimeConstraint(
    job_id_t job_id, step_id_t step_id,
    std::optional<int64_t> time_limit_seconds,
    std::optional<int64_t> deadline_time, grpc::ServerContext* context) {
  auto is_step_missing_or_finished = [this, job_id, step_id]() {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job) return true;

    absl::MutexLock lock(job->step_map_mtx.get());
    auto step_it = job->step_map.find(step_id);
    if (step_it == job->step_map.end()) return true;

    auto status = step_it->second->status.load(std::memory_order_acquire);
    return status == StepStatus::Completing || IsFinishedStepStatus(status);
  };

  std::shared_ptr<JobControlContext> ctrl_ctx;
  {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job) {
      CRANE_ERROR("[Step #{}.{}] Failed to find job allocation", job_id,
                  step_id);
      return std::unexpected{CraneErrCode::ERR_NON_EXISTENT};
    }
    ctrl_ctx = job->ctrl_ctx;
  }

  absl::MutexLock op_lock(&ctrl_ctx->op_mtx);
  if (context != nullptr && context->IsCancelled()) {
    CRANE_WARN(
        "[Step #{}.{}] ChangeStepTimeConstraint cancelled before forwarding.",
        job_id, step_id);
    return std::unexpected{CraneErrCode::ERR_RPC_FAILURE};
  }

  std::shared_ptr<SupervisorStub> stub;
  {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job || job->ctrl_ctx != ctrl_ctx) {
      CRANE_ERROR("[Step #{}.{}] Failed to find job allocation", job_id,
                  step_id);
      return std::unexpected{CraneErrCode::ERR_NON_EXISTENT};
    }

    absl::MutexLock lock(job->step_map_mtx.get());
    auto step_it = job->step_map.find(step_id);
    if (step_it == job->step_map.end()) {
      CRANE_ERROR("[Step #{}.{}] Failed to find step allocation", job_id,
                  step_id);
      return std::unexpected{CraneErrCode::ERR_NON_EXISTENT};
    }

    auto* step = step_it->second.get();
    auto status = step->status.load(std::memory_order_acquire);
    if (status == StepStatus::Completing || IsFinishedStepStatus(status))
      return {};

    if (step->launch_in_progress) {
      if (time_limit_seconds.has_value()) {
        step->pending_time_limit_seconds = time_limit_seconds;
      }
      if (deadline_time.has_value()) {
        step->pending_deadline_time = deadline_time;
      }
      CRANE_DEBUG(
          "[Step #{}.{}] Latched ChangeStepTimeConstraint while step launch "
          "is in progress.",
          job_id, step_id);
      return {};
    }

    stub = step->supervisor_stub;
  }

  if (!stub) {
    if (is_step_missing_or_finished()) return {};

    CRANE_ERROR(
        "[Step #{}.{}] Supervisor stub is null when changing time constraint",
        job_id, step_id);
    return std::unexpected{CraneErrCode::ERR_RPC_FAILURE};
  }

  const std::optional<std::chrono::system_clock::time_point> rpc_deadline =
      context ? std::optional(context->deadline()) : std::nullopt;
  auto err = stub->ChangeStepTimeConstraint(time_limit_seconds, deadline_time,
                                            rpc_deadline);
  int64_t sec = time_limit_seconds.value_or(deadline_time.value_or(0));
  if (err != CraneErrCode::SUCCESS) {
    if (is_step_missing_or_finished()) return {};

    CRANE_ERROR(
        "[Step #{}.{}] Failed to change step time constraint to {} seconds via "
        "supervisor RPC, err={}",
        job_id, step_id, sec, static_cast<int>(err));
    return std::unexpected{err};
  }
  return {};
}

CraneExpected<EnvMap> JobManager::QuerySshStepEnvVariables(job_id_t job_id,
                                                           step_id_t step_id) {
  std::shared_ptr<SupervisorStub> stub;
  {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job) {
      CRANE_ERROR("[Step #{}.{}] Failed to find job allocation", job_id,
                  step_id);
      return std::unexpected{CraneErrCode::ERR_NON_EXISTENT};
    }
    absl::MutexLock lock(job->step_map_mtx.get());
    auto step_it = job->step_map.find(step_id);
    if (step_it == job->step_map.end()) {
      CRANE_ERROR("[Step #{}.{}] Failed to find step allocation", job_id,
                  step_id);
      return std::unexpected{CraneErrCode::ERR_NON_EXISTENT};
    }
    stub = step_it->second->supervisor_stub;
    if (!stub) {
      CRANE_ERROR("[Step #{}.{}] Supervisor stub is null when query env",
                  job_id, step_id);
      return std::unexpected{CraneErrCode::ERR_RPC_FAILURE};
    }
  }
  return stub->QueryStepEnv();
}

std::optional<JobInD> JobManager::FreeJobInfo_(job_id_t job_id) {
  auto map_ptr = m_job_map_.GetMapExclusivePtr();
  auto uid_map = m_uid_to_job_ids_map_.GetMapExclusivePtr();
  return FreeJobInfoNoLock_(job_id, map_ptr, uid_map);
}

std::optional<JobInD> JobManager::FreeJobInfoNoLock_(
    job_id_t job_id, JobMap::MapExclusivePtr& job_map_ptr,
    UidMap::MapExclusivePtr& uid_map_ptr) {
  std::optional<JobInD> job_opt{std::nullopt};
  if (!job_map_ptr->contains(job_id)) {
    return job_opt;
  }
  job_opt = std::move(*job_map_ptr->at(job_id).RawPtr());
  job_map_ptr->erase(job_id);
  bool erase{false};
  {
    auto& value = uid_map_ptr->at(job_opt.value().Uid());
    value.RawPtr()->erase(job_id);
    erase = value.RawPtr()->empty();
  }
  if (erase) {
    uid_map_ptr->erase(job_opt.value().Uid());
  }

  return job_opt;
}

std::string FormatEpilogDrainReason_(const RunPrologEpilogStatus& status) {
  switch (status.kind) {
  case PrologEpilogFailureKind::kTimedOut:
    return "Epilog failed (timeout)";
  case PrologEpilogFailureKind::kNonZeroExit:
    return fmt::format("Epilog failed (exit {})", status.exit_code);
  case PrologEpilogFailureKind::kSignaled:
    return fmt::format("Epilog failed (signal {})", status.signal_num);
  case PrologEpilogFailureKind::kLauncherError:
    return "Epilog failed (launch error)";
  case PrologEpilogFailureKind::kNone:
    return "Epilog failed";
  }
  return "Epilog failed";
}

StepInstance::ForkAndWatchFn JobManager::MakeForkAndWatchFn_(
    StepInstance* step) {
  return [this, step](std::function<pid_t()> do_fork)
             -> std::optional<RunPrologEpilogArgs::ForkAndWatchResult> {
    std::unique_lock<std::mutex> lock(m_fork_reap_mu_);
    ChildExitWatcher::WatchHandle prepared;
    if (m_sigchld_reaper_active_) {
      try {
        prepared = m_exit_watcher_.PrepareWatch();
      } catch (const std::bad_alloc&) {
        return std::nullopt;
      }
    }
    const pid_t pid = do_fork();
    if (pid < 0) return std::nullopt;
    if (pid == 0 || !m_sigchld_reaper_active_) {
      return RunPrologEpilogArgs::ForkAndWatchResult{
          .pid = pid,
          .watch_handle = pid == 0 ? std::move(prepared) : nullptr};
    }
    m_exit_watcher_.AttachPrepared(pid, prepared);
    if (step != nullptr) {
      step->SetSupvWatchHandle(prepared);
      step->supv_pid.store(pid, std::memory_order_release);
    }
    return RunPrologEpilogArgs::ForkAndWatchResult{
        .pid = pid,
        .watch_handle = std::move(prepared)};
  };
}

StepInstance::SignalWatchedFn JobManager::MakeSignalWatchedFn_() {
  return [this](const ChildExitWatcher::WatchHandle& h, int sig, bool pg) {
    std::lock_guard<std::mutex> lock(m_fork_reap_mu_);
    return m_exit_watcher_.SignalWatched(h, m_sigchld_reaper_active_, sig, pg);
  };
}

void JobManager::AttachHookWatcher_(RunPrologEpilogArgs* args) {
  args->fork_and_watch_fn = MakeForkAndWatchFn_();
  args->signal_watched_child_fn = MakeSignalWatchedFn_();
}

void JobManager::TryStartDaemonCleanupLocked_(JobInD* job,
                                              DaemonCleanupDispatch* dispatch) {
  if (job == nullptr || !job->daemon_closing) return;

  for (const auto& [sid, _] : job->step_map) {
    if (sid != kDaemonStepId) return;
  }

  auto daemon_it = job->step_map.find(kDaemonStepId);
  if (daemon_it != job->step_map.end() && daemon_it->second) {
    auto* step0 = daemon_it->second.get();
    if (step0->launch_in_progress) return;
    if (step0->daemon_job_cleanup.has_value()) return;

    step0->daemon_job_cleanup = StepInstance::DaemonJobCleanupCtx{
        .resource = job->job_to_d.res(),
        .epilog_env = job->GetJobEnvMap(),
        .job_cgroup = std::move(job->cgroup),
        .cpu_pool_claimed = std::exchange(job->cpu_pool_claimed, false)};
    if (job->daemon_silent_cleanup) {
      step0->silent_cleanup = true;
    }

    bool inserted = false;
    {
      absl::MutexLock lk(&m_free_job_step_mtx_);
      auto [_, ok] = m_daemon_cleanup_map_.try_emplace(
          job->job_id, CompletingStepState{.step = step0});
      inserted = ok;
    }
    if (inserted &&
        !step0->err_before_supv_start.load(std::memory_order_acquire) &&
        step0->supervisor_stub) {
      dispatch->daemon_shutdowns.emplace_back(
          StepKey{job->job_id, kDaemonStepId}, step0->supervisor_stub);
    }
    return;
  }

  // Step 0 is not in step_map. Check if it is already in m_daemon_cleanup_map_.
  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    if (m_daemon_cleanup_map_.contains(job->job_id)) return;
  }

  if (!job->daemon_terminal_reported) {
    job->daemon_terminal_reported = true;
    const bool cpu_pool_claimed = std::exchange(job->cpu_pool_claimed, false);
    if (job->cgroup != nullptr || cpu_pool_claimed) {
      dispatch->orphan_job_cleanups.emplace_back(
          job->job_id, StepInstance::DaemonJobCleanupCtx{
                           .resource = job->job_to_d.res(),
                           .epilog_env = EnvMap{},
                           .job_cgroup = std::move(job->cgroup),
                           .cpu_pool_claimed = cpu_pool_claimed});
    }
    if (!job->daemon_silent_cleanup && g_ctld_client) {
      const bool normal = job->daemon_terminate_source.value_or(
                              crane::grpc::TERMINATE_SOURCE_USER_CANCEL) ==
                          crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;
      g_ctld_client->StepStatusChangeAsync(StepStatusChangeQueueElem{
          .job_id = job->job_id,
          .step_id = kDaemonStepId,
          .new_status = normal ? StepStatus::Completed : StepStatus::Cancelled,
          .exit_code = normal ? 0U : ExitCode::EC_TERMINATED,
          .reason = "Daemon step absent during job teardown.",
          .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()});
    }
  }
  dispatch->immediate_waiters.emplace_back(job->job_id, kDaemonStepId);
}

void JobManager::ExecuteDaemonCleanupDispatch_(
    DaemonCleanupDispatch&& dispatch) {
  for (auto& [orphan_job_id, cleanup_ctx] : dispatch.orphan_job_cleanups) {
    CleanUpJobEnvironment_(orphan_job_id, std::move(cleanup_ctx),
                           /*run_epilog=*/false);
  }
  for (const auto& key : dispatch.immediate_waiters) {
    ResolveStepCleanupWaiters_(key, CraneErrCode::SUCCESS);
  }
  for (auto& [key, stub] : dispatch.daemon_shutdowns) {
    g_thread_pool->detach_task([key, stub = std::move(stub)]() {
      CRANE_TRACE("[Step #{}.{}] Shutting down daemon supervisor.", key.first,
                  key.second);
      auto err = stub->ShutdownSupervisor();
      if (err != CraneErrCode::SUCCESS) {
        CRANE_WARN("[Step #{}.{}] ShutdownSupervisor RPC failed: {}", key.first,
                   key.second, CraneErrStr(err));
      }
    });
  }
}

void JobManager::CleanupNonDaemonContainers_(job_id_t job_id, step_id_t step_id,
                                             uid_t uid) {
  if (!g_config.Container.Enabled || g_cri_client == nullptr) return;
  std::unordered_map<std::string, std::string> label_selector{
      {std::string(cri::kCriDefaultLabel), "true"},
      {std::string(cri::kCriJobIdKey), std::to_string(job_id)},
      {std::string(cri::kCriStepIdKey), std::to_string(step_id)},
      {std::string(cri::kCriUidKey), std::to_string(uid)},
  };
  auto containers_expt = g_cri_client->ListContainers(label_selector);
  if (!containers_expt.has_value()) {
    CRANE_WARN(
        "[Step #{}.{}] Failed to list CRI containers for fallback "
        "cleanup: {}",
        job_id, step_id, containers_expt.error().description());
    return;
  }
  for (const auto& container : containers_expt.value()) {
    auto stop_res = g_cri_client->StopContainer(container.id(), 0);
    if (!stop_res.has_value()) {
      CRANE_WARN("[Step #{}.{}] Fallback StopContainer({}) failed: {}", job_id,
                 step_id, container.id(), stop_res.error().description());
    }
    auto rm_res = g_cri_client->RemoveContainer(container.id());
    if (!rm_res.has_value()) {
      CRANE_WARN("[Step #{}.{}] Fallback RemoveContainer({}) failed: {}",
                 job_id, step_id, container.id(), rm_res.error().description());
    }
  }
}

void JobManager::FinalizeNonDaemonTerminal_(
    job_id_t job_id, step_id_t step_id, std::string job_cg_str,
    std::optional<StepStatusChangeQueueElem> terminal_elem,
    bool cleanup_containers, uid_t uid) {
  if (cleanup_containers) {
    CleanupNonDaemonContainers_(job_id, step_id, uid);
  }
  if (!job_cg_str.empty()) {
    CgroupManager::CleanupStepTree(job_cg_str, step_id);
  }

  DaemonCleanupDispatch daemon_dispatch;
  {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (job_ptr) {
      absl::MutexLock lk(job_ptr->step_map_mtx.get());
      auto step_it = job_ptr->step_map.find(step_id);
      if (step_it != job_ptr->step_map.end() && step_it->second) {
        const bool silent = step_it->second->silent_cleanup;
        if (!silent && terminal_elem.has_value() && g_ctld_client) {
          terminal_elem->final_status = std::nullopt;
          g_ctld_client->StepStatusChangeAsync(
              std::move(terminal_elem.value()));
        }
        job_ptr->RecordTerminatedStepId(step_id);
        job_ptr->step_map.erase(step_it);
        TryStartDaemonCleanupLocked_(job_ptr.get(), &daemon_dispatch);
      }
    }
  }

  ExecuteDaemonCleanupDispatch_(std::move(daemon_dispatch));
  ResolveStepCleanupWaiters_(StepKey{job_id, step_id}, CraneErrCode::SUCCESS);
}

void JobManager::FinishFailedLaunch_(
    job_id_t job_id, step_id_t step_id,
    std::shared_ptr<JobControlContext> ctrl_ctx, uint32_t exit_code,
    std::string reason, bool node_launch_fault, std::string node_drain_reason) {
  if (!ctrl_ctx) {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (job_ptr) ctrl_ctx = job_ptr->ctrl_ctx;
  }

  std::unique_ptr<absl::MutexLock> op_lock;
  if (ctrl_ctx) {
    op_lock = std::make_unique<absl::MutexLock>(&ctrl_ctx->op_mtx);
  }

  DaemonCleanupDispatch daemon_dispatch;
  bool send_daemon_failure = false;
  bool resolve_non_daemon_waiter = false;
  {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr || (ctrl_ctx && job_ptr->ctrl_ctx != ctrl_ctx)) {
      if (g_ctld_client) {
        g_ctld_client->StepStatusChangeAsync(StepStatusChangeQueueElem{
            .job_id = job_id,
            .step_id = step_id,
            .new_status = StepStatus::Failed,
            .exit_code = exit_code,
            .reason = std::move(reason),
            .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime(),
            .node_launch_fault = node_launch_fault,
            .node_drain_reason = std::move(node_drain_reason)});
      }
      return;
    }

    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    auto step_it = job_ptr->step_map.find(step_id);
    if (step_it == job_ptr->step_map.end() || !step_it->second) return;
    auto* step = step_it->second.get();
    step->launch_in_progress = false;
    step->err_before_supv_start.store(true, std::memory_order_release);

    if (step->IsDaemonStep()) {
      step->pending_terminal_status = StepInstance::PendingTerminalStatus{
          .final_status = StepStatus::Failed,
          .exit_code = exit_code,
          .reason = reason,
          .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime(),
          .node_launch_fault = node_launch_fault,
          .node_drain_reason = node_drain_reason};
      if (job_ptr->daemon_closing) {
        TryStartDaemonCleanupLocked_(job_ptr.get(), &daemon_dispatch);
      } else {
        send_daemon_failure = true;
      }
    } else {
      const bool silent = step->silent_cleanup;
      if (!silent && g_ctld_client) {
        g_ctld_client->StepStatusChangeAsync(StepStatusChangeQueueElem{
            .job_id = job_id,
            .step_id = step_id,
            .new_status = StepStatus::Failed,
            .exit_code = exit_code,
            .reason = std::move(reason),
            .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime(),
            .node_launch_fault = node_launch_fault,
            .node_drain_reason = std::move(node_drain_reason)});
      }
      job_ptr->RecordTerminatedStepId(step_id);
      job_ptr->step_map.erase(step_it);
      TryStartDaemonCleanupLocked_(job_ptr.get(), &daemon_dispatch);
      resolve_non_daemon_waiter = true;
    }
  }

  op_lock.reset();
  if (send_daemon_failure) {
    SendCompletingAndTerminal_(job_id, step_id, StepStatus::Failed, exit_code,
                               std::move(reason), node_launch_fault,
                               std::move(node_drain_reason));
  }
  ExecuteDaemonCleanupDispatch_(std::move(daemon_dispatch));
  if (resolve_non_daemon_waiter) {
    ResolveStepCleanupWaiters_(StepKey{job_id, step_id}, CraneErrCode::SUCCESS);
  }
}

void JobManager::CleanUpJobEnvironment_(job_id_t job_id,
                                        StepInstance::DaemonJobCleanupCtx&& ctx,
                                        bool run_epilog) {
  CRANE_DEBUG("[Job #{}] Cleaning up job environment.", job_id);

  if (run_epilog && !g_config.JobLifecycleHook.Epilogs.empty() &&
      !(g_config.JobLifecycleHook.PrologFlags & PrologFlagEnum::RunInJob)) {
    bool script_lock = false;
    if (g_config.JobLifecycleHook.PrologFlags & PrologFlagEnum::Serial) {
      m_prolog_serial_mutex_.Lock();
      script_lock = true;
    }
    CRANE_TRACE("[Job #{}] Running epilogs...", job_id);
    auto epilog_env = std::move(ctx.epilog_env);
    epilog_env.insert_or_assign("CRANE_SCRIPT_CONTEXT", "epilog");
    RunPrologEpilogArgs run_epilog_args{
        .scripts = g_config.JobLifecycleHook.Epilogs,
        .envs = std::move(epilog_env),
        .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
        .run_uid = 0,
        .run_gid = 0,
        .output_size = g_config.JobLifecycleHook.MaxOutputSize};

    AttachHookWatcher_(&run_epilog_args);
    run_epilog_args.decide_from_reaped_status_on_pipe_timeout = true;

    if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
      run_epilog_args.timeout_sec =
          g_config.JobLifecycleHook.PrologEpilogTimeout;

    auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
    if (script_lock) m_prolog_serial_mutex_.Unlock();
    if (!result) {
      const auto& status = result.error();
      const std::string reason = FormatEpilogDrainReason_(status);
      CRANE_ERROR(
          "[Job #{}]: Epilog '{}' failed (status={}:{}, timed_out={}); "
          "requesting node drain: {}.",
          job_id, status.failed_script, status.exit_code, status.signal_num,
          status.kind == PrologEpilogFailureKind::kTimedOut, reason);
      if (g_ctld_client) {
        g_ctld_client->UpdateNodeDrainState(true, reason);
      }
    } else {
      CRANE_DEBUG("[Job #{}]: Epilog success", job_id);
    }
  }

  if (ctx.cpu_pool_claimed) {
    CgroupManager::ReleaseJobCpuPool(job_id, ctx.resource);
  }

  if (ctx.job_cgroup == nullptr) return;

  if (g_config.Plugin.Enabled && g_plugin_client) {
    g_plugin_client->DestroyCgroupHookAsync(job_id,
                                            ctx.job_cgroup->CgroupName());
  }

  CgroupManager::KillAndDestroyCgroup(std::move(ctx.job_cgroup));
}

void JobManager::ResolveStepCleanupWaiters_(const StepKey& key,
                                            CraneErrCode result) {
  std::vector<StepCleanupPromise> waiters;
  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    auto it = m_step_cleanup_waiters_.find(key);
    if (it == m_step_cleanup_waiters_.end()) return;
    waiters = std::move(it->second);
    m_step_cleanup_waiters_.erase(it);
  }

  for (auto& waiter : waiters) {
    waiter->set_value(result);
  }
}

bool JobManager::RunPrologWhenAllocSteps_(job_id_t job_id, step_id_t step_id,
                                          const EnvMap& job_env) {
  // force the script to be executed at step allocation
  if (!g_config.JobLifecycleHook.Prologs.empty() &&
      !(g_config.JobLifecycleHook.PrologFlags & PrologFlagEnum::RunInJob)) {
    bool script_lock = false;
    if (g_config.JobLifecycleHook.PrologFlags & PrologFlagEnum::Serial) {
      m_prolog_serial_mutex_.Lock();
      script_lock = true;
    }
    CRANE_TRACE("[Step #{}.{}] Running Prolog In AllocateStep.", job_id,
                step_id);
    RunPrologEpilogArgs args{
        .scripts = g_config.JobLifecycleHook.Prologs,
        .envs = job_env,
        .timeout_sec = g_config.JobLifecycleHook.PrologTimeout,
        .run_uid = 0,
        .run_gid = 0,
        .output_size = g_config.JobLifecycleHook.MaxOutputSize};

    AttachHookWatcher_(&args);

    // Contain is a compatibility flag: daemon steps already provide external
    // process adoption. Only RunInJob moves hook execution to the supervisor.
    if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
      args.timeout_sec = g_config.JobLifecycleHook.PrologEpilogTimeout;

    auto result = util::os::RunPrologOrEpiLog(args);
    if (script_lock) m_prolog_serial_mutex_.Unlock();
    if (!result) {
      auto status = result.error();
      CRANE_DEBUG("[Step #{}.{}]: Prolog in AllocateStep failed status={}:{}",
                  job_id, step_id, status.exit_code, status.signal_num);
      if (g_ctld_client) {
        g_ctld_client->UpdateNodeDrainState(true, "Prolog failed");
      }
      return false;
    }
    CRANE_DEBUG("[Step #{}.{}]: Prolog in AllocateStep success", job_id,
                step_id);
  }
  return true;
}

bool JobManager::IsNodeNssLookupFailure_(std::string_view reason) {
  // Only confirmed NSS service errors count toward node-isolation drain.
  // Nonexistent UID lookups (getpwuid_r rc == 0) and unauthorized primary GID
  // rejections (PRIMARY_GID_NOT_AUTHORIZED) are submission/account errors and
  // must not allow repeated bad submissions to drain a healthy node.
  return reason.starts_with("user lookup NSS error") ||
         reason.starts_with("getgrouplist failed");
}

std::optional<std::string> JobManager::FormatSpawnDrainReason_(
    StepInstance::SpawnFailureKind kind) {
  switch (kind) {
  case StepInstance::SpawnFailureKind::kPipeFailed:
    return "Supervisor launch failed (pipe error)";
  case StepInstance::SpawnFailureKind::kForkFailed:
    return "Supervisor launch failed (fork error)";
  case StepInstance::SpawnFailureKind::kInitSendFailed:
    return "Supervisor launch failed (init pipe error)";
  case StepInstance::SpawnFailureKind::kSupervisorNotReady:
    return "Supervisor launch failed (not ready)";
  case StepInstance::SpawnFailureKind::kNone:
  case StepInstance::SpawnFailureKind::kMissingNodeEndpoint:
  case StepInstance::SpawnFailureKind::kInvalidCniGres:
    return std::nullopt;
  }
  return std::nullopt;
}

// Node-level launch infrastructure failures (cgroup setup, local csupervisor
// fork/pipe/handshake errors, or consecutive NSS outages) indicate an unhealthy
// compute node regardless of step ID, so craned requests node drain for any
// step to prevent black-holing subsequent jobs. Automatic batch requeue in
// CraneCtld remains restricted to Step 0 failures before Step 1 completes.
void JobManager::DrainNodeForLaunchFailure_(const std::string& reason) {
  CRANE_ERROR("Node-level step launch failure; requesting node drain: {}.",
              reason);
  if (g_ctld_client) {
    g_ctld_client->UpdateNodeDrainState(true, reason);
  }
}

bool JobManager::RecordNssLookupResult_(bool ok, std::string_view reason) {
  if (ok) {
    m_consecutive_nss_failures_.store(0, std::memory_order_relaxed);
    return false;
  }
  const uint32_t failures =
      m_consecutive_nss_failures_.fetch_add(1, std::memory_order_relaxed) + 1;
  if (failures >= kConsecutiveNssFailureDrainThreshold) {
    DrainNodeForLaunchFailure_(fmt::format("NSS lookup failed: {}", reason));
    return true;
  }
  return false;
}

void JobManager::LaunchStepMt_(job_id_t job_id, step_id_t step_id) {
  // Phase 1: Under m_job_map_ exclusive ptr, initialize job->cgroup if needed,
  // copy all JobInD fields by value, and check early termination. Never hold
  // JobInD* raw pointers across the lockless Prepare/SpawnSupervisor phase.
  StepInstance* step_ptr = nullptr;
  Common::CgroupPathInfo path_info;
  EnvMap job_env;
  std::shared_ptr<JobControlContext> post_spawn_ctrl_ctx;
  bool initially_suspended = false;
  bool is_daemon = false;

  {
    DaemonCleanupDispatch early_daemon_dispatch;
    bool early_cancelled_non_daemon = false;
    bool early_cancelled_daemon = false;
    std::optional<std::tuple<uint32_t, std::string, bool, std::string>>
        early_launch_fail;
    {
      auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
      if (!job_ptr) {
        CRANE_ERROR("[Step #{}.{}] Failed to find job allocation", job_id,
                    step_id);
        return;
      }
      post_spawn_ctrl_ctx = job_ptr->ctrl_ctx;
      initially_suspended = job_ptr->suspended;

      {
        absl::MutexLock lk(job_ptr->step_map_mtx.get());
        auto it = job_ptr->step_map.find(step_id);
        if (it == job_ptr->step_map.end() || !it->second) {
          CRANE_WARN("[Step #{}.{}] Step disappeared before launch.", job_id,
                     step_id);
          return;
        }
        step_ptr = it->second.get();
        is_daemon = step_ptr->IsDaemonStep();

        if (!is_daemon && step_ptr->pending_terminate_source.has_value()) {
          const bool normal = *step_ptr->pending_terminate_source ==
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;
          step_ptr->launch_in_progress = false;
          step_ptr->err_before_supv_start.store(true,
                                                std::memory_order_release);
          if (!step_ptr->silent_cleanup && g_ctld_client) {
            g_ctld_client->StepStatusChangeAsync(StepStatusChangeQueueElem{
                .job_id = job_id,
                .step_id = step_id,
                .new_status =
                    normal ? StepStatus::Completed : StepStatus::Cancelled,
                .exit_code = normal ? 0U : ExitCode::EC_TERMINATED,
                .reason = "Terminated before supervisor launch.",
                .timestamp =
                    google::protobuf::util::TimeUtil::GetCurrentTime()});
          }
          job_ptr->RecordTerminatedStepId(step_id);
          job_ptr->step_map.erase(it);
          TryStartDaemonCleanupLocked_(job_ptr.get(), &early_daemon_dispatch);
          early_cancelled_non_daemon = true;
        } else if (is_daemon && job_ptr->daemon_closing) {
          step_ptr->launch_in_progress = false;
          step_ptr->err_before_supv_start.store(true,
                                                std::memory_order_release);
          const bool normal = job_ptr->daemon_terminate_source.value_or(
                                  crane::grpc::TERMINATE_SOURCE_USER_CANCEL) ==
                              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;
          step_ptr->pending_terminal_status =
              StepInstance::PendingTerminalStatus{
                  .final_status =
                      normal ? StepStatus::Completed : StepStatus::Cancelled,
                  .exit_code = normal ? 0U : ExitCode::EC_TERMINATED,
                  .reason = "Daemon step terminated before supervisor launch.",
                  .timestamp =
                      google::protobuf::util::TimeUtil::GetCurrentTime()};
          TryStartDaemonCleanupLocked_(job_ptr.get(), &early_daemon_dispatch);
          early_cancelled_daemon = true;
        }
      }

      if (!early_cancelled_non_daemon && !early_cancelled_daemon) {
        if (step_ptr->IsContainer() && !g_config.Container.Enabled) {
          CRANE_ERROR("Container support is disabled but job #{} requires it.",
                      job_id);
          early_launch_fail.emplace(ExitCode::EC_EXEC_ERR,
                                    "Container is not enabled in this craned.",
                                    false, "");
        } else if (!job_ptr->cgroup) {
          auto cg_expt = CgroupManager::AllocateAndGetCgroupForJob(
              job_ptr->job_id, job_ptr->job_to_d.res(), false,
              Common::CgConstant::kCgMinMem);
          if (cg_expt.has_value()) {
            job_ptr->cgroup = std::move(cg_expt.value());
            ResourceInNodeV3 res_v3(job_ptr->job_to_d.res());
            job_ptr->path_info = CgroupManager::MakeCgroupPathInfo(
                job_ptr->job_id, res_v3.GetCpuSet());

            if (g_config.Plugin.Enabled && g_plugin_client) {
              g_plugin_client->CreateCgroupHookAsync(
                  job_id, job_ptr->cgroup->CgroupName(),
                  job_ptr->job_to_d.res());
            }
          } else {
            CRANE_ERROR("Failed to get cgroup for job#{}", job_id);
            const std::string drain_reason = "Job cgroup creation failed";
            DrainNodeForLaunchFailure_(drain_reason);
            early_launch_fail.emplace(
                ExitCode::EC_CGROUP_ERR,
                fmt::format("Failed to get cgroup for job#{} ", job_id), true,
                drain_reason);
          }
        }

        if (!early_launch_fail.has_value()) {
          path_info = job_ptr->path_info;
          absl::MutexLock lk(job_ptr->step_map_mtx.get());
          job_env = job_ptr->GetJobEnvMap();
        }
      }
    }  // job_ptr is released here!

    if (early_launch_fail.has_value()) {
      auto& [ec, reason, launch_fault, drain_reason] = *early_launch_fail;
      FinishFailedLaunch_(job_id, step_id, post_spawn_ctrl_ctx, ec,
                          std::move(reason), launch_fault,
                          std::move(drain_reason));
      return;
    }

    if (early_cancelled_non_daemon) {
      ExecuteDaemonCleanupDispatch_(std::move(early_daemon_dispatch));
      ResolveStepCleanupWaiters_(StepKey{job_id, step_id},
                                 CraneErrCode::SUCCESS);
      return;
    }
    if (early_cancelled_daemon) {
      ExecuteDaemonCleanupDispatch_(std::move(early_daemon_dispatch));
      return;
    }
  }

  // Phase 2: Lockless Prepare + SpawnSupervisor. step_ptr is pinned in
  // step_map because launch_in_progress == true prevents erasure.
  CraneErrCode err = step_ptr->Prepare(path_info);
  if (err != CraneErrCode::SUCCESS) {
    CRANE_ERROR("[Step #{}.{}] Failed to prepare.", job_id, step_id);
    const auto& prepare_reason = step_ptr->PrepareErrorReason();
    const std::string drain_reason = "Step cgroup creation failed";
    DrainNodeForLaunchFailure_(drain_reason);
    FinishFailedLaunch_(
        job_id, step_id, post_spawn_ctrl_ctx, ExitCode::EC_CGROUP_ERR,
        prepare_reason.empty()
            ? fmt::format("Cannot create cgroup for the instance of step {}.{}",
                          job_id, step_id)
            : prepare_reason,
        /*node_launch_fault=*/true, drain_reason);
    return;
  }

  err = step_ptr->SpawnSupervisor(job_env, initially_suspended,
                                  MakeForkAndWatchFn_(step_ptr),
                                  MakeSignalWatchedFn_());
  if (err != CraneErrCode::SUCCESS) {
    auto drain_reason = FormatSpawnDrainReason_(step_ptr->SpawnFailure());
    if (drain_reason.has_value()) {
      DrainNodeForLaunchFailure_(*drain_reason);
    }
    const uint32_t spawn_exit_code = drain_reason.has_value()
                                         ? ExitCode::EC_SPAWN_FAILED
                                         : ExitCode::EC_EXEC_ERR;
    FinishFailedLaunch_(
        job_id, step_id, post_spawn_ctrl_ctx, spawn_exit_code,
        fmt::format("Cannot spawn a new process inside the instance of job #{}",
                    job_id),
        /*node_launch_fault=*/drain_reason.has_value(),
        drain_reason.value_or(""));
    return;
  }

  CRANE_TRACE("[Step #{}.{}] Supervisor spawned successfully.", job_id,
              step_id);

  // Phase 3: Reconcile post-spawn state in strict lock order:
  // post_spawn_ctrl_ctx->op_mtx -> m_job_map_ -> job_ptr->step_map_mtx.
  std::optional<StepStatusChangeQueueElem> deferred_terminal_elem;
  std::string deferred_job_cg_str;
  bool deferred_cleanup_containers = false;
  uid_t deferred_uid = 0;
  DaemonCleanupDispatch daemon_dispatch;
  std::optional<crane::grpc::TerminateSource> pending_term_src;
  std::shared_ptr<SupervisorStub> stub;
  bool need_suspend_sync = false;
  bool want_suspended = false;
  std::optional<int64_t> sync_time_limit;
  std::optional<int64_t> sync_deadline;

  {
    absl::MutexLock op_lock(&post_spawn_ctrl_ctx->op_mtx);
    {
      auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
      if (!job_ptr || job_ptr->ctrl_ctx != post_spawn_ctrl_ctx) return;

      want_suspended = job_ptr->suspended;
      absl::MutexLock lk(job_ptr->step_map_mtx.get());
      auto it = job_ptr->step_map.find(step_id);
      if (it == job_ptr->step_map.end() || !it->second) return;
      auto* step = it->second.get();
      step->launch_in_progress = false;
      stub = step->supervisor_stub;

      const StepStatus cur_status =
          step->status.load(std::memory_order_acquire);
      const bool active_for_control = cur_status != StepStatus::Completing &&
                                      !IsFinishedStepStatus(cur_status) &&
                                      !step->silent_cleanup;
      if (!step->IsDaemonStep() && step->deferred_terminal_status.has_value()) {
        auto pt = std::move(*step->deferred_terminal_status);
        step->deferred_terminal_status.reset();
        step->terminal_cleaning = true;
        step->GotNewStatus(StepStatus::Completing);
        deferred_job_cg_str = job_ptr->path_info.cg_str;
        deferred_cleanup_containers = step->IsContainer();
        deferred_uid = step->step_to_d.uid();
        deferred_terminal_elem = StepStatusChangeQueueElem{
            .job_id = job_id,
            .step_id = step_id,
            .new_status = pt.final_status,
            .exit_code = pt.exit_code,
            .reason = std::move(pt.reason),
            .mpi_failure = pt.mpi_failure,
            .timestamp = std::move(pt.timestamp),
            .node_launch_fault = pt.node_launch_fault,
            .node_drain_reason = std::move(pt.node_drain_reason)};
      } else if (step->IsDaemonStep() && job_ptr->daemon_closing) {
        TryStartDaemonCleanupLocked_(job_ptr.get(), &daemon_dispatch);
      } else if (!step->IsDaemonStep() &&
                 step->pending_terminate_source.has_value()) {
        pending_term_src = *step->pending_terminate_source;
      } else if (active_for_control) {
        if (want_suspended != initially_suspended) {
          need_suspend_sync = true;
        }
        if (step->pending_time_limit_seconds.has_value() ||
            step->pending_deadline_time.has_value()) {
          sync_time_limit = step->pending_time_limit_seconds;
          sync_deadline = step->pending_deadline_time;
        }
      }
      step->pending_time_limit_seconds.reset();
      step->pending_deadline_time.reset();
    }

    if (need_suspend_sync && stub) {
      auto sync_err = stub->SetStepSuspended(want_suspended);
      if (sync_err != CraneErrCode::SUCCESS) {
        CRANE_WARN(
            "[Step #{}.{}] Post-spawn SetStepSuspended(suspended={}) failed: "
            "{}",
            job_id, step_id, want_suspended, CraneErrStr(sync_err));
      }
    }
    if ((sync_time_limit.has_value() || sync_deadline.has_value()) && stub) {
      auto tc_err = stub->ChangeStepTimeConstraint(sync_time_limit,
                                                   sync_deadline, std::nullopt);
      if (tc_err != CraneErrCode::SUCCESS) {
        CRANE_WARN(
            "[Step #{}.{}] Post-spawn ChangeStepTimeConstraint failed: {}",
            job_id, step_id, CraneErrStr(tc_err));
      }
    }
  }

  if (deferred_terminal_elem.has_value()) {
    FinalizeNonDaemonTerminal_(job_id, step_id, std::move(deferred_job_cg_str),
                               std::move(deferred_terminal_elem),
                               deferred_cleanup_containers, deferred_uid);
    return;
  }

  ExecuteDaemonCleanupDispatch_(std::move(daemon_dispatch));

  if (pending_term_src.has_value() && stub) {
    auto term_err = stub->TerminateStep(*pending_term_src);
    if (term_err != CraneErrCode::SUCCESS) {
      CRANE_WARN("[Step #{}.{}] Post-spawn TerminateStep failed: {}", job_id,
                 step_id, CraneErrStr(term_err));
    }
  }
}

void JobManager::EvCleanStepStatusChangeQueueCb_() {
  while (true) {
    StepStatusChangeQueueElem status_change;
    {
      absl::MutexLock lk(&m_step_status_change_mtx_);
      if (m_step_status_change_queue_.empty()) break;
      status_change = std::move(m_step_status_change_queue_.front());
      m_step_status_change_queue_.pop_front();
    }

    const job_id_t job_id = status_change.job_id;
    const step_id_t step_id = status_change.step_id;

    // DaemonStep keeps the two-stage Completing -> Cleanup -> Terminal flow.
    if (step_id == kDaemonStepId) {
      bool should_forward = true;
      bool local_step_found = false;
      const bool daemon_terminal =
          IsFinishedStepStatus(status_change.new_status);
      std::optional<StepInstance::PendingTerminalStatus> pending_terminal;
      if (status_change.new_status == StepStatus::Completing &&
          status_change.final_status.has_value()) {
        pending_terminal = StepInstance::PendingTerminalStatus{
            .final_status = status_change.final_status.value(),
            .exit_code = status_change.exit_code,
            .reason = status_change.reason.value_or(""),
            .timestamp = status_change.timestamp,
            .node_launch_fault = status_change.node_launch_fault,
            .node_drain_reason = status_change.node_drain_reason};
      } else if (daemon_terminal) {
        pending_terminal = StepInstance::PendingTerminalStatus{
            .final_status = status_change.new_status,
            .exit_code = status_change.exit_code,
            .reason = status_change.reason.value_or(""),
            .timestamp = status_change.timestamp,
            .node_launch_fault = status_change.node_launch_fault,
            .node_drain_reason = status_change.node_drain_reason};
      }

      auto update_daemon_step = [&](StepInstance* step) {
        if (daemon_terminal) {
          // Keep Step 0 locally Completing until TerminateStep(0) finishes
          // cleanup so Configure reconciliation never bypasses
          // TerminateStep(0).
          if (step->status != StepStatus::Completing) {
            step->GotNewStatus(StepStatus::Completing);
          }
        } else {
          step->GotNewStatus(status_change.new_status);
        }
        if (pending_terminal) step->pending_terminal_status = *pending_terminal;
        should_forward =
            !step->silent_cleanup &&
            !(daemon_terminal && step->pending_terminal_status.has_value());
      };

      {
        auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
        if (job_ptr) {
          absl::MutexLock step_lk(job_ptr->step_map_mtx.get());
          absl::MutexLock free_lk(&m_free_job_step_mtx_);
          if (auto it = m_daemon_cleanup_map_.find(job_id);
              it != m_daemon_cleanup_map_.end()) {
            local_step_found = true;
            if (it->second.step == nullptr) {
              should_forward = false;
            } else {
              update_daemon_step(it->second.step);
            }
          } else if (auto step_it = job_ptr->step_map.find(kDaemonStepId);
                     step_it != job_ptr->step_map.end() && step_it->second) {
            local_step_found = true;
            update_daemon_step(step_it->second.get());
          }
        } else {
          absl::MutexLock free_lk(&m_free_job_step_mtx_);
          if (auto it = m_daemon_cleanup_map_.find(job_id);
              it != m_daemon_cleanup_map_.end()) {
            local_step_found = true;
            if (it->second.step == nullptr) {
              should_forward = false;
            } else {
              update_daemon_step(it->second.step);
            }
          }
        }
      }

      should_forward &= local_step_found && !daemon_terminal;
      if (should_forward && g_ctld_client) {
        if (status_change.new_status != StepStatus::Completing)
          status_change.final_status = std::nullopt;
        g_ctld_client->StepStatusChangeAsync(std::move(status_change));
      }
      continue;
    }

    // Non-Daemon step: single-table model in job->step_map.
    if (!IsFinishedStepStatus(status_change.new_status)) {
      bool should_forward = false;
      {
        auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
        if (job_ptr) {
          absl::MutexLock lk(job_ptr->step_map_mtx.get());
          if (auto it = job_ptr->step_map.find(step_id);
              it != job_ptr->step_map.end() && it->second &&
              !it->second->terminal_cleaning) {
            it->second->GotNewStatus(status_change.new_status);
            should_forward = !it->second->silent_cleanup;
          }
        }
      }

      if (should_forward && g_ctld_client) {
        status_change.final_status = std::nullopt;
        g_ctld_client->StepStatusChangeAsync(std::move(status_change));
      }
      continue;
    }

    // Non-Daemon terminal status: zero-gap handoff.
    std::string job_cg_str;
    bool proceed_finalize = false;
    {
      auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
      if (job_ptr) {
        absl::MutexLock lk(job_ptr->step_map_mtx.get());
        auto it = job_ptr->step_map.find(step_id);
        if (it != job_ptr->step_map.end() && it->second) {
          auto* step = it->second.get();
          if (step->terminal_cleaning) {
            continue;
          }
          if (step->launch_in_progress) {
            step->deferred_terminal_status =
                StepInstance::PendingTerminalStatus{
                    .final_status = status_change.new_status,
                    .exit_code = status_change.exit_code,
                    .reason = status_change.reason.value_or(""),
                    .timestamp = status_change.timestamp,
                    .mpi_failure = status_change.mpi_failure,
                    .node_launch_fault = status_change.node_launch_fault,
                    .node_drain_reason = status_change.node_drain_reason};
            continue;
          }
          step->terminal_cleaning = true;
          step->GotNewStatus(StepStatus::Completing);
          job_cg_str = job_ptr->path_info.cg_str;
          proceed_finalize = true;
        }
      }
    }

    if (proceed_finalize) {
      if (g_thread_pool) {
        g_thread_pool->detach_task(
            [this, job_id, step_id, job_cg_str = std::move(job_cg_str),
             status_change = std::move(status_change)]() mutable {
              FinalizeNonDaemonTerminal_(job_id, step_id, std::move(job_cg_str),
                                         std::move(status_change));
            });
      } else {
        FinalizeNonDaemonTerminal_(job_id, step_id, std::move(job_cg_str),
                                   std::move(status_change));
      }
    }
  }
}

void JobManager::ActivateStepStatusChangeAsync_(
    job_id_t job_id, step_id_t step_id, crane::grpc::JobStatus new_status,
    uint32_t exit_code, std::optional<std::string> reason,
    std::optional<crane::grpc::JobStatus> final_status,
    const google::protobuf::Timestamp& timestamp, bool mpi_failure,
    bool node_launch_fault, std::string node_drain_reason) {
  StepStatusChangeQueueElem status_change{
      .job_id = job_id,
      .step_id = step_id,
      .new_status = new_status,
      .exit_code = exit_code,
      .final_status = final_status,
      .mpi_failure = mpi_failure,
      .timestamp = std::move(timestamp),
      .node_launch_fault = node_launch_fault,
      .node_drain_reason = std::move(node_drain_reason)};
  if (reason.has_value()) status_change.reason = std::move(reason);

  {
    absl::MutexLock lk(&m_step_status_change_mtx_);
    m_step_status_change_queue_.push_back(std::move(status_change));
  }
  m_step_status_change_async_handle_->send();
}

void JobManager::SendCompletingAndTerminal_(
    job_id_t job_id, step_id_t step_id, crane::grpc::JobStatus terminal_status,
    uint32_t exit_code, std::string reason, bool node_launch_fault,
    std::string node_drain_reason) {
  auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
  // Send Completing with final_status; Step 0 waits for TerminateStep(0)
  // before emitting its authoritative terminal status.
  ActivateStepStatusChangeAsync_(job_id, step_id, StepStatus::Completing,
                                 exit_code, std::move(reason), terminal_status,
                                 now, /*mpi_failure=*/false, node_launch_fault,
                                 std::move(node_drain_reason));
}

/**
 * @brief Move process on craned to specify job's cgroup. Called from
 * CranedServer
 * @param pid process pid
 * @param job_id
 * @return True if job and cgroup exists
 */
bool JobManager::MigrateProcToCgroupOfJob(pid_t pid, job_id_t job_id) {
  std::shared_ptr<SupervisorStub> stub;
  {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job) {
      CRANE_DEBUG("Job #{} does not exist when querying its cgroup.", job_id);
      return false;
    }
    if (job->suspended) {
      CRANE_INFO(
          "[Job #{}] Rejecting SSH pid {} migration because job is suspended.",
          job_id, pid);
      return false;
    }
    absl::MutexLock lk(job->step_map_mtx.get());
    auto daemon_step_it = job->step_map.find(kDaemonStepId);
    if (daemon_step_it == job->step_map.end()) {
      CRANE_DEBUG(
          "[Step #{}.{}] Daemon step not found when migrating pid {} to "
          "cgroup of job#{}.",
          job_id, kDaemonStepId, pid, job_id);
      return false;
    }
    auto& daemon_step = daemon_step_it->second;
    stub = daemon_step->supervisor_stub;
    if (!stub) {
      CRANE_ERROR(
          "[Job #{}] Daemon step sSupervisor stub is null when migrating pid "
          "{} "
          "to "
          "cgroup of job#{}.",
          job_id, kDaemonStepId, pid, job_id);
      return false;
    }
  }
  auto err = stub->MigrateSshProcToCg(pid);
  if (err == CraneErrCode::SUCCESS) {
    return true;
  }
  CRANE_ERROR("[Job #{}] Failed to migrate pid {} to cgroup of job.", job_id,
              pid);
  return false;
}

std::map<job_id_t, std::map<step_id_t, StepStatus>>
JobManager::GetAllocatedJobSteps() {
  auto job_map_ptr = m_job_map_.GetMapExclusivePtr();
  std::map<job_id_t, std::map<step_id_t, StepStatus>> job_steps;
  for (auto& [job_id, job] : *job_map_ptr) {
    auto job_ptr = job.GetExclusivePtr();
    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    std::map<step_id_t, StepStatus> step_status_map;
    for (auto& [step_id, step] : job_ptr->step_map) {
      step_status_map[step_id] = step->status;
    }
    job_steps[job_id] = std::move(step_status_map);
  }
  return job_steps;
}

std::vector<step_id_t> JobManager::GetAllocatedJobSteps(job_id_t job_id) {
  std::vector<step_id_t> result;
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job_ptr) return result;
  absl::MutexLock lk(job_ptr->step_map_mtx.get());
  for (const auto& [step_id, step] : job_ptr->step_map) {
    result.push_back(step_id);
  }
  return result;
}

CraneErrCode JobManager::SetJobSuspendedByCgroup_(
    job_id_t job_id, bool suspended, grpc::ServerContext* context) {
  const std::string_view rpc_name = suspended ? "SuspendJobs" : "ResumeJobs";
  const std::string_view verb = suspended ? "suspend" : "resume";
  const auto default_deadline = std::chrono::system_clock::now() +
                                std::chrono::seconds(kCranedRpcTimeoutSeconds);
  const auto shared_deadline =
      context != nullptr ? std::min(context->deadline(), default_deadline)
                         : default_deadline;

  std::shared_ptr<JobControlContext> ctrl_ctx;
  {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr) {
      CRANE_WARN("[Job #{}] Failed to {}: job allocation not found.", job_id,
                 verb);
      return CraneErrCode::ERR_NON_EXISTENT;
    }
    ctrl_ctx = job_ptr->ctrl_ctx;
  }

  absl::MutexLock op_lock(&ctrl_ctx->op_mtx);
  if ((context != nullptr && context->IsCancelled()) ||
      std::chrono::system_clock::now() >= shared_deadline) {
    CRANE_WARN("[Job #{}] {} cancelled or timed out before forwarding.", job_id,
               rpc_name);
    return CraneErrCode::ERR_RPC_FAILURE;
  }

  std::vector<std::pair<step_id_t, std::shared_ptr<SupervisorStub>>> targets;
  {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr || job_ptr->ctrl_ctx != ctrl_ctx) {
      return CraneErrCode::ERR_NON_EXISTENT;
    }
    job_ptr->suspended = suspended;
    absl::MutexLock step_lk(job_ptr->step_map_mtx.get());
    targets.reserve(job_ptr->step_map.size());
    for (const auto& [step_id, step] : job_ptr->step_map) {
      if (step->launch_in_progress || step->terminal_cleaning ||
          step->daemon_job_cleanup.has_value() ||
          step->status == StepStatus::Completing ||
          IsFinishedStepStatus(step->status) || step->silent_cleanup ||
          !step->supervisor_stub) {
        continue;
      }
      targets.emplace_back(step_id, step->supervisor_stub);
    }
  }

  CraneErrCode first_err = CraneErrCode::SUCCESS;
  for (const auto& [step_id, stub] : targets) {
    if ((context != nullptr && context->IsCancelled()) ||
        std::chrono::system_clock::now() >= shared_deadline) {
      CRANE_WARN(
          "[Step #{}.{}] Skipping SetStepSuspended(suspended={}) due to "
          "expired deadline.",
          job_id, step_id, suspended);
      if (first_err == CraneErrCode::SUCCESS) {
        first_err = CraneErrCode::ERR_RPC_FAILURE;
      }
      break;
    }
    const CraneErrCode err = stub->SetStepSuspended(suspended, shared_deadline);
    if (err != CraneErrCode::SUCCESS) {
      CRANE_WARN("[Step #{}.{}] SetStepSuspended(suspended={}) failed: {}",
                 job_id, step_id, suspended, CraneErrStr(err));
      if (first_err == CraneErrCode::SUCCESS) first_err = err;
    }
  }
  return first_err;
}

CraneErrCode JobManager::SuspendJobByCgroup(job_id_t job_id,
                                            grpc::ServerContext* context) {
  return SetJobSuspendedByCgroup_(job_id, /*suspended=*/true, context);
}

CraneErrCode JobManager::ResumeJobByCgroup(job_id_t job_id,
                                           grpc::ServerContext* context) {
  return SetJobSuspendedByCgroup_(job_id, /*suspended=*/false, context);
}

std::shared_ptr<SupervisorStub> JobManager::GetSupervisorStub(
    job_id_t job_id, step_id_t step_id) {
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job_ptr) return nullptr;
  absl::MutexLock lk(job_ptr->step_map_mtx.get());
  auto it = job_ptr->step_map.find(step_id);
  if (it == job_ptr->step_map.end()) return nullptr;
  return it->second->supervisor_stub;
}

uint32_t JobManager::GetStepExitCode(job_id_t job_id, step_id_t step_id) {
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job_ptr) {
    CRANE_WARN("[Step #{}.{}] Job not found when get exit code", job_id,
               step_id);
    return 0;
  }

  absl::MutexLock lk(job_ptr->step_map_mtx.get());
  auto step_it = job_ptr->step_map.find(step_id);
  if (step_it == job_ptr->step_map.end()) {
    CRANE_WARN("[Step #{}.{}] Step not found when getting exit code", job_id,
               step_id);
    return 0;
  }
  absl::MutexLock free_lk(&m_free_job_step_mtx_);
  if (step_it->second->pending_terminal_status.has_value())
    return step_it->second->pending_terminal_status->exit_code;
  else {
    CRANE_WARN(
        "[Step #{}.{}] Pending terminal status not found when getting exit "
        "code, returning 0",
        job_id, step_id);
    return 0;
  }
}

google::protobuf::Timestamp JobManager::GetStepEndTime(job_id_t job_id,
                                                       step_id_t step_id) {
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job_ptr) {
    CRANE_WARN("[Step #{}.{}] Job not found when getting end time", job_id,
               step_id);
    return {};
  }

  absl::MutexLock lk(job_ptr->step_map_mtx.get());
  auto step_it = job_ptr->step_map.find(step_id);
  if (step_it == job_ptr->step_map.end()) {
    CRANE_WARN("[Step #{}.{}] Step not found when getting end time", job_id,
               step_id);
    return {};
  }

  absl::MutexLock free_lk(&m_free_job_step_mtx_);
  if (step_it->second->pending_terminal_status.has_value())
    return step_it->second->pending_terminal_status->timestamp;
  else {
    CRANE_WARN(
        "[Step #{}.{}] Pending terminal status not found when getting end time",
        job_id, step_id);
    return {};
  }
}

std::optional<JobInfoOfUid> JobManager::QueryJobInfoOfUid(uid_t uid) {
  CRANE_DEBUG("Query job info for uid {}", uid);

  // Copy candidate job IDs and release uid map lock before querying m_job_map_
  // to preserve lock order (m_job_map_ -> m_uid_to_job_ids_map_).
  std::vector<job_id_t> candidate_job_ids;
  if (auto job_ids = this->m_uid_to_job_ids_map_[uid]; job_ids) {
    candidate_job_ids.assign(job_ids->begin(), job_ids->end());
  } else {
    CRANE_WARN("Uid {} not found in uid_to_job_ids_map", uid);
    return std::nullopt;
  }

  JobInfoOfUid info;
  info.job_cnt = 0;
  info.cgroup_exists = false;
  for (job_id_t job_id : candidate_job_ids) {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job || job->suspended) continue;
    if (!info.cgroup_exists) {
      info.first_job_id = job_id;
      info.cgroup_exists = true;
    }
    ++info.job_cnt;
  }
  if (!info.cgroup_exists) {
    CRANE_DEBUG("Uid {} has no non-suspended job on this node.", uid);
    return std::nullopt;
  }
  return info;
}

void JobManager::MarkStepSilentCleanup(job_id_t job_id, step_id_t step_id) {
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (job_ptr) {
    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    if (step_id == kDaemonStepId) {
      job_ptr->daemon_silent_cleanup = true;
    }
    if (auto it = job_ptr->step_map.find(step_id);
        it != job_ptr->step_map.end() && it->second) {
      it->second->silent_cleanup = true;
      if (it->second->silent_cleanup_started_at ==
          std::chrono::steady_clock::time_point{}) {
        it->second->silent_cleanup_started_at =
            std::chrono::steady_clock::now();
      }
    }
  }

  if (step_id == kDaemonStepId) {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    if (auto it = m_daemon_cleanup_map_.find(job_id);
        it != m_daemon_cleanup_map_.end() && it->second.step != nullptr) {
      it->second.step->silent_cleanup = true;
    }
  }
}

void JobManager::EvCleanFreeJobsQueueCb_() {
  auto begin_time = std::chrono::steady_clock::now();
  FreeJobElem elem;
  std::vector<JobInD> jobs_to_free;
  std::vector<StepInstance*> steps_to_free;
  int64_t max_queue_wait_ms = 0;
  int64_t max_queue_len = 0;

  while (m_free_jobs_queue_.try_dequeue(elem)) {
    auto queue_wait_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - elem.enqueue_time)
            .count();
    max_queue_wait_ms = std::max(max_queue_wait_ms, queue_wait_ms);
    max_queue_len = std::max(max_queue_len, elem.queue_len_at_enqueue);
    JobInD& job = elem.job;
    if (std::exchange(job.cpu_pool_claimed, false)) {
      CgroupManager::ReleaseJobCpuPool(job.job_id, job.job_to_d.res());
    }
    for (auto& step : job.step_map | std::views::values) {
      steps_to_free.emplace_back(step.get());
    }

    if (job.step_map.size() != 1)
      CRANE_DEBUG("Job #{} to free has more than one step.", job.job_id);

    jobs_to_free.emplace_back(std::move(elem.job));
  }

  auto evclean_elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - begin_time)
          .count();
  if (max_queue_wait_ms > 1000 || evclean_elapsed_ms > 1000) {
    CRANE_WARN(
        "JobManagerFreeJobsDiag phase=evclean cleanup_batch_size={} "
        "step_count={} queue_wait_ms={} queue_len={} evclean_elapsed_ms={}",
        jobs_to_free.size(), steps_to_free.size(), max_queue_wait_ms,
        max_queue_len, evclean_elapsed_ms);
  } else {
    CRANE_TRACE(
        "JobManagerFreeJobsDiag phase=evclean cleanup_batch_size={} "
        "step_count={} queue_wait_ms={} queue_len={} evclean_elapsed_ms={}",
        jobs_to_free.size(), steps_to_free.size(), max_queue_wait_ms,
        max_queue_len, evclean_elapsed_ms);
  }
}

void JobManager::StepStatusChangeAsync(
    job_id_t job_id, step_id_t step_id, crane::grpc::JobStatus new_status,
    uint32_t exit_code, std::optional<std::string> reason,
    std::optional<crane::grpc::JobStatus> final_status,
    const google::protobuf::Timestamp& timestamp, bool mpi_failure) {
  CRANE_INFO("[Step #{}.{}] is doing StepStatusChange, new status: {}", job_id,
             step_id, new_status);
  ActivateStepStatusChangeAsync_(job_id, step_id, new_status, exit_code,
                                 std::move(reason), std::move(final_status),
                                 timestamp, mpi_failure);
}

bool JobManager::ReceiveMpiEndpoints(
    const crane::grpc::mpi::ReceiveMpiEndpointsRequest& request) {
  std::shared_ptr<SupervisorStub> supervisor;
  {
    auto job = m_job_map_.GetValueExclusivePtr(request.job_id());
    if (!job) return false;
    absl::MutexLock lock(job->step_map_mtx.get());
    auto step = job->step_map.find(request.step_id());
    if (step == job->step_map.end() || !step->second->supervisor_stub)
      return false;
    const auto& protocol = step->second->step_to_d.interactive_meta().mpi();
    if (!((request.protocol() == crane::grpc::mpi::PROTOCOL_PMI &&
           protocol == kMpiTypePmi2) ||
          (request.protocol() == crane::grpc::mpi::PROTOCOL_PMIX &&
           protocol == kMpiTypePmix)))
      return false;
    supervisor = step->second->supervisor_stub;
  }
  return supervisor->ReceiveMpiEndpoints(request) == CraneErrCode::SUCCESS;
}

}  // namespace Craned
