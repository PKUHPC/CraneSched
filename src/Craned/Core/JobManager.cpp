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
#include <fstream>
#include <latch>
#include <new>
#include <set>
#include <utility>

#include "CranedPublicDefs.h"
#include "CtldClient.h"
#include "crane/PluginClient.h"
#include "crane/String.h"
#include "crane/Tracing.h"
#include "protos/PublicDefs.pb.h"
#include "protos/Supervisor.pb.h"

namespace Craned {

using Common::kStepRequestCheckIntervalMs;
using namespace std::chrono_literals;

namespace {

constexpr uint64_t kPendingSigkillMask = 1ULL << (SIGKILL - 1);
constexpr uint64_t kPendingSigchldMask = 1ULL << (SIGCHLD - 1);
constexpr uint64_t kPendingThawMask = kPendingSigkillMask | kPendingSigchldMask;
constexpr int kUnexpectedSupervisorExitGraceRetryCount = 10;

std::filesystem::path GetV1ControllerPath_(
    const std::string& cg_path, Common::CgConstant::Controller ctrl) {
  return Common::CgConstant::kSystemCgPathPrefix /
         Common::CgConstant::GetControllerStringView(ctrl) /
         std::filesystem::relative(cg_path,
                                   Common::CgConstant::kSystemCgPathPrefix);
}

bool IsCgroupFrozenByPath_(const std::string& cg_path) {
  std::error_code ec;
  std::filesystem::path state_file;

  if (CgroupManager::IsCgV2()) {
    state_file = std::filesystem::path(cg_path) / "cgroup.freeze";
  } else {
    state_file =
        GetV1ControllerPath_(
            cg_path, Common::CgConstant::Controller::FREEZE_CONTROLLER) /
        "freezer.state";
  }

  if (!std::filesystem::exists(state_file, ec)) return false;

  std::ifstream ifs(state_file);
  if (!ifs.is_open()) return false;

  std::string state;
  ifs >> state;
  if (CgroupManager::IsCgV2()) return state == "1";
  return state == "FROZEN" || state == "FREEZING";
}

bool ParseHexMask_(const std::string& line, uint64_t* mask) {
  auto pos = line.find(':');
  if (pos == std::string::npos) return false;

  auto value_pos = line.find_first_not_of(" \t", pos + 1);
  if (value_pos == std::string::npos) return false;

  try {
    *mask = std::stoull(line.substr(value_pos), nullptr, 16);
    return true;
  } catch (...) {
    return false;
  }
}

CraneErrCode WaitStepCleanupFutures_(StepCleanupFutureMap&& futures) {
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

// Called by the completion timer under m_free_job_step_mtx_. Keep cleanup
// progress separate from the execution result already reported by Supervisor.
bool CheckSupervisorCompletion_(CompletingStepState& state,
                                std::chrono::steady_clock::time_point now) {
  auto* step = state.step;
  if (step == nullptr || step->err_before_supv_start) return true;

  const job_id_t job_id = step->job_id;
  const step_id_t step_id = step->step_id;
  const auto timeout =
      std::chrono::seconds{g_config.CranedConf.SupervisorCompletionTimeoutSec};
  if (step->supv_pid > 0 && kill(step->supv_pid, 0) == 0) {
    if (!state.sigkill_sent && now - state.completion_started_at >= timeout) {
      CRANE_WARN(
          "[Step #{}.{}] Supervisor is still running after {} seconds of "
          "step completion, sending SIGKILL.",
          job_id, step_id, timeout.count());
      kill(step->supv_pid, SIGKILL);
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

bool ProcHasPendingSigkill_(pid_t pid) {
  std::ifstream ifs(fmt::format("/proc/{}/status", pid));
  if (!ifs.is_open()) return false;

  std::string line;
  uint64_t sig_pnd = 0;
  uint64_t shd_pnd = 0;
  while (std::getline(ifs, line)) {
    if (line.rfind("SigPnd:", 0) == 0) {
      ParseHexMask_(line, &sig_pnd);
    } else if (line.rfind("ShdPnd:", 0) == 0) {
      ParseHexMask_(line, &shd_pnd);
    }
  }

  return ((sig_pnd | shd_pnd) & kPendingThawMask) != 0;
}

bool FindPendingSigkillInCgroupByPath_(const std::string& cg_path,
                                       pid_t* pending_pid) {
  std::filesystem::path root_path = cg_path;
  if (!CgroupManager::IsCgV2()) {
    root_path = GetV1ControllerPath_(
        cg_path, Common::CgConstant::Controller::MEMORY_CONTROLLER);
  }

  std::error_code ec;
  if (!std::filesystem::exists(root_path, ec)) return false;

  std::set<pid_t> pids;
  auto scan_dir = [&](const std::filesystem::path& dir_path) {
    std::ifstream ifs(dir_path / "cgroup.procs");
    if (!ifs.is_open()) return;

    pid_t pid;
    while (ifs >> pid) pids.insert(pid);
  };

  scan_dir(root_path);

  std::filesystem::recursive_directory_iterator dir_it(root_path, ec);
  if (!ec) {
    for (auto& entry : dir_it) {
      if (!entry.is_directory(ec)) continue;
      scan_dir(entry.path());
    }
  }

  for (pid_t pid : pids) {
    if (ProcHasPendingSigkill_(pid)) {
      *pending_pid = pid;
      return true;
    }
  }

  return false;
}

// Caller holds the job and step-map locks through the freezer writes and
// state update, so an old thaw result cannot overwrite a new suspend.
void ThawFrozenJobWithPendingSigkill_(JobInD& job) {
  if (!job.cgroup) return;
  const auto cg_path = job.cgroup->CgroupPath().string();
  if (!IsCgroupFrozenByPath_(cg_path)) return;

  pid_t pending_pid = 0;
  if (!FindPendingSigkillInCgroupByPath_(cg_path, &pending_pid)) return;

  CRANE_WARN(
      "[Job #{}] Detected pending SIGKILL/SIGCHLD on pid {} while frozen. "
      "Thawing job cgroup.",
      job.job_id, pending_pid);

  const bool root_ok = CgroupManager::ThawCgroupByPath(cg_path);
  const bool children_ok = CgroupManager::ThawChildCgroupsByPath(cg_path);
  if (root_ok && children_ok) {
    job.suspended = false;
  } else {
    CRANE_ERROR(
        "[Job #{}] Failed to thaw job cgroup {} after pending SIGKILL, "
        "root_ok={}, children_ok={}",
        job.job_id, cg_path, root_ok, children_ok);
  }
}

std::string FormatSignalName_(int signal) {
  static constexpr std::pair<int, const char*> kSignalNames[] = {
      {SIGHUP, "SIGHUP"},   {SIGINT, "SIGINT"},   {SIGQUIT, "SIGQUIT"},
      {SIGILL, "SIGILL"},   {SIGTRAP, "SIGTRAP"}, {SIGABRT, "SIGABRT"},
      {SIGBUS, "SIGBUS"},   {SIGFPE, "SIGFPE"},   {SIGKILL, "SIGKILL"},
      {SIGSEGV, "SIGSEGV"}, {SIGPIPE, "SIGPIPE"}, {SIGALRM, "SIGALRM"},
      {SIGTERM, "SIGTERM"}, {SIGSYS, "SIGSYS"},   {SIGXCPU, "SIGXCPU"},
      {SIGXFSZ, "SIGXFSZ"},
  };
  for (const auto& [num, name] : kSignalNames) {
    if (num == signal) return name;
  }
  return fmt::format("SIG{}", signal);
}

std::optional<std::pair<uint32_t, std::string>>
BuildUnexpectedSupervisorExitInfo_(pid_t pid, int status) {
  if (WIFSIGNALED(status)) {
    int signal = WTERMSIG(status);
    return std::make_pair(
        static_cast<uint32_t>(ExitCode::kTerminationSignalBase + signal),
        fmt::format(
            "Supervisor pid {} exited unexpectedly due to signal {} ({}).", pid,
            signal, FormatSignalName_(signal)));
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

  auto& daemon_step_to_d = step_map.at(kDaemonStepId)->step_to_d;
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

  // gRPC Execute step Event
  m_grpc_execute_step_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_execute_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanGrpcExecuteStepQueueCb_();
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

  m_terminate_step_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_terminate_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanTerminateStepQueueCb_();
      });
  m_terminate_step_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_terminate_step_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle& handle) {
        m_terminate_step_async_handle_->send();
      });
  m_terminate_step_timer_handle_->start(
      std::chrono::milliseconds{kStepRequestCheckIntervalMs * 3},
      std::chrono::milliseconds{kStepRequestCheckIntervalMs});

  m_free_jobs_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_free_jobs_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanFreeJobsQueueCb_();
      });

  m_free_steps_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_free_steps_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanFreeStepsQueueCb_();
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
            h.parent().walk([](auto&& h) { h.close(); });
            return;
          }
          std::this_thread::sleep_for(50ms);
        });
    if (idle_handle->start() != 0) {
      CRANE_ERROR("Failed to start the idle event in JobManager loop.");
    }
    m_uvw_loop_->run();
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
    job.suspended =
        job.cgroup && IsCgroupFrozenByPath_(job.cgroup->CgroupPath().string());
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
  std::vector<job_id_t> invalid_jobs;
  for (auto& [job_id, job] : *m_job_map_.GetMapExclusivePtr()) {
    if (job.RawPtr()->step_map.empty()) {
      CRANE_WARN("Job #{} has no step after recovery.", job_id);
      invalid_jobs.push_back(job_id);
    }
  }
  for (auto job_id : invalid_jobs) {
    m_job_map_.Erase(job_id);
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
      FreeJobInfoNoLock_(job_id, job_map_ptr, uid_map_ptr);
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

void JobManager::AllocSteps(std::vector<StepToD>&& steps,
                            crane::grpc::AllocStepsReply* reply) {
  auto fail_step = [reply](job_id_t job_id, step_id_t step_id,
                           uint32_t exit_code, std::string reason,
                           bool node_launch_fault = false,
                           std::string node_drain_reason = {}) {
    (*reply->mutable_failed_job_step_ids_map())[job_id].add_steps(step_id);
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
    CRANE_TRACE("JobManager is ending now, rejecting AllocSteps request.");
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
      CRANE_WARN("[Step #{}.{}] Duplicate step in AllocSteps request.", job_id,
                 step_id);
      fail_step(job_id, step_id, ExitCode::EC_RPC_ERR,
                "Duplicate step in AllocSteps request");
      continue;
    }

    auto job_ptr = m_job_map_.GetValueExclusivePtr(step.job_id());
    if (!job_ptr) {
      CRANE_WARN("Try to allocate step for nonexistent job#{}, ignoring it.",
                 step.job_id());
      fail_step(job_id, step_id, ExitCode::EC_RPC_ERR,
                "Job allocation not found on craned");
    } else {
      {
        absl::MutexLock lk(job_ptr->step_map_mtx.get());
        if (job_ptr->step_map.contains(step_id)) {
          CRANE_WARN(
              "[Step #{}.{}] Try to allocate existing step, ignoring it.",
              job_id, step_id);
          fail_step(job_id, step_id, ExitCode::EC_RPC_ERR,
                    "Step already exists on craned");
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

      // Resolve groups synchronously while acknowledging AllocSteps. This
      // makes the scheduler's per-node allocation barrier include the NSS
      // authorization check, so a node cannot report allocation success and
      // only reject the step after ExecuteSteps has already been dispatched.
      auto resolved = util::os::ResolveGroups(step.uid(), requested);
      if (!resolved) {
        CRANE_ERROR(
            "[Step #{}.{}] Group validation failed during allocation: {}",
            job_id, step_id, resolved.error());
        if (IsNodeNssLookupFailure_(resolved.error())) {
          const bool should_drain =
              RecordNssLookupResult_(false, resolved.error());
          std::string drain_reason =
              should_drain
                  ? fmt::format("NSS lookup failed: {}", resolved.error())
                  : std::string{};
          fail_step(job_id, step_id, ExitCode::EC_SPAWN_FAILED,
                    resolved.error(), should_drain, std::move(drain_reason));
        } else {
          fail_step(job_id, step_id, ExitCode::EC_PERMISSION_DENIED,
                    resolved.error());
        }
        continue;
      }
      RecordNssLookupResult_(true, {});
      // Simply wrap the job structure within an Execution structure and
      // pass it to the event loop. The cgroup field of this job is initialized
      // in the corresponding handler.
      auto step_inst = std::make_unique<StepInstance>(step);
      step_inst->step_to_d = std::move(step);
      step_inst->traceparent = job_ptr->job_to_d.traceparent();
      EvQueueAllocateStepElem elem{.step_inst = std::move(step_inst),
                                   .need_run_prolog = false};
      // GetJobEnvMap must step_map has the daemon step.
      if (elem.step_inst->step_id != kDaemonStepId) {
        elem.need_run_prolog = !job_ptr->is_prolog_run;
        elem.job_env = job_ptr->GetJobEnvMap();
        job_ptr->is_prolog_run = true;
      }
      m_grpc_alloc_step_queue_.enqueue(std::move(elem));
      accepted_steps[job_id].insert(step_id);
      accepted_any_step = true;
    }
  }
  if (accepted_any_step) m_grpc_alloc_step_async_handle_->send();
}

StepCleanupFutureMap JobManager::FreeSteps(
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>>&& steps) {
  StepCleanupFutureMap futures;
  std::vector<std::pair<StepKey, StepCleanupPromise>> waiters;
  for (const auto& [job_id, step_ids] : steps) {
    for (step_id_t step_id : step_ids) {
      auto promise = std::make_shared<std::promise<CraneErrCode>>();
      futures[job_id].emplace(step_id, promise->get_future());
      waiters.emplace_back(StepKey{job_id, step_id}, std::move(promise));
    }
  }

  if (m_is_ending_now_.load(std::memory_order_acquire)) {
    CRANE_TRACE("JobManager is ending now, ignoring FreeSteps request.");
    for (auto& [_, promise] : waiters) {
      promise->set_value(CraneErrCode::ERR_SHUTTING_DOWN);
    }
    return futures;
  }

  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    for (auto& [key, promise] : waiters) {
      m_step_cleanup_waiters_[key].emplace_back(std::move(promise));
    }
  }

  for (auto& [job_id, step_ids] : steps) {
    for (step_id_t step_id : step_ids) {
      m_free_steps_queue_.enqueue({job_id, step_id});
    }
  }
  if (!steps.empty()) m_free_steps_async_handle_->send();
  return futures;
}

JobCleanupFutureMap JobManager::FreeInvalidJobs(std::set<job_id_t>&& job_ids) {
  JobCleanupFutureMap futures;
  for (job_id_t job_id : job_ids) {
    auto promise = std::make_shared<std::promise<CraneErrCode>>();
    futures.emplace(job_id, promise->get_future());

    if (m_is_ending_now_.load(std::memory_order_acquire)) {
      CRANE_TRACE(
          "JobManager is ending now, ignoring FreeInvalidJobs request.");
      promise->set_value(CraneErrCode::ERR_SHUTTING_DOWN);
      continue;
    }

    std::thread([this, job_id, promise = std::move(promise)]() mutable {
      util::SetCurrentThreadName("InvJobCleanup");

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
        for (auto& [step_key, state] : m_completing_step_retry_map_) {
          if (step_key.first != job_id || state.step == nullptr) continue;
          state.step->silent_cleanup = true;
          if (step_key.second == kDaemonStepId)
            daemon_steps.insert(step_key.second);
          else
            non_daemon_steps.insert(step_key.second);
        }
      }

      CraneErrCode result = CraneErrCode::SUCCESS;
      if (!non_daemon_steps.empty()) {
        std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
            steps_to_free;
        steps_to_free[job_id] = std::move(non_daemon_steps);
        result = WaitStepCleanupFutures_(FreeSteps(std::move(steps_to_free)));
      }

      if (result == CraneErrCode::SUCCESS && !daemon_steps.empty()) {
        std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
            steps_to_free;
        steps_to_free[job_id] = std::move(daemon_steps);
        result = WaitStepCleanupFutures_(FreeSteps(std::move(steps_to_free)));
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
              if (job_ptr->cgroup) {
                CRANE_WARN(
                    "[Job #{}] Invalid job has job cgroup but no daemon "
                    "cleanup context; destroying job cgroup directly.",
                    job_id);
                fallback_cleanup_ctx.emplace(StepInstance::DaemonJobCleanupCtx{
                    .resource = job_ptr->job_to_d.res(),
                    .epilog_env = EnvMap{},
                    .job_cgroup = std::move(job_ptr->cgroup)});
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
    }).detach();
  }

  return futures;
}

void JobManager::RecordUnexpectedSupervisorExit_(pid_t pid, int status) {
  auto exit_info = BuildUnexpectedSupervisorExitInfo_(pid, status);
  if (!exit_info.has_value()) {
    CRANE_TRACE("Ignoring non-terminal child status {} for pid {}", status,
                pid);
    return;
  }

  auto try_record = [&](job_id_t job_id, step_id_t step_id,
                        StepInstance* step) -> bool {
    if (step == nullptr || step->supv_pid != pid) return false;
    // Clear the reaped PID immediately so a recycled PID for a later step
    // cannot collide with this finished step.
    step->supv_pid = 0;

    if (step->err_before_supv_start ||
        step->pending_terminal_status.has_value() ||
        IsFinishedStepStatus(step->status)) {
      CRANE_TRACE(
          "[Step #{}.{}] Supervisor pid {} exited after step reached status "
          "{} (has_pending_terminal={}), ignoring.",
          job_id, step_id, pid, step->status,
          step->pending_terminal_status.has_value());
      return true;
    }

    {
      absl::MutexLock unexpected_lock(&m_unexpected_supervisor_exit_mtx_);
      m_unexpected_supervisor_exit_map_[{job_id, step_id}] = {
          .exit_code = exit_info->first,
          .reason = exit_info->second,
          .retry_count = 0};
    }

    CRANE_WARN(
        "[Step #{}.{}] {} (exit_code={}); waiting briefly for an in-flight "
        "final status update before forcing Failed.",
        job_id, step_id, exit_info->second, exit_info->first);
    return true;
  };

  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    for (const auto& [step_key, state] : m_completing_step_retry_map_) {
      if (try_record(step_key.first, step_key.second, state.step)) return;
    }
  }

  auto job_map_ptr = m_job_map_.GetMapSharedPtr();
  for (auto& [job_id, job] : *job_map_ptr) {
    auto* job_ptr = job.RawPtr();
    absl::MutexLock step_lock(job_ptr->step_map_mtx.get());
    for (const auto& [step_id, step] : job_ptr->step_map) {
      if (try_record(job_id, step_id, step.get())) return;
    }
  }

  CRANE_TRACE("Child pid {} exited but is not a tracked supervisor.", pid);
}

std::optional<JobManager::UnexpectedSupervisorExitInfo>
JobManager::TakeUnexpectedSupervisorExit_(job_id_t job_id, step_id_t step_id,
                                          bool non_zero_only) {
  absl::MutexLock unexpected_lock(&m_unexpected_supervisor_exit_mtx_);
  auto it = m_unexpected_supervisor_exit_map_.find({job_id, step_id});
  if (it == m_unexpected_supervisor_exit_map_.end()) return std::nullopt;
  if (non_zero_only && it->second.exit_code == 0) return std::nullopt;
  auto info = std::move(it->second);
  m_unexpected_supervisor_exit_map_.erase(it);
  return info;
}

std::optional<JobManager::UnexpectedSupervisorExitInfo>
JobManager::TryConsumeUnexpectedSupervisorExitForStep_(job_id_t job_id,
                                                       step_id_t step_id,
                                                       StepInstance* step,
                                                       bool non_zero_only) {
  if (auto recorded =
          TakeUnexpectedSupervisorExit_(job_id, step_id, non_zero_only);
      recorded.has_value()) {
    return recorded;
  }
  if (step == nullptr || step->supv_pid <= 0) return std::nullopt;
  const pid_t supv_pid = step->supv_pid;

  int wait_status = 0;
  pid_t reaped = 0;
  {
    std::unique_lock<std::mutex> reap_lock(m_fork_reap_mu_);
    do {
      reaped = waitpid(supv_pid, &wait_status, WNOHANG);
    } while (reaped < 0 && errno == EINTR);
  }
  if (reaped != supv_pid) return std::nullopt;
  step->supv_pid = 0;

  auto exit_info = BuildUnexpectedSupervisorExitInfo_(supv_pid, wait_status);
  if (!exit_info.has_value()) return std::nullopt;
  if (non_zero_only && exit_info->first == 0) {
    absl::MutexLock unexpected_lock(&m_unexpected_supervisor_exit_mtx_);
    m_unexpected_supervisor_exit_map_[{job_id, step_id}] = {
        .exit_code = exit_info->first,
        .reason = exit_info->second,
        .retry_count = 0};
    return std::nullopt;
  }
  return UnexpectedSupervisorExitInfo{.exit_code = exit_info->first,
                                      .reason = std::move(exit_info->second),
                                      .retry_count = 0};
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

    bool handled_in_completing_map = false;
    {
      absl::MutexLock lk(&m_free_job_step_mtx_);
      if (auto completing_it = m_completing_step_retry_map_.find(entry.key);
          completing_it != m_completing_step_retry_map_.end()) {
        handled_in_completing_map = true;
        auto* step = completing_it->second.step;
        if (step == nullptr || step->pending_terminal_status.has_value() ||
            step->silent_cleanup) {
          resolved_keys.emplace_back(entry.key);
        } else if (entry.retry_count + 1 <
                   kUnexpectedSupervisorExitGraceRetryCount) {
          retry_keys.emplace_back(entry.key);
        } else {
          CRANE_WARN(
              "[Step #{}.{}] Supervisor exited during cleanup without "
              "reporting a final status (exit_code={}, reason={}). Preserving "
              "Failed status.",
              job_id, step_id, entry.exit_code, entry.reason);
          step->pending_terminal_status = StepInstance::PendingTerminalStatus{
              .final_status = StepStatus::Failed,
              .exit_code = entry.exit_code,
              .reason = entry.reason,
              .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime(),
              .supervisor_unexpected_exit = true};
          resolved_keys.emplace_back(entry.key);
        }
      }
    }
    if (handled_in_completing_map) continue;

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
        resolved = step->pending_terminal_status.has_value() ||
                   IsFinishedStepStatus(step->status);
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
        "status (exit_code={}, reason={}). Marking step Failed.",
        failure.job_id, failure.step_id, failure.exit_code, failure.reason);
    SendCompletingAndTerminal_(failure.job_id, failure.step_id,
                               StepStatus::Failed, failure.exit_code,
                               std::move(failure.reason),
                               /*node_launch_fault=*/false,
                               /*node_drain_reason=*/{},
                               /*supervisor_unexpected_exit=*/true);
  }
}

bool JobManager::EvCheckSupervisorRunning_() {
  struct DaemonCleanupRequest {
    job_id_t job_id;
    step_id_t step_id;
    std::optional<StepStatusChangeQueueElem> terminal;
  };

  std::vector<job_id_t> jobs_to_check_pending_sigkill;
  std::vector<DaemonCleanupRequest> daemon_cleanup_requests;
  // Step is completing, get ownership here.
  std::vector<std::unique_ptr<StepInstance>> steps_to_clean;
  {
    {
      auto job_map_ptr = m_job_map_.GetMapExclusivePtr();
      jobs_to_check_pending_sigkill.reserve(job_map_ptr->size());
      for (auto& [job_id, job] : *job_map_ptr) {
        auto* job_ptr = job.RawPtr();
        if (job_ptr->cgroup) {
          jobs_to_check_pending_sigkill.push_back(job_id);
        }
      }
    }

    for (auto job_id : jobs_to_check_pending_sigkill) {
      auto job = m_job_map_.GetValueExclusivePtr(job_id);
      if (!job) continue;
      absl::MutexLock lock(job->step_map_mtx.get());
      ThawFrozenJobWithPendingSigkill_(*job);
    }
    HandleUnexpectedSupervisorExits_();

    std::vector<StepKey> exit_steps;
    absl::MutexLock lk(&m_free_job_step_mtx_);
    for (auto& [step_key, state] : m_completing_step_retry_map_) {
      if (CheckSupervisorCompletion_(state, std::chrono::steady_clock::now()))
        exit_steps.push_back(step_key);
    }
    for (const auto& step_key : exit_steps) {
      auto completing_it = m_completing_step_retry_map_.find(step_key);
      if (completing_it == m_completing_step_retry_map_.end()) continue;
      auto* step = completing_it->second.step;
      m_completing_step_retry_map_.erase(completing_it);
      if (step == nullptr) continue;
      if (step->IsDaemonStep()) {
        std::optional<StepStatusChangeQueueElem> terminal = std::nullopt;
        if (step->pending_terminal_status.has_value() &&
            !step->silent_cleanup) {
          auto& pt = step->pending_terminal_status.value();
          terminal = StepStatusChangeQueueElem{
              .job_id = step->job_id,
              .step_id = step->step_id,
              .new_status = pt.final_status,
              .exit_code = pt.exit_code,
              .reason = pt.reason,
              .timestamp = pt.timestamp,
              .node_launch_fault = pt.node_launch_fault,
              .node_drain_reason = pt.node_drain_reason,
              .supervisor_unexpected_exit = pt.supervisor_unexpected_exit};
        }
        daemon_cleanup_requests.emplace_back(
            DaemonCleanupRequest{.job_id = step->job_id,
                                 .step_id = step->step_id,
                                 .terminal = std::move(terminal)});
        continue;
      }

      steps_to_clean.emplace_back(step);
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
          job_ptr->step_map.erase(request.step_id);
        }
      }

      if (request.terminal.has_value()) {
        CRANE_INFO(
            "[Step #{}.{}] Daemon cleanup completed, sending terminal "
            "status {}.",
            request.job_id, request.step_id, request.terminal->new_status);
        g_ctld_client->StepStatusChangeAsync(
            std::move(request.terminal.value()));
      }

      ResolveStepCleanupWaiters_(StepKey{request.job_id, request.step_id},
                                 cleanup_result);
    });
  }

  if (!steps_to_clean.empty()) {
    CRANE_TRACE("Supervisor for Step [{}] found to be exited",
                absl::StrJoin(steps_to_clean |
                                  std::views::transform(
                                      [](std::unique_ptr<StepInstance>& step) {
                                        return step->StepIdString();
                                      }),
                              ","));
    FreeStepAllocation_(std::move(steps_to_clean));
  }

  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    return m_completing_step_retry_map_.empty();
  }
}

// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
void JobManager::EvSigchldCb_() {
  std::vector<std::pair<pid_t, int>> unexpected_exits;
  {
    std::unique_lock<std::mutex> lock(m_fork_reap_mu_);
    int status;
    pid_t pid;
    while (true) {
      pid = waitpid(-1, &status, WNOHANG
                    /* TODO(More status tracing): | WUNTRACED | WCONTINUED */);

      if (pid > 0) {
        if (!m_exit_watcher_.TryDeliver(pid, status)) {
          unexpected_exits.emplace_back(pid, status);
        }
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

  for (const auto& [pid, status] : unexpected_exits) {
    RecordUnexpectedSupervisorExit_(pid, status);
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
    std::unique_ptr step_inst = std::move(elem.step_inst);

    if (!m_job_map_.Contains(step_inst->job_id)) {
      CRANE_ERROR("[Step #{}.{}] Failed to find a job allocation for the step",
                  step_inst->job_id, step_inst->step_id);
      elem.ok_prom.set_value(CraneErrCode::ERR_CGROUP);
      continue;
    }

    auto job_ptr = m_job_map_.GetValueExclusivePtr(step_inst->job_id);
    if (job_ptr && !job_ptr->cgroup) {
      ResourceInNodeV3 res_v3(job_ptr->job_to_d.res());
      if (res_v3.GetCpuSet().IsInteger()) {
        CgroupManager::ClaimCoresForIntJob(res_v3.GetCpuSet().core_ids);
        has_int_job = true;
      }
    }

    elem.ok_prom.set_value(CraneErrCode::SUCCESS);

    g_thread_pool->detach_task([this, execution = step_inst.release(),
                                need_run_prolog = elem.need_run_prolog,
                                job_env = elem.job_env] {
      if (need_run_prolog) {
        CRANE_TRACE_SCOPE_FROM_REMOTE(prolog_span, "step/prolog",
                                      execution->traceparent);
        prolog_span.SetAttribute("job_id", execution->job_id);
        prolog_span.SetAttribute("step_id", execution->step_id);
        if (!RunPrologWhenAllocSteps_(execution->job_id, execution->step_id,
                                      job_env)) {
          prolog_span.SetStatus(crane::StatusCode::kError, "prolog_failed");
          return;
        }
      }

      LaunchStepMt_(std::unique_ptr<StepInstance>(execution));
    });
  }

  if (has_int_job) CgroupManager::WriteOverflowCpuset();
}

void JobManager::Wait() {
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
}

// NOTE: V3 changed dedicated_res_in_node() -> gres() in proto.
// This change needs to be applied in StepInstance.cpp which now holds
// the SpawnSupervisor logic (moved there by x11_task branch).
CraneErrCode JobManager::ExecuteStepAsync(
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>>&& steps,
    std::unordered_map<job_id_t, std::string> traceparents) {
  if (m_is_ending_now_.load(std::memory_order_acquire)) {
    return CraneErrCode::ERR_SHUTTING_DOWN;
  }

  for (auto& [job_id, step_ids] : steps) {
    for (auto step_id : step_ids) {
      auto job = m_job_map_[job_id];
      if (!job) {
        CRANE_DEBUG("[Step #{}.{}] without job allocation. Ignoring it.",
                    job_id, step_id);
        return CraneErrCode::ERR_CGROUP;
      }

      EvQueueExecuteStepElem elem{
          .job_id = job_id,
          .step_id = step_id,
          .traceparent = traceparents.count(job_id) ? traceparents[job_id] : "",
          .ok_prom = std::promise<CraneErrCode>{}};

      m_grpc_execute_step_queue_.enqueue(std::move(elem));
    }
  }
  m_grpc_execute_step_async_handle_->send();

  return CraneErrCode::SUCCESS;
}

CraneExpected<void> JobManager::ChangeStepTimeConstraint(
    job_id_t job_id, step_id_t step_id,
    std::optional<int64_t> time_limit_seconds,
    std::optional<int64_t> deadline_time) {
  auto is_step_missing_or_finished = [this, job_id, step_id]() {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job) return true;

    absl::MutexLock lock(job->step_map_mtx.get());
    auto step_it = job->step_map.find(step_id);
    if (step_it == job->step_map.end()) return true;

    auto status = step_it->second->status;
    return status == StepStatus::Completing || IsFinishedStepStatus(status);
  };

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

    auto status = step_it->second->status;
    if (status == StepStatus::Completing || IsFinishedStepStatus(status))
      return {};

    stub = step_it->second->supervisor_stub;
  }

  if (!stub) {
    if (is_step_missing_or_finished()) return {};

    CRANE_ERROR(
        "[Step #{}.{}] Supervisor stub is null when changing time constraint",
        job_id, step_id);
    SendCompletingAndTerminal_(
        job_id, step_id, StepStatus::Failed, ExitCode::EC_RPC_ERR,
        "Supervisor stub is null when changing time constraint");
    return std::unexpected{CraneErrCode::ERR_RPC_FAILURE};
  }

  auto err = stub->ChangeStepTimeConstraint(time_limit_seconds, deadline_time);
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

CraneExpected<void> JobManager::ChangeAllStepsTimelimit(
    job_id_t job_id, int64_t new_timelimit_sec) {
  std::vector<std::pair<step_id_t, std::shared_ptr<SupervisorStub>>> stubs;
  {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job) {
      CRANE_ERROR("[Job #{}] Failed to find job allocation", job_id);
      return std::unexpected{CraneErrCode::ERR_NON_EXISTENT};
    }

    absl::MutexLock lock(job->step_map_mtx.get());
    stubs.reserve(job->step_map.size());
    for (const auto& [step_id, step] : job->step_map) {
      stubs.emplace_back(step_id, step->supervisor_stub);
    }
  }

  // For resume operations, supervisor_stub being unavailable should not be
  // a fatal error. After thaw, processes will naturally resume and the time
  // limit will take effect on the next check.
  for (const auto& [step_id, stub] : stubs) {
    if (stub) {
      auto err =
          stub->ChangeStepTimeConstraint(new_timelimit_sec, std::nullopt);
      if (err != CraneErrCode::SUCCESS) {
        CRANE_WARN(
            "[Step #{}.{}] Failed to change step timelimit to {} seconds, "
            "but continuing (step may have completed or supervisor "
            "unavailable)",
            job_id, step_id, new_timelimit_sec);
      }
    } else {
      CRANE_WARN(
          "[Step #{}.{}] Supervisor stub is null when changing timelimit, "
          "but continuing (step may have completed or be in transition)",
          job_id, step_id);
    }
  }

  // Even if some steps failed, return success as this should not block
  // resume operations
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
      SendCompletingAndTerminal_(job_id, step_id, StepStatus::Failed,
                                 ExitCode::EC_RPC_ERR,
                                 "Supervisor stub is null when query env");
      return std::unexpected{CraneErrCode::ERR_RPC_FAILURE};
    }
  }
  return stub->QueryStepEnv();
}

void JobManager::EvCleanGrpcExecuteStepQueueCb_() {
  EvQueueExecuteStepElem elem;

  while (m_grpc_execute_step_queue_.try_dequeue(elem)) {
    // Once ExecuteStep RPC is processed, the Execution goes into m_job_map_.
    auto& [job_id, step_id, traceparent, ok_prom] = elem;

    CRANE_TRACE_SCOPE_FROM_REMOTE(dispatch_span, "step/queue_dispatch",
                                  traceparent);
    dispatch_span.SetAttribute("job_id", job_id);
    dispatch_span.SetAttribute("step_id", step_id);

    auto job = m_job_map_.GetValueExclusivePtr(job_id);

    if (!job) {
      CRANE_ERROR("[Step #{}.{}] Failed to find job allocation", job_id,
                  step_id);
      elem.ok_prom.set_value(CraneErrCode::ERR_NON_EXISTENT);
      continue;
    }
    absl::MutexLock lk(job->step_map_mtx.get());
    auto step_it = job->step_map.find(step_id);
    if (step_it == job->step_map.end()) {
      CRANE_ERROR("[Step #{}.{}] Failed to find step allocation", job_id,
                  step_id);
      elem.ok_prom.set_value(CraneErrCode::ERR_NON_EXISTENT);
      continue;
    }
    if (step_it->second->status != StepStatus::Starting) {
      CRANE_DEBUG(
          "[Step #{}.{}] Ignoring duplicate or late ExecuteStep in status {}.",
          job_id, step_id, step_it->second->status);
      elem.ok_prom.set_value(CraneErrCode::SUCCESS);
      continue;
    }
    step_it->second->wait_execute_span.End();
    step_it->second->ExecuteStepAsync();
    elem.ok_prom.set_value(CraneErrCode::SUCCESS);
  }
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

void JobManager::AttachHookWatcher_(RunPrologEpilogArgs* args) {
  args->fork_and_watch_fn = [this](std::function<pid_t()> do_fork)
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
    return RunPrologEpilogArgs::ForkAndWatchResult{
        .pid = pid,
        .watch_handle = std::move(prepared)};
  };
  args->signal_watched_child_fn = [this](const ChildExitWatcher::WatchHandle& h,
                                         int sig, bool pg) {
    std::lock_guard<std::mutex> lock(m_fork_reap_mu_);
    return m_exit_watcher_.SignalWatched(h, m_sigchld_reaper_active_, sig, pg);
  };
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

  CgroupManager::ReleaseJobCpuPool(job_id, ctx.resource);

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

void JobManager::FreeStepAllocation_(
    std::vector<std::unique_ptr<StepInstance>>&& steps) {
  for (auto& step : steps) {
    job_id_t job_id = step->job_id;
    step_id_t step_id = step->step_id;
    step->CleanUp();
    std::optional<StepInstance::PendingTerminalStatus> terminal_status =
        std::nullopt;
    if (step->pending_terminal_status.has_value() && !step->silent_cleanup) {
      terminal_status = step->pending_terminal_status.value();
    }
    step.reset();
    // Send terminal status after step cleanup is done (skip for silent
    // cleanup).
    if (terminal_status.has_value()) {
      auto& pt = terminal_status.value();
      CRANE_TRACE("[Step #{}.{}] Sending terminal status {} after cleanup.",
                  job_id, step_id, pt.final_status);
      g_ctld_client->StepStatusChangeAsync(StepStatusChangeQueueElem{
          .job_id = job_id,
          .step_id = step_id,
          .new_status = pt.final_status,
          .exit_code = pt.exit_code,
          .reason = pt.reason,
          .timestamp = pt.timestamp,
          .node_launch_fault = pt.node_launch_fault,
          .node_drain_reason = pt.node_drain_reason,
          .supervisor_unexpected_exit = pt.supervisor_unexpected_exit});
    }
    ResolveStepCleanupWaiters_(StepKey{job_id, step_id}, CraneErrCode::SUCCESS);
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
    CRANE_TRACE("[Step #{}.{}] Running Prolog In AllocSteps.", job_id, step_id);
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
      CRANE_DEBUG("[Step #{}.{}]: Prolog in AllocSteps failed status={}:{}",
                  job_id, step_id, status.exit_code, status.signal_num);
      g_ctld_client->UpdateNodeDrainState(true, "Prolog failed");
      SendCompletingAndTerminal_(
          job_id, step_id, crane::grpc::JobStatus::Failed,
          ExitCode::EC_PROLOG_ERR,
          fmt::format("Failed to run prolog for job#{} ", job_id));
      return false;
    }
    CRANE_DEBUG("[Step #{}.{}]: Prolog in AllocSteps success", job_id, step_id);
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

void JobManager::LaunchStepMt_(std::unique_ptr<StepInstance> step) {
  // This function runs in a multi-threading manner. Take care of thread
  // safety. JobInstance will not be free during this function. Take care of
  // data race for job instance.

  job_id_t job_id = step->job_id;
  step_id_t step_id = step->step_id;
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job_ptr) {
    CRANE_ERROR("[Step #{}.{}] Failed to find job allocation", job_id, step_id);
    SendCompletingAndTerminal_(
        job_id, step_id, crane::grpc::JobStatus::Failed,
        ExitCode::EC_CGROUP_ERR,
        fmt::format("Failed to get the allocation for job#{} ", job_id));
    return;
  }
  auto* job = job_ptr.get();

  // Register the step before any early failure returns so Step 0's
  // Completing/terminal status pair is retained on the step and flushed when
  // CraneCtld acknowledges cleanup with FreeSteps.
  auto* step_ptr = step.get();
  {
    absl::MutexLock lk(job->step_map_mtx.get());
    job->step_map.emplace(step->step_id, std::move(step));
  }

  // Check if the step is acceptable.
  // We keep this container check here in case we support enabling/disabling
  // container functionality on parts of nodes in the future.
  if (step_ptr->IsContainer() && !g_config.Container.Enabled) {
    CRANE_ERROR("Container support is disabled but job #{} requires it.",
                job_id);
    step_ptr->err_before_supv_start = true;
    SendCompletingAndTerminal_(job_id, step_id, crane::grpc::JobStatus::Failed,
                               ExitCode::EC_EXEC_ERR,
                               "Container is not enabled in this craned.");
    return;
  }

  // Create job cgroup first.
  // TODO: Create step cgroup later.
  if (!job->cgroup) {
    auto cg_expt = CgroupManager::AllocateAndGetCgroupForJob(
        job->job_id, job->job_to_d.res(), false, Common::CgConstant::kCgMinMem);
    if (cg_expt.has_value()) {
      job->cgroup = std::move(cg_expt.value());
      ResourceInNodeV3 res_v3(job->job_to_d.res());
      job->path_info =
          CgroupManager::MakeCgroupPathInfo(job->job_id, res_v3.GetCpuSet());

      if (g_config.Plugin.Enabled && g_plugin_client) {
        g_plugin_client->CreateCgroupHookAsync(
            job_id, job->cgroup->CgroupName(), job->job_to_d.res());
      }
    } else {
      CRANE_ERROR("Failed to get cgroup for job#{}", job_id);
      step_ptr->err_before_supv_start = true;
      const std::string drain_reason = "Job cgroup creation failed";
      DrainNodeForLaunchFailure_(drain_reason);
      SendCompletingAndTerminal_(
          job_id, step_id, crane::grpc::JobStatus::Failed,
          ExitCode::EC_CGROUP_ERR,
          fmt::format("Failed to get cgroup for job#{} ", job_id),
          /*node_launch_fault=*/true, drain_reason);
      return;
    }
  }

  // SpawnSupervisor reports failure before registering a supervisor when
  // setup, fork, or process-group isolation fails. In these cases, report the
  // step status manually instead of waiting for a supervisor callback.
  CraneErrCode err = step_ptr->Prepare(job->path_info);
  if (err != CraneErrCode::SUCCESS) {
    CRANE_ERROR("[Step #{}.{}] Failed to prepare.", job_id, step_id);
    step_ptr->err_before_supv_start = true;
    const auto& prepare_reason = step_ptr->PrepareErrorReason();
    switch (step_ptr->PrepareFailure()) {
    case StepInstance::PrepareFailureKind::kInvalidContainerIdentity:
      SendCompletingAndTerminal_(
          job_id, step_id, crane::grpc::JobStatus::Failed,
          ExitCode::EC_PERMISSION_DENIED, prepare_reason);
      return;
    case StepInstance::PrepareFailureKind::kGroupResolutionFailed:
      if (IsNodeNssLookupFailure_(prepare_reason)) {
        const bool should_drain = RecordNssLookupResult_(false, prepare_reason);
        std::string drain_reason =
            should_drain ? fmt::format("NSS lookup failed: {}", prepare_reason)
                         : std::string{};
        SendCompletingAndTerminal_(
            job_id, step_id, crane::grpc::JobStatus::Failed,
            ExitCode::EC_SPAWN_FAILED, prepare_reason,
            /*node_launch_fault=*/should_drain, std::move(drain_reason));
      } else {
        SendCompletingAndTerminal_(
            job_id, step_id, crane::grpc::JobStatus::Failed,
            ExitCode::EC_PERMISSION_DENIED, prepare_reason);
      }
      return;
    case StepInstance::PrepareFailureKind::kCgroupError:
    case StepInstance::PrepareFailureKind::kNone: {
      const std::string drain_reason = "Step cgroup creation failed";
      DrainNodeForLaunchFailure_(drain_reason);
      SendCompletingAndTerminal_(
          job_id, step_id, crane::grpc::JobStatus::Failed,
          ExitCode::EC_CGROUP_ERR,
          prepare_reason.empty()
              ? fmt::format(
                    "Cannot create cgroup for the instance of step {}.{}",
                    job_id, step_id)
              : prepare_reason,
          /*node_launch_fault=*/true, drain_reason);
      return;
    }
    }
  }
  RecordNssLookupResult_(true, {});
  err = step_ptr->SpawnSupervisor(job->GetJobEnvMap());
  if (err != CraneErrCode::SUCCESS) {
    step_ptr->err_before_supv_start = true;
    auto drain_reason = FormatSpawnDrainReason_(step_ptr->SpawnFailure());
    if (drain_reason.has_value()) {
      DrainNodeForLaunchFailure_(*drain_reason);
    }
    const uint32_t spawn_exit_code = drain_reason.has_value()
                                         ? ExitCode::EC_SPAWN_FAILED
                                         : ExitCode::EC_EXEC_ERR;
    SendCompletingAndTerminal_(
        job_id, step_id, crane::grpc::JobStatus::Failed, spawn_exit_code,
        fmt::format("Cannot spawn a new process inside the instance of job #{}",
                    job_id),
        /*node_launch_fault=*/drain_reason.has_value(),
        drain_reason.value_or(""));
  } else {
    // kOk means that SpawnSupervisor_ has successfully forked a child
    // process.
    CRANE_TRACE("[Step #{}.{}] Supervisor spawned successfully.", job_id,
                step_id);
    CRANE_TRACE_MANUAL_FROM_REMOTE(wait_span, "step/wait_execute",
                                   step_ptr->traceparent);
    wait_span.SetAttribute("job_id", job_id);
    wait_span.SetAttribute("step_id", step_id);
    step_ptr->wait_execute_span = std::move(wait_span);
  }
}

void JobManager::EvCleanStepStatusChangeQueueCb_() {
  StepStatusChangeQueueElem status_change;
  while (m_step_status_change_queue_.try_dequeue(status_change)) {
    bool should_forward = true;
    bool local_step_found = false;
    const StepKey key{status_change.job_id, status_change.step_id};
    const bool daemon_terminal = status_change.step_id == kDaemonStepId &&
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
          .node_drain_reason = status_change.node_drain_reason,
          .supervisor_unexpected_exit =
              status_change.supervisor_unexpected_exit};
    } else if (daemon_terminal) {
      pending_terminal = StepInstance::PendingTerminalStatus{
          .final_status = status_change.new_status,
          .exit_code = status_change.exit_code,
          .reason = status_change.reason.value_or(""),
          .timestamp = status_change.timestamp,
          .node_launch_fault = status_change.node_launch_fault,
          .node_drain_reason = status_change.node_drain_reason,
          .supervisor_unexpected_exit =
              status_change.supervisor_unexpected_exit};
    }

    // Lambda to update step fields once we have the pointer.
    auto update_step = [&](StepInstance* step) {
      step->GotNewStatus(status_change.new_status);
      if (pending_terminal &&
          (!step->pending_terminal_status.has_value() ||
           pending_terminal->supervisor_unexpected_exit ||
           !step->pending_terminal_status->supervisor_unexpected_exit)) {
        step->pending_terminal_status = *pending_terminal;
      }
      should_forward = !step->silent_cleanup &&
                       !(IsFinishedStepStatus(status_change.new_status) &&
                         step->pending_terminal_status.has_value());
    };

    // Find and update the local step under its owning lock. StepInstance
    // pointers must not escape these guards.
    {
      absl::MutexLock lk(&m_free_job_step_mtx_);
      if (auto completing_it = m_completing_step_retry_map_.find(key);
          completing_it != m_completing_step_retry_map_.end()) {
        auto* step = completing_it->second.step;
        local_step_found = true;
        if (step == nullptr) {
          should_forward = false;
        } else {
          update_step(step);
        }
      }
    }

    if (!local_step_found) {
      auto job_ptr = m_job_map_.GetValueExclusivePtr(status_change.job_id);
      if (job_ptr) {
        absl::MutexLock lk(job_ptr->step_map_mtx.get());
        if (auto it = job_ptr->step_map.find(status_change.step_id);
            it != job_ptr->step_map.end()) {
          auto* step = it->second.get();
          local_step_found = true;
          update_step(step);
        }
      }
    }

    if (!local_step_found && daemon_terminal) {
      CRANE_DEBUG(
          "[Step #{}.{}] Daemon terminal status arrived after local cleanup, "
          "suppressing direct forward.",
          status_change.job_id, status_change.step_id);
    }
    should_forward &= !daemon_terminal;

    // Forward only statuses that are not consumed by local cleanup.
    CRANE_TRACE("[Step #{}.{}] StepStatusChange status: {}.",
                status_change.job_id, status_change.step_id,
                status_change.new_status);

    if (should_forward) {
      if (status_change.new_status != StepStatus::Completing)
        status_change.final_status = std::nullopt;
      g_ctld_client->StepStatusChangeAsync(std::move(status_change));
    } else {
      CRANE_DEBUG(
          "[Step #{}.{}] Status change is handled locally, not forwarding to "
          "CraneCtld.",
          status_change.job_id, status_change.step_id);
    }
  }
}

void JobManager::ActivateStepStatusChangeAsync_(
    job_id_t job_id, step_id_t step_id, crane::grpc::JobStatus new_status,
    uint32_t exit_code, std::optional<std::string> reason,
    std::optional<crane::grpc::JobStatus> final_status,
    const google::protobuf::Timestamp& timestamp, bool mpi_failure,
    bool node_launch_fault, std::string node_drain_reason,
    bool supervisor_unexpected_exit) {
  StepStatusChangeQueueElem status_change{
      .job_id = job_id,
      .step_id = step_id,
      .new_status = new_status,
      .exit_code = exit_code,
      .final_status = final_status,
      .mpi_failure = mpi_failure,
      .timestamp = std::move(timestamp),
      .node_launch_fault = node_launch_fault,
      .node_drain_reason = std::move(node_drain_reason),
      .supervisor_unexpected_exit = supervisor_unexpected_exit};
  if (reason.has_value()) status_change.reason = std::move(reason);

  m_step_status_change_queue_.enqueue(std::move(status_change));
  m_step_status_change_async_handle_->send();
}

void JobManager::SendCompletingAndTerminal_(
    job_id_t job_id, step_id_t step_id, crane::grpc::JobStatus terminal_status,
    uint32_t exit_code, std::string reason, bool node_launch_fault,
    std::string node_drain_reason, bool supervisor_unexpected_exit) {
  auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
  // Completing (drives AllNodesCompleting → FreeSteps)
  ActivateStepStatusChangeAsync_(job_id, step_id, StepStatus::Completing,
                                 exit_code, reason, terminal_status, now,
                                 /*mpi_failure=*/false, node_launch_fault,
                                 node_drain_reason, supervisor_unexpected_exit);
  // Terminal (drives AllNodesFinished → release/FreeJobs)
  ActivateStepStatusChangeAsync_(job_id, step_id, terminal_status, exit_code,
                                 std::move(reason), std::nullopt, now,
                                 /*mpi_failure=*/false, node_launch_fault,
                                 std::move(node_drain_reason),
                                 supervisor_unexpected_exit);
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

CraneErrCode JobManager::PrepareStepTermination(job_id_t job_id,
                                                step_id_t step_id) {
  auto job = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job) return CraneErrCode::ERR_NON_EXISTENT;
  absl::MutexLock lock(job->step_map_mtx.get());
  const auto it = job->step_map.find(step_id);
  if (it == job->step_map.end()) return CraneErrCode::ERR_NON_EXISTENT;
  // A completed suspend wins over a local timeout not yet registered.
  // Explicit cancellation clears suspended and thaws in its own Craned path.
  if (job->suspended) return CraneErrCode::ERR_INVALID_PARAM;
  it->second->termination_started = true;
  if (!job->cgroup) return CraneErrCode::ERR_CGROUP;
  // Freezer is optional on cgroup v1. With no controller mounted, the job
  // cannot be frozen and termination must not depend on thawing it.
  if (!CgroupManager::IsCgV2() &&
      !CgroupManager::IsMounted(
          Common::CgConstant::Controller::FREEZE_CONTROLLER))
    return CraneErrCode::SUCCESS;
  const auto path = job->cgroup->CgroupPath().string();
  const bool root_ok = CgroupManager::ThawCgroupByPath(path);
  const bool children_ok = CgroupManager::ThawChildCgroupsByPath(path);
  return root_ok && children_ok ? CraneErrCode::SUCCESS
                                : CraneErrCode::ERR_CGROUP;
}

CraneErrCode JobManager::SuspendJobByCgroup(job_id_t job_id) {
  std::shared_ptr<SupervisorStub> primary_stub;
  std::string job_cg_abs_path;
  {
    auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job_ptr) {
      CRANE_WARN("[Job #{}] Failed to suspend: job allocation not found.",
                 job_id);
      return CraneErrCode::ERR_NON_EXISTENT;
    }

    if (!job_ptr->cgroup) {
      CRANE_WARN("[Job #{}] Failed to suspend: job cgroup not found.", job_id);
      return CraneErrCode::ERR_NON_EXISTENT;
    }
    job_cg_abs_path = job_ptr->cgroup->CgroupPath().string();

    absl::MutexLock lock(job_ptr->step_map_mtx.get());
    if (std::ranges::any_of(job_ptr->step_map, [](const auto& entry) {
          return entry.second->termination_started;
        }))
      return CraneErrCode::ERR_INVALID_PARAM;
    auto step_it = job_ptr->step_map.find(kPrimaryStepId);
    if (step_it != job_ptr->step_map.end()) {
      primary_stub = step_it->second->supervisor_stub;
    }
  }

  // Stop the primary timer without replacing its time constraints. If the
  // final freeze fails, rearm from the Supervisor's current configuration.
  static std::atomic_uint64_t sequence{0};
  const auto suspend_token =
      fmt::format("{}-{}-{}", getpid(),
                  std::chrono::steady_clock::now().time_since_epoch().count(),
                  sequence.fetch_add(1));
  const auto restore_timer = [&] {
    if (primary_stub && primary_stub->ChangeStepTimeConstraint(
                            std::nullopt, std::nullopt, false, suspend_token) !=
                            CraneErrCode::SUCCESS)
      CRANE_WARN("[Job #{}] Failed to restore timer after rejected suspend.",
                 job_id);
  };
  if (primary_stub) {
    auto err = primary_stub->ChangeStepTimeConstraint(
        std::nullopt, std::nullopt, true, suspend_token);
    if (err != CraneErrCode::SUCCESS) {
      restore_timer();
      return err;
    }
  }

  // Recheck under the same locks used by termination registration, and hold
  // them through freezing. Never hold them across Supervisor RPCs: a time
  // limit may already be registering its termination on that event loop.
  const auto freeze = [&]() -> CraneErrCode {
    auto job = m_job_map_.GetValueExclusivePtr(job_id);
    if (!job || !job->cgroup) return CraneErrCode::ERR_NON_EXISTENT;
    absl::MutexLock lock(job->step_map_mtx.get());
    if (std::ranges::any_of(job->step_map, [](const auto& entry) {
          return entry.second->termination_started;
        })) {
      CRANE_WARN("[Job #{}] Cannot suspend a terminating step.", job_id);
      return CraneErrCode::ERR_INVALID_PARAM;
    }
    job_cg_abs_path = job->cgroup->CgroupPath().string();
    bool root_ok = CgroupManager::FreezeCgroupByPath(job_cg_abs_path);
    bool children_ok = CgroupManager::FreezeChildCgroupsByPath(job_cg_abs_path);
    if (!root_ok || !children_ok) {
      CRANE_ERROR(
          "[Job #{}] Failed to freeze job cgroup {}, root_ok={}, "
          "children_ok={}",
          job_id, job_cg_abs_path, root_ok, children_ok);
      CgroupManager::ThawCgroupByPath(job_cg_abs_path);
      CgroupManager::ThawChildCgroupsByPath(job_cg_abs_path);
      return CraneErrCode::ERR_CGROUP;
    }

    job->suspended = true;
    CRANE_INFO("[Job #{}] Frozen job cgroup: {}", job_id, job_cg_abs_path);

    return CraneErrCode::SUCCESS;
  };
  const auto result = freeze();
  if (result != CraneErrCode::SUCCESS) restore_timer();
  return result;
}

CraneErrCode JobManager::ResumeJobByCgroup(job_id_t job_id) {
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (!job_ptr) {
    CRANE_WARN("[Job #{}] Failed to resume: job allocation not found.", job_id);
    return CraneErrCode::ERR_NON_EXISTENT;
  }

  if (!job_ptr->cgroup) {
    CRANE_WARN("[Job #{}] Failed to resume: job cgroup not found.", job_id);
    return CraneErrCode::ERR_NON_EXISTENT;
  }

  auto job_cg_abs_path = job_ptr->cgroup->CgroupPath().string();
  bool root_ok = CgroupManager::ThawCgroupByPath(job_cg_abs_path);
  bool children_ok = CgroupManager::ThawChildCgroupsByPath(job_cg_abs_path);
  if (!root_ok || !children_ok) {
    CRANE_ERROR(
        "[Job #{}] Failed to thaw job cgroup {}, root_ok={}, children_ok={}",
        job_id, job_cg_abs_path, root_ok, children_ok);
    return CraneErrCode::ERR_CGROUP;
  }

  job_ptr->suspended = false;
  CRANE_INFO("[Job #{}] Thawed job cgroup: {}", job_id, job_cg_abs_path);
  return CraneErrCode::SUCCESS;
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

  JobInfoOfUid info;
  info.job_cnt = 0;
  info.cgroup_exists = false;

  if (auto job_ids = this->m_uid_to_job_ids_map_[uid]; job_ids) {
    info.cgroup_exists = true;
    info.job_cnt = job_ids->size();
    info.first_job_id = *job_ids->begin();
  } else {
    CRANE_WARN("Uid {} not found in uid_to_job_ids_map", uid);
    return std::nullopt;
  }
  return info;
}

void JobManager::EvCleanTerminateStepQueueCb_() {
  StepTerminateQueueElem elem;
  std::vector<StepTerminateQueueElem> not_ready_elems;

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_step_ids;

  while (m_step_terminate_queue_.try_dequeue(elem)) {
    CRANE_TRACE(
        "Receive TerminateRunningJob Request from internal queue. "
        "Step: {}.{}",
        elem.job_id, elem.step_id);

    std::vector<StepInstance*> steps_to_clean;
    std::vector<JobInD> job_to_clean;
    {
      CRANE_INFO("[Step #{}.{}] Terminating step, terminate_source:{}.",
                 elem.job_id, elem.step_id,
                 static_cast<int>(elem.terminate_source));
      bool terminate_job = elem.step_id == kDaemonStepId;
      auto map_ptr = m_job_map_.GetMapExclusivePtr();
      if (!map_ptr->contains(elem.job_id)) {
        CRANE_DEBUG(
            "[Step #{}.{}] Terminating a non-existent job, sending a status "
            "change",
            elem.job_id, elem.step_id);
        SendCompletingAndTerminal_(
            elem.job_id, elem.step_id, crane::grpc::JobStatus::Cancelled,
            ExitCode::EC_TERMINATED, "Terminated non-existent job.");
        continue;
      }
      auto job_instance = map_ptr->at(elem.job_id).RawPtr();

      absl::MutexLock lk(job_instance->step_map_mtx.get());
      if (!job_instance->step_map.contains(elem.step_id)) {
        CRANE_DEBUG(
            "[Step #{}.{}] Terminating a non-existent step, sending a status "
            "change",
            elem.job_id, elem.step_id);

        SendCompletingAndTerminal_(
            elem.job_id, elem.step_id, crane::grpc::JobStatus::Cancelled,
            ExitCode::EC_TERMINATED, "Terminated non-existent step.");
        continue;
      }
      auto& step = job_instance->step_map.at(elem.step_id);
      if (step->status != StepStatus::Running &&
          step->status != StepStatus::Starting) {
        if (step->status == StepStatus::Completing ||
            IsFinishedStepStatus(step->status)) {
          CRANE_DEBUG(
              "[Step #{}.{}] Step is already {}, terminate request is "
              "idempotently complete.",
              elem.job_id, elem.step_id, step->status);
          continue;
        }
        not_ready_elems.emplace_back(std::move(elem));
        CRANE_DEBUG(
            "[Step #{}.{}] Step not running/starting, current: {}, cannot "
            "terminate now.",
            elem.job_id, elem.step_id, step->status);
        continue;
      }

      std::set<step_id_t> terminate_step_ids;
      if (terminate_job) {
        terminate_step_ids = job_instance->step_map | std::views::keys |
                             std::ranges::to<std::set>();
      } else {
        terminate_step_ids = {elem.step_id};
      }

      job_instance->suspended = false;
      // When a job is suspended, its cgroup may be frozen. In cgroup v1,
      // frozen processes cannot respond to SIGKILL. Thaw the job cgroup
      // before terminating steps to ensure cancel can take effect.
      if (job_instance->cgroup) {
        auto cg_path = job_instance->cgroup->CgroupPath().string();
        CgroupManager::ThawCgroupByPath(cg_path);
        CgroupManager::ThawChildCgroupsByPath(cg_path);
        CRANE_DEBUG("[Job #{}] Thawed job cgroup before terminating steps.",
                    elem.job_id);
      }

      for (auto step_id : terminate_step_ids) {
        auto& step_instance = job_instance->step_map.at(step_id);
        if (step_instance->pending_terminal_status.has_value() ||
            step_instance->status == StepStatus::Completing ||
            IsFinishedStepStatus(step_instance->status)) {
          CRANE_DEBUG(
              "[Step #{}.{}] Step is already {} (has_pending_terminal={}), "
              "skipping terminate.",
              elem.job_id, step_id, step_instance->status,
              step_instance->pending_terminal_status.has_value());
          continue;
        }
        if (!step_instance->IsDaemonStep())
          step_instance->termination_started = true;
        auto try_report_unexpected_exit = [&](const char* stage) -> bool {
          auto unexpected = TryConsumeUnexpectedSupervisorExitForStep_(
              elem.job_id, step_id, step_instance.get(),
              /*non_zero_only=*/true);
          if (!unexpected.has_value()) return false;
          CRANE_WARN(
              "[Step #{}.{}] {} (exit_code={}, reason={}). Reporting Failed.",
              elem.job_id, step_id, stage, unexpected->exit_code,
              unexpected->reason);
          // Record pending_terminal_status immediately under step_map_mtx so
          // duplicate TerminateStep entries in the same queue batch skip the
          // dead stub without corrupting the Running -> Completing transition.
          step_instance->pending_terminal_status =
              StepInstance::PendingTerminalStatus{
                  .final_status = StepStatus::Failed,
                  .exit_code = unexpected->exit_code,
                  .reason = unexpected->reason,
                  .timestamp =
                      google::protobuf::util::TimeUtil::GetCurrentTime(),
                  .supervisor_unexpected_exit = true};
          SendCompletingAndTerminal_(elem.job_id, step_id, StepStatus::Failed,
                                     unexpected->exit_code,
                                     std::move(unexpected->reason),
                                     /*node_launch_fault=*/false,
                                     /*node_drain_reason=*/{},
                                     /*supervisor_unexpected_exit=*/true);
          return true;
        };
        if (try_report_unexpected_exit("Supervisor already exited unexpectedly "
                                       "before TerminateStep")) {
          continue;
        }
        auto stub = step_instance->supervisor_stub;
        if (!stub) {
          CRANE_ERROR("[Step #{}.{}] Supervisor stub is null when terminating",
                      elem.job_id, step_id);
          SendCompletingAndTerminal_(
              elem.job_id, step_id, StepStatus::Failed, ExitCode::EC_RPC_ERR,
              "Supervisor stub is null when terminating");
          continue;
        }
        auto err = stub->TerminateStep(elem.terminate_source);
        if (err != CraneErrCode::SUCCESS) {
          if (try_report_unexpected_exit(
                  "TerminateStep RPC failed because supervisor exited "
                  "unexpectedly")) {
            continue;
          }
          // Supervisor dead for some reason.
          CRANE_ERROR("[Step #{}.{}] Failed to terminate.", elem.job_id,
                      step_id);
          SendCompletingAndTerminal_(
              elem.job_id, step_id, crane::grpc::JobStatus::Cancelled,
              ExitCode::EC_TERMINATED, "Terminated failed.");
        }
        CRANE_TRACE("[Step #{}.{}] Terminated.", elem.job_id, step_id);
      }
    }
  }
  m_step_terminate_queue_.enqueue_bulk(
      std::make_move_iterator(not_ready_elems.begin()), not_ready_elems.size());
  not_ready_elems.clear();
}

void JobManager::TerminateStepAsync(
    job_id_t job_id, step_id_t step_id,
    crane::grpc::TerminateSource terminate_source) {
  StepTerminateQueueElem elem{.job_id = job_id,
                              .step_id = step_id,
                              .terminate_source = terminate_source};
  m_step_terminate_queue_.enqueue(std::move(elem));
  m_terminate_step_async_handle_->send();
}

void JobManager::MarkStepSilentCleanup(job_id_t job_id, step_id_t step_id) {
  auto job_ptr = m_job_map_.GetValueExclusivePtr(job_id);
  if (job_ptr) {
    absl::MutexLock lk(job_ptr->step_map_mtx.get());
    if (auto it = job_ptr->step_map.find(step_id);
        it != job_ptr->step_map.end()) {
      it->second->silent_cleanup = true;
    }
  }

  {
    absl::MutexLock lk(&m_free_job_step_mtx_);
    if (auto it = m_completing_step_retry_map_.find(StepKey{job_id, step_id});
        it != m_completing_step_retry_map_.end() &&
        it->second.step != nullptr) {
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

void JobManager::EvCleanFreeStepsQueueCb_() {
  FreeStepElem elem;
  std::vector<StepInstance*> steps_to_shutdown;
  {
    std::vector<StepInstance*> steps_to_free;
    absl::flat_hash_set<StepKey> steps_to_free_keys;
    while (m_free_steps_queue_.try_dequeue(elem)) {
      const StepKey key{elem.job_id, elem.step_id};
      auto job = m_job_map_.GetValueExclusivePtr(elem.job_id);
      if (!job) {
        CRANE_WARN("Try to free step [{}] for nonexistent job #{}.",
                   elem.step_id, elem.job_id);
        ResolveStepCleanupWaiters_(key, CraneErrCode::SUCCESS);
        continue;
      }
      absl::MutexLock lk(job->step_map_mtx.get());
      if (!job->step_map.contains(elem.step_id)) {
        bool step_is_cleaning = false;
        {
          absl::MutexLock retry_lk(&m_free_job_step_mtx_);
          step_is_cleaning = m_completing_step_retry_map_.contains(key);
        }
        if (step_is_cleaning || steps_to_free_keys.contains(key)) {
          CRANE_DEBUG("[Step #{}.{}] is already cleaning, wait for cleanup.",
                      elem.job_id, elem.step_id);
          continue;
        }

        CRANE_WARN(
            "[Step #{}.{}] Try to free nonexistent step, treating as "
            "idempotent success.",
            elem.job_id, elem.step_id);
        ResolveStepCleanupWaiters_(key, CraneErrCode::SUCCESS);
        continue;
      }

      auto& step = job->step_map.at(elem.step_id);
      if (step->IsDaemonStep()) {
        if (step->daemon_job_cleanup.has_value()) {
          CRANE_DEBUG("[Step #{}.{}] Daemon step is already cleaning.",
                      elem.job_id, elem.step_id);
          ResolveStepCleanupWaiters_(key, CraneErrCode::SUCCESS);
          continue;
        }

        StepInstance::DaemonJobCleanupCtx cleanup_ctx{
            .resource = job->job_to_d.res(),
            .epilog_env = job->GetJobEnvMap(),
            .job_cgroup = std::move(job->cgroup)};
        step->daemon_job_cleanup = std::move(cleanup_ctx);
        steps_to_free.emplace_back(step.get());
        steps_to_free_keys.insert(key);
        continue;
      }

      steps_to_free.emplace_back(step.release());
      steps_to_free_keys.insert(key);
      job->step_map.erase(elem.step_id);
    }

    if (steps_to_free.empty()) return;

    absl::MutexLock lk(&m_free_job_step_mtx_);
    for (auto* step : steps_to_free) {
      const StepKey key{step->job_id, step->step_id};
      if (m_completing_step_retry_map_.contains(key)) {
        CRANE_DEBUG("[Step #{}.{}] is already cleaning, ignore clean up.",
                    step->job_id, step->step_id);
        continue;
      }
      m_completing_step_retry_map_[key] = CompletingStepState{.step = step};
      if (step->err_before_supv_start) continue;
      if (!step->silent_cleanup && !step->IsDaemonStep()) continue;
      steps_to_shutdown.emplace_back(step);
    }
  }

  if (steps_to_shutdown.empty()) return;
  std::latch shutdown_latch(steps_to_shutdown.size());

  for (auto* step : steps_to_shutdown) {
    auto stub = step->supervisor_stub;
    if (!stub) {
      CRANE_ERROR("[Step #{}.{}] Supervisor stub is null when terminating",
                  step->job_id, step->step_id);
      shutdown_latch.count_down();
      continue;
    }

    g_thread_pool->detach_task([step, stub = std::move(stub), &shutdown_latch] {
      CraneErrCode err;
      if (step->IsDaemonStep()) {
        CRANE_TRACE("[Step #{}.{}] Shutting down daemon supervisor.",
                    step->job_id, step->step_id);
        err = stub->ShutdownSupervisor();
      } else {
        CRANE_TRACE(
            "[Step #{}.{}] Terminating non-daemon supervisor for silent "
            "cleanup.",
            step->job_id, step->step_id);
        err = stub->TerminateStep(
            crane::grpc::TerminateSource::TERMINATE_SOURCE_NORMAL_COMPLETION);
      }
      if (err != CraneErrCode::SUCCESS) {
        CRANE_ERROR("[Step #{}.{}] Failed to terminate supervisor.",
                    step->job_id, step->step_id);
      }
      shutdown_latch.count_down();
    });
  }
  shutdown_latch.wait();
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
