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

#include <grp.h>

#include <atomic>
#include <future>
#include <limits>

#include "StepInstance.h"
#include "crane/AtomicHashMap.h"
#include "crane/PasswordEntry.h"

namespace Craned {

constexpr int kMaxStatusWaitRetryCount = 50;  // 50 * 200ms = 10s

using StepKey = std::pair<job_id_t, step_id_t>;
using StepCleanupFutureMap = std::unordered_map<
    job_id_t, std::unordered_map<step_id_t, std::future<CraneErrCode>>>;
using JobCleanupFutureMap =
    std::unordered_map<job_id_t, std::future<CraneErrCode>>;

inline constexpr int64_t kCompletionTimerPending =
    std::numeric_limits<int64_t>::min();

struct CompletingStepState {
  StepInstance* step = nullptr;
  // Steady-clock timestamp (ns) when supervisor completion timeout starts.
  // kCompletionTimerPending means an async ShutdownSupervisor/TerminateStep RPC
  // is still queued or in flight.
  std::shared_ptr<std::atomic<int64_t>> completion_started_at_ns{
      std::make_shared<std::atomic<int64_t>>(
          std::chrono::steady_clock::now().time_since_epoch().count())};
  int status_wait_count = 0;
  bool sigkill_sent = false;

  [[nodiscard]] std::optional<std::chrono::steady_clock::time_point>
  CompletionStartedAt() const noexcept {
    if (!completion_started_at_ns) return std::nullopt;
    const int64_t ns =
        completion_started_at_ns->load(std::memory_order_acquire);
    if (ns == kCompletionTimerPending) return std::nullopt;
    return std::chrono::steady_clock::time_point(
        std::chrono::steady_clock::duration(ns));
  }
};

using StepToD = crane::grpc::StepToD;

// Job allocation info, where allocation = job spec + execution info
struct JobInD {
  JobInD() = default;

  explicit JobInD(crane::grpc::JobToD const& job_to_d)
      : job_id(job_to_d.job_id()), job_to_d(job_to_d) {
    step_map_mtx = std::make_unique<absl::Mutex>();
  }

  ~JobInD() = default;

  JobInD(const JobInD& other) = delete;
  JobInD& operator=(const JobInD& other) = delete;

  JobInD(JobInD&& other) = default;
  JobInD& operator=(JobInD&& other) noexcept = default;

  uid_t Uid() const { return job_to_d.uid(); }

  job_id_t job_id;
  crane::grpc::JobToD job_to_d;
  crane::grpc::JobStatus status{crane::grpc::JobStatus::Configuring};

  std::unique_ptr<CgroupInterface> cgroup{nullptr};

  // Cgroup path info for this job. Set when cgroup is created/recovered.
  Common::CgroupPathInfo path_info;

  std::unique_ptr<absl::Mutex> step_map_mtx;
  absl::flat_hash_map<step_id_t, std::unique_ptr<StepInstance>> step_map;

  struct PrologSync {
    enum class State : uint8_t {
      NotStarted,
      Running,
      Succeeded,
      Failed,
    };
    struct PendingStep {
      step_id_t step_id;
      std::string traceparent;
      EnvMap job_env;
    };
    absl::Mutex mtx;
    State state{State::NotStarted};
    std::vector<PendingStep> waiters;
  };
  std::shared_ptr<PrologSync> prolog_sync{std::make_shared<PrologSync>()};
  bool suspended{false};

  EnvMap GetJobEnvMap();
};

/**
 * The class that manages all jobs and handles interrupts.
 * SIGINT and SIGCHLD are processed in JobManager.
 */
class JobManager {
  friend class EpilogCleanupIntegrationTest;

 public:
  JobManager();
  void Start(std::function<void()> sigint_cb);

  CraneErrCode Recover(
      std::unordered_map<job_id_t, JobInD>&& job_map,
      absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                          std::unique_ptr<StepInstance>>&& step_map);

  ~JobManager();

  void AllocJobs(std::vector<JobInD>&& jobs,
                 crane::grpc::AllocJobsReply* reply);

  /**
   * Terminate all job steps on the node and clean up.
   * @param job_ids jobs to free
   * @return true if all job exists
   */
  bool FreeJobs(std::set<job_id_t>&& job_ids);

  void AllocSteps(std::vector<StepToD>&& steps,
                  crane::grpc::AllocStepsReply* reply);

  StepCleanupFutureMap FreeSteps(
      std::unordered_map<job_id_t, std::unordered_set<step_id_t>>&& steps);

  JobCleanupFutureMap FreeInvalidJobs(std::set<job_id_t>&& job_ids);

  CraneErrCode ExecuteStepAsync(
      std::unordered_map<job_id_t, std::unordered_set<step_id_t>>&& steps,
      std::unordered_map<job_id_t, std::string> traceparents = {});

  bool ReceiveMpiEndpoints(
      const crane::grpc::mpi::ReceiveMpiEndpointsRequest& request);

  CraneExpected<void> ChangeStepTimeConstraint(
      job_id_t job_id, step_id_t step_id,
      std::optional<int64_t> time_limit_seconds,
      std::optional<int64_t> deadline_time);

  CraneExpected<void> ChangeAllStepsTimelimit(job_id_t job_id,
                                              int64_t new_timelimit_sec);
  std::optional<JobInfoOfUid> QueryJobInfoOfUid(uid_t uid);

  bool MigrateProcToCgroupOfJob(pid_t pid, job_id_t job_id);

  CraneExpected<EnvMap> QuerySshStepEnvVariables(job_id_t job_id,
                                                 step_id_t step_id);

  auto QueryJob(job_id_t job_id) {
    return m_job_map_.GetValueExclusivePtr(job_id);
  }

  std::map<job_id_t, std::map<step_id_t, StepStatus>> GetAllocatedJobSteps();

  std::vector<step_id_t> GetAllocatedJobSteps(job_id_t job_id);

  CraneErrCode PrepareStepTermination(job_id_t job_id, step_id_t step_id);

  CraneErrCode SuspendJobByCgroup(job_id_t job_id);

  CraneErrCode ResumeJobByCgroup(job_id_t job_id);

  std::shared_ptr<SupervisorStub> GetSupervisorStub(job_id_t job_id,
                                                    step_id_t step_id);

  uint32_t GetStepExitCode(job_id_t job_id, step_id_t step_id);
  google::protobuf::Timestamp GetStepEndTime(job_id_t job_id,
                                             step_id_t step_id);

  void TerminateStepAsync(job_id_t job_id, step_id_t step_id,
                          crane::grpc::TerminateSource terminate_source);

  void MarkStepSilentCleanup(job_id_t job_id, step_id_t step_id);

  // Send Completing + Terminal as two separate status changes.
  // Used for error paths where Craned detects failure and needs to
  // drive both AllNodesCompleting and AllNodesFinished on CraneCtld.
  // Set is_fallback=true for inferred RPC failures that may still be superseded
  // by an authoritative Supervisor report; deterministic failures leave it
  // false so CraneCtld preserves the failure immediately.
  void SendCompletingAndTerminal_(job_id_t job_id, step_id_t step_id,
                                  crane::grpc::JobStatus terminal_status,
                                  uint32_t exit_code, std::string reason,
                                  bool is_fallback = false,
                                  bool node_launch_fault = false,
                                  std::string node_drain_reason = {});

  void StepStatusChangeAsync(job_id_t job_id, step_id_t step_id,
                             crane::grpc::JobStatus new_status,
                             uint32_t exit_code,
                             std::optional<std::string> reason,
                             std::optional<crane::grpc::JobStatus> final_status,
                             const google::protobuf::Timestamp& timestamp,
                             bool mpi_failure = false);

  // Wait internal libuv base loop to exit...
  void Wait();
  bool IsEnding() { return m_is_ending_now_; }

 private:
  template <class T>
  using ConcurrentQueue = moodycamel::ConcurrentQueue<T>;
  using JobMap = util::AtomicHashMap<absl::flat_hash_map, job_id_t, JobInD>;
  using UidMap = util::AtomicHashMap<absl::flat_hash_map, uid_t /*uid*/,
                                     absl::flat_hash_set<job_id_t>>;

  struct EvQueueAllocateJobElem {
    std::promise<bool> ok_prom;
    std::vector<JobInD> job_specs;
  };

  struct EvQueueAllocateStepElem {
    job_id_t job_id;
    step_id_t step_id;
    std::string traceparent;
    EnvMap job_env;
    std::promise<CraneErrCode> ok_prom;
  };

  struct EvQueueExecuteStepElem {
    job_id_t job_id;
    step_id_t step_id;
    std::string traceparent;
    std::promise<CraneErrCode> ok_prom;
  };

  struct EvQueueQueryJobIdFromPid {
    std::promise<CraneExpected<job_id_t>> job_id_prom;
    pid_t pid;
  };

  struct StepTerminateQueueElem {
    job_id_t job_id;
    step_id_t step_id;
    crane::grpc::TerminateSource terminate_source{
        crane::grpc::TERMINATE_SOURCE_USER_CANCEL};
    bool mark_as_orphaned{false};
    bool cancel_recorded{false};
    absl::flat_hash_set<step_id_t> terminated_steps;
    std::promise<void> terminate_prom;
  };

  struct UnexpectedSupervisorExitInfo {
    uint32_t exit_code;
    std::string reason;
    int retry_count{0};
  };

  std::optional<JobInD> FreeJobInfo_(job_id_t job_id);
  std::optional<JobInD> FreeJobInfoNoLock_(
      job_id_t job_id, JobMap::MapExclusivePtr& job_map_ptr,
      UidMap::MapExclusivePtr& uid_map_ptr);

  void CleanUpJobEnvironment_(job_id_t job_id,
                              StepInstance::DaemonJobCleanupCtx&& ctx,
                              bool run_epilog = true);

  void FreeStepAllocation_(std::vector<std::unique_ptr<StepInstance>>&& steps);

  void ResolveStepCleanupWaiters_(const StepKey& key, CraneErrCode result);

  bool RunPrologWhenAllocSteps_(job_id_t job_id, step_id_t step_id,
                                const EnvMap& job_env);

  void AttachHookWatcher_(RunPrologEpilogArgs* args);

  void LaunchStepMt_(job_id_t job_id, step_id_t step_id, const EnvMap& job_env);

  static constexpr uint32_t kConsecutiveNssFailureDrainThreshold = 2;
  static bool IsNodeNssLookupFailure_(std::string_view reason);
  static std::optional<std::string> FormatSpawnDrainReason_(
      StepInstance::SpawnFailureKind kind);
  void DrainNodeForLaunchFailure_(const std::string& reason);
  bool RecordNssLookupResult_(bool ok, std::string_view reason);

  /**
   * Inform CraneCtld of the status change of a job.
   * This method is called when the status of a job is changed:
   * 1. A job is completed successfully. It means that this job returns
   *  normally with 0 or a non-zero code. (EvSigchldCb_)
   * 2. A job is killed by a signal. In this case, the job is considered
   *  failed. (EvSigchldCb_)
   * 3. A job cannot be created because of various reasons.
   */
  void ActivateStepStatusChangeAsync_(
      job_id_t job_id, step_id_t step_id, crane::grpc::JobStatus new_status,
      uint32_t exit_code, std::optional<std::string> reason,
      std::optional<crane::grpc::JobStatus> final_status,
      const google::protobuf::Timestamp& timestamp, bool mpi_failure = false,
      bool is_fallback = false, bool node_launch_fault = false,
      std::string node_drain_reason = {});

  // Contains all the jobs that are running on this Craned node.
  JobMap m_job_map_;

  UidMap m_uid_to_job_ids_map_;

  bool EvCheckSupervisorRunning_();

  void EvSigchldCb_();

  // Callback function to handle SIGINT sent by Ctrl+C
  void EvSigintCb_();

  void EvCleanGrpcAllocStepsQueueCb_();

  void DispatchStepInitialization_(job_id_t job_id, step_id_t step_id,
                                   std::string traceparent, EnvMap job_env);
  void ReportPrologFailure_(job_id_t job_id, step_id_t step_id);
  void RecordPreStartCompleting_(StepInstance& step,
                                 StepInstance::PendingTerminalStatus fallback);

  void EvCleanGrpcExecuteStepQueueCb_();

  void EvCleanStepStatusChangeQueueCb_();

  void EvCleanTerminateStepQueueCb_();

  void RecordUnexpectedSupervisorExit_(pid_t pid, int status);
  void HandleUnexpectedSupervisorExits_();

  std::shared_ptr<uvw::loop> m_uvw_loop_;

  std::shared_ptr<uvw::signal_handle> m_sigchld_handle_;

  // When this event is triggered, the JobManager will not accept
  // any more new jobs and quit as soon as all existing jobs end.
  std::shared_ptr<uvw::signal_handle> m_sigint_handle_;
  std::shared_ptr<uvw::signal_handle> m_sigterm_handle_;

  absl::Mutex m_free_job_step_mtx_;
  std::atomic<uint32_t> m_consecutive_nss_failures_{0};
  // Daemon steps remain owned by job->step_map; non-daemon steps transfer
  // ownership here while polling until EvCheckSupervisorRunning_ adopts them.
  absl::flat_hash_map<StepKey, CompletingStepState> m_completing_step_retry_map_
      ABSL_GUARDED_BY(m_free_job_step_mtx_);
  using StepCleanupPromise = std::shared_ptr<std::promise<CraneErrCode>>;
  absl::flat_hash_map<StepKey, std::vector<StepCleanupPromise>>
      m_step_cleanup_waiters_ ABSL_GUARDED_BY(m_free_job_step_mtx_);

  absl::Mutex m_unexpected_supervisor_exit_mtx_;
  absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                      UnexpectedSupervisorExitInfo>
      m_unexpected_supervisor_exit_map_
          ABSL_GUARDED_BY(m_unexpected_supervisor_exit_mtx_);

  std::shared_ptr<uvw::timer_handle> m_check_supervisor_timer_handle_;

  std::shared_ptr<uvw::async_handle> m_grpc_alloc_step_async_handle_;
  ConcurrentQueue<EvQueueAllocateStepElem> m_grpc_alloc_step_queue_;

  std::shared_ptr<uvw::async_handle> m_grpc_execute_step_async_handle_;
  // A custom event that handles the ExecuteStep RPC.
  ConcurrentQueue<EvQueueExecuteStepElem> m_grpc_execute_step_queue_;

  std::shared_ptr<uvw::async_handle> m_step_status_change_async_handle_;
  std::shared_ptr<uvw::timer_handle> m_step_status_change_timer_handle_;
  ConcurrentQueue<StepStatusChangeQueueElem> m_step_status_change_queue_;

  std::shared_ptr<uvw::async_handle> m_terminate_step_async_handle_;
  std::shared_ptr<uvw::timer_handle> m_terminate_step_timer_handle_;
  ConcurrentQueue<StepTerminateQueueElem> m_step_terminate_queue_;

  struct FreeStepElem {
    job_id_t job_id;
    step_id_t step_id;
  };

  struct FreeJobElem {
    JobInD job;
    std::chrono::steady_clock::time_point enqueue_time;
    int64_t queue_len_at_enqueue{};
  };

  std::shared_ptr<uvw::async_handle> m_free_jobs_async_handle_;
  ConcurrentQueue<FreeJobElem> m_free_jobs_queue_;
  void EvCleanFreeJobsQueueCb_();

  std::shared_ptr<uvw::async_handle> m_free_steps_async_handle_;
  ConcurrentQueue<FreeStepElem> m_free_steps_queue_;
  ConcurrentQueue<StepKey> m_step_initialization_finished_queue_;
  void EvCleanFreeStepsQueueCb_();
  void EvCleanStepInitializationFinishedQueueCb_();

  // The function which will be called when SIGINT is triggered.
  std::function<void()> m_sigint_cb_;

  // When SIGINT is triggered or Shutdown() gets called, this variable is set to
  // true. Then, AddJobAsyncMethod will not accept any more new jobs and
  // ev_sigchld_cb_ will stop the event loop when there is no job running.
  std::atomic_bool m_is_ending_now_{false};

  util::mutex m_prolog_serial_mutex_;  // when prolog flags set Serial

  std::thread m_uvw_thread_;

  std::mutex m_fork_reap_mu_;
  bool m_sigchld_started_{false};
  bool m_sigchld_reaper_active_{false};
  ChildExitWatcher m_exit_watcher_;
};
}  // namespace Craned

inline std::unique_ptr<Craned::JobManager> g_job_mgr;
