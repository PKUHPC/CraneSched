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

#include "CtldPublicDefs.h"
// Precompiled header comes first!

#include <mutex>

#include "crane/Lock.h"
#include "crane/Network.h"
#include "protos/Crane.grpc.pb.h"
#include "protos/Crane.pb.h"

namespace Ctld {

class CranedKeeper;

/**
 * A class that encapsulate the detail of the underlying gRPC stub.
 */
class CranedStub {
 public:
  explicit CranedStub(CranedKeeper *craned_keeper);
  CranedStub(const CranedStub &) = delete;
  CranedStub(CranedStub &&) = delete;
  CranedStub &operator=(const CranedStub &) = delete;
  CranedStub &operator=(CranedStub &&) = delete;

  ~CranedStub() = default;
  void Fini();

  void SetSession(const RegToken &token, const std::string &session_id) {
    absl::MutexLock l(&m_lock_);
    m_token_ = token;
    m_session_id_ = session_id;
    // Preserve the initial handshake start time across repeated registration
    // retries so a reject loop cannot indefinitely extend the grace window.
    if (!m_handshake_start_time_.has_value()) {
      m_handshake_start_time_ = std::chrono::steady_clock::now();
    }
  }

  [[nodiscard]] bool CheckSession(const std::string &session_id) {
    absl::MutexLock l(&m_lock_);
    return !session_id.empty() && m_session_id_ == session_id;
  }

  [[nodiscard]] bool IsReconfiguring(std::chrono::steady_clock::time_point now =
                                         std::chrono::steady_clock::now()) {
    if (m_disconnected_.load(std::memory_order_acquire)) return false;
    absl::MutexLock l(&m_lock_);
    if (!m_token_.has_value() || !m_handshake_start_time_.has_value())
      return false;
    const auto grace_sec =
        std::max<uint32_t>(1, g_config.CtldConf.CranedTimeout);
    return (now - *m_handshake_start_time_) < std::chrono::seconds(grace_sec);
  }

  [[nodiscard]] bool CheckToken(const RegToken &token) {
    absl::MutexLock l(&m_lock_);
    bool ret = m_token_.has_value() && m_token_.value() == token;
    if (!ret) {
      CRANE_LOGGER_TRACE(g_runtime_status.conn_logger, "Token for {} mismatch.",
                         m_craned_id_);
    }
    return ret;
  }

  void ConfigureCraned(const CranedId &craned_id, const RegToken &token);

  CraneErrCode UpdateTraceConfig(
      const crane::grpc::RuntimeTraceConfig &trace_config);

  [[nodiscard]] bool TrySetReady(const RegToken &expected_token) {
    absl::MutexLock l(&m_lock_);
    if (m_disconnected_.load(std::memory_order_acquire) ||
        !m_token_.has_value() || m_token_.value() != expected_token) {
      return false;
    }
    CRANE_LOGGER_TRACE(g_runtime_status.conn_logger, "Craned {} stub ready.",
                       m_craned_id_);
    m_registered_.store(true, std::memory_order_release);
    UpdateLastActiveTime();
    m_token_.reset();
    m_handshake_start_time_.reset();
    return true;
  }

  CraneExpected<crane::grpc::AllocJobsReply> AllocJobs(
      const std::vector<crane::grpc::JobToD> &jobs);

  CraneErrCode FreeJobs(const std::vector<job_id_t> &jobs);

  CraneExpected<crane::grpc::AllocStepsReply> AllocSteps(
      const std::vector<crane::grpc::StepToD> &steps);

  CraneExpected<std::unordered_map<job_id_t, std::set<step_id_t>>> ExecuteSteps(
      const std::unordered_map<job_id_t, std::set<step_id_t>> &steps,
      const std::unordered_map<job_id_t, std::string> &traceparents = {});

  CraneErrCode FreeSteps(
      const std::unordered_map<job_id_t, std::set<step_id_t>> &steps);

  CraneErrCode TerminateSteps(
      const std::unordered_map<job_id_t, std::set<step_id_t>> &steps,
      crane::grpc::TerminateSource terminate_source =
          crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  CraneErrCode ChangeJobTimeConstraint(
      uint32_t job_id, std::optional<int64_t> time_limit_seconds,
      std::optional<int64_t> deadline_time);

  CraneErrCode SuspendJobs(const std::vector<task_id_t> &job_ids);

  CraneErrCode ResumeJobs(const std::vector<task_id_t> &job_ids);

  crane::grpc::AttachContainerStepReply AttachContainerStep(
      const crane::grpc::AttachContainerStepRequest &request);

  crane::grpc::ExecInContainerStepReply ExecInContainerStep(
      const crane::grpc::ExecInContainerStepRequest &request);

  CraneErrCode ReceiveMpiEndpoints(
      const crane::grpc::mpi::ReceiveMpiEndpointsRequest &request);

  bool Connected() const {
    return !m_disconnected_.load(std::memory_order_acquire);
  }

  void UpdateLastActiveTime() {
    m_last_active_time_.store(std::chrono::steady_clock::now(),
                              std::memory_order_release);
  }

  bool Invalid() const {
    return m_disconnected_.load(std::memory_order_acquire) ||
           !m_registered_.load(std::memory_order_acquire);
  }

 private:
  void HandleGrpcErrorCode_(grpc::StatusCode code);

  CranedKeeper *m_craned_keeper_;

  grpc_connectivity_state m_prev_channel_state_;
  std::shared_ptr<grpc::Channel> m_channel_;

  std::unique_ptr<crane::grpc::Craned::Stub> m_stub_;

  // Set if underlying gRPC is down.
  std::atomic_bool m_disconnected_;
  std::atomic_bool m_registered_{false};
  bool m_retired_{false};  // Guarded by the keeper lifecycle mutex.

  static constexpr uint32_t s_maximum_retry_times_ = 2;
  uint32_t m_failure_retry_times_;

  CranedId m_craned_id_;

  absl::Mutex m_lock_;
  std::optional<RegToken> m_token_ ABSL_GUARDED_BY(m_lock_){std::nullopt};
  std::string m_session_id_ ABSL_GUARDED_BY(m_lock_);
  std::optional<std::chrono::steady_clock::time_point> m_handshake_start_time_
      ABSL_GUARDED_BY(m_lock_){std::nullopt};
  std::atomic<std::chrono::time_point<std::chrono::steady_clock>>
      m_last_active_time_;

  // void* parameter is m_data_. Used to free m_data_ when CranedStub is being
  // destructed.
  std::function<void(CranedStub *)> m_clean_up_cb_;

  friend class CranedKeeper;
  friend class RunningDeadlineUpdateTest;
  friend class NodeReconnectReconcileTest;
};

class CranedKeeper {
 private:
  template <typename K, typename V,
            typename Hash = absl::container_internal::hash_default_hash<K>>
  using NodeHashMap = absl::node_hash_map<K, V, Hash>;

  using Mutex = absl::Mutex;
  using ReaderLock = absl::ReaderMutexLock;
  using WriterLock = absl::WriterMutexLock;

 public:
  explicit CranedKeeper(uint32_t node_num);
  CranedKeeper(const CranedKeeper &) = delete;
  CranedKeeper(CranedKeeper &&) = delete;
  CranedKeeper &operator=(const CranedKeeper &) = delete;
  CranedKeeper &operator=(CranedKeeper &&) = delete;

  ~CranedKeeper();

  void Shutdown();

  bool IsClosing() const { return m_cq_closed_.load(); }

  // Acquire before node metadata locks when changing a node lifecycle.
  std::unique_lock<std::recursive_mutex> GetLifecycleLock() {
    return std::unique_lock(m_lifecycle_mtx_);
  }

  void RetireCraned(const CranedId &craned_id);

  uint32_t AvailableCranedCount();

  bool IsCranedConnected(const CranedId &craned_id);

  bool IsCranedReconfiguring(const CranedId &craned_id);

  /**
   * Get the pointer to CranedStub.
   * @param craned_id the index of CranedStub
   * @return nullptr if index points to an invalid slot, the pointer to
   * CranedStub otherwise.
   * The returned shared pointer keeps an in-flight RPC alive after retirement.
   */
  std::shared_ptr<CranedStub> GetCranedStub(const CranedId &craned_id);

  void SetCranedConnectedCb(
      std::function<void(CranedId, const RegToken &,
                         const std::shared_ptr<CranedStub> &)>
          cb);

  void SetCranedDisconnectedCb(std::function<void(CranedId)> cb);

  bool PutNodeIntoUnavailSet(const std::string &crane_id,
                             const RegToken &token);

 private:
  struct CqTag {
    enum Type : uint8_t { kInitializingCraned, kEstablishedCraned };
    Type type;
    // A connectivity watch must not keep the channel alive during shutdown.
    std::weak_ptr<CranedStub> craned;
  };

  // Remove stub from unavail/connecting set. Must be called with
  // `m_connect_craned_mtx_` held.
  static void CranedChannelConnFailNoLock_(CranedStub *stub);

  struct Session {
    RegToken token;
    std::string session_id;
  };

  void ConnectCranedNode_(CranedId const &craned_id, Session session);

  CqTag *InitCranedStateMachine_(const std::shared_ptr<CranedStub> &craned,
                                 grpc_connectivity_state new_state);
  CqTag *EstablishedCranedStateMachine_(
      const std::shared_ptr<CranedStub> &craned,
      grpc_connectivity_state new_state);

  bool CheckNodeTimeoutAndClean(const std::shared_ptr<CranedStub> &craned);

  void StateMonitorThreadFunc_(int thread_id);

  void PeriodConnectCranedThreadFunc_();

  std::function<void(CranedId, const RegToken &,
                     const std::shared_ptr<CranedStub> &)>
      m_craned_connected_cb_;

  // Guarantee that the Craned will not be freed before this callback is
  // called.
  std::function<void(CranedId)> m_craned_disconnected_cb_;

  std::recursive_mutex m_lifecycle_mtx_;
  // Includes connecting stubs and stubs awaiting their disconnect callback.
  // Guarded by m_lifecycle_mtx_.
  std::unordered_map<CranedId, std::shared_ptr<CranedStub>> m_craned_stubs_;

  Mutex m_tag_pool_mtx_;

  // Must be declared previous to any grpc::CompletionQueue, so it can be
  // constructed before any CompletionQueue and be destructed after any
  // CompletionQueue.
  std::unique_ptr<std::pmr::synchronized_pool_resource> m_pmr_pool_res_;
  std::unique_ptr<std::pmr::polymorphic_allocator<CqTag>> m_tag_sync_allocator_;

  Mutex m_connect_craned_mtx_ ABSL_ACQUIRED_BEFORE(m_unavail_craned_set_mtx_);
  NodeHashMap<CranedId, std::shared_ptr<CranedStub>>
      m_connected_craned_id_stub_map_ ABSL_GUARDED_BY(m_connect_craned_mtx_);

  Mutex m_unavail_craned_set_mtx_;
  std::unordered_map<CranedId, Session> m_unavail_craned_set_
      ABSL_GUARDED_BY(m_unavail_craned_set_mtx_);
  std::unordered_map<CranedId, Session> m_connecting_craned_set_
      ABSL_GUARDED_BY(m_connect_craned_mtx_);

  std::vector<grpc::CompletionQueue> m_cq_vec_;
  std::vector<Mutex> m_cq_mtx_vec_;
  std::atomic_bool m_cq_closed_;

  std::vector<std::thread> m_cq_thread_vec_;

  std::thread m_period_connect_thread_;

  std::atomic_uint64_t m_channel_count_{0};

  friend class RunningDeadlineUpdateTest;
  friend class NodeReconnectReconcileTest;
};

}  // namespace Ctld

inline std::unique_ptr<Ctld::CranedKeeper> g_craned_keeper;
