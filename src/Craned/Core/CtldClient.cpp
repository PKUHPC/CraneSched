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

#include "CtldClient.h"

#include <sys/sysinfo.h>

#include <cstdint>
#include <optional>
#include <random>

#include "CranedServer.h"
#include "DeviceManager.h"
#include "JobManager.h"
#include "SupervisorStub.h"
#include "crane/GrpcHelper.h"
#include "crane/Network.h"
#include "crane/String.h"

namespace Craned {
using namespace std::chrono_literals;

namespace {

struct NodeTelemetry {
  uint32_t cpu_load;
  uint64_t free_memory_mb;
};

std::optional<NodeTelemetry> ReadNodeTelemetry() {
  struct sysinfo sample{};
  if (sysinfo(&sample) != 0) return std::nullopt;
  // The sinfo contract uses the five-minute load in hundredths and Linux
  // MemFree, not available memory or unallocated scheduler capacity.
  const float load =
      static_cast<float>(sample.loads[1]) / (1U << SI_LOAD_SHIFT);
  return NodeTelemetry{.cpu_load = static_cast<uint32_t>(load * 100.0),
                       .free_memory_mb = uint64_t{sample.freeram} *
                                         sample.mem_unit / (1U << 20)};
}

int64_t NowUnixMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

int64_t ElapsedMs(std::chrono::steady_clock::time_point begin,
                  std::chrono::steady_clock::time_point end) {
  if (begin == std::chrono::steady_clock::time_point{}) return 0;
  return std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
      .count();
}

bool ApplyFutureNodeDefinition(
    const crane::grpc::DynamicNodeDefinition& definition) {
  if (definition.name().empty() || definition.partitions().empty() ||
      !NodeResourceError(definition.cpu(), definition.memory_bytes(),
                         definition.sockets())
           .empty()) {
    CRANE_ERROR("CraneCtld returned an invalid FUTURE node definition.");
    return false;
  }

  const auto old_id = g_config.CranedIdOfThisNode;
  auto old = g_config.CranedRes.find(old_id);
  const bool same_resources =
      old_id == definition.name() && old != g_config.CranedRes.end() &&
      old->second->GetCpuSet().cpu_count == cpu_t(definition.cpu()) &&
      old->second->GetMemoryBytes() == definition.memory_bytes() &&
      g_config.node_topo_info.sockets == definition.sockets();
  if (!same_resources) {
    if (!old_id.empty() && !g_job_mgr->GetAllocatedJobSteps().empty()) {
      CRANE_ERROR(
          "Cannot change FUTURE node resources while jobs are allocated.");
      return false;
    }

    auto resource = std::make_shared<ResourceInNodeV3>();
    resource->GetCpuSet().cpu_count = cpu_t(definition.cpu());
    for (uint32_t i = 0; i < definition.cpu(); ++i)
      resource->GetCpuSet().core_ids.insert(i);
    resource->SetMemoryBytes(definition.memory_bytes());
    resource->SetMemorySwBytes(definition.memory_bytes());
    if (!CgroupManager::InitCpuPool(resource->GetCpuSet().core_ids)) {
      CRANE_ERROR("Failed to initialize FUTURE CPU pool.");
      return false;
    }

    g_config.CranedRes.erase(old_id);
    g_config.CranedIdOfThisNode = definition.name();
    g_config.CranedRes[definition.name()] = std::move(resource);
    g_config.node_topo_info.sockets = definition.sockets();
  }

  for (auto& [name, partition] : g_config.Partitions)
    partition.nodes.erase(old_id);
  for (const auto& partition : definition.partitions())
    g_config.Partitions[partition].nodes.insert(definition.name());
  CRANE_INFO("This machine {} is configured as FUTURE node {}.",
             g_config.Hostname, definition.name());
  return true;
}

}  // namespace

CtldClientStateMachine::CtldClientStateMachine() {
  m_session_.craned_id = g_config.CranedIdOfThisNode;
  if (!g_config.FutureMode) {
    m_session_.resource = g_config.CranedRes.at(m_session_.craned_id);
    m_session_.node_topo_info = g_config.node_topo_info;
  }
  m_logger_ = g_runtime_status.conn_logger;
  m_uvw_loop_ = uvw::loop::create();

  m_timeout_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_timeout_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        if (m_check_reg_timeout_) EvTimeout_();
        return false;
      });

  m_timeout_handle_->start(
      std::chrono::seconds(g_config.CranedConf.CtldTimeoutSec),
      std::chrono::seconds(g_config.CranedConf.CtldTimeoutSec));
  CRANE_LOGGER_TRACE(m_logger_, "Start check ctld timeout of {} sec.",
                     g_config.CranedConf.CtldTimeoutSec);

  // The matching FUTURE node may be created or corrected at any time, so a
  // rejected machine keeps asking instead of waiting for the register timeout.
  if (g_config.FutureMode) {
    m_future_retry_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
    m_future_retry_handle_->on<uvw::timer_event>(
        [this](const uvw::timer_event&, uvw::timer_handle&) {
          EvFutureRetry_();
        });
    m_future_retry_handle_->start(
        std::chrono::seconds(kFutureConfigRetryIntervalSec),
        std::chrono::seconds(kFutureConfigRetryIntervalSec));
  }

  m_uvw_thread_ = std::thread([this] {
    util::SetCurrentThreadName("CtldCSMTimeThr");
    auto idle_handle = m_uvw_loop_->resource<uvw::idle_handle>();
    idle_handle->on<uvw::idle_event>(
        [this](const uvw::idle_event&, uvw::idle_handle& h) {
          if (m_stopping_) {
            h.parent().walk([](auto&& h) { h.close(); });
            h.parent().stop();
            return;
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
        });
    if (idle_handle->start() != 0) {
      CRANE_ERROR(
          "Failed to start the idle event in CtldClientStateMachine loop.");
    }
    m_uvw_loop_->run();
  });
}

CtldClientStateMachine::~CtldClientStateMachine() { Shutdown(); }

void CtldClientStateMachine::StopRegistration() {
  {
    absl::MutexLock lock(&m_mtx_);
    m_registration_stopped_ = true;
    m_check_reg_timeout_ = false;
    if (g_ctld_client) g_ctld_client->StopPingCtld();
  }

  // Wait for any in-flight registration RPC before closing the listener.
  absl::WriterMutexLock lock(&m_registration_rpc_mtx_);
}

std::optional<Status> CtldClientStateMachine::RunRegistrationRpc(
    absl::FunctionRef<Status()> rpc) {
  absl::ReaderMutexLock lock(&m_registration_rpc_mtx_);
  if (m_registration_stopped_) return std::nullopt;
  return rpc();
}

void CtldClientStateMachine::Shutdown() {
  {
    absl::MutexLock lk(&m_mtx_);
    m_registration_stopped_ = true;
    m_check_reg_timeout_ = false;
    m_stopping_ = true;
  }
  {
    // Wait for any backoff waiter or registration RPC before tearing down.
    absl::WriterMutexLock rpc_lock(&m_registration_rpc_mtx_);
  }
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
}

void CtldClientStateMachine::SetActionRequestConfigCb(
    std::function<void(RegToken const&)>&& cb) {
  m_action_request_config_cb_ = std::move(cb);
}

void CtldClientStateMachine::SetActionReadyCb(std::function<void()>&& cb) {
  m_action_ready_cb_ = std::move(cb);
}

void CtldClientStateMachine::SetActionDisconnectedCb(
    std::function<void()>&& cb) {
  m_action_disconnected_cb_ = std::move(cb);
}

void CtldClientStateMachine::SetActionRegisterCb(
    std::function<void(RegisterArg const&)>&& cb) {
  m_action_register_cb_ = std::move(cb);
}

CtldClientStateMachine::Session CtldClientStateMachine::GetSession() {
  absl::MutexLock lk(&m_session_mtx_);
  return m_session_;
}

bool CtldClientStateMachine::EvRecvConfigFromCtld(
    const crane::grpc::ConfigureCranedRequest& request) {
  {
    absl::MutexLock lk(&m_mtx_);
    if (m_registration_stopped_) return false;
    if (m_state_ != State::REQUESTING_CONFIG) {
      CRANE_LOGGER_WARN(
          m_logger_,
          "EvRecvConfigFromCtld triggered at incorrect state {}. Ignoring.",
          static_cast<int>(m_state_));
      return false;
    }

    if (request.ok() && request.has_token() &&
        request.token() == m_reg_token_.value()) {
      if (m_configure_in_progress_) {
        CRANE_LOGGER_DEBUG(m_logger_,
                           "Local recovery is still in progress. Ignoring "
                           "ConfigureCranedRequest.");
        return false;
      }
      if (g_config.FutureMode &&
          (request.session_id().empty() || !request.has_definition() ||
           !ApplyFutureNodeDefinition(request.definition())))
        return false;
      {
        absl::MutexLock session_lock(&m_session_mtx_);
        m_session_ = {
            .craned_id = g_config.CranedIdOfThisNode,
            .token = request.token(),
            .session_id = request.session_id(),
            .resource = g_config.CranedRes.at(g_config.CranedIdOfThisNode),
            .node_topo_info = g_config.node_topo_info};
      }
      m_last_op_time_ = std::chrono::steady_clock::now();
      m_state_ = State::CONFIGURING;
      m_configure_in_progress_ = true;
    } else {
      if (!request.ok()) {
        CRANE_LOGGER_WARN(m_logger_,
                          "ConfigureCranedRequest failed from Ctld.");
        m_state_ = State::REQUESTING_CONFIG;
        ActionRequestConfig_();
      } else if (!request.has_token()) {
        CRANE_LOGGER_DEBUG(m_logger_,
                           "No token in ConfigureCranedRequest from Ctld.");
        m_state_ = State::REQUESTING_CONFIG;
        ActionRequestConfig_();

      } else {
        CRANE_LOGGER_DEBUG(m_logger_,
                           "ConfigureCraned failed. Expected to recv token: {} "
                           "but got {}, waiting for correct reply.",
                           ProtoTimestampToString(m_reg_token_.value()),
                           ProtoTimestampToString(request.token()));
      }

      return false;
    }
  }

  // Local recovery may block, so let connection and timeout events proceed.
  ActionConfigure_(request);
  return true;
}

bool CtldClientStateMachine::EvConfigurationDone(
    const RegToken& token, const std::string& session_id,
    std::optional<std::set<job_id_t>> lost_jobs,
    std::optional<std::unordered_map<job_id_t, std::set<step_id_t>>>
        lost_steps) {
  absl::MutexLock lk(&m_mtx_);
  if (m_registration_stopped_) return false;

  if (!m_configure_in_progress_) {
    CRANE_LOGGER_WARN(
        m_logger_,
        "EvConfigurationDone triggered at incorrect state {}. Ignoring.",
        StateToString(m_state_));
    return false;
  }

  const auto session = GetSession();
  if (token != session.token || session_id != session.session_id) {
    CRANE_LOGGER_WARN(
        m_logger_,
        "EvConfigurationDone triggered with stale token {}. Expected {}. "
        "Ignoring.",
        ProtoTimestampToString(token), ProtoTimestampToString(session.token));
    return false;
  }

  m_configure_in_progress_ = false;
  if (m_state_ != State::CONFIGURING) {
    if (m_state_ == State::REQUESTING_CONFIG) {
      m_last_op_time_ = std::chrono::steady_clock::now();
      ActionRequestConfig_();
    }
    return true;
  }

  m_last_op_time_ = std::chrono::steady_clock::now();
  m_check_reg_timeout_ = true;
  if (lost_jobs.has_value() && lost_steps.has_value()) {
    m_state_ = State::REGISTERING;
    ActionRegister_(std::move(lost_jobs.value()),
                    std::move(lost_steps.value()));
  } else {
    m_state_ = State::REQUESTING_CONFIG;
    ActionRequestConfig_();
  }

  return true;
}

bool CtldClientStateMachine::EvGetRegisterReply(
    const crane::grpc::CranedRegisterReply& reply, const Session& session) {
  absl::MutexLock lk(&m_mtx_);
  if (m_registration_stopped_) return false;

  if (m_state_ != State::REGISTERING) {
    CRANE_LOGGER_WARN(
        m_logger_,
        "EvGetRegisterReply triggered at incorrect state {}. Ignoring.",
        StateToString(m_state_));
    return false;
  }

  if (m_reg_token_ != session.token ||
      GetSession().session_id != session.session_id) {
    CRANE_LOGGER_TRACE(m_logger_,
                       "Register token mismatch when recv register reply.");
    return false;
  }

  m_last_op_time_ = std::chrono::steady_clock::now();
  if (reply.ok()) {
    m_register_reject_count_ = 0;
    m_state_ = State::READY;
    ActionReady_();
  } else {
    m_state_ = State::REQUESTING_CONFIG;
    const uint32_t shift = std::min<uint32_t>(m_register_reject_count_, 5);
    ++m_register_reject_count_;
    const auto backoff =
        std::min(std::chrono::milliseconds(100) * (1U << shift),
                 std::chrono::milliseconds(2000));
    CRANE_LOGGER_WARN(
        m_logger_,
        "CranedRegister rejected by Ctld (attempt={}); retrying handshake in "
        "{}ms.",
        m_register_reject_count_, backoff.count());
    ActionRequestConfig_(backoff);
  }

  return reply.ok();
}

void CtldClientStateMachine::EvGrpcConnected() {
  absl::MutexLock lk(&m_mtx_);
  if (m_registration_stopped_) return;
  m_last_op_time_ = std::chrono::steady_clock::now();

  if (m_state_ != State::DISCONNECTED) {
    CRANE_LOGGER_WARN(
        m_logger_, "EvGrpcConnected triggered at incorrect state {}. Ignoring.",
        StateToString(m_state_));
    return;
  }

  m_register_reject_count_ = 0;
  m_state_ = State::REQUESTING_CONFIG;
  ActionRequestConfig_();
}

void CtldClientStateMachine::EvGrpcConnectionFailed() {
  absl::MutexLock lk(&m_mtx_);
  if (m_registration_stopped_) return;
  m_last_op_time_ = std::chrono::steady_clock::now();

  m_register_reject_count_ = 0;
  m_state_ = State::DISCONNECTED;
  ActionDisconnected_();
}

void CtldClientStateMachine::EvTimeout_() {
  absl::MutexLock lk(&m_mtx_);
  if (m_registration_stopped_) return;
  if (!m_last_op_time_.has_value() || m_state_ == State::DISCONNECTED) return;
  if (m_last_op_time_.value() +
          std::chrono::seconds(g_config.CranedConf.CtldTimeoutSec) >
      std::chrono::steady_clock::now())
    return;
  CRANE_LOGGER_DEBUG(
      m_logger_,
      "CtldClient register timeout, current state {}, starting handshake.",
      StateToString(m_state_));
  m_last_op_time_ = std::chrono::steady_clock::now();
  m_state_ = State::REQUESTING_CONFIG;
  g_server->SetGrpcSrvReady(false);
  ActionRequestConfig_();
}

void CtldClientStateMachine::EvFutureNodeUnmatched(const RegToken& token) {
  absl::MutexLock lk(&m_mtx_);
  if (m_state_ == State::REQUESTING_CONFIG && token == m_reg_token_)
    m_future_unmatched_ = true;
}

void CtldClientStateMachine::EvFutureRetry_() {
  absl::MutexLock lk(&m_mtx_);
  if (!m_future_unmatched_ || m_state_ != State::REQUESTING_CONFIG) return;
  m_last_op_time_ = std::chrono::steady_clock::now();
  ActionRequestConfig_();
}

bool CtldClientStateMachine::EvPingReply(bool success,
                                         const std::string& session_id) {
  absl::MutexLock lk(&m_mtx_);
  if (m_registration_stopped_) return true;
  if (m_state_ != State::READY || GetSession().session_id != session_id)
    return true;
  m_last_op_time_ = std::chrono::steady_clock::now();
  if (success) return true;
  CRANE_LOGGER_DEBUG(m_logger_,
                     "Ping failed, current state {}, starting new handshake.",
                     StateToString(m_state_));

  // Stop heartbeats under the same lock that re-enables them in ActionReady_.
  g_ctld_client->StopPingCtld();
  g_server->SetGrpcSrvReady(false);
  m_register_reject_count_ = 0;
  m_state_ = State::REQUESTING_CONFIG;
  ActionRequestConfig_();
  return false;
}

bool CtldClientStateMachine::IsReadyNow() {
  absl::MutexLock lk(&m_mtx_);
  return m_state_ == State::READY;
}

void CtldClientStateMachine::ActionRequestConfig_(
    std::chrono::milliseconds delay) {
  CRANE_LOGGER_DEBUG(m_logger_,
                     "Ctld client state machine has entered state {}, start "
                     "check register operation timeout.",
                     StateToString(m_state_));
  m_check_reg_timeout_ = true;
  m_future_unmatched_ = false;
  g_ctld_client->StopPingCtld();
  if (m_reg_token_.has_value()) CRANE_DEBUG("Reset register token.");
  m_reg_token_ = ToProtoTimestamp(std::chrono::steady_clock::now());
  if (delay > std::chrono::milliseconds::zero()) {
    // Count registration timeout from the scheduled dispatch time so a short
    // CtldTimeoutSec cannot preempt the rejection backoff.
    m_last_op_time_ = std::chrono::steady_clock::now() + delay;
  }
  if (m_action_request_config_cb_) {
    g_thread_pool->detach_task([tok = m_reg_token_.value(), delay, this] {
      if (delay > std::chrono::milliseconds::zero()) {
        absl::ReaderMutexLock rpc_lock(&m_registration_rpc_mtx_);
        absl::MutexLock lk(&m_mtx_);
        auto should_wake = [this, &tok] {
          return m_registration_stopped_.load(std::memory_order_acquire) ||
                 m_stopping_.load(std::memory_order_acquire) ||
                 m_state_ != State::REQUESTING_CONFIG ||
                 !m_reg_token_.has_value() || m_reg_token_.value() != tok;
        };
        m_mtx_.AwaitWithTimeout(absl::Condition(&should_wake),
                                absl::FromChrono(delay));
        if (should_wake()) return;
        m_last_op_time_ = std::chrono::steady_clock::now();
      }
      m_action_request_config_cb_(tok);
    });
  }
}

void CtldClientStateMachine::ActionConfigure_(
    const crane::grpc::ConfigureCranedRequest& config_req) {
  CRANE_LOGGER_DEBUG(m_logger_, "Starting configuration for token {}.",
                     ProtoTimestampToString(config_req.token()));

  absl::MutexLock lk(&m_cb_mutex_);
  auto it = m_action_configure_cb_list_.begin();
  while (it != m_action_configure_cb_list_.end()) {
    auto& cb_wrapper = *it;
    if (cb_wrapper.mode == CallbackInvokeMode::SYNC) {
      cb_wrapper.cb({config_req});
    } else {
      g_thread_pool->detach_task(
          [cb = cb_wrapper.cb, config_req] { cb({config_req}); });
    }

    if (cb_wrapper.consume)
      it = m_action_configure_cb_list_.erase(it);
    else
      ++it;
  }
}

void CtldClientStateMachine::ActionRegister_(
    std::set<job_id_t>&& lost_jobs,
    std::unordered_map<job_id_t, std::set<step_id_t>>&& lost_steps) {
  CRANE_LOGGER_DEBUG(m_logger_,
                     "Ctld client state machine has entered state {}",
                     StateToString(m_state_));
  if (m_action_register_cb_)
    g_thread_pool->detach_task(
        [session = GetSession(), lost_jobs, lost_steps, this] mutable {
          m_action_register_cb_({.session = session,
                                 .lost_jobs = lost_jobs,
                                 .lost_steps = lost_steps});
        });
}

void CtldClientStateMachine::ActionReady_() {
  CRANE_LOGGER_DEBUG(m_logger_,
                     "Ctld client state machine has entered state {}, stop "
                     "check register operation timeout",
                     StateToString(m_state_));
  m_check_reg_timeout_ = false;
  g_server->SetGrpcSrvReady(true);
  g_ctld_client->StartPingCtld();
  g_ctld_client->StartHealthCheck();
  if (m_action_ready_cb_)
    g_thread_pool->detach_task([this] { m_action_ready_cb_(); });
}

void CtldClientStateMachine::ActionDisconnected_() {
  CRANE_LOGGER_DEBUG(m_logger_,
                     "Ctld client state machine has entered state {}, stop "
                     "check register operation timeout",
                     StateToString(m_state_));
  m_check_reg_timeout_ = false;
  g_server->SetGrpcSrvReady(false);
  if (m_action_disconnected_cb_)
    g_thread_pool->detach_task([this] { m_action_disconnected_cb_(); });
}

void CtldClient::Shutdown() { m_stopping_ = true; }

void CtldClient::OnPingTimer_(absl::FunctionRef<bool()> ping) {
  if (!m_ping_ctld_) return;
  if (m_last_active_time_.load(std::memory_order_acquire) +
          std::chrono::seconds(g_config.CranedConf.PingIntervalSec) >
      std::chrono::steady_clock::now())
    return;

  if (ping()) UpdateLastActiveTime();
}

CtldClient::CtldClient() {
  m_uvw_loop_ = uvw::loop::create();

  m_ping_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_ping_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        OnPingTimer_([this] { return Ping_(); });
      });

  if (g_config.HealthCheck.Interval > 0 &&
      ((g_config.HealthCheck.NodeState & START_ONLY) == 0u)) {
    m_health_check_uvw_loop_ = uvw::loop::create();
    m_health_check_handle_ =
        m_health_check_uvw_loop_->resource<uvw::timer_handle>();
    m_health_check_handle_->on<uvw::timer_event>(
        [this](const uvw::timer_event&, uvw::timer_handle& h) {
          if (!m_ping_ctld_) return;
          if (NeedHealthCheck_()) HealthCheck_();
          uint64_t delay = g_config.HealthCheck.Interval;
          if (g_config.HealthCheck.Cycle) {
            std::mt19937 rng{std::random_device{}()};
            std::uniform_int_distribution<uint64_t> dist(
                1, g_config.HealthCheck.Interval);
            delay = dist(rng);
          }
          h.start(std::chrono::seconds(delay), std::chrono::seconds(0));
        });
    m_health_check_async_ =
        m_health_check_uvw_loop_->resource<uvw::async_handle>();
    m_health_check_async_->on<uvw::async_event>(
        [this](const uvw::async_event&, uvw::async_handle&) {
          uint64_t delay = g_config.HealthCheck.Interval;
          if (g_config.HealthCheck.Cycle) {
            std::mt19937 rng{std::random_device{}()};
            std::uniform_int_distribution<uint64_t> dist(
                1, g_config.HealthCheck.Interval);
            delay = dist(rng);
          }
          m_health_check_handle_->start(std::chrono::seconds(delay),
                                        std::chrono::seconds(0));
        });
    m_health_check_uvw_thread_ = std::thread([this] {
      util::SetCurrentThreadName("HealthCheckThr");
      auto idle_handle = m_health_check_uvw_loop_->resource<uvw::idle_handle>();
      idle_handle->on<uvw::idle_event>(
          [this](const uvw::idle_event&, uvw::idle_handle& h) {
            if (m_stopping_) {
              h.parent().walk([](auto&& h) { h.close(); });
              h.parent().stop();
              return;
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(50));
          });
      if (idle_handle->start() != 0) {
        CRANE_ERROR("Failed to start the idle event in CtldClient loop.");
      }
      m_health_check_uvw_loop_->run();
    });
  }

  m_uvw_thread_ = std::thread([this] {
    util::SetCurrentThreadName("PingCtldThr");
    auto idle_handle = m_uvw_loop_->resource<uvw::idle_handle>();
    idle_handle->on<uvw::idle_event>(
        [this](const uvw::idle_event&, uvw::idle_handle& h) {
          if (m_stopping_) {
            h.parent().walk([](auto&& h) { h.close(); });
            h.parent().stop();
            return;
          }
          if (m_ping_ctld_ && !m_ping_handle_->active()) {
            m_ping_handle_->start(
                std::chrono::seconds(g_config.CranedConf.PingIntervalSec),
                std::chrono::seconds(g_config.CranedConf.PingIntervalSec));
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(50));
        });
    if (idle_handle->start() != 0) {
      CRANE_ERROR("Failed to start the idle event in CtldClient loop.");
    }
    m_uvw_loop_->run();
  });
  m_last_active_time_ = std::chrono::steady_clock::time_point{};

  m_node_health_check_timer_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_node_health_check_timer_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle& h) {
        if (m_stopping_ || !m_stub_) return;
        NodeHealthCheck_();
      });

  if (g_config.CranedConf.NodeHealthCheckInterval > 0) {
    auto interval =
        std::chrono::seconds(g_config.CranedConf.NodeHealthCheckInterval);
    m_node_health_check_timer_->start(interval, interval);
  }
}

CtldClient::~CtldClient() { Wait(); }

void CtldClient::Wait() {
  CRANE_TRACE("Waiting for CtldClient thread to finish.");
  if (m_async_send_thread_.joinable()) m_async_send_thread_.join();
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
  if (m_health_check_uvw_thread_ && m_health_check_uvw_thread_->joinable())
    m_health_check_uvw_thread_->join();
  if (m_node_health_check_thread_.joinable())
    m_node_health_check_thread_.join();
}

void CtldClient::Init() {
  g_ctld_client_sm->SetActionRequestConfigCb(
      [this](RegToken const& token) { RequestConfigFromCtld_(token); });

  g_ctld_client_sm->AddActionConfigureCb(
      [](CtldClientStateMachine::ConfigureArg const& arg) {
        // FIXME: step recovery
        auto token = arg.req.token();
        auto session = g_ctld_client_sm->GetSession();
        CRANE_LOGGER_DEBUG(g_runtime_status.conn_logger,
                           "Configuring action for token {}.",
                           ProtoTimestampToString(token));
        std::map<job_id_t, std::map<step_id_t, StepStatus>>
            ctld_job_steps_id_map;
        for (const auto& [job_id, job_steps] : arg.req.job_steps()) {
          for (const auto& [step_id, status] : job_steps.step_status()) {
            ctld_job_steps_id_map[job_id][step_id] = status;
            CRANE_LOGGER_TRACE(g_runtime_status.conn_logger,
                               "[Step #{}.{}] status from Ctld: {}", job_id,
                               step_id, status);
          }
        }
        auto ctld_job_ids = ctld_job_steps_id_map | std::views::keys;

        // std::map keys are ordered, so we can use set difference.
        std::map exact_job_steps = g_job_mgr->GetAllocatedJobSteps();

        for (auto status_change_steps = g_ctld_client->GetAllStepStatusChange();
             auto& [job_id, step_status_map] : status_change_steps) {
          for (auto& [step_id, status] : step_status_map) {
            exact_job_steps[job_id][step_id] = status;
          }
        }
        auto craned_job_ids = exact_job_steps | std::views::keys;
        std::set<job_id_t> lost_jobs{};
        std::set<job_id_t> invalid_jobs{};
        std::set<job_id_t> valid_jobs{};

        std::ranges::set_difference(ctld_job_ids, craned_job_ids,
                                    std::inserter(lost_jobs, lost_jobs.end()));
        std::ranges::set_difference(
            craned_job_ids, ctld_job_ids,
            std::inserter(invalid_jobs, invalid_jobs.end()));
        std::ranges::set_intersection(
            ctld_job_ids, craned_job_ids,
            std::inserter(valid_jobs, valid_jobs.end()));

        std::unordered_map<job_id_t, std::set<step_id_t>> lost_steps{};
        std::unordered_map<job_id_t, std::set<step_id_t>> invalid_steps{};
        std::unordered_map<job_id_t, std::set<step_id_t>> valid_job_steps{};

        // For lost jobs, all steps are lost
        for (auto job_id : lost_jobs) {
          for (auto step_id :
               ctld_job_steps_id_map.at(job_id) | std::views::keys)
            lost_steps[job_id].insert(step_id);
        }

        // For valid jobs, do step-level comparison
        for (auto job_id : valid_jobs) {
          const auto& ctld_steps =
              ctld_job_steps_id_map.at(job_id) | std::views::keys;
          const auto& craned_steps =
              exact_job_steps.at(job_id) | std::views::keys;
          std::ranges::set_difference(
              ctld_steps, craned_steps,
              std::inserter(lost_steps[job_id], lost_steps[job_id].end()));
          std::ranges::set_difference(
              craned_steps, ctld_steps,
              std::inserter(invalid_steps[job_id],
                            invalid_steps[job_id].end()));
          std::ranges::set_intersection(
              ctld_steps, craned_steps,
              std::inserter(valid_job_steps[job_id],
                            valid_job_steps[job_id].end()));
        }
        std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
            completing_steps{};
        std::unordered_map<job_id_t, std::unordered_map<step_id_t, StepStatus>>
            steps_to_sync{};
        std::unordered_set<job_id_t> refrozen_jobs{};

        // Define status priority for intelligent merging
        // Ctld valid status:
        //   - Completing
        //   - Running
        //   - Starting
        //   - Configuring
        // Craned valid status:
        //   - Finished states (see IsFinishedStepStatus())
        //   - Completing (All steps finished on CommonStep / Asked to exit on
        //     DaemonStep, during Epilog)
        //   - Running
        //   - Starting (Only for CommonStep)
        //   - Configuring
        auto GetStatusPriority = [](StepStatus status) -> int {
          if (IsFinishedStepStatus(status))
            return 100;  // Terminal states - highest priority

          switch (status) {
          case StepStatus::Completing:
            return 90;  // Almost terminal

          case StepStatus::Running:
            return 50;  // Active execution

          case StepStatus::Starting:
            return 30;  // Configuration completed

          case StepStatus::Configuring:
            return 20;  // Being starting

          case StepStatus::Pending:
            return 10;  // Lowest priority

          default:
            return 0;
          }
        };

        // Intelligent status synchronization for valid steps
        for (const auto& [job_id, steps] : valid_job_steps) {
          for (const auto& step_id : steps) {
            auto ctld_status =
                arg.req.job_steps().at(job_id).step_status().at(step_id);
            auto craned_status = exact_job_steps.at(job_id).at(step_id);
            CRANE_TRACE("[Step #{}.{}] Ctld status: {}, Craned status: {}.",
                        job_id, step_id, ctld_status, craned_status);

            if (ctld_status == StepStatus::Completing) {
              if (craned_status == StepStatus::Running) {
                if (step_id == kDaemonStepId) {
                  CRANE_INFO(
                      "[Step #{}.{}] Ctld is Completing while daemon is still "
                      "Running. Replay daemon cleanup.",
                      job_id, step_id);
                  completing_steps[job_id].insert(step_id);
                  continue;
                }

                // Non-daemon steps may still have live user processes. Let
                // Ctld continue through the terminate path before cleanup.
                CRANE_INFO(
                    "[Step #{}.{}] Ctld is Completing while Craned is still "
                    "Running. Skip FreeSteps replay and let Ctld drive the "
                    "terminate path.",
                    job_id, step_id);
                continue;
              }

              CRANE_TRACE(
                  "[Step #{}.{}] Ctld is completing, replay local cleanup.",
                  job_id, step_id);
              completing_steps[job_id].insert(step_id);
              continue;
            }

            if (ctld_status == StepStatus::Running &&
                craned_status == StepStatus::Starting) {
              CRANE_WARN(
                  "[Step #{}.{}] Ctld is Running but Craned is still "
                  "Starting. Starting recovery is unsupported; report lost "
                  "step and clean up local residue.",
                  job_id, step_id);
              invalid_steps[job_id].insert(step_id);
              lost_steps[job_id].insert(step_id);
              continue;
            }

            // Handle Suspended status from Ctld: re-freeze cgroup to ensure
            // consistency after Craned restart
            if (ctld_status == StepStatus::Suspended) {
              if (refrozen_jobs.insert(job_id).second) {
                CRANE_INFO(
                    "[Job #{}] Ctld reports Suspended, re-freezing by "
                    "job cgroup during recovery.",
                    job_id);
                auto err = g_job_mgr->SuspendJobByCgroup(job_id);
                if (err != CraneErrCode::SUCCESS) {
                  CRANE_WARN(
                      "[Job #{}] Failed to re-freeze job cgroup during "
                      "recovery: {}",
                      job_id, CraneErrStr(err));
                }
              }
              continue;
            }

            if (craned_status == ctld_status) {
              continue;
            }

            int ctld_priority = GetStatusPriority(ctld_status);
            int craned_priority = GetStatusPriority(craned_status);

            if (craned_priority > ctld_priority) {
              // Craned has more advanced state
              CRANE_INFO(
                  "[Step #{}.{}] Craned has more advanced status {} (Ctld has "
                  "{}), sent a statuschange to kick ctld step status machine",
                  job_id, step_id, craned_status, ctld_status);
              steps_to_sync[job_id][step_id] = craned_status;
            } else if (craned_status == StepStatus::Starting) {
              CRANE_WARN(
                  "[Step #{}.{}] is Starting while Ctld has {}. Starting "
                  "recovery is unsupported; report lost step and clean up "
                  "locally.",
                  job_id, step_id, ctld_status);
              invalid_steps[job_id].insert(step_id);
              lost_steps[job_id].insert(step_id);
            } else {
              CRANE_WARN(
                  "[Step #{}.{}] Status mismatch: Ctld has {}, Craned has {}. "
                  "Terminating step to maintain consistency.",
                  job_id, step_id, ctld_status, craned_status);
              invalid_steps[job_id].insert(step_id);
              lost_steps[job_id].insert(step_id);
            }
          }
        }

        std::thread([token, session_id = arg.req.session_id(),
                     craned_id = session.craned_id,
                     lost_jobs = std::move(lost_jobs),
                     lost_steps = std::move(lost_steps),
                     invalid_steps = std::move(invalid_steps),
                     invalid_jobs = std::move(invalid_jobs),
                     completing_steps = std::move(completing_steps),
                     steps_to_sync = std::move(steps_to_sync)]() mutable {
          util::SetCurrentThreadName("CfgCleanupThr");

          auto wait_step_futures =
              [](StepCleanupFutureMap&& futures) -> CraneErrCode {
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
                  CRANE_ERROR("[Step #{}.{}] Cleanup future failed: {}", job_id,
                              step_id, ex.what());
                  if (result == CraneErrCode::SUCCESS)
                    result = CraneErrCode::ERR_SYSTEM_ERR;
                }
              }
            }
            return result;
          };

          auto wait_job_futures =
              [](JobCleanupFutureMap&& futures) -> CraneErrCode {
            CraneErrCode result = CraneErrCode::SUCCESS;
            for (auto& [job_id, future] : futures) {
              try {
                auto job_result = future.get();
                if (job_result != CraneErrCode::SUCCESS &&
                    result == CraneErrCode::SUCCESS) {
                  result = job_result;
                }
              } catch (const std::exception& ex) {
                CRANE_ERROR("[Job #{}] Cleanup future failed: {}", job_id,
                            ex.what());
                if (result == CraneErrCode::SUCCESS)
                  result = CraneErrCode::ERR_SYSTEM_ERR;
              }
            }
            return result;
          };

          auto free_steps_silently =
              [&](std::unordered_map<job_id_t, std::set<step_id_t>>& steps)
              -> CraneErrCode {
            if (steps.empty()) return CraneErrCode::SUCCESS;

            std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
                non_daemon_steps;
            std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
                daemon_steps;
            for (auto& [job_id, step_ids] : steps) {
              for (auto step_id : step_ids) {
                g_job_mgr->MarkStepSilentCleanup(job_id, step_id);
                if (step_id == kDaemonStepId)
                  daemon_steps[job_id].insert(step_id);
                else
                  non_daemon_steps[job_id].insert(step_id);
              }
            }

            CraneErrCode result = CraneErrCode::SUCCESS;
            if (!non_daemon_steps.empty()) {
              result = wait_step_futures(
                  g_job_mgr->FreeSteps(std::move(non_daemon_steps)));
            }
            if (result == CraneErrCode::SUCCESS && !daemon_steps.empty()) {
              result = wait_step_futures(
                  g_job_mgr->FreeSteps(std::move(daemon_steps)));
            }
            return result;
          };

          // Only terminate truly invalid steps (those not tracked by Ctld).
          // Recovery waits for these local cleanups before Craned can become
          // READY, so stale local supervisors cannot survive startup.
          if (!invalid_steps.empty()) {
            CRANE_INFO("Terminating invalid steps (not tracked by Ctld): [{}].",
                       util::JobStepsToString(invalid_steps));
            auto cleanup_result = free_steps_silently(invalid_steps);
            if (cleanup_result != CraneErrCode::SUCCESS) {
              CRANE_ERROR("Invalid step cleanup failed: {}",
                          CraneErrStr(cleanup_result));
              g_ctld_client_sm->EvConfigurationDone(token, session_id,
                                                    std::nullopt, std::nullopt);
              return;
            }
            // Drop any stale queued status changes for silently discarded steps
            // so CranedRegister does not report them as both lost and pending.
            g_ctld_client->DiscardStepStatusChanges(invalid_steps);
          }

          if (!invalid_jobs.empty()) {
            CRANE_INFO("Freeing invalid jobs: [{}].",
                       absl::StrJoin(invalid_jobs, ","));
            const auto jobs_to_discard = invalid_jobs;
            auto cleanup_result = wait_job_futures(
                g_job_mgr->FreeInvalidJobs(std::move(invalid_jobs)));
            if (cleanup_result != CraneErrCode::SUCCESS) {
              CRANE_ERROR("Invalid job cleanup failed: {}",
                          CraneErrStr(cleanup_result));
              g_ctld_client_sm->EvConfigurationDone(token, session_id,
                                                    std::nullopt, std::nullopt);
              return;
            }
            g_ctld_client->DiscardJobStatusChanges(jobs_to_discard);
          }

          // Report status changes to Ctld for steps that need synchronization
          for (const auto& [job_id, step_status_map] : steps_to_sync) {
            for (const auto& [step_id, status] : step_status_map) {
              uint32_t exit_code = g_job_mgr->GetStepExitCode(job_id, step_id);
              google::protobuf::Timestamp end_time =
                  g_job_mgr->GetStepEndTime(job_id, step_id);
              CRANE_INFO(
                  "[Step #{}.{}] Reporting status {} to Ctld during recovery "
                  "sync",
                  job_id, step_id, status);
              StepStatusChangeQueueElem elem{
                  .job_id = job_id,
                  .step_id = step_id,
                  .new_status = status,
                  .exit_code = exit_code,
                  .reason = "Status synced from Craned during recovery",
                  .timestamp = end_time,
                  .craned_id = craned_id};
              g_ctld_client->StepStatusChangeAsync(std::move(elem));
            }
          }

          if (!completing_steps.empty()) {
            CRANE_INFO("Terminating completing steps: [{}].",
                       util::JobStepsToString(completing_steps));
            g_job_mgr->FreeSteps(std::move(completing_steps));
          }
          g_ctld_client_sm->EvConfigurationDone(token, session_id, lost_jobs,
                                                lost_steps);
        }).detach();
      },
      CallbackInvokeMode::ASYNC, false);

  g_ctld_client_sm->SetActionRegisterCb(
      [this](CtldClientStateMachine::RegisterArg const& arg) {
        CranedRegister_(arg.session, arg.lost_jobs, arg.lost_steps);
      });
}

void CtldClient::InitGrpcChannel(const std::string& server_address,
                                 const std::string& tls_target_name) {
  m_grpc_has_initialized_.store(true, std::memory_order::release);

  grpc::ChannelArguments channel_args;
  SetGrpcClientKeepAliveChannelArgs(&channel_args);

  if (g_config.CompressedRpc)
    channel_args.SetCompressionAlgorithm(GRPC_COMPRESS_GZIP);

  if (g_config.ListenConf.TlsConfig.Enabled) {
    if (server_address != tls_target_name)
      SetTlsTargetNameOverride(&channel_args, tls_target_name);

    if (crane::GetIpAddrVer(server_address) != -1) {
      m_ctld_channel_ = CreateTcpTlsCustomChannelByIp(
          server_address, g_config.CraneCtldForInternalListenPort,
          g_config.ListenConf.TlsConfig.TlsCerts, channel_args);
    } else {
      m_ctld_channel_ = CreateTcpTlsCustomChannelByDnsName(
          server_address, g_config.CraneCtldForInternalListenPort,
          g_config.ListenConf.TlsConfig.TlsCerts, channel_args);
    }
  } else {
    m_ctld_channel_ = CreateTcpInsecureCustomChannel(
        server_address, g_config.CraneCtldForInternalListenPort, channel_args);
  }

  // std::unique_ptr will automatically release the dangling stub.
  m_stub_ = CraneCtldForInternal::NewStub(m_ctld_channel_);

  m_async_send_thread_ = std::thread([this] { AsyncSendThread_(); });
}

void CtldClient::AddGrpcCtldConnectedCb(std::function<void()> cb) {
  if (m_grpc_has_initialized_.load(std::memory_order::acquire)) {
    CRANE_ERROR("CtldClient has been initialized, cannot add callback.");
    return;
  }

  m_on_ctld_connected_cb_chain_.push_back(std::move(cb));
}

void CtldClient::AddGrpcCtldDisconnectedCb(std::function<void()> cb) {
  if (m_grpc_has_initialized_.load(std::memory_order::acquire)) {
    CRANE_ERROR("CtldClient has been initialized, cannot add callback.");
    return;
  }

  m_on_ctld_disconnected_cb_chain_.push_back(std::move(cb));
}

void CtldClient::SetPingSuccessCb(std::function<void()>&& cb) {
  m_ping_success_cb_ = std::move(cb);
}
void CtldClient::SetPingFailedCb(std::function<void()>&& cb) {
  m_ping_failed_cb_ = std::move(cb);
}

void CtldClient::StepStatusChangeAsync(
    StepStatusChangeQueueElem&& step_status_change) {
  if (step_status_change.craned_id.empty())
    step_status_change.craned_id = g_ctld_client_sm->GetSession().craned_id;
  const auto enqueue_steady_time = std::chrono::steady_clock::now();
  const auto enqueue_ts_ms = NowUnixMs();
  absl::MutexLock lock(&m_step_status_change_mtx_);

  if (!m_accept_status_changes_) return;

  CRANE_TRACE(
      "[Step #{}.{}] Step status change added to queue, status {},code {}.",
      step_status_change.job_id, step_status_change.step_id,
      step_status_change.new_status, step_status_change.exit_code);
  step_status_change.enqueue_steady_time = enqueue_steady_time;
  step_status_change.enqueue_ts_ms = enqueue_ts_ms;
  m_step_status_change_list_.emplace_back(std::move(step_status_change));
  auto& queued_change = m_step_status_change_list_.back();
  queued_change.queue_len_at_enqueue =
      static_cast<int64_t>(m_step_status_change_list_.size());
}

void CtldClient::BroadcastMpiEndpoint(
    const crane::grpc::mpi::BroadcastMpiEndpointRequest& request,
    crane::grpc::mpi::BroadcastMpiEndpointReply* response) {
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(kCranedRpcTimeoutSeconds));
  auto session = g_ctld_client_sm->GetSession();
  if (request.endpoint().craned_id() != session.craned_id) return;
  auto authenticated_request = request;
  authenticated_request.set_session_id(session.session_id);
  auto status =
      m_stub_->BroadcastMpiEndpoint(&context, authenticated_request, response);
  if (!status.ok())
    CRANE_ERROR("MPI endpoint relay failed: {}", status.error_message());
}

void CtldClient::StepStatusChangeAsync(job_id_t job_id, step_id_t step_id,
                                       crane::grpc::JobStatus new_status,
                                       uint32_t exit_code,
                                       std::optional<std::string> reason) {
  StepStatusChangeQueueElem elem{
      .job_id = job_id,
      .step_id = step_id,
      .new_status = new_status,
      .exit_code = exit_code,
      .reason = std::move(reason),
      .timestamp = google::protobuf::util::TimeUtil::GetCurrentTime()};
  StepStatusChangeAsync(std::move(elem));
}

bool CtldClient::UpdateNodeDrainState(bool is_drain,
                                      const std::string& reason) {
  return UpdateNodeDrainState_(g_ctld_client_sm->GetSession(), is_drain,
                               reason);
}

bool CtldClient::UpdateNodeDrainState_(
    const CtldClientStateMachine::Session& session, bool is_drain,
    const std::string& reason) {
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(kCranedRpcTimeoutSeconds));
  crane::grpc::UpdateNodeDrainStateRequest request;
  crane::grpc::UpdateNodeDrainStateReply reply;
  request.set_craned_id(session.craned_id);
  request.set_session_id(session.session_id);
  request.set_drain(is_drain);
  request.set_reason(reason);

  auto status = m_stub_->UpdateNodeDrainState(&context, request, &reply);
  if (!status.ok() || !reply.ok()) {
    CRANE_ERROR(
        "UpdateNodeDrainState(drain={}, reason='{}') failed: rpc_ok={}, "
        "rpc_error='{}', reply_ok={}",
        is_drain, reason, status.ok(), status.error_message(), reply.ok());
    return false;
  }
  return true;
}

std::map<job_id_t, std::map<step_id_t, StepStatus>>
CtldClient::GetAllStepStatusChange() {
  const auto craned_id = g_ctld_client_sm->GetSession().craned_id;
  absl::MutexLock lock(&m_step_status_change_mtx_);
  std::map<job_id_t, std::map<step_id_t, StepStatus>> step_status_map;
  for (auto& elem : m_step_status_change_list_) {
    if (elem.craned_id != craned_id) continue;
    step_status_map[elem.job_id][elem.step_id] = elem.new_status;
  }
  return step_status_map;
}

void CtldClient::DiscardStepStatusChanges(
    const std::unordered_map<job_id_t, std::set<step_id_t>>& steps) {
  if (steps.empty()) return;
  absl::MutexLock lock(&m_step_status_change_mtx_);
  std::erase_if(m_step_status_change_list_, [&steps](const auto& elem) {
    auto it = steps.find(elem.job_id);
    return it != steps.end() && it->second.contains(elem.step_id);
  });
}

void CtldClient::DiscardJobStatusChanges(const std::set<job_id_t>& jobs) {
  if (jobs.empty()) return;
  absl::MutexLock lock(&m_step_status_change_mtx_);
  std::erase_if(m_step_status_change_list_, [&jobs](const auto& elem) {
    return jobs.contains(elem.job_id);
  });
}

bool CtldClient::RequestConfigFromCtld_(RegToken const& token) {
  crane::grpc::CranedTriggerReverseConnRequest req;
  if (g_config.FutureMode) {
    NodeSpecInfo node_info;
    if (!util::os::GetNodeInfo(&node_info)) {
      CRANE_ERROR("Failed to get node real info.");
      return false;
    }
    auto* candidate = req.mutable_candidate();
    candidate->set_hostname(g_config.Hostname);
    candidate->set_cpu(static_cast<uint32_t>(node_info.cpu));
    candidate->set_memory_bytes(
        static_cast<uint64_t>(node_info.memory_gb * 1024 * 1024 * 1024));
    candidate->set_feature(g_config.FutureFeature);
    candidate->set_mapped_node(g_config.CranedIdOfThisNode);
  } else {
    req.set_craned_id(g_config.CranedIdOfThisNode);
  }
  *req.mutable_token() = token;

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(1));

  google::protobuf::Empty reply;

  auto status = g_ctld_client_sm->RunRegistrationRpc([&] {
    CRANE_LOGGER_DEBUG(g_runtime_status.conn_logger,
                       "Requesting config from CraneCtld...");
    return m_stub_->CranedTriggerReverseConn(&context, req, &reply);
  });
  if (!status) return false;
  if (!status->ok()) {
    CRANE_LOGGER_ERROR(
        g_runtime_status.conn_logger, "Notify CranedConnected failed: {}, {}",
        static_cast<int>(status->error_code()), status->error_message());
    if (g_config.FutureMode) {
      if (status->error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
        g_ctld_client_sm->EvFutureNodeUnmatched(token);
      } else if (status->error_code() == grpc::StatusCode::PERMISSION_DENIED) {
        // The administrator took this machine out of the cluster. Restart
        // craned to join it again.
        CRANE_ERROR("FUTURE node mapping was revoked by CraneCtld. Exiting.");
        kill(getpid(), SIGTERM);
      }
    }
    return false;
  }
  return true;
}

bool CtldClient::CranedRegister_(
    CtldClientStateMachine::Session const& session,
    std::set<job_id_t> const& lost_jobs,
    std::unordered_map<job_id_t, std::set<step_id_t>> const& lost_steps) {
  crane::grpc::CranedRegisterRequest ready_request;
  ready_request.set_craned_id(session.craned_id);
  *ready_request.mutable_token() = session.token;
  ready_request.set_session_id(session.session_id);

  auto* grpc_meta = ready_request.mutable_remote_meta();
  if (auto sample = ReadNodeTelemetry()) {
    grpc_meta->set_cpu_load(sample->cpu_load);
    grpc_meta->set_free_memory_mb(sample->free_memory_mb);
  }
  const auto& dres = session.resource->GetGres();

  grpc_meta->mutable_dres_in_node()->CopyFrom(
      static_cast<crane::grpc::DedicatedResourceInNode>(dres));
  grpc_meta->set_craned_version(CRANE_VERSION_STRING);
  grpc_meta->set_config_crc(g_config.ConfigCrcVal);
  auto* topology = grpc_meta->mutable_node_topo_info();
  topology->set_sockets(session.node_topo_info.sockets);
  for (const auto& node : session.node_topo_info.numa_nodes)
    *topology->add_numa_nodes() = static_cast<crane::grpc::NumaNodeInfo>(node);

  const SystemRelInfo& sys_info = g_config.CranedMeta.SysInfo;
  auto* grpc_sys_rel_info = grpc_meta->mutable_sys_rel_info();
  grpc_sys_rel_info->set_name(sys_info.name);
  grpc_sys_rel_info->set_release(sys_info.release);
  grpc_sys_rel_info->set_version(sys_info.version);

  grpc_meta->mutable_craned_start_time()->set_seconds(
      ToUnixSeconds(g_config.CranedMeta.CranedStartTime));
  grpc_meta->mutable_system_boot_time()->set_seconds(
      ToUnixSeconds(g_config.CranedMeta.SystemBootTime));
  grpc_meta->mutable_lost_jobs()->Assign(lost_jobs.begin(), lost_jobs.end());
  auto& grpc_lost_steps = *grpc_meta->mutable_lost_steps();
  for (const auto& [job_id, step_ids] : lost_steps) {
    grpc_lost_steps[job_id].mutable_steps()->Assign(step_ids.begin(),
                                                    step_ids.end());
  }

  for (const auto& interface : g_config.CranedMeta.NetworkInterfaces) {
    *grpc_meta->add_network_interfaces() = interface;
  }

  auto* reported_jobs = ready_request.mutable_reported_jobs();
  if (g_job_mgr) {
    for (const auto& [job_id, step_status] :
         g_job_mgr->GetAllocatedJobSteps()) {
      auto* entry = reported_jobs->add_jobs();
      entry->set_job_id(job_id);
      auto* step_status_map = entry->mutable_step_status();
      for (const auto& [step_id, status] : step_status) {
        (*step_status_map)[step_id] = status;
      }
    }
  }
  auto& pending_steps = *reported_jobs->mutable_pending_status_change_steps();
  for (const auto& [job_id, step_status_map] : GetAllStepStatusChange()) {
    auto* step_ids = pending_steps[job_id].mutable_steps();
    for (const auto& [step_id, _] : step_status_map) {
      step_ids->Add(step_id);
    }
  }

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(1));

  crane::grpc::CranedRegisterReply ready_reply;
  auto status = g_ctld_client_sm->RunRegistrationRpc([&] {
    CRANE_LOGGER_DEBUG(g_runtime_status.conn_logger, "Sending CranedRegister.");
    return m_stub_->CranedRegister(&context, ready_request, &ready_reply);
  });
  if (!status) return false;
  if (!status->ok()) {
    CRANE_LOGGER_DEBUG(g_runtime_status.conn_logger,
                       "CranedRegister failed: {}", status->error_message());
    return false;
  }

  return g_ctld_client_sm->EvGetRegisterReply(ready_reply, session);
}

void CtldClient::AsyncSendThread_() {
  util::SetCurrentThreadName("SendCtldThr");
  // Wait Craned grpc server initialization.
  m_connection_start_notification_.WaitForNotification();

  // Variables for grpc channel maintaining.
  grpc_connectivity_state prev_grpc_state{GRPC_CHANNEL_IDLE};
  grpc_connectivity_state grpc_state;
  bool prev_connected = false, connected = false;

  // Variable for StepStatusChange sending part.
  absl::Condition cond(
      +[](decltype(m_step_status_change_list_)* queue) {
        return !queue->empty();
      },
      &m_step_status_change_list_);

  while (true) {
    if (m_stopping_) {
      // Take one final batch, including reports queued since Shutdown().
      std::list<StepStatusChangeQueueElem> changes;
      {
        absl::MutexLock lock(&m_step_status_change_mtx_);
        m_accept_status_changes_ = false;
        changes.splice(changes.end(), m_step_status_change_list_);
      }
      if (!changes.empty() &&
          m_ctld_channel_->GetState(false) == GRPC_CHANNEL_READY) {
        SendStatusChanges_(std::move(changes));
      }
      break;
    }

    // Try to connect when not connected.
    grpc_state = m_ctld_channel_->GetState(!prev_connected);
    connected = prev_grpc_state == GRPC_CHANNEL_READY;

    if (!connected) {
      if (prev_connected) {  // Edge triggered: grpc connected -> disconnected.
        CRANE_LOGGER_INFO(g_runtime_status.conn_logger,
                          "Channel to CraneCtlD is disconnected.");
        // Update prev disconnected grpc state
        prev_grpc_state = grpc_state;
        prev_connected = false;
        g_ctld_client->StopPingCtld();
        g_ctld_client_sm->EvGrpcConnectionFailed();
        for (const auto& cb : m_on_ctld_disconnected_cb_chain_) cb();
      }
      // Disconnected state: waiting for conntected state change
      std::chrono::time_point ddl = std::chrono::system_clock::now() + 1s;
      bool status_changed =
          m_ctld_channel_->WaitForStateChange(prev_grpc_state, ddl);
      if (!status_changed)
        continue;  // No state change. No need to update prev state.

      prev_grpc_state = grpc_state;
      continue;
    }

    // Connected case:
    if (!prev_connected) {  // Edge triggered: grpc disconnected -> connected.
      CRANE_LOGGER_INFO(g_runtime_status.conn_logger,
                        "Channel to CraneCtlD is connected.");
      prev_connected = true;
      g_ctld_client_sm->EvGrpcConnected();
      for (const auto& cb : m_on_ctld_connected_cb_chain_) cb();
    }

    prev_grpc_state = grpc_state;

    if (!g_ctld_client_sm->IsReadyNow()) continue;

    // StepStatusChange sending is done in this grpc channel maintaining thread
    // if the channel is connected.
    // This is equivalent to sharing some time slice with grpc sending,
    // i.e. this thread is maintaining grpc channel and sending rpc at the same
    // time.

    bool has_msg = m_step_status_change_mtx_.LockWhenWithTimeout(
        cond, absl::Milliseconds(50));
    if (!has_msg) {
      m_step_status_change_mtx_.Unlock();
      // No msg, sleep for a while to avoid busy loop.
      std::this_thread::sleep_for(50ms);
    } else {
      std::list<StepStatusChangeQueueElem> changes;
      changes.splice(changes.begin(), std::move(m_step_status_change_list_));
      m_step_status_change_mtx_.Unlock();
      bool success = SendStatusChanges_(std::move(changes));
      if (!success) std::this_thread::sleep_for(100ms);
    }
  }
}

bool CtldClient::SendStatusChanges_(
    std::list<StepStatusChangeQueueElem>&& changes) {
  while (!changes.empty()) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::seconds(kCranedRpcTimeoutSeconds));

    crane::grpc::StepStatusChangeRequest request;
    crane::grpc::StepStatusChangeReply reply;
    grpc::Status status;

    auto status_change = changes.front();
    auto session = g_ctld_client_sm->GetSession();
    if (status_change.craned_id != session.craned_id) {
      changes.pop_front();
      continue;
    }
    const auto send_start = std::chrono::steady_clock::now();
    const int64_t queue_wait_ms =
        ElapsedMs(status_change.enqueue_steady_time, send_start);

    CRANE_TRACE("[Step #{}.{}] Sending StepStatusChange.", status_change.job_id,
                status_change.step_id);

    CRANE_TRACE_SCOPE_NAMED(forward_span, "status_change/craned_forward");
    forward_span.SetAttribute("job_id", status_change.job_id);
    forward_span.SetAttribute("step_id", status_change.step_id);
    forward_span.SetAttribute("craned_id", session.craned_id);
    forward_span.SetAttribute("new_status",
                              static_cast<int64_t>(status_change.new_status));
    forward_span.SetAttribute("exit_code",
                              static_cast<int64_t>(status_change.exit_code));
    forward_span.SetAttribute("has_final_status",
                              status_change.final_status.has_value());
    if (status_change.final_status.has_value()) {
      forward_span.SetAttribute(
          "final_status",
          static_cast<int64_t>(status_change.final_status.value()));
    }
    forward_span.SetAttribute("queue_len", status_change.queue_len_at_enqueue);
    forward_span.SetAttribute("queue_wait_ms", queue_wait_ms);
    forward_span.SetAttribute("enqueue_ts_ms", status_change.enqueue_ts_ms);

    request.set_craned_id(session.craned_id);
    request.set_session_id(session.session_id);
    request.set_job_id(status_change.job_id);
    request.set_step_id(status_change.step_id);
    request.set_new_status(status_change.new_status);
    request.set_exit_code(status_change.exit_code);
    *request.mutable_timestamp() = status_change.timestamp;
    if (status_change.reason.has_value())
      request.set_reason(status_change.reason.value());
    if (status_change.final_status.has_value())
      request.set_final_status(status_change.final_status.value());
    request.set_mpi_failure(status_change.mpi_failure);
    if (status_change.node_launch_fault) {
      request.set_node_launch_fault(true);
      if (!status_change.node_drain_reason.empty())
        request.set_node_drain_reason(status_change.node_drain_reason);
    }

    const auto rpc_start = std::chrono::steady_clock::now();
    status = m_stub_->StepStatusChange(&context, request, &reply);
    const auto rpc_elapsed_ms =
        ElapsedMs(rpc_start, std::chrono::steady_clock::now());
    forward_span.SetAttribute("rpc_elapsed_ms", rpc_elapsed_ms);
    forward_span.SetAttribute("grpc_status_code",
                              static_cast<int64_t>(status.error_code()));
    forward_span.SetAttribute("grpc_status_ok", status.ok());
    forward_span.SetAttribute("reply_ok", status.ok() && reply.ok());
    if (!status.ok()) {
      CRANE_ERROR(
          "Failed to send StepStatusChange: "
          "{{Step: #{}.{}, NewStatus: {}}}, reason: {} | {}, code: {}",
          status_change.job_id, status_change.step_id, status_change.new_status,
          status.error_message(), context.debug_error_string(),
          static_cast<int>(status.error_code()));

      if (m_stopping_) {
        CRANE_INFO(
            "Failed to send StepStatusChange but stopping, drop all status "
            "change to send.");
        return false;
      }
      // If some messages are not sent due to channel failure,
      // put them back into m_step_status_change_list_
      if (!changes.empty()) {
        m_step_status_change_mtx_.Lock();
        m_step_status_change_list_.splice(m_step_status_change_list_.begin(),
                                          std::move(changes));
        m_step_status_change_mtx_.Unlock();
      }
      return false;
    } else {
      CRANE_TRACE("[Step #{}.{}] StepStatusChange sent. reply.ok={}",
                  status_change.job_id, status_change.step_id, reply.ok());
      changes.pop_front();
    }
  }
  return true;
}

void CtldClient::StartHealthCheck() {
  if (g_config.HealthCheck.Interval == 0) return;

  bool expected = false;
  if (m_health_check_init_.compare_exchange_strong(expected, true))
    HealthCheck_();

  if (g_config.HealthCheck.NodeState & START_ONLY) return;

  m_health_check_async_->send();
}

void CtldClient::HealthCheck_() {
  subprocess_s subprocess{};
  std::vector<const char*> argv = {g_config.HealthCheck.Program.c_str(),
                                   nullptr};

  // Health checks need Craned's environment, including HOME for CLI
  // certificates and PATH for commands invoked by the script.
  if (subprocess_create(argv.data(), subprocess_option_inherit_environment,
                        &subprocess) != 0) {
    CRANE_ERROR("HealthCheck subprocess creation failed: {}.", strerror(errno));
    return;
  }

  pid_t pid = subprocess.child;
  int status = 0;
  bool child_exited = false;

  auto fut = std::async(std::launch::async,
                        [pid, &status]() { return waitpid(pid, &status, 0); });

  if (fut.wait_for(std::chrono::milliseconds(kMaxHealthCheckWaitTimeMs)) ==
      std::future_status::ready) {
    if (fut.get() == pid) {
      child_exited = true;
    }
  }

  auto read_stream = [](std::FILE* f) {
    std::string out;
    char buf[4096];
    while (std::fgets(buf, sizeof(buf), f)) out.append(buf);
    return out;
  };

  if (!child_exited) {
    kill(pid, SIGKILL);
    waitpid(pid, &status, 0);
    std::string stdout_str = read_stream(subprocess_stdout(&subprocess));
    std::string stderr_str = read_stream(subprocess_stderr(&subprocess));
    CRANE_ERROR("HealthCheck: Timeout. stdout: {}, stderr: {}", stdout_str,
                stderr_str);
    subprocess_destroy(&subprocess);
    return;
  }

  std::string stdout_str = read_stream(subprocess_stdout(&subprocess));
  std::string stderr_str = read_stream(subprocess_stderr(&subprocess));
  int exit_code = -1;
  if (WIFEXITED(status)) {
    exit_code = WEXITSTATUS(status);
  } else if (WIFSIGNALED(status)) {
    exit_code = 128 + WTERMSIG(status);
  } else {
    exit_code = status;
  }
  std::string is_success = exit_code == 0 ? "success" : "failed";

  subprocess_destroy(&subprocess);

  CRANE_DEBUG("HealthCheck: {} (exit code: {}). stdout: {}, stderr: {}",
              is_success, exit_code, stdout_str, stderr_str);
}

bool CtldClient::NeedHealthCheck_() {
  if (g_config.HealthCheck.NodeState & ANY) return true;

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(kCranedRpcTimeoutSeconds));
  crane::grpc::QueryCranedInfoRequest req;
  crane::grpc::QueryCranedInfoReply reply;
  req.set_craned_name(g_ctld_client_sm->GetSession().craned_id);
  auto result = m_stub_->QueryCranedInfo(&context, req, &reply);
  if (!result.ok() || reply.craned_info_list().empty()) {
    CRANE_ERROR("QueryCranedInfo failed");
    return false;
  }

  const auto craned_info = reply.craned_info_list()[0];

  using crane::grpc::CranedResourceState;
  if ((g_config.HealthCheck.NodeState & IDLE) &&
      craned_info.resource_state() == CranedResourceState::CRANE_IDLE)
    return true;

  if ((g_config.HealthCheck.NodeState & ALLOC) &&
      craned_info.resource_state() == CranedResourceState::CRANE_ALLOC)
    return true;

  if ((g_config.HealthCheck.NodeState & MIXED) &&
      craned_info.resource_state() == CranedResourceState::CRANE_MIX)
    return true;

  if ((g_config.HealthCheck.NodeState & NONDRAINED_IDLE) &&
      craned_info.control_state() == crane::grpc::CRANE_NONE &&
      craned_info.resource_state() == CranedResourceState::CRANE_IDLE)
    return true;

  return false;
}

bool CtldClient::Ping_() {
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       std::chrono::seconds(kCranedRpcTimeoutSeconds));

  crane::grpc::CranedPingRequest req;
  auto session = g_ctld_client_sm->GetSession();
  req.set_craned_id(session.craned_id);
  req.set_session_id(session.session_id);
  if (auto sample = ReadNodeTelemetry()) {
    req.set_cpu_load(sample->cpu_load);
    req.set_free_memory_mb(sample->free_memory_mb);
  }
  crane::grpc::CranedPingReply reply;
  CRANE_LOGGER_DEBUG(g_runtime_status.conn_logger,
                     "Sending CranedPing request to CraneCtlD.");
  auto status = m_stub_->CranedPing(&context, req, &reply);
  if (!status.ok()) {
    CRANE_LOGGER_ERROR(g_runtime_status.conn_logger, "Craned Ping failed: {}",
                       status.error_message());
  }
  CRANE_LOGGER_TRACE(g_runtime_status.conn_logger, "Craned Ping {}.",
                     reply.ok());
  return g_ctld_client_sm->EvPingReply(status.ok() && reply.ok(),
                                       session.session_id);
}

void CtldClient::NodeHealthCheck_() {
  if (!g_server->ReadyFor(RequestSource::CTLD)) return;
  auto session = g_ctld_client_sm->GetSession();

  NodeSpecInfo node_real;

  if (!util::os::GetNodeInfo(&node_real)) {
    CRANE_ERROR("Failed to get node real info.");
    return;
  }

  if (!session.resource) {
    CRANE_ERROR("Failed to get node config info.");
    return;
  }

  const auto& node_config = session.resource;

  CRANE_DEBUG("Start node health checking....");

  std::string reason;
  auto cpu_count = static_cast<int64_t>(node_config->GetCpuSet().cpu_count);
  if (node_real.cpu < cpu_count) {
    reason = fmt::format(
        "Node health check fail. config cpu_count: {}, real cpu_count: {}",
        cpu_count, node_real.cpu);
    CRANE_WARN(reason);
    UpdateNodeDrainState_(session, true, "CPU count mismatch");
    return;
  }

  uint64_t mem_bytes_config = node_config->GetMemoryBytes();
  double mem_gb_config =
      static_cast<double>(mem_bytes_config) / (1024 * 1024 * 1024);

  const bool memory_mismatch =
      g_config.FutureMode
          ? node_real.memory_gb + kMemoryToleranceGB < mem_gb_config
          : std::abs(node_real.memory_gb - mem_gb_config) > kMemoryToleranceGB;
  if (memory_mismatch) {
    reason = fmt::format(
        "Node health check fail. config_mem : {:.3f}, real_mem : {:.3f}",
        mem_gb_config, node_real.memory_gb);
    CRANE_WARN(reason);
    UpdateNodeDrainState_(session, true, "Mem mismatch");
    return;
  }

  for (const auto& device_pair : Common::g_this_node_device) {
    const auto& device = device_pair.second;
    for (const auto& file_meta : device->device_file_metas) {
      if (!std::filesystem::exists(file_meta.path)) {
        reason =
            fmt::format("Node health check fail. Device file {} not found.",
                        file_meta.path);
        CRANE_WARN(reason);
        UpdateNodeDrainState_(session, true, "Device not found");
        return;
      }
    }
  }

  CRANE_DEBUG("Node health check success.");
  return;
}

}  // namespace Craned
