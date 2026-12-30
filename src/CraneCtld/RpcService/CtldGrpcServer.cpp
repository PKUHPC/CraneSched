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

#include "CtldGrpcServer.h"

#include <grpcpp/support/status.h>
#include <openssl/x509v3.h>

#include <charconv>
#include <cmath>

#include "Account/AccountManager.h"
#include "Accounting/AccountMetaContainer.h"
#include "Accounting/LicenseManager.h"
#include "CranedKeeper.h"
#include "CtldPublicDefs.h"
#include "Database/EmbeddedDbClient.h"
#include "JobScheduler.h"
#include "Lua/LuaJobHandler.h"
#include "Node/CranedMetaContainer.h"
#include "Security/VaultClient.h"
#include "absl/strings/ascii.h"
#include "crane/PluginClient.h"
#include "crane/TraceConfigProto.h"
#include "crane/Tracing.h"
#include "protos/PublicDefs.pb.h"

namespace Ctld {

// Extract the IP part from a grpc peer string like "ipv4:1.2.3.4:port" or
// "ipv6:%5B::1%5D:port" (grpc percent-encodes the brackets). Returns an empty
// string on failure.
static std::string PeerIpFromContext(const grpc::ServerContext* context) {
  std::string peer = context->peer();
  size_t scheme_pos = peer.find(':');
  size_t port_pos = peer.rfind(':');
  if (scheme_pos == std::string::npos || port_pos <= scheme_pos + 1) return "";

  std::string ip = peer.substr(scheme_pos + 1, port_pos - scheme_pos - 1);
  if (ip.starts_with("%5B") && ip.ends_with("%5D"))
    ip = ip.substr(3, ip.size() - 6);
  return ip;
}

// Verify the mapped address and, when enabled, the TLS certificate identity.
static grpc::Status AuthenticateFutureNode(
    const grpc::ServerContext* context, const std::string& hostname,
    const std::string& craned_addr = {}) {
  if (!craned_addr.empty() && craned_addr != PeerIpFromContext(context))
    return {grpc::StatusCode::FAILED_PRECONDITION,
            "Connection does not match the FUTURE node mapping"};

  const auto& tls = g_config.ListenConf.TlsConfig;
  if (!tls.Enabled) return grpc::Status::OK;

  const auto auth = context->auth_context();
  if (!auth || !auth->IsPeerAuthenticated())
    return {grpc::StatusCode::UNAUTHENTICATED,
            "FUTURE nodes require an authenticated TLS client certificate"};

  const auto certs = auth->FindPropertyValues("x509_pem_cert");
  if (certs.size() != 1 || hostname.empty())
    return {grpc::StatusCode::UNAUTHENTICATED,
            "FUTURE nodes require a machine certificate and hostname"};
  const auto parse_certificate = [](std::string_view pem) {
    std::unique_ptr<BIO, decltype(&BIO_free)> bio(
        BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())), &BIO_free);
    return std::unique_ptr<X509, decltype(&X509_free)>(
        bio ? PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr) : nullptr,
        &X509_free);
  };
  const auto cert =
      parse_certificate({certs.front().data(), certs.front().size()});
  static const auto shared_cert =
      parse_certificate(tls.InternalCerts.CertContent);
  const auto tls_hostname = util::TlsHostname(hostname, tls.DomainSuffix);
  const auto names = auth->FindPropertyValues("x509_common_name");
  const std::string_view common_name =
      names.size() == 1
          ? std::string_view(names.front().data(), names.front().size())
          : std::string_view{};
  const auto cn_hostname = common_name.substr(0, common_name.find('.'));
  // Numeric CN host labels are reserved for user certificate UIDs.
  const bool matches_hostname =
      cn_hostname.find_first_not_of("0123456789") != std::string_view::npos &&
      (common_name == hostname || common_name == tls_hostname);
  // User certificates also have wildcard SANs. Only the configured internal
  // certificate may use a shared identity instead of a machine-specific CN.
  if (!cert ||
      (!matches_hostname &&
       (!shared_cert || X509_cmp(cert.get(), shared_cert.get()) != 0)) ||
      X509_check_host(cert.get(), tls_hostname.data(), tls_hostname.size(),
                      X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS, nullptr) != 1)
    return {grpc::StatusCode::UNAUTHENTICATED,
            "FUTURE nodes require a matching machine or shared internal "
            "certificate"};
  return grpc::Status::OK;
}

// Static nodes have no session to protect, so only RPCs of FUTURE nodes are
// serialized with node lifecycle changes.
static std::unique_lock<std::recursive_mutex> LockFutureNodeLifecycle(
    const CranedId& craned_id) {
  bool is_future;
  {
    auto node = g_meta_container->GetCranedMetaPtr(craned_id);
    is_future = node && node->static_meta.flags[NodeFlags::Future];
  }
  if (!is_future) return {};
  return g_craned_keeper->GetLifecycleLock();
}

// For a FUTURE node, the caller holds the keeper lifecycle lock through the
// state update.
static grpc::Status AuthenticateCranedSession(
    const grpc::ServerContext* context, const CranedId& craned_id,
    const std::string& session_id, bool require_registered = true) {
  auto node = g_meta_container->GetCranedMetaPtr(craned_id);
  if (!node) return {grpc::StatusCode::FAILED_PRECONDITION, "Unknown craned"};
  if (!node->static_meta.flags[NodeFlags::Future]) return grpc::Status::OK;

  auto authentication = AuthenticateFutureNode(
      context, node->static_meta.node_hostname, node->static_meta.node_addr);
  if (!authentication.ok()) return authentication;
  auto stub = g_craned_keeper->GetCranedStub(craned_id);
  if (!node->future_mapped || !stub || !stub->CheckSession(session_id) ||
      (require_registered && stub->Invalid()))
    return {grpc::StatusCode::FAILED_PRECONDITION,
            "Stale or unregistered FUTURE node session"};
  return grpc::Status::OK;
}

void CtldForInternalServiceImpl::CheckNodeClockSkew_(
    const std::string& craned_id, const google::protobuf::Timestamp& node_time,
    const char* source, bool always_warn_if_skewed) {
  const int64_t ctld_now_sec = absl::ToUnixSeconds(absl::Now());
  const int64_t node_sec = node_time.seconds();
  const auto obs = m_clock_skew_tracker_.Observe(
      craned_id, node_sec, ctld_now_sec, always_warn_if_skewed);
  if (obs.event == util::accounting::ClockSkewEvent::kWarn) {
    CRANE_WARN(
        "Clock skew detected on node {} during {}: skew={:+}s "
        "(node_time={}, ctld_time={}, threshold={}s); check NTP/chrony "
        "synchronization.",
        craned_id, source, obs.skew_sec, node_sec, ctld_now_sec,
        m_clock_skew_tracker_.WarnThresholdSec());
  } else if (obs.event == util::accounting::ClockSkewEvent::kResolved) {
    CRANE_INFO(
        "Clock skew on node {} resolved during {}: skew={:+}s (threshold={}s).",
        craned_id, source, obs.skew_sec,
        m_clock_skew_tracker_.WarnThresholdSec());
  }
}

grpc::Status CtldForInternalServiceImpl::StepStatusChange(
    grpc::ServerContext* context,
    const crane::grpc::StepStatusChangeRequest* request,
    crane::grpc::StepStatusChangeReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  auto lifecycle_lock = LockFutureNodeLifecycle(request->craned_id());
  auto authentication = AuthenticateCranedSession(context, request->craned_id(),
                                                  request->session_id());
  if (!authentication.ok()) return authentication;

  std::optional<crane::grpc::JobStatus> final_status;
  if (request->has_final_status()) final_status = request->final_status();
  std::optional<int64_t> monotonic_elapsed_ms;
  if (request->has_monotonic_elapsed_ms() &&
      request->monotonic_elapsed_ms() >= 0) {
    monotonic_elapsed_ms = request->monotonic_elapsed_ms();
  }
  // Prefer CraneCtld's own wall-clock domain when monotonic_elapsed_ms is
  // available or the reporting node has detected/plausible clock skew. For
  // synchronized legacy nodes that omit monotonic_elapsed_ms, preserve the
  // event timestamp so retried deliveries do not inflate end_time.
  const auto ctld_now = google::protobuf::util::TimeUtil::GetCurrentTime();
  google::protobuf::Timestamp effective_ts = ctld_now;
  if (!monotonic_elapsed_ms.has_value() && request->has_timestamp() &&
      request->timestamp().seconds() > 0 &&
      !m_clock_skew_tracker_.IsSkewed(request->craned_id()) &&
      request->timestamp().seconds() <=
          ctld_now.seconds() +
              util::accounting::kNodeClockSkewWarnThresholdSec) {
    effective_ts = request->timestamp();
  }
  g_job_scheduler->StepStatusChangeAsync(
      request->job_id(), request->step_id(), request->craned_id(),
      request->new_status(), request->exit_code(), request->reason(),
      effective_ts, final_status, request->mpi_failure(),
      /*clamp_to_expected_end=*/false, request->node_launch_fault(),
      request->node_drain_reason(), monotonic_elapsed_ms);
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status CtldForInternalServiceImpl::CranedTriggerReverseConn(
    grpc::ServerContext* context,
    const crane::grpc::CranedTriggerReverseConnRequest* request,
    google::protobuf::Empty* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld Server is not ready"};
  if (!request->has_token())
    return {grpc::StatusCode::INVALID_ARGUMENT, "Missing craned token"};

  auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
  CranedId craned_id = request->craned_id();
  if (request->has_candidate()) {
    auto authentication =
        AuthenticateFutureNode(context, request->candidate().hostname());
    if (!authentication.ok()) return authentication;
    // A craned whose node was reset or deleted while it kept running must not
    // come back as another node behind the administrator's back.
    if (const auto& candidate = request->candidate();
        !candidate.mapped_node().empty()) {
      auto node = g_meta_container->GetCranedMetaPtr(candidate.mapped_node());
      if (!node || !node->future_mapped ||
          node->static_meta.node_hostname != candidate.hostname())
        return {grpc::StatusCode::PERMISSION_DENIED,
                "The FUTURE node mapping of this machine was revoked"};
    }
    auto mapping = g_meta_container->MatchFutureNode(
        request->candidate(), PeerIpFromContext(context));
    if (!mapping)
      return {grpc::StatusCode::FAILED_PRECONDITION, mapping.error()};
    craned_id = std::move(mapping.value());
  } else {
    auto node = g_meta_container->GetCranedMetaPtr(craned_id);
    if (!node || node->static_meta.flags[NodeFlags::Future])
      return {grpc::StatusCode::FAILED_PRECONDITION,
              "FUTURE nodes must provide a machine candidate"};
  }

  CRANE_TRACE("Craned {} requires Ctld to connect.", craned_id);
  if (!g_craned_keeper->PutNodeIntoUnavailSet(craned_id, request->token()))
    return {grpc::StatusCode::UNAVAILABLE,
            "Failed to establish craned session"};
  return grpc::Status::OK;
}

grpc::Status CtldForInternalServiceImpl::CranedRegister(
    grpc::ServerContext* context,
    const crane::grpc::CranedRegisterRequest* request,
    crane::grpc::CranedRegisterReply* response) {
  auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
  auto authentication = AuthenticateCranedSession(context, request->craned_id(),
                                                  request->session_id(), false);
  if (!authentication.ok()) return authentication;

  if (!g_meta_container->CheckCranedAllowed(request->craned_id())) {
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (g_meta_container->CheckCranedOnline(request->craned_id())) {
    CRANE_WARN("Reject register request from already online node {}",
               request->craned_id());
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (!g_config.IgnoreConfigInconsistency &&
      (request->remote_meta().config_crc() != g_config.ConfigCrcVal)) {
    CRANE_ERROR(
        "CranedNode #{} appears to have a diffrent config.yaml than the "
        "CraneCtld.",
        request->craned_id());
  }

  auto stub = g_craned_keeper->GetCranedStub(request->craned_id());
  if (stub == nullptr) {
    CRANE_WARN("Craned {} to be ready is not connected.", request->craned_id());
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (!stub->CheckToken(request->token())) {
    CRANE_WARN("Reject register request from node {} with invalid token.",
               request->craned_id());
    response->set_ok(false);
    return grpc::Status::OK;
  }

  std::unordered_map<job_id_t, std::set<step_id_t>> orphaned_steps;

  // Some job or step lost, terminate them with orphaned status
  if (!request->remote_meta().lost_jobs().empty()) {
    CRANE_INFO("Craned {} lost job allocation:[{}].", request->craned_id(),
               absl::StrJoin(request->remote_meta().lost_jobs(), ","));
    for (const auto& job_id : request->remote_meta().lost_jobs()) {
      orphaned_steps[job_id].emplace(kDaemonStepId);
    }
  }

  if (!request->remote_meta().lost_steps().empty()) {
    for (const auto& [job_id, steps] : request->remote_meta().lost_steps()) {
      orphaned_steps[job_id].insert(steps.steps().begin(), steps.steps().end());
    }
  }
  CRANE_INFO("Craned {} lost executing step: [{}]", request->craned_id(),
             util::JobStepsToString(orphaned_steps));
  if (!orphaned_steps.empty()) {
    auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
    // Terminate steps on other alive nodes (normal cancel flow)
    g_job_scheduler->TerminateStepsOnOtherNodes(orphaned_steps,
                                                request->craned_id());
    // For the crashed node: enqueue ordinary outer-status events in order.
    // CTLD status handling only reads JobStatusChangeArg::new_status.
    for (const auto& [job_id, steps] : orphaned_steps) {
      for (const auto step_id : steps | std::views::reverse) {
        g_job_scheduler->StepCompletingAndStatusChangeAsync(
            job_id, step_id, request->craned_id(),
            crane::grpc::JobStatus::Failed, ExitCode::EC_CRANED_DOWN,
            "Craned re-registered but step lost.", now);
      }
    }
  }

  stub->SetReady();
  if (request->has_node_time()) {
    CheckNodeClockSkew_(request->craned_id(), request->node_time(), "register",
                        /*always_warn_if_skewed=*/true);
  }
  auto cpu_numa_map =
      g_meta_container->CranedUp(request->craned_id(), request->remote_meta());
  g_job_scheduler->InitMissingJobAffinitiesAsync(request->craned_id(),
                                                 std::move(cpu_numa_map));
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status CtldForInternalServiceImpl::CranedPing(
    grpc::ServerContext* context, const crane::grpc::CranedPingRequest* request,
    crane::grpc::CranedPingReply* response) {
  auto lifecycle_lock = LockFutureNodeLifecycle(request->craned_id());
  auto authentication = AuthenticateCranedSession(context, request->craned_id(),
                                                  request->session_id());
  if (!authentication.ok()) return authentication;

  if (!g_meta_container->CheckCranedOnline(request->craned_id())) {
    CRANE_WARN("Reject ping from offline node {}", request->craned_id());
    response->set_ok(false);
    return grpc::Status::OK;
  }

  auto stub = g_craned_keeper->GetCranedStub(request->craned_id());
  if (stub == nullptr) {
    CRANE_WARN("Ping from Craned {}, which is not connected.",
               request->craned_id());
    response->set_ok(false);
    return grpc::Status::OK;
  }
  stub->UpdateLastActiveTime();
  if (request->has_node_time()) {
    CheckNodeClockSkew_(request->craned_id(), request->node_time(), "ping",
                        /*always_warn_if_skewed=*/false);
  }
  g_meta_container->UpdateNodeTelemetry(*request);
  response->set_ok(true);

  return grpc::Status::OK;
}

grpc::Status CtldForInternalServiceImpl::UpdateNodeDrainState(
    grpc::ServerContext* context,
    const crane::grpc::UpdateNodeDrainStateRequest* request,
    crane::grpc::UpdateNodeDrainStateReply* response) {
  auto lifecycle_lock = LockFutureNodeLifecycle(request->craned_id());
  auto authentication = AuthenticateCranedSession(context, request->craned_id(),
                                                  request->session_id());
  if (!authentication.ok()) return authentication;

  bool result = g_meta_container->UpdateNodeDrainState(
      request->craned_id(), request->drain(), request->reason());

  response->set_ok(result);

  return grpc::Status::OK;
}

grpc::Status CtldForInternalServiceImpl::QueryCranedInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryCranedInfoRequest* request,
    crane::grpc::QueryCranedInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  if (request->craned_name().empty()) {
    *response = g_meta_container->QueryAllCranedInfo();
  } else {
    *response = g_meta_container->QueryCranedInfo(request->craned_name());
  }

  return grpc::Status::OK;
}

grpc::Status CtldForInternalServiceImpl::CforedStream(
    grpc::ServerContext* context,
    grpc::ServerReaderWriter<crane::grpc::StreamCtldReply,
                             crane::grpc::StreamCforedRequest>* stream) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  using crane::grpc::InteractiveJobType;
  using crane::grpc::StreamCforedRequest;
  using crane::grpc::StreamCtldReply;
  using grpc::Status;

  enum class StreamState {
    kWaitRegReq = 0,
    kWaitMsg,
    kCleanData,
    kWaitReConnect,
  };

  bool ok;

  StreamCforedRequest cfored_request;
  auto stream_writer = std::make_shared<CforedStreamWriter>(stream);
  std::string cfored_name;
  std::weak_ptr<StreamWriterProxy> proxy_weak_ptr;

  CRANE_TRACE("CforedStream from {} created.", context->peer());

  StreamState state = StreamState::kWaitRegReq;
  while (true) {
    switch (state) {
    case StreamState::kWaitRegReq:
      ok = stream->Read(&cfored_request);
      if (ok) {
        if (cfored_request.type() != StreamCforedRequest::CFORED_REGISTRATION) {
          CRANE_ERROR("Expect type CFORED_REGISTRATION from peer {}.",
                      context->peer());
          return Status::CANCELLED;
        }

        cfored_name = cfored_request.payload_cfored_reg().cfored_name();

        auto proxy = m_ctld_server_->GetStreamProxy(cfored_name);
        proxy_weak_ptr = proxy;

        CRANE_INFO("Cfored {} registered.", cfored_name);

        ok = stream_writer->WriteCforedRegistrationAck({});
        if (ok) {
          // Registration must precede replay: cfored can now drain queued
          // completion requests while we send recovered cancellations.
          proxy->SetWriter(stream_writer);
          state = StreamState::kWaitMsg;
        } else {
          CRANE_ERROR(
              "Failed to send msg to cfored {}. Connection is broken. "
              "Waiting for reconnection...",
              cfored_name);
          state = StreamState::kWaitReConnect;
        }

      } else {
        state = StreamState::kWaitReConnect;
      }

      break;

    case StreamState::kWaitMsg: {
      ok = stream->Read(&cfored_request);
      if (ok) {
        switch (cfored_request.type()) {
        case StreamCforedRequest::JOB_REQUEST: {
          auto const& payload = cfored_request.payload_job_req();
          auto job = std::make_unique<JobInCtld>();
          job->SetFieldsByJobToCtld(payload.job());

          CRANE_TRACE("[Job #{}] Recv JOB_REQUEST.", job->JobId());

          auto meta = m_ctld_server_->MakeInteractiveMeta(cfored_name);
          meta.interactive_type =
              payload.job().interactive_meta().interactive_type();
          job->meta = std::move(meta);

          std::expected<std::pair<job_id_t, step_id_t>, std::string> result;

          if (auto check = JobScheduler::PreJobSubmitCheck(job.get()); !check) {
            result = std::unexpected(check.error());
          }

          if (result) {
            auto lua_result = g_job_scheduler->JobSubmitLuaCheck(job.get());
            if (lua_result) {
              auto rich_err = lua_result.value().get();
              if (rich_err.code() != CraneErrCode::SUCCESS) {
                if (rich_err.description().empty()) {
                  result = std::unexpected(CraneErrStr(rich_err.code()));
                } else {
                  result = std::unexpected(rich_err.description());
                }
              }
            }
          }

          if (result) {
            auto submit_result =
                g_job_scheduler->SubmitJobToScheduler(std::move(job));
            if (submit_result.has_value()) {
              CraneExpected<job_id_t> job_result = submit_result.value().get();
              if (job_result.has_value()) {
                result =
                    std::expected<std::pair<job_id_t, step_id_t>, std::string>{
                        std::pair(job_result.value(), kPrimaryStepId)};
              } else {
                result = std::unexpected(CraneErrStr(job_result.error()));
              }
            } else {
              result = std::unexpected(submit_result.error().description());
            }
          }

          // Track in map before Write so kCleanData can always find
          // and terminate the task even if the Write fails.
          if (result.has_value()) {
            auto [job_id, step_id] = result.value();
            m_ctld_server_->m_mtx_.Lock();
            m_ctld_server_->m_cfored_running_jobs_[cfored_name][job_id].insert(
                step_id);
            m_ctld_server_->m_mtx_.Unlock();
          }

          ok = stream_writer->WriteJobIdReply(payload.pid(), result);

          if (!ok) {
            CRANE_ERROR(
                "Failed to send msg to cfored {}. Connection is broken. "
                "Waiting for reconnection...",
                cfored_name);
            state = StreamState::kWaitReConnect;
          }
        } break;
        case StreamCforedRequest::STEP_REQUEST: {
          auto const& payload = cfored_request.payload_step_req();
          auto step = std::make_unique<CommonStepInCtld>();
          job_id_t job_id = payload.step().job_id();
          step->SetFieldsByStepToCtld(payload.step());

          auto meta = m_ctld_server_->MakeInteractiveMeta(cfored_name);
          meta.interactive_type =
              payload.step().interactive_meta().interactive_type();
          step->ia_meta = std::move(meta);

          std::expected<std::pair<job_id_t, step_id_t>, std::string> result;

          if (auto check = JobScheduler::PreStepSubmitCheck(step.get());
              !check) {
            result = std::unexpected(check.error());
          }

          if (result) {
            auto submit_result =
                g_job_scheduler->SubmitStepAsync(std::move(step));
            auto submit_expt = submit_result.get();
            if (submit_expt.has_value()) {
              step_id_t step_id = submit_expt.value();
              result =
                  std::expected<std::pair<job_id_t, step_id_t>, std::string>{
                      std::pair(job_id, step_id)};
            } else {
              result = std::unexpected(CraneErrStr(submit_expt.error()));
            }
          }

          // Track in map before Write so kCleanData can always find
          // and terminate the step even if the Write fails.
          if (result.has_value()) {
            auto [job_id, step_id] = result.value();
            m_ctld_server_->m_mtx_.Lock();
            m_ctld_server_->m_cfored_running_jobs_[cfored_name][job_id].insert(
                step_id);
            m_ctld_server_->m_mtx_.Unlock();
          }

          ok = stream_writer->WriteJobIdReply(payload.pid(), result);

          if (!ok) {
            CRANE_ERROR(
                "Failed to send msg to cfored {}. Connection is broken. "
                "Waiting for reconnection...",
                cfored_name);
            state = StreamState::kWaitReConnect;
          }
        } break;

        case StreamCforedRequest::STEP_META_REQUEST: {
          auto const& payload = cfored_request.payload_step_meta_req();
          CRANE_TRACE("[Step #{}.{}] Recv STEP_META_REQUEST", payload.job_id(),
                      payload.step_id());
          std::string failure_reason;
          /* Use step_ok to avoid shadowing the outer bool ok used for
           * stream-write results throughout the rest of this function. */
          bool step_ok = true;
          crane::grpc::StepToCtld step;
          std::unordered_map<CranedId, std::set<task_id_t>> task_map;
          if (!g_job_scheduler->QueryStepAndNodeRegex(
                  payload.job_id(), payload.step_id(), &step, &task_map)) {
            step_ok = false;
            failure_reason = "Step not found";
          } else {
            if (payload.uid() != step.uid() &&
                !g_account_manager->CheckUidIsAdmin(payload.uid())) {
              step_ok = false;
              failure_reason = "permission denied";
            } else if (step.type() != crane::grpc::JobType::Interactive ||
                       !step.has_interactive_meta() ||
                       step.interactive_meta().interactive_type() !=
                           crane::grpc::InteractiveJobType::Crun) {
              step_ok = false;
              failure_reason = "cattach only supports crun steps";
            } else if (step.interactive_meta().cfored_name() != cfored_name) {
              step_ok = false;
              failure_reason =
                  "cattach must run on the same node where the crun step was "
                  "started";
            }
          }
          if (!stream_writer->WriteStepMetaReply(step_ok, failure_reason, step,
                                                 payload.cattach_pid(),
                                                 task_map)) {
            CRANE_ERROR(
                "Failed to send STEP_META_REPLY to cfored {}. "
                "Connection is broken.",
                cfored_name);
            state = StreamState::kWaitReConnect;
          }
        } break;

        case StreamCforedRequest::JOB_COMPLETION_REQUEST: {
          auto const& payload = cfored_request.payload_job_complete_req();
          CRANE_TRACE("[Step #{}.{}] Recv StepCompletionReq.", payload.job_id(),
                      payload.step_id());
          // Just send ack if step not found (finished step triggered a cancel
          // req to cfored and a completion req from frontend) to kick cfored
          // statemachine. If found, will send ack when process status change.
          auto termination = g_job_scheduler->TerminatePendingOrRunningIaStep(
              payload.job_id(), payload.step_id());
          // Do not acknowledge an intent that could not be persisted. Closing
          // this stream lets cfored retry its unacknowledged completion.
          if (termination == CraneErrCode::ERR_SYSTEM_ERR) {
            state = StreamState::kWaitReConnect;
            break;
          }
          auto proxy = proxy_weak_ptr.lock();
          if (proxy)
            proxy->AcknowledgeCancel(payload.job_id(), payload.step_id());
          if (termination != CraneErrCode::SUCCESS) {
            if (proxy) proxy->Complete(payload.job_id(), payload.step_id());
          } else {
            CRANE_TRACE(
                "[Step #{}.{}] Termination succeeded. "
                "Leave JobCompletionAck to JobStatusChange.",
                payload.job_id(), payload.step_id());
          }
        } break;

        case StreamCforedRequest::CFORED_GRACEFUL_EXIT: {
          stream_writer->WriteCforedGracefulExitAck();
          stream_writer->Invalidate();
          state = StreamState::kCleanData;
        } break;

        default:
          CRANE_ERROR("Not expected cfored request type: {}",
                      StreamCforedRequest_CforedRequestType_Name(
                          cfored_request.type()));
          return Status::CANCELLED;
        }
      } else {
        state = StreamState::kWaitReConnect;
      }
    } break;

    case StreamState::kWaitReConnect: {
      CRANE_INFO(
          "Cfored {} unexpectedly disconnected. "
          "Waiting for it to reconnect.",
          cfored_name);
      stream_writer->Invalidate();
      return Status::OK;
    }
    case StreamState::kCleanData: {
      CRANE_INFO("Cfored {} disconnected. Cleaning its data...", cfored_name);
      stream_writer->Invalidate();
      m_ctld_server_->m_mtx_.Lock();

      auto running_steps = m_ctld_server_->m_cfored_running_jobs_[cfored_name] |
                           std::ranges::to<std::unordered_map>();
      m_ctld_server_->m_cfored_running_jobs_.erase(cfored_name);
      m_ctld_server_->m_mtx_.Unlock();

      g_job_scheduler->TerminateRunningStep(
          running_steps, crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT);

      m_ctld_server_->m_stream_proxy_mtx_.Lock();
      m_ctld_server_->m_cfored_stream_proxy_map_.erase(cfored_name);
      m_ctld_server_->m_stream_proxy_mtx_.Unlock();

      return Status::OK;
    }
    }
  }
}

grpc::Status CtldForInternalServiceImpl::BroadcastMpiEndpoint(
    grpc::ServerContext* context,
    const crane::grpc::mpi::BroadcastMpiEndpointRequest* request,
    crane::grpc::mpi::BroadcastMpiEndpointReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld server is not ready"};
  auto lifecycle_lock =
      LockFutureNodeLifecycle(request->endpoint().craned_id());
  auto authentication = AuthenticateCranedSession(
      context, request->endpoint().craned_id(), request->session_id());
  if (!authentication.ok()) return authentication;
  std::expected<std::optional<crane::grpc::mpi::ReceiveMpiEndpointsRequest>,
                std::string>
      result = std::unexpected("expired MPI rendezvous");
  auto& endpoints = g_job_scheduler->GetMpiEndpointsMap();
  endpoints.modify_if(
      {request->job_id(), request->step_id()},
      [&](auto& entry) { result = entry.second.Accept(*request); });
  if (!result) return {grpc::StatusCode::FAILED_PRECONDITION, result.error()};
  if (*result) {
    // Build one immutable snapshot; fanout holds no scheduler/map lock.
    auto snapshot =
        std::make_shared<const crane::grpc::mpi::ReceiveMpiEndpointsRequest>(
            std::move(**result));
    for (const auto& endpoint : snapshot->endpoints()) {
      g_thread_pool->detach_task([snapshot, node = endpoint.craned_id()] {
        auto stub = g_craned_keeper->GetCranedStub(node);
        if (!stub ||
            stub->ReceiveMpiEndpoints(*snapshot) != CraneErrCode::SUCCESS)
          CRANE_ERROR("[Step #{}.{}] Failed to deliver MPI endpoints to {}",
                      snapshot->job_id(), snapshot->step_id(), node);
      });
    }
  }
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::SubmitBatchJob(
    grpc::ServerContext* context,
    const crane::grpc::SubmitBatchJobRequest* request,
    crane::grpc::SubmitBatchJobReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  CRANE_TRACE_SCOPE_NAMED(submit_span, "submit/request");
  submit_span.SetAttribute("crane.dimension", "submit");
  submit_span.SetAttribute("uid", static_cast<int64_t>(request->job().uid()));
  submit_span.SetAttribute("partition",
                           std::string(request->job().partition_name()));
  submit_span.SetAttribute(
      "queue_depth", static_cast<int64_t>(g_job_scheduler->PendingQueueSize()));

  {
    CRANE_TRACE_CHILD_NAMED(auth_span, submit_span, "submit/auth");
    if (auto msg = CheckCertAndUIDAllowed_(context, request->job().uid());
        msg) {
      auth_span.SetStatus(crane::StatusCode::kError, msg.value());
      submit_span.SetStatus(crane::StatusCode::kError, "auth_failed");
      return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
    }
  }

  // Check job type
  if (request->job().type() == crane::grpc::JobType::Container &&
      !g_config.Container.Enabled) {
    submit_span.SetStatus(crane::StatusCode::kError, "cri_disabled");
    response->set_ok(false);
    response->set_code(CraneErrCode::ERR_CRI_DISABLED);
    return grpc::Status::OK;
  }

  auto job = std::make_unique<JobInCtld>();
  job->SetFieldsByJobToCtld(request->job());

  // Generate submit_id from the trace context (reuse trace_id)
  std::string submit_tp = crane::SerializeTraceParent(submit_span.GetContext());
  std::string submit_id = submit_tp.size() >= 35 ? submit_tp.substr(3, 32) : "";
  job->SetSubmitId(submit_id);
  job->SetSubmitTraceparent(submit_tp);
  submit_span.SetAttribute("crane.submit_id", submit_id);

  {
    CRANE_TRACE_CHILD_NAMED(lua_span, submit_span, "submit/lua_check");
    auto lua_result = g_job_scheduler->JobSubmitLuaCheck(job.get());
    if (lua_result) {
      auto rich_err = lua_result.value().get();
      if (rich_err.code() != CraneErrCode::SUCCESS) {
        lua_span.SetStatus(crane::StatusCode::kError, "lua_rejected");
        submit_span.SetStatus(crane::StatusCode::kError, "lua_rejected");
        response->set_ok(false);
        response->set_code(rich_err.code());
        response->set_reason(rich_err.description());
        return grpc::Status::OK;
      }
    }
  }

  {
    CRANE_TRACE_CHILD_NAMED(enqueue_span, submit_span, "submit/enqueue");
    auto result = g_job_scheduler->SubmitJobToScheduler(std::move(job));
    if (result.has_value()) {
      CraneExpected<job_id_t> job_result = result.value().get();
      if (job_result.has_value()) {
        enqueue_span.SetAttribute("job_id", job_result.value());
        submit_span.SetAttribute("job_id", job_result.value());
        response->set_ok(true);
        response->set_job_id(job_result.value());
      } else {
        enqueue_span.SetStatus(crane::StatusCode::kError, "enqueue_failed");
        submit_span.SetStatus(crane::StatusCode::kError, "enqueue_failed");
        response->set_ok(false);
        response->set_code(job_result.error());
      }
    } else {
      enqueue_span.SetStatus(crane::StatusCode::kError, "validation_failed");
      submit_span.SetStatus(crane::StatusCode::kError, "validation_failed");
      response->set_ok(false);
      response->set_code(result.error().code());
      response->set_reason(result.error().description());
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::SubmitContainerStep(
    grpc::ServerContext* context,
    const crane::grpc::SubmitContainerStepRequest* request,
    crane::grpc::SubmitContainerStepReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->step().uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  // For convenience of the CLI.
  response->set_job_id(request->step().job_id());

  // Only container steps are accepted here.
  if (request->step().type() != crane::grpc::JobType::Container) {
    response->set_ok(false);
    response->set_code(CraneErrCode::ERR_INVALID_PARAM);
    return grpc::Status::OK;
  }

  if (!request->step().has_container_meta()) {
    response->set_ok(false);
    response->set_code(CraneErrCode::ERR_INVALID_PARAM);
    return grpc::Status::OK;
  }

  // Check container feature flag.
  if (!g_config.Container.Enabled) {
    response->set_ok(false);
    response->set_code(CraneErrCode::ERR_CRI_DISABLED);
    return grpc::Status::OK;
  }

  auto step = std::make_unique<CommonStepInCtld>();
  step->SetFieldsByStepToCtld(request->step());

  auto submit_future = g_job_scheduler->SubmitStepAsync(std::move(step));
  auto submit_result = submit_future.get();

  if (submit_result.has_value()) {
    response->set_ok(true);
    response->set_step_id(submit_result.value());
  } else {
    response->set_ok(false);
    response->set_code(submit_result.error());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::SubmitBatchJobs(
    grpc::ServerContext* context,
    const crane::grpc::SubmitBatchJobsRequest* request,
    crane::grpc::SubmitBatchJobsReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  CRANE_TRACE_SCOPE_NAMED(submit_span, "submit/batch_request");
  auto add_failure = [&](CraneErrCode code, const std::string& reason = "") {
    response->add_job_id_list(0);
    response->add_code_list(code);
    response->add_reason_list(reason);
  };
  submit_span.SetAttribute("crane.dimension", "submit");
  submit_span.SetAttribute("count", static_cast<int64_t>(request->count()));
  submit_span.SetAttribute("uid", static_cast<int64_t>(request->job().uid()));

  {
    CRANE_TRACE_CHILD_NAMED(auth_span, submit_span, "submit/auth");
    if (auto msg = CheckCertAndUIDAllowed_(context, request->job().uid());
        msg) {
      auth_span.SetStatus(crane::StatusCode::kError, msg.value());
      submit_span.SetStatus(crane::StatusCode::kError, "auth_failed");
      return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
    }
  }

  // Check job type
  if (request->job().type() == crane::grpc::JobType::Container &&
      !g_config.Container.Enabled) {
    submit_span.SetStatus(crane::StatusCode::kError, "cri_disabled");
    add_failure(CraneErrCode::ERR_CRI_DISABLED);
    return grpc::Status::OK;
  }

  // Generate shared submit_id for all jobs in the batch
  std::string submit_tp = crane::SerializeTraceParent(submit_span.GetContext());
  std::string submit_id = submit_tp.size() >= 35 ? submit_tp.substr(3, 32) : "";
  submit_span.SetAttribute("crane.submit_id", submit_id);

  std::vector<CraneExpectedRich<std::future<CraneExpected<job_id_t>>>> results;

  uint32_t job_count = request->count();
  const auto& job_to_ctld = request->job();

  const bool has_array_spec = job_to_ctld.has_array_spec();

  if (has_array_spec && job_count != 1) {
    add_failure(CraneErrCode::ERR_INVALID_PARAM);
    return grpc::Status::OK;
  }

  if (has_array_spec) {
    // Array job: submit ONE parent job. Expansion into individual tasks
    // happens at scheduling time in ScheduleThread_.
    // Array parameter legality is checked in JobScheduler::CheckJobValidity.
    auto parent_job = std::make_unique<JobInCtld>();
    // Do NOT set array_task_id here - the parent represents the whole array.
    parent_job->SetFieldsByJobToCtld(job_to_ctld);
    parent_job->SetSubmitId(submit_id);
    parent_job->SetSubmitTraceparent(submit_tp);

    auto result = g_job_scheduler->SubmitJobToScheduler(std::move(parent_job));
    if (result.has_value()) {
      CraneExpected<job_id_t> job_result = result.value().get();
      if (job_result.has_value()) {
        response->mutable_job_id_list()->Add(job_result.value());
      } else {
        add_failure(job_result.error());
      }
    } else {
      add_failure(result.error().code(), result.error().description());
    }
  } else {
    // Non-array jobs: submit individually (repeat count).
    results.reserve(job_count);
    for (uint32_t i = 0; i < job_count; i++) {
      auto job = std::make_unique<JobInCtld>();
      job->SetFieldsByJobToCtld(job_to_ctld);
      job->SetSubmitId(submit_id);
      job->SetSubmitTraceparent(submit_tp);

      auto result = g_job_scheduler->SubmitJobToScheduler(std::move(job));
      results.emplace_back(std::move(result));
    }

    for (auto& res : results) {
      if (res.has_value()) {
        CraneExpected<job_id_t> job_result = res.value().get();
        if (job_result.has_value()) {
          response->mutable_job_id_list()->Add(job_result.value());
        } else {
          add_failure(job_result.error());
        }
      } else {
        add_failure(res.error().code(), res.error().description());
      }
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::CancelJob(
    grpc::ServerContext* context, const crane::grpc::CancelJobRequest* request,
    crane::grpc::CancelJobReply* response) {
  if (auto msg = CheckCertAndUIDAllowed_(context, request->operator_uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  *response = g_job_scheduler->CancelPendingOrRunningJob(*request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::RequeueJob(
    grpc::ServerContext* context, const crane::grpc::RequeueJobRequest* request,
    crane::grpc::RequeueJobReply* response) {
  if (auto msg = CheckCertAndUIDAllowed_(context, request->operator_uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  *response = g_job_scheduler->RequeueJob(*request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ResetNextJobId(
    grpc::ServerContext* context,
    const crane::grpc::ResetNextJobIdRequest* request,
    crane::grpc::ResetNextJobIdReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    response->set_ok(false);
    response->set_reason(res.error() == CraneErrCode::ERR_INVALID_USER
                             ? "User is not a user of Crane"
                             : "User has insufficient privilege");
    return grpc::Status::OK;
  }

  // Field value 0 means "don't change"; >0 means "reset to this value".
  // Lowering is intentionally not blocked so special maintenance remains
  // possible.
  job_id_t next_job_id = request->next_job_id();
  int64_t next_job_db_id = request->next_job_db_id();

  if (next_job_id == 0 && next_job_db_id == 0) {
    response->set_ok(false);
    response->set_reason(
        "At least one of next_job_id or next_job_db_id must be specified "
        "(>0)");
    return grpc::Status::OK;
  }

  if (g_embedded_db_client->ResetNextJobId(next_job_id, next_job_db_id)) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_reason("Failed to reset job ID counters in embedded DB");
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ResetNextStepDbId(
    grpc::ServerContext* context,
    const crane::grpc::ResetNextStepDbIdRequest* request,
    crane::grpc::ResetNextStepDbIdReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    response->set_ok(false);
    response->set_reason(res.error() == CraneErrCode::ERR_INVALID_USER
                             ? "User is not a user of Crane"
                             : "User has insufficient privilege");
    return grpc::Status::OK;
  }

  if (g_embedded_db_client->ResetNextStepDbId()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_reason("Failed to reset step ID counters in embedded DB");
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::PurgeJobHistory(
    grpc::ServerContext* context,
    const crane::grpc::PurgeJobHistoryRequest* request,
    crane::grpc::PurgeJobHistoryReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    response->set_ok(false);
    response->set_reason("User has insufficient privilege");
    return grpc::Status::OK;
  }

  if (g_embedded_db_client->PurgeAllJobHistory()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_reason("Failed to purge job history from embedded DB");
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryCranedInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryCranedInfoRequest* request,
    crane::grpc::QueryCranedInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  if (request->craned_name().empty()) {
    *response = g_meta_container->QueryAllCranedInfo();
  } else {
    *response = g_meta_container->QueryCranedInfo(
        ResolveCranedIdAlias(request->craned_name()));
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryPartitionInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryPartitionInfoRequest* request,
    crane::grpc::QueryPartitionInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  if (request->partition_name().empty()) {
    *response = g_meta_container->QueryAllPartitionInfo();
  } else {
    *response = g_meta_container->QueryPartitionInfo(request->partition_name());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryReservationInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryReservationInfoRequest* request,
    crane::grpc::QueryReservationInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res && res.error() != CraneErrCode::ERR_USER_NO_PRIVILEGE) {
    response->set_ok(false);
    response->set_reason(CraneErrStr(res.error()));
    return grpc::Status::OK;
  }

  if (request->reservation_name().empty()) {
    *response = g_meta_container->QueryAllResvInfo();
  } else {
    *response = g_meta_container->QueryResvInfo(request->reservation_name());
  }
  response->set_ok(true);

  return grpc::Status::OK;
}
grpc::Status CraneCtldServiceImpl::QueryLicensesInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryLicensesInfoRequest* request,
    crane::grpc::QueryLicensesInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  g_license_manager->GetLicensesInfo(request, response);
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyJob(
    grpc::ServerContext* context, const crane::grpc::ModifyJobRequest* request,
    crane::grpc::ModifyJobReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  using ModifyJobRequest = crane::grpc::ModifyJobRequest;

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  std::optional<uid_t> required_owner_uid;
  if (!res && res.error() == CraneErrCode::ERR_USER_NO_PRIVILEGE &&
      (request->attribute() == ModifyJobRequest::Hold ||
       request->attribute() == ModifyJobRequest::Dependency)) {
    required_owner_uid = request->uid();
  } else if (!res) {
    for (const auto& selector : request->job_ids()) {
      response->add_not_modified_jobs(selector.job_id());
      if (res.error() == CraneErrCode::ERR_INVALID_USER) {
        response->add_not_modified_reasons("User is not a user of Crane");
      } else if (res.error() == CraneErrCode::ERR_USER_NO_PRIVILEGE) {
        response->add_not_modified_reasons("User has insufficient privilege");
      }
    }
    return grpc::Status::OK;
  }

  std::vector<job_id_t> job_ids;
  g_job_scheduler->CollectJobIdsForModify(*request, response, &job_ids,
                                          required_owner_uid);

  CraneErrCode err;
  if (request->attribute() == ModifyJobRequest::TimeLimit) {
    std::optional<int64_t> time_limit_seconds =
        request->has_time_limit_seconds()
            ? std::optional<int64_t>(request->time_limit_seconds())
            : std::nullopt;
    for (auto job_id : job_ids) {
      auto result = g_job_scheduler->ChangeJobTimeConstraint(
          job_id, time_limit_seconds, std::nullopt);
      err = result.code();
      if (err == CraneErrCode::SUCCESS) {
        response->add_modified_jobs(job_id);
      } else if (!result.description().empty()) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Failed to change the time limit of Job#{}: {}.",
                        job_id, result.description()));
      } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(fmt::format(
            "Job #{} was not found in running or pending queue.", job_id));
      } else if (err == CraneErrCode::ERR_INVALID_PARAM) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons("Invalid time limit value.");
      } else {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Failed to change the time limit of Job#{}: {}.",
                        job_id, CraneErrStr(err)));
      }
    }
  } else if (request->attribute() == ModifyJobRequest::Priority) {
    for (auto job_id : job_ids) {
      err = g_job_scheduler->ChangeJobPriority(job_id,
                                               request->mandated_priority());
      if (err == CraneErrCode::SUCCESS) {
        response->add_modified_jobs(job_id);
      } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Job #{} was not found in pending queue.", job_id));
      } else {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Failed to change priority: {}.", CraneErrStr(err)));
      }
    }
  } else if (request->attribute() == ModifyJobRequest::Deadline) {
    std::optional<int64_t> deadline_time =
        request->has_deadline_time()
            ? std::optional<int64_t>(request->deadline_time().seconds())
            : std::nullopt;
    for (auto job_id : job_ids) {
      auto result = g_job_scheduler->ChangeJobTimeConstraint(
          job_id, std::nullopt, deadline_time);
      err = result.code();
      if (err == CraneErrCode::SUCCESS) {
        response->add_modified_jobs(job_id);
      } else if (!result.description().empty()) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Failed to change the deadline of Job#{}: {}.", job_id,
                        result.description()));
      } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(fmt::format(
            "Job #{} was not found in running or pending queue.", job_id));
      } else if (err == CraneErrCode::ERR_INVALID_PARAM) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons("Invalid deadline_time value.");
      } else {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Failed to change the deadline of Job#{}: {}.", job_id,
                        CraneErrStr(err)));
      }
    }
  } else if (request->attribute() == ModifyJobRequest::Hold) {
    int64_t secs = request->hold_seconds();
    std::vector<std::pair<job_id_t, std::future<CraneErrCode>>> results;
    results.reserve(job_ids.size());
    for (auto job_id : job_ids) {
      results.emplace_back(job_id, g_job_scheduler->HoldReleaseJobAsync(
                                       job_id, secs, res.has_value()));
    }
    for (auto& [job_id, res] : results) {
      err = res.get();
      if (err == CraneErrCode::SUCCESS) {
        response->add_modified_jobs(job_id);
      } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Job #{} was not found in pending queue.", job_id));
      } else {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Failed to hold/release job: {}.", CraneErrStr(err)));
      }
    }
  } else if (request->attribute() == ModifyJobRequest::Suspend) {
    std::vector<task_id_t> vec_ids(job_ids.begin(), job_ids.end());
    auto results = g_job_scheduler->SuspendRunningJobs(vec_ids);
    for (size_t i = 0; i < vec_ids.size(); i++) {
      if (results[i] == CraneErrCode::SUCCESS) {
        response->add_modified_jobs(vec_ids[i]);
      } else if (results[i] == CraneErrCode::ERR_NON_EXISTENT) {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{} does not exist.", vec_ids[i]));
      } else if (results[i] == CraneErrCode::ERR_INVALID_PARAM) {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{} is not in a suspendable state.", vec_ids[i]));
      } else {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{}: {}.", vec_ids[i], CraneErrStr(results[i])));
      }
    }
  } else if (request->attribute() == ModifyJobRequest::Resume) {
    std::vector<task_id_t> vec_ids(job_ids.begin(), job_ids.end());
    auto results = g_job_scheduler->ResumeSuspendedJobs(vec_ids);
    for (size_t i = 0; i < vec_ids.size(); i++) {
      err = results[i].code();
      if (err == CraneErrCode::SUCCESS) {
        response->add_modified_jobs(vec_ids[i]);
      } else if (!results[i].description().empty()) {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{}: {}.", vec_ids[i], results[i].description()));
      } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{} does not exist.", vec_ids[i]));
      } else if (err == CraneErrCode::ERR_INVALID_PARAM) {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{} is not suspended.", vec_ids[i]));
      } else {
        response->add_not_modified_jobs(vec_ids[i]);
        response->add_not_modified_reasons(
            fmt::format("Job #{}: {}.", vec_ids[i], CraneErrStr(err)));
      }
    }
  } else if (request->attribute() == ModifyJobRequest::Dependency) {
    if (!request->has_dependencies()) {
      for (auto job_id : job_ids) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons("Missing dependency value.");
      }
    } else {
      for (auto job_id : job_ids) {
        err = g_job_scheduler->ChangeJobDependency(job_id,
                                                   request->dependencies());
        if (err == CraneErrCode::SUCCESS) {
          response->add_modified_jobs(job_id);
        } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
          response->add_not_modified_jobs(job_id);
          response->add_not_modified_reasons(
              fmt::format("Job #{} was not found in pending queue.", job_id));
        } else if (err == CraneErrCode::ERR_MISSING_DEPENDENCY) {
          response->add_not_modified_jobs(job_id);
          response->add_not_modified_reasons(fmt::format(
              "Job #{}: dependency target job was not found in pending or "
              "running queue.",
              job_id));
        } else if (err == CraneErrCode::ERR_INVALID_PARAM) {
          response->add_not_modified_jobs(job_id);
          response->add_not_modified_reasons(
              fmt::format("Job #{}: invalid dependency or job state.", job_id));
        } else {
          response->add_not_modified_jobs(job_id);
          response->add_not_modified_reasons(fmt::format(
              "Failed to change dependency: {}.", CraneErrStr(err)));
        }
      }
    }
  } else {
    for (auto job_id : job_ids) {
      response->add_not_modified_jobs(job_id);
      response->add_not_modified_reasons("Invalid function.");
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyJobsExtraAttrs(
    grpc::ServerContext* context,
    const crane::grpc::ModifyJobsExtraAttrsRequest* request,
    crane::grpc::ModifyJobsExtraAttrsReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    for (const auto [job_id, _] : request->extra_attrs_list()) {
      response->add_not_modified_jobs(job_id);
      if (res.error() == CraneErrCode::ERR_INVALID_USER) {
        response->add_not_modified_reasons("User is not a user of Crane");
      } else if (res.error() == CraneErrCode::ERR_USER_NO_PRIVILEGE) {
        response->add_not_modified_reasons("User has insufficient privilege");
      }
    }
    return grpc::Status::OK;
  }

  CraneErrCode err;
  for (const auto [job_id, extra_attrs] : request->extra_attrs_list()) {
    err = g_job_scheduler->ChangeJobExtraAttrs(job_id, extra_attrs);
    if (err == CraneErrCode::SUCCESS) {
      response->add_modified_jobs(job_id);
    } else if (err == CraneErrCode::ERR_NON_EXISTENT) {
      response->add_not_modified_jobs(job_id);
      response->add_not_modified_reasons(
          fmt::format("Job #{} was not found in pd/r queue.", job_id));
    } else {
      response->add_not_modified_jobs(job_id);
      response->add_not_modified_reasons(
          fmt::format("Failed to change extra_attrs: {}.", CraneErrStr(err)));
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::CreateNodes(
    grpc::ServerContext* context,
    const crane::grpc::CreateNodesRequest* request,
    crane::grpc::CreateNodesReply* response) {
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld Server is not ready"};

  if (auto result = g_account_manager->CheckUidIsAdmin(request->uid());
      !result) {
    for (const auto& node : request->nodes()) {
      response->add_not_created_nodes(node.name());
      response->add_not_created_reasons(CraneErrStr(result.error()));
    }
    return grpc::Status::OK;
  }

  *response = g_meta_container->CreateNodes(*request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::DeleteNodes(
    grpc::ServerContext* context,
    const crane::grpc::DeleteNodesRequest* request,
    crane::grpc::DeleteNodesReply* response) {
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld Server is not ready"};

  if (auto result = g_account_manager->CheckUidIsAdmin(request->uid());
      !result) {
    for (const auto& name : request->node_names()) {
      response->add_not_deleted_nodes(name);
      response->add_not_deleted_reasons(CraneErrStr(result.error()));
    }
    return grpc::Status::OK;
  }

  // Like node updates, deletion accepts the NodeHostname of a mapped node.
  crane::grpc::DeleteNodesRequest normalized_request = *request;
  for (auto& name : *normalized_request.mutable_node_names())
    name = ResolveCranedIdAlias(name);
  *response = g_meta_container->DeleteNodes(normalized_request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyNode(
    grpc::ServerContext* context,
    const crane::grpc::ModifyCranedStateRequest* request,
    crane::grpc::ModifyCranedStateReply* response) {
  CRANE_TRACE("Received update state request: {}",
              crane::grpc::CranedControlState_Name(request->new_state()));
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  crane::grpc::ModifyCranedStateRequest normalized_request = *request;
  normalized_request.clear_craned_ids();
  std::list<CranedId> craned_ids(request->craned_ids().begin(),
                                 request->craned_ids().end());
  CanonicalizeCranedIdList(&craned_ids);
  for (const auto& craned_id : craned_ids)
    normalized_request.add_craned_ids(craned_id);
  request = &normalized_request;

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    for (auto crane_id : request->craned_ids()) {
      response->add_not_modified_nodes(crane_id);
      if (res.error() == CraneErrCode::ERR_INVALID_USER) {
        response->add_not_modified_reasons("User is not a user of Crane");
      } else if (res.error() == CraneErrCode::ERR_USER_NO_PRIVILEGE) {
        response->add_not_modified_reasons("User has insufficient privilege");
      }
    }
    return grpc::Status::OK;
  }

  if (request->new_state() == crane::grpc::CRANE_POWEROFF ||
      request->new_state() == crane::grpc::CRANE_SLEEP ||
      request->new_state() == crane::grpc::CRANE_WAKE ||
      request->new_state() == crane::grpc::CRANE_POWERON ||
      request->new_state() == crane::grpc::CRANE_UNREGISTER_POWER) {
    if (!g_config.Plugin.Enabled || g_plugin_client == nullptr) {
      for (const auto& crane_id : request->craned_ids()) {
        response->add_not_modified_nodes(crane_id);
        response->add_not_modified_reasons(
            "Plugin system not available for update state");
      }
      return grpc::Status::OK;
    }

    for (const auto& crane_id : request->craned_ids()) {
      if (request->new_state() == crane::grpc::CRANE_UNREGISTER_POWER) {
        g_plugin_client->UpdatePowerStateHookAsync(crane_id,
                                                   request->new_state());
        response->add_modified_nodes(crane_id);
        continue;
      }

      auto craned_meta = g_meta_container->GetCranedMetaPtr(crane_id);
      if (!craned_meta) {
        response->add_not_modified_nodes(crane_id);
        response->add_not_modified_reasons("Node not found");
        continue;
      }

      const auto requested_state = request->new_state();
      const auto current_state = craned_meta->power_state;

      if ((requested_state == crane::grpc::CranedControlState::CRANE_POWEROFF ||
           requested_state == crane::grpc::CranedControlState::CRANE_SLEEP) &&
          current_state == crane::grpc::CranedPowerState::CRANE_POWER_ACTIVE) {
        response->add_not_modified_nodes(crane_id);
        response->add_not_modified_reasons(
            "Node is running, can't sleep or poweroff");
        continue;
      }
      if ((requested_state == crane::grpc::CranedControlState::CRANE_WAKE ||
           requested_state == crane::grpc::CranedControlState::CRANE_POWERON) &&
          (current_state == crane::grpc::CranedPowerState::CRANE_POWER_IDLE ||
           current_state ==
               crane::grpc::CranedPowerState::CRANE_POWER_ACTIVE)) {
        response->add_not_modified_nodes(crane_id);
        response->add_not_modified_reasons(
            "Node is idle or running, don't need to wake up or poweron");
        continue;
      }

      CRANE_INFO("Updating state {} on node {}",
                 crane::grpc::CranedControlState_Name(request->new_state()),
                 crane_id);

      g_plugin_client->UpdatePowerStateHookAsync(crane_id,
                                                 request->new_state());
      response->add_modified_nodes(crane_id);
    }

    return grpc::Status::OK;
  }

  *response = g_meta_container->ChangeNodeState(*request);

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyPartitionAcl(
    grpc::ServerContext* context,
    const crane::grpc::ModifyPartitionAclRequest* request,
    crane::grpc::ModifyPartitionAclReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  CraneExpected<void> result;

  std::unordered_set<std::string> accounts;

  for (const auto& account_name : request->accounts()) {
    accounts.insert(account_name);
  }

  result = g_account_manager->CheckModifyPartitionAcl(
      request->uid(), request->partition(), accounts);

  if (!result) {
    response->set_ok(false);
    response->set_code(result.error());
    return grpc::Status::OK;
  }

  result = g_meta_container->ModifyPartitionAcl(
      request->partition(), request->is_allowed_list(), std::move(accounts));

  if (!result) {
    response->set_ok(false);
    response->set_code(result.error());
  } else {
    response->set_ok(true);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ResetPartitionAcl(
    grpc::ServerContext* context,
    const crane::grpc::ResetPartitionAclRequest* request,
    crane::grpc::ResetPartitionAclReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto result = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!result) {
    response->set_ok(false);
    return grpc::Status::OK;
  }

  g_meta_container->ResetAllPartitionAcls(request->reload_from_config());
  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryTraceConfig(
    grpc::ServerContext* context,
    const crane::grpc::QueryTraceConfigRequest* request,
    crane::grpc::QueryTraceConfigReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto result = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!result) {
    response->set_ok(false);
    response->set_reason("permission denied");
    crane::FillRuntimeTraceConfigProto(response->mutable_config());
    return grpc::Status::OK;
  }

  response->set_ok(true);
  crane::FillRuntimeTraceConfigProto(response->mutable_config());
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::SetTraceConfig(
    grpc::ServerContext* context,
    const crane::grpc::SetTraceConfigRequest* request,
    crane::grpc::SetTraceConfigReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto result = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!result) {
    response->set_ok(false);
    response->set_reason("permission denied");
    crane::FillRuntimeTraceConfigProto(response->mutable_config());
    return grpc::Status::OK;
  }

  auto current_config = crane::GetRuntimeTraceConfig();
  bool enabled =
      request->has_enabled() ? request->enabled() : current_config.enabled;
  crane::TraceLevel runtime_level = current_config.runtime_level;
  if (request->has_level()) {
    if (!crane::TraceLevelFromString(request->level(), &runtime_level)) {
      response->set_ok(false);
      response->set_reason(fmt::format(
          "invalid trace level '{}', expected basic, detailed, or debug",
          request->level()));
      crane::FillRuntimeTraceConfigProto(response->mutable_config());
      return grpc::Status::OK;
    }
  }

  g_config.Tracing.Enabled = enabled;
  g_config.Tracing.Level = runtime_level;
  auto applied_config = crane::ApplyRuntimeTraceConfig(g_config.Tracing.Enabled,
                                                       g_config.Tracing.Level);
  if (applied_config.clamped) {
    CRANE_WARN(
        "Tracing runtime level {} exceeds compiled max level {}; effective "
        "level is {}.",
        crane::TraceLevelToString(applied_config.runtime_level),
        crane::TraceLevelToString(applied_config.compiled_max_level),
        crane::TraceLevelToString(applied_config.effective_level));
  }
  crane::FillRuntimeTraceConfigProto(response->mutable_config(),
                                     applied_config);

  const bool propagate =
      !request->has_propagate_to_craned() || request->propagate_to_craned();
  if (propagate && g_craned_keeper) {
    std::vector<CranedId> craned_ids;
    {
      auto nodes = g_meta_container->GetCranedMetaMapConstPtr();
      craned_ids.reserve(nodes->size());
      for (const auto& [craned_id, node] : *nodes)
        craned_ids.emplace_back(craned_id);
    }
    for (const auto& craned_id : craned_ids) {
      auto stub = g_craned_keeper->GetCranedStub(craned_id);
      if (!stub || stub->Invalid()) continue;
      auto err = stub->UpdateTraceConfig(response->config());
      if (err != CraneErrCode::SUCCESS)
        response->add_failed_craned_ids(craned_id);
    }
  }

  const bool all_ok = response->failed_craned_ids().empty();
  response->set_ok(all_ok);
  if (!all_ok) {
    response->set_reason(
        "trace config updated on ctld, but failed to update "
        "some craned nodes");
  }
  return grpc::Status::OK;
}

namespace {

// Copy known fields explicitly, including nested messages. New/unknown fields
// must not become public simply because they were added to a shared schema.
template <typename Time>
void CopyTime(const Time& source, Time* target) {
  target->set_seconds(source.seconds());
  target->set_nanos(source.nanos());
}

void CopyGres(const crane::grpc::GresMap& source,
              crane::grpc::GresMap* target) {
  auto* devices = target->mutable_name_gres_map();
  for (const auto& [name, count] : source.name_gres_map()) {
    auto& device = (*devices)[name];
    device.set_total(count.total());
    *device.mutable_specified() = count.specified();
  }
}

void CopyResource(const crane::grpc::ResourceView& source,
                  crane::grpc::ResourceView* target) {
  target->set_cpu_count(source.cpu_count());
  target->set_memory_bytes(source.memory_bytes());
  target->set_memory_sw_bytes(source.memory_sw_bytes());
  if (source.has_gres_map()) {
    CopyGres(source.gres_map(), target->mutable_gres_map());
  }
}

crane::grpc::StepInfo ProjectStep(const crane::grpc::StepInfo& source,
                                  bool details) {
  crane::grpc::StepInfo result;
  if (details) {
    result = source;
    if (result.has_container_meta() && result.container_meta().has_image())
      result.mutable_container_meta()->mutable_image()->clear_password();
    result.DiscardUnknownFields();
    result.set_query_visibility(crane::grpc::QUERY_VISIBILITY_DETAILS);
    return result;
  }

  result.set_type(source.type());
  // Preserve container identity without exposing any metadata.
  if (source.has_container_meta()) result.mutable_container_meta();
  result.set_step_type(source.step_type());
  if (source.has_cpus_per_task())
    result.set_cpus_per_task(source.cpus_per_task());
  result.set_job_id(source.job_id());
  result.set_step_id(source.step_id());
  result.set_name(source.name());
  result.set_uid(source.uid());
  *result.mutable_gid() = source.gid();
  if (source.has_time_limit())
    CopyTime(source.time_limit(), result.mutable_time_limit());
  if (source.has_start_time())
    CopyTime(source.start_time(), result.mutable_start_time());
  if (source.has_end_time())
    CopyTime(source.end_time(), result.mutable_end_time());
  if (source.has_submit_time())
    CopyTime(source.submit_time(), result.mutable_submit_time());
  if (source.has_elapsed_time())
    CopyTime(source.elapsed_time(), result.mutable_elapsed_time());
  if (source.has_deadline_time())
    CopyTime(source.deadline_time(), result.mutable_deadline_time());
  result.set_node_num(source.node_num());
  if (source.has_ntasks()) result.set_ntasks(source.ntasks());
  if (source.has_req_total_res_view())
    CopyResource(source.req_total_res_view(),
                 result.mutable_req_total_res_view());
  if (source.has_allocated_res_view())
    CopyResource(source.allocated_res_view(),
                 result.mutable_allocated_res_view());
  *result.mutable_req_nodes() = source.req_nodes();
  *result.mutable_exclude_nodes() = source.exclude_nodes();
  result.set_held(source.held());
  result.set_status(source.status());
  result.set_exit_code(source.exit_code());
  if (source.has_gres_per_node())
    CopyGres(source.gres_per_node(), result.mutable_gres_per_node());
  result.set_craned_list(source.craned_list());
  *result.mutable_execution_node() = source.execution_node();
  result.set_query_visibility(crane::grpc::QUERY_VISIBILITY_PUBLIC);
  return result;
}

void CopyQueuePaths(const crane::grpc::IoMeta& src, crane::grpc::IoMeta* dst) {
  dst->set_input_file_pattern(src.input_file_pattern());
  dst->set_output_file_pattern(src.output_file_pattern());
  dst->set_error_file_pattern(src.error_file_pattern());
}

// Creates a query view without changing scheduler or persisted data.
// Only pass a UID after authenticating the caller.
crane::grpc::JobInfo ProjectJobForQuery(
    const crane::grpc::JobInfo& source,
    std::optional<uint32_t> authenticated_uid, bool is_admin,
    bool public_queue = false) {
  const bool details = authenticated_uid.has_value() &&
                       (is_admin || *authenticated_uid == source.uid());
  crane::grpc::JobInfo result;
  if (details && !public_queue) {
    result = source;
    result.clear_step_info_list();
    result.DiscardUnknownFields();
  } else {
    result.set_type(source.type());
    result.set_job_id(source.job_id());
    result.set_name(source.name());
    result.set_partition(source.partition());
    result.set_uid(source.uid());
    result.set_gid(source.gid());
    result.set_username(source.username());
    result.set_account(source.account());
    result.set_qos(source.qos());
    result.set_reservation(source.reservation());
    result.set_wckey(source.wckey());
    if (source.has_time_limit())
      CopyTime(source.time_limit(), result.mutable_time_limit());
    if (source.has_start_time())
      CopyTime(source.start_time(), result.mutable_start_time());
    if (source.has_end_time())
      CopyTime(source.end_time(), result.mutable_end_time());
    if (source.has_submit_time())
      CopyTime(source.submit_time(), result.mutable_submit_time());
    if (source.has_elapsed_time())
      CopyTime(source.elapsed_time(), result.mutable_elapsed_time());
    if (source.has_deadline_time())
      CopyTime(source.deadline_time(), result.mutable_deadline_time());
    result.set_held(source.held());
    result.set_status(source.status());
    result.set_exit_code(source.exit_code());
    result.set_priority(source.priority());
    result.set_requeue_count(source.requeue_count());
    result.set_requeue_if_failed(source.requeue_if_failed());
    if (source.has_requeue_eligible())
      result.set_requeue_eligible(source.requeue_eligible());
    if (source.has_cpus_per_task())
      result.set_cpus_per_task(source.cpus_per_task());
    result.set_node_num(source.node_num());
    if (source.has_ntasks()) result.set_ntasks(source.ntasks());
    if (source.has_req_total_res_view())
      CopyResource(source.req_total_res_view(),
                   result.mutable_req_total_res_view());
    if (source.has_allocated_res_view())
      CopyResource(source.allocated_res_view(),
                   result.mutable_allocated_res_view());
    if (source.has_requested_licenses()) {
      auto* request = result.mutable_requested_licenses();
      request->set_any_of(source.requested_licenses().any_of());
      for (const auto& entry : source.requested_licenses().entries()) {
        auto* copy = request->add_entries();
        copy->set_key(entry.key());
        copy->set_count(entry.count());
      }
    }
    *result.mutable_req_nodes() = source.req_nodes();
    *result.mutable_exclude_nodes() = source.exclude_nodes();
    if (source.has_pending_reason())
      result.set_pending_reason(source.pending_reason());
    else if (source.has_craned_list())
      result.set_craned_list(source.craned_list());
    *result.mutable_execution_node() = source.execution_node();
    result.set_exclusive(source.exclusive());
    result.set_submit_hostname(source.submit_hostname());
    if (source.has_submitted_size()) {
      const auto& size = source.submitted_size();
      auto* submitted = result.mutable_submitted_size();
      submitted->set_max_nodes(size.max_nodes());
      submitted->set_tasks(size.tasks());
      submitted->set_tasks_per_node(size.tasks_per_node());
    }
    if (source.has_memory_per_cpu())
      result.set_memory_per_cpu(source.memory_per_cpu());
    if (source.has_gres_per_node())
      CopyGres(source.gres_per_node(), result.mutable_gres_per_node());
    if (source.has_max_step_wait_status())
      result.set_max_step_wait_status(source.max_step_wait_status());
    *result.mutable_licenses_count() = source.licenses_count();
    *result.mutable_scheduled_nodes() = source.scheduled_nodes();
    if (source.has_array_spec()) {
      const auto& spec = source.array_spec();
      auto* output = result.mutable_array_spec();
      output->set_start(spec.start());
      output->set_end(spec.end());
      if (spec.has_stride()) output->set_stride(spec.stride());
      if (spec.has_max_concurrent())
        output->set_max_concurrent(spec.max_concurrent());
    }
    if (source.has_array_task()) {
      result.mutable_array_task()->set_array_job_id(
          source.array_task().array_job_id());
      result.mutable_array_task()->set_task_id(source.array_task().task_id());
    }
    if (source.has_dependency_status()) {
      const auto& dependency = source.dependency_status();
      auto* output = result.mutable_dependency_status();
      output->set_is_or(dependency.is_or());
      for (const auto& condition : dependency.pending()) {
        auto* pending = output->add_pending();
        pending->set_job_id(condition.job_id());
        pending->set_type(condition.type());
        pending->set_delay_seconds(condition.delay_seconds());
      }
      if (dependency.has_ready_time())
        CopyTime(dependency.ready_time(), output->mutable_ready_time());
      else if (dependency.has_infinite_future())
        output->set_infinite_future(dependency.infinite_future());
      else if (dependency.has_infinite_past())
        output->set_infinite_past(dependency.infinite_past());
    }
  }

  if (public_queue) {
    result.set_cwd(source.cwd());
    result.set_cmd_line(source.cmd_line());
    if (source.has_script_path()) result.set_script_path(source.script_path());
    if (source.has_io_meta())
      CopyQueuePaths(source.io_meta(), result.mutable_io_meta());
    auto attrs = nlohmann::json::parse(source.extra_attr(), nullptr, false);
    if (attrs.is_object() && attrs.contains("comment") &&
        attrs["comment"].is_string())
      result.set_extra_attr(
          nlohmann::json{{"comment", attrs["comment"]}}.dump());
  }
  for (const auto& step : source.step_info_list()) {
    const bool step_details =
        details && (is_admin || *authenticated_uid == step.uid());
    auto* target = result.add_step_info_list();
    *target = ProjectStep(step, step_details && !public_queue);
    if (public_queue) {
      target->set_cwd(step.cwd());
      if (step.has_io_meta())
        CopyQueuePaths(step.io_meta(), target->mutable_io_meta());
    }
  }
  result.set_query_visibility(details && !public_queue
                                  ? crane::grpc::QUERY_VISIBILITY_DETAILS
                                  : crane::grpc::QUERY_VISIBILITY_PUBLIC);
  return result;
}

crane::grpc::QueryJobsInfoReply BuildJobQueryReply(
    std::unordered_map<job_id_t, crane::grpc::JobInfo> job_info_map,
    size_t num_limit, std::optional<uint32_t> authenticated_uid, bool is_admin,
    bool public_queue = false) {
  crane::grpc::QueryJobsInfoReply response;
  auto* jobs = response.mutable_job_info_list();
  jobs->Reserve(job_info_map.size());
  for (auto& [id, job] : job_info_map) *jobs->Add() = std::move(job);
  std::sort(jobs->begin(), jobs->end(), JobInfoDisplayOrder{});
  const bool has_more = jobs->size() > num_limit;
  response.set_has_more(has_more);
  if (has_more) jobs->DeleteSubrange(num_limit, jobs->size() - num_limit);
  for (auto& job : *jobs)
    job = ProjectJobForQuery(job, authenticated_uid, is_admin, public_queue);
  response.set_ok(true);
  return response;
}

// A node filter matches the logical NodeName itself and, if it is a
// NodeHostname, the node currently using it. Keeping the original name lets
// history recorded under a deleted NodeName stay queryable after the name is
// reused as another node's NodeHostname.
void AddCranedIdsOfAliases(
    google::protobuf::RepeatedPtrField<std::string>* nodes) {
  const int size = nodes->size();
  for (int i = 0; i < size; ++i) {
    auto craned_id = ResolveCranedIdAlias(nodes->Get(i));
    if (craned_id != nodes->Get(i)) nodes->Add(std::move(craned_id));
  }
}
}  // namespace

grpc::Status CraneCtldServiceImpl::QueryJobsInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryJobsInfoRequest* request,
    crane::grpc::QueryJobsInfoReply* response) {
  response->Clear();
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld Server is not ready"};
  if (!request->has_uid())
    return {grpc::StatusCode::INVALID_ARGUMENT, "Caller UID is required"};

  const bool public_queue = request->include_public_queue_details();
  if (public_queue && (request->mode() != crane::grpc::QUERY_JOBS_INFO_QUEUE ||
                       request->option_include_completed_jobs()))
    return {grpc::StatusCode::INVALID_ARGUMENT,
            "Public queue details require a live queue query"};
  if ((request->case_insensitive_names() || !request->filter_uids().empty() ||
       request->omit_steps()) &&
      (request->mode() != crane::grpc::QUERY_JOBS_INFO_QUEUE ||
       request->option_include_completed_jobs()))
    return {grpc::StatusCode::INVALID_ARGUMENT,
            "Live queue options require a live queue query"};
  std::optional<uint32_t> authenticated_uid;
  bool is_admin = false;
  // A non-TLS UID is only a claim, including an explicit claim to be root.
  if (g_config.ListenConf.TlsConfig.Enabled) {
    if (auto error = CheckCertAndUIDAllowed_(context, request->uid()); error)
      return {grpc::StatusCode::UNAUTHENTICATED, *error};
    if (!public_queue) {
      const auto admin = g_account_manager->CheckUidIsAdmin(request->uid());
      if (!admin && admin.error() != CraneErrCode::ERR_USER_NO_PRIVILEGE)
        return {grpc::StatusCode::PERMISSION_DENIED,
                "Unable to resolve query user permissions"};
      is_admin = admin.has_value();
    }
    authenticated_uid = request->uid();
  }

  const size_t num_limit = request->num_limit() == 0 ? kDefaultQueryJobNumLimit
                                                     : request->num_limit();
  const size_t probe_limit = num_limit == std::numeric_limits<size_t>::max()
                                 ? num_limit
                                 : num_limit + 1;

  auto normalized_request = *request;
  AddCranedIdsOfAliases(normalized_request.mutable_filter_nodename_list());
  request = &normalized_request;

  std::unordered_map<job_id_t, crane::grpc::JobInfo> job_info_map;
  g_job_scheduler->QueryJobsInRam(request, &job_info_map, probe_limit);

  const bool accounting_query =
      request->mode() == crane::grpc::QUERY_JOBS_INFO_ACCOUNTING;

  if (accounting_query || request->option_include_completed_jobs()) {
    // Hydrate steps for in-memory jobs before FetchJobRecords, since
    // FetchJobRecords only scans has_job_info=true documents and skips active
    // step-only placeholders.
    if (!g_db_client->FetchJobStepRecords(request, &job_info_map)) {
      CRANE_ERROR("Failed to call g_db_client->FetchJobStepRecords");
      return grpc::Status::OK;
    }
    if (accounting_query || job_info_map.size() < probe_limit) {
      // Over-fetch to offset live records removed during raw-job-ID
      // deduplication.
      size_t db_limit = probe_limit;
      if (job_info_map.size() <=
          std::numeric_limits<size_t>::max() - db_limit) {
        db_limit += job_info_map.size();
      } else {
        db_limit = std::numeric_limits<size_t>::max();
      }
      if (!g_db_client->FetchJobRecords(request, &job_info_map, db_limit)) {
        CRANE_ERROR("Failed to call g_db_client->FetchJobRecords");
        return grpc::Status::OK;
      }
    }
  }

  *response = BuildJobQueryReply(std::move(job_info_map), num_limit,
                                 authenticated_uid, is_admin, public_queue);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryJobStates(
    grpc::ServerContext* context,
    const crane::grpc::QueryJobStatesRequest* request,
    crane::grpc::QueryJobStatesReply* response) {
  response->Clear();
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  if (request->count_only() && !request->filter_job_ids().empty())
    return {grpc::StatusCode::INVALID_ARGUMENT,
            "Job IDs require a detailed state query"};
  for (const auto& selector : request->filter_job_ids())
    if (!selector.steps().empty())
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "Job states do not accept step IDs"};
  if (!request->count_only()) {
    if (!request->has_uid())
      return {grpc::StatusCode::INVALID_ARGUMENT, "Caller UID is required"};
    if (g_config.ListenConf.TlsConfig.Enabled) {
      if (auto error = CheckCertAndUIDAllowed_(context, request->uid()); error)
        return {grpc::StatusCode::UNAUTHENTICATED, *error};
    }
  }
  g_job_scheduler->QueryJobStates(request, response);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::AddAccount(
    grpc::ServerContext* context, const crane::grpc::AddAccountRequest* request,
    crane::grpc::AddAccountReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  Account account;
  const crane::grpc::AccountInfo* account_info = &request->account();

  account.name = account_info->name();
  account.parent_account = account_info->parent_account();
  account.description = account_info->description();
  account.default_qos = account_info->default_qos();
  for (const auto& p : account_info->allowed_partitions()) {
    account.allowed_partition.emplace_back(p);
  }
  for (const auto& qos : account_info->allowed_qos_list()) {
    account.allowed_qos_list.emplace_back(qos);
  }

  auto result = g_account_manager->AddAccount(request->uid(), account);
  if (result) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_code(result.error());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::AddUser(
    grpc::ServerContext* context, const crane::grpc::AddUserRequest* request,
    crane::grpc::AddUserReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  User user;
  const crane::grpc::UserInfo* user_info = &request->user();

  user.name = user_info->name();
  user.uid = user_info->uid();
  user.default_account = user_info->account();
  user.admin_level = User::AdminLevel(user_info->admin_level());
  for (const auto& acc : user_info->coordinator_accounts()) {
    user.coordinator_accounts.emplace_back(acc);
  }

  // For user adding operation, the front end allows user only to set
  // 'Allowed Partition'. 'Qos Lists' of the 'Allowed Partitions' can't be
  // set by user. It's inherited from the parent account.
  // However, we use UserInfo message defined in gRPC here. The `qos_list` field
  // for any `allowed_partition_qos_list` is empty as just mentioned. Only
  // `partition_name` field is set.
  // Moreover, if `allowed_partition_qos_list` is empty, both allowed partitions
  // and qos_list for allowed partitions are inherited from the parent.
  if (!user.default_account.empty()) {
    user.account_to_attrs_map[user.default_account];
    for (const auto& apq : user_info->allowed_partition_qos_list())
      user.account_to_attrs_map[user.default_account]
          .allowed_partition_qos_map[apq.partition_name()];
  }

  CraneExpected<void> result = g_account_manager->AddUser(request->uid(), user);
  if (result) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_code(result.error());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::AddQos(
    grpc::ServerContext* context, const crane::grpc::AddQosRequest* request,
    crane::grpc::AddQosReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  Qos qos;
  const crane::grpc::QosInfo* qos_info = &request->qos();

  qos.name = qos_info->name();
  qos.description = qos_info->description();
  qos.priority =
      qos_info->priority() == 0 ? kDefaultQosPriority : qos_info->priority();
  qos.max_jobs_per_user = qos_info->max_jobs_per_user();
  if (qos_info->max_cpus_per_user() < 0) {
    response->set_ok(false);
    response->set_code(CraneErrCode::ERR_INVALID_PARAM);
    return grpc::Status::OK;
  }
  qos.max_cpus_per_user = cpu_t(qos_info->max_cpus_per_user());
  qos.max_jobs_per_account = qos_info->max_jobs_per_account();
  qos.max_submit_jobs_per_user = qos_info->max_submit_jobs_per_user();
  qos.max_submit_jobs_per_account = qos_info->max_submit_jobs_per_account();

  qos.max_jobs = qos_info->max_jobs();
  qos.max_submit_jobs = qos_info->max_submit_jobs();
  for (const auto& tres : {qos_info->max_tres(), qos_info->max_tres_per_user(),
                           qos_info->max_tres_per_account()}) {
    if (!std::isfinite(tres.cpu_count()) || tres.cpu_count() < 0 ||
        std::signbit(tres.cpu_count())) {
      response->set_ok(false);
      response->set_code(CraneErrCode::ERR_INVALID_PARAM);
      return grpc::Status::OK;
    }
  }
  qos.max_tres = static_cast<ResourceView>(qos_info->max_tres());
  qos.max_tres_per_user =
      static_cast<ResourceView>(qos_info->max_tres_per_user());
  qos.max_tres_per_account =
      static_cast<ResourceView>(qos_info->max_tres_per_account());
  qos.flags.FromInt64(qos_info->flags());

  int64_t sec = qos_info->max_time_limit_per_job();
  if (!CheckIfTimeLimitSecIsValid(sec)) {
    response->set_ok(false);
    response->set_code(CraneErrCode::ERR_TIME_LIMIT);
    return grpc::Status::OK;
  }
  qos.max_time_limit_per_job = absl::Seconds(sec);

  qos.max_wall = absl::Seconds(qos_info->max_wall());

  qos.preempt.insert(qos_info->preempt().begin(), qos_info->preempt().end());
  qos.preempt_mode = qos_info->preempt_mode();

  auto result = g_account_manager->AddQos(request->uid(), qos);
  if (result) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_code(result.error());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::AddWckey(
    grpc::ServerContext* context, const crane::grpc::AddWckeyRequest* request,
    crane::grpc::AddWckeyReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  Wckey wckey;
  const crane::grpc::WckeyInfo& wckey_info = request->wckey();

  wckey.user_name = wckey_info.user_name();
  wckey.name = wckey_info.name();

  CraneExpected<void> result =
      g_account_manager->AddUserWckey(request->uid(), wckey);
  if (result) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_code(result.error());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyAccount(
    grpc::ServerContext* context,
    const crane::grpc::ModifyAccountRequest* request,
    crane::grpc::ModifyAccountReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::vector<crane::grpc::ModifyFieldOperation> operations(
      request->operations().begin(), request->operations().end());
  auto rich_error_list = g_account_manager->ModifyAccount(
      request->uid(), request->name(), request->partition(), operations,
      request->force());

  if (!rich_error_list.empty()) {
    for (const auto& rich_error : rich_error_list) {
      response->mutable_rich_error_list()->Add()->CopyFrom(rich_error.error());
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyUser(
    grpc::ServerContext* context, const crane::grpc::ModifyUserRequest* request,
    crane::grpc::ModifyUserReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  CraneExpected<void> modify_res;
  std::vector<crane::grpc::ModifyFieldOperation> operations(
      request->operations().begin(), request->operations().end());

  auto rich_error_list = g_account_manager->ModifyUser(
      request->uid(), request->name(), request->account(), request->partition(),
      operations, request->force());

  if (!rich_error_list.empty()) {
    for (const auto& rich_error : rich_error_list) {
      response->mutable_rich_error_list()->Add()->CopyFrom(rich_error.error());
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyQos(
    grpc::ServerContext* context, const crane::grpc::ModifyQosRequest* request,
    crane::grpc::ModifyQosReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::vector<crane::grpc::ModifyFieldOperation> operations(
      request->operations().begin(), request->operations().end());

  auto rich_error_list =
      g_account_manager->ModifyQos(request->uid(), request->name(), operations);

  if (!rich_error_list.empty()) {
    for (const auto& rich_error : rich_error_list) {
      response->mutable_rich_error_list()->Add()->CopyFrom(rich_error.error());
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ModifyDefaultWckey(
    grpc::ServerContext* context,
    const crane::grpc::ModifyDefaultWckeyRequest* request,
    crane::grpc::ModifyDefaultWckeyReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  auto modify_res = g_account_manager->ModifyDefaultWckey(
      request->uid(), request->name(), request->user_name());
  if (modify_res) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
    response->set_code(modify_res.error());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryAccountInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryAccountInfoRequest* request,
    crane::grpc::QueryAccountInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  std::set<Account> res_account_list;
  if (request->account_list().empty()) {
    auto res = g_account_manager->QueryAllAccountInfo(request->uid());
    if (!res) {
      response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
    } else {
      res_account_list = std::move(res.value());
    }
  } else {
    std::unordered_set<std::string> account_list{
        request->account_list().begin(), request->account_list().end()};
    for (const auto& account : account_list) {
      auto res = g_account_manager->QueryAccountInfo(request->uid(), account);
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      } else {
        res_account_list.emplace(std::move(res.value()));
      }
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  for (const auto& account : res_account_list) {
    // put the account info into grpc element
    auto* account_info = response->mutable_account_list()->Add();
    account_info->set_name(account.name);
    account_info->set_description(account.description);

    auto* user_list = account_info->mutable_users();
    for (auto&& user : account.users) {
      user_list->Add()->assign(user);
    }

    auto* child_list = account_info->mutable_child_accounts();
    for (auto&& child : account.child_accounts) {
      child_list->Add()->assign(child);
    }
    account_info->set_parent_account(account.parent_account);

    auto* partition_list = account_info->mutable_allowed_partitions();
    for (auto&& partition : account.allowed_partition) {
      partition_list->Add()->assign(partition);
    }
    account_info->set_default_qos(account.default_qos);
    account_info->set_blocked(account.blocked);

    auto* allowed_qos_list = account_info->mutable_allowed_qos_list();
    for (const auto& qos : account.allowed_qos_list) {
      allowed_qos_list->Add()->assign(qos);
    }

    auto* coordinators = account_info->mutable_coordinators();
    for (auto&& coord : account.coordinators) {
      coordinators->Add()->assign(coord);
    }

    // Fill partition_resource_limit
    auto* partition_resource_limit_map =
        account_info->mutable_partition_resource_limit();
    for (const auto& [partition, limit] : account.partition_to_limit_map) {
      auto& proto_limit = (*partition_resource_limit_map)[partition];
      proto_limit.mutable_max_tres()->CopyFrom(
          static_cast<crane::grpc::ResourceView>(limit.max_tres));
      proto_limit.mutable_max_tres()->set_cpu_count(
          ConvertCpuCountForClient(limit.max_tres.GetCpuCount()));
      proto_limit.mutable_max_tres_per_job()->CopyFrom(
          static_cast<crane::grpc::ResourceView>(limit.max_tres_per_job));
      proto_limit.mutable_max_tres_per_job()->set_cpu_count(
          ConvertCpuCountForClient(limit.max_tres_per_job.GetCpuCount()));
      proto_limit.set_max_jobs(limit.max_jobs);
      proto_limit.set_max_submit_jobs(limit.max_submit_jobs);
      proto_limit.set_max_wall(absl::ToInt64Seconds(limit.max_wall));
      proto_limit.set_max_wall_duration_per_job(
          absl::ToInt64Seconds(limit.max_wall_duration_per_job));
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryUserInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryUserInfoRequest* request,
    crane::grpc::QueryUserInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::unordered_set<std::string> user_list{request->user_list().begin(),
                                            request->user_list().end()};

  std::set<User> res_user_list;
  if (user_list.empty()) {
    auto res = g_account_manager->QueryAllUserInfo(request->uid());
    if (!res) {
      response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
    } else {
      res_user_list = std::move(res.value());
    }
  } else {
    for (const auto& username : user_list) {
      auto res = g_account_manager->QueryUserInfo(request->uid(), username);
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      } else {
        res_user_list.emplace(std::move(res.value()));
      }
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  for (const auto& user : res_user_list) {
    for (const auto& [account, item] : user.account_to_attrs_map) {
      if (!request->account().empty() && account != request->account()) {
        continue;
      }
      auto* user_info = response->mutable_user_list()->Add();
      user_info->set_name(user.name);
      user_info->set_uid(user.uid);
      if (account == user.default_account) {
        user_info->set_account(account + '*');
      } else {
        user_info->set_account(account);
      }
      user_info->set_admin_level(
          static_cast<crane::grpc::UserInfo::AdminLevel>(user.admin_level));
      user_info->set_blocked(item.blocked);

      auto* partition_qos_list =
          user_info->mutable_allowed_partition_qos_list();
      for (const auto& [par_name, pair] : item.allowed_partition_qos_map) {
        auto* partition_qos = partition_qos_list->Add();
        partition_qos->set_partition_name(par_name);
        partition_qos->set_default_qos(pair.first);

        auto* qos_list = partition_qos->mutable_qos_list();
        for (const auto& qos : pair.second) {
          qos_list->Add()->assign(qos);
        }
      }

      auto* coordinated_accounts = user_info->mutable_coordinator_accounts();
      for (auto&& coord : user.coordinator_accounts) {
        coordinated_accounts->Add()->assign(coord);
      }

      // Fill account_to_partition_limit
      auto* account_to_partition_limit =
          user_info->mutable_account_to_partition_limit();
      auto& proto_partition_to_limit = (*account_to_partition_limit)[account];
      auto* partition_resource_limit_map =
          proto_partition_to_limit.mutable_partition_resource_limit();
      for (const auto& [partition, limit] : item.partition_to_limit_map) {
        auto& proto_limit = (*partition_resource_limit_map)[partition];
        proto_limit.mutable_max_tres()->CopyFrom(
            static_cast<crane::grpc::ResourceView>(limit.max_tres));
        proto_limit.mutable_max_tres()->set_cpu_count(
            ConvertCpuCountForClient(limit.max_tres.GetCpuCount()));
        proto_limit.mutable_max_tres_per_job()->CopyFrom(
            static_cast<crane::grpc::ResourceView>(limit.max_tres_per_job));
        proto_limit.mutable_max_tres_per_job()->set_cpu_count(
            ConvertCpuCountForClient(limit.max_tres_per_job.GetCpuCount()));
        proto_limit.set_max_jobs(limit.max_jobs);
        proto_limit.set_max_submit_jobs(limit.max_submit_jobs);
        proto_limit.set_max_wall(absl::ToInt64Seconds(limit.max_wall));
        proto_limit.set_max_wall_duration_per_job(
            absl::ToInt64Seconds(limit.max_wall_duration_per_job));
      }
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryWckeyInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryWckeyInfoRequest* request,
    crane::grpc::QueryWckeyInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::unordered_set<std::string> wckey_list{request->wckey_list().begin(),
                                             request->wckey_list().end()};
  std::vector<Wckey> res_wckey_list;
  auto res = g_account_manager->QueryAllWckeyInfo(request->uid(), wckey_list);
  if (!res) {
    response->set_ok(false);
    response->set_code(res.error());

  } else {
    response->set_ok(true);
    res_wckey_list = std::move(res.value());
  }

  for (const auto& wckey : res_wckey_list) {
    auto* wckey_info = response->mutable_wckey_list()->Add();
    wckey_info->set_name(wckey.name);
    wckey_info->set_cluster(g_config.CraneClusterName);
    wckey_info->set_user_name(wckey.user_name);
    wckey_info->set_is_default(wckey.is_default);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryQosInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryQosInfoRequest* request,
    crane::grpc::QueryQosInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::set<Qos> res_qos_list;

  if (request->qos_list().empty()) {
    auto res = g_account_manager->QueryAllQosInfo(request->uid());
    if (!res) {
      response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
    } else {
      res_qos_list = std::move(res.value());
    }
  } else {
    std::unordered_set<std::string> qos_list{request->qos_list().begin(),
                                             request->qos_list().end()};
    for (const auto& qos : qos_list) {
      auto res = g_account_manager->QueryQosInfo(request->uid(), qos);
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      } else {
        res_qos_list.emplace(std::move(res.value()));
      }
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  auto* list = response->mutable_qos_list();
  for (const auto& qos : res_qos_list) {
    auto* qos_info = list->Add();
    qos_info->set_name(qos.name);
    qos_info->set_description(qos.description);
    qos_info->set_priority(qos.priority);
    qos_info->set_max_jobs_per_user(qos.max_jobs_per_user);
    qos_info->set_max_jobs_per_account(qos.max_jobs_per_account);
    qos_info->set_max_cpus_per_user(
        ConvertCpuCountForClient(qos.max_cpus_per_user));
    qos_info->set_max_submit_jobs_per_user(qos.max_submit_jobs_per_user);
    qos_info->set_max_submit_jobs_per_account(qos.max_submit_jobs_per_account);
    qos_info->set_max_time_limit_per_job(
        absl::ToInt64Seconds(qos.max_time_limit_per_job));
    qos_info->set_max_jobs(qos.max_jobs);
    qos_info->set_max_submit_jobs(qos.max_submit_jobs);
    qos_info->set_max_wall(absl::ToInt64Seconds(qos.max_wall));
    // ResourceView → proto conversion handles GRES via GresMap.
    // CopyFrom uses the explicit operator crane::grpc::ResourceView() which
    // properly serializes GresMap including zero-value entries.
    qos_info->mutable_max_tres()->CopyFrom(
        static_cast<crane::grpc::ResourceView>(qos.max_tres));
    qos_info->mutable_max_tres()->set_cpu_count(
        ConvertCpuCountForClient(qos.max_tres.GetCpuCount()));
    qos_info->mutable_max_tres_per_user()->CopyFrom(
        static_cast<crane::grpc::ResourceView>(qos.max_tres_per_user));
    qos_info->mutable_max_tres_per_user()->set_cpu_count(
        ConvertCpuCountForClient(qos.max_tres_per_user.GetCpuCount()));
    qos_info->mutable_max_tres_per_account()->CopyFrom(
        static_cast<crane::grpc::ResourceView>(qos.max_tres_per_account));
    qos_info->mutable_max_tres_per_account()->set_cpu_count(
        ConvertCpuCountForClient(qos.max_tres_per_account.GetCpuCount()));
    qos_info->set_flags(qos.flags.ToInt64());
    for (const auto& preempt_name : qos.preempt) {
      qos_info->add_preempt(preempt_name);
    }
    qos_info->set_preempt_mode(qos.preempt_mode);
  }

  return grpc::Status::OK;
}
grpc::Status CraneCtldServiceImpl::DeleteAccount(
    grpc::ServerContext* context,
    const crane::grpc::DeleteAccountRequest* request,
    crane::grpc::DeleteAccountReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  bool contains_all = std::ranges::any_of(
      request->account_list(),
      [](const std::string& s) { return absl::AsciiStrToUpper(s) == "ALL"; });

  if (contains_all && request->force()) {
    auto errors = g_account_manager->PurgeAllAccounts(request->uid());
    for (auto& err : errors) {
      response->mutable_rich_error_list()->Add()->CopyFrom(err);
    }
  } else if (contains_all && !request->force()) {
    response->set_ok(false);
    auto* err = response->mutable_rich_error_list()->Add();
    err->set_description("all");
    err->set_code(CraneErrCode::ERR_NOT_FORCE);
    return grpc::Status::OK;
  } else {
    for (const auto& account_name : request->account_list()) {
      auto res = g_account_manager->DeleteAccount(request->uid(), account_name);
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      }
    }
  }

  response->set_ok(response->rich_error_list().empty());
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::DeleteUser(
    grpc::ServerContext* context, const crane::grpc::DeleteUserRequest* request,
    crane::grpc::DeleteUserReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::unordered_set<std::string> user_list;
  bool contains_all = std::ranges::find(request->user_list(), "ALL") !=
                      request->user_list().end();
  if (contains_all && request->force()) {
    auto account_ptr =
        g_account_manager->GetExistedAccountInfo(request->account());
    if (!account_ptr) {
      response->set_ok(false);
      auto* new_err_record = response->mutable_rich_error_list()->Add();
      new_err_record->set_description(request->account());
      new_err_record->set_code(CraneErrCode::ERR_INVALID_ACCOUNT);
      return grpc::Status::OK;
    }

    user_list.insert(account_ptr->users.begin(), account_ptr->users.end());
  } else if (contains_all && !request->force()) {
    response->set_ok(false);
    auto* new_err_record = response->mutable_rich_error_list()->Add();
    new_err_record->set_description("all");
    new_err_record->set_code(CraneErrCode::ERR_NOT_FORCE);
    return grpc::Status::OK;
  } else if (!contains_all) {
    user_list.insert(request->user_list().begin(), request->user_list().end());
  }

  for (const auto& user_name : user_list) {
    auto res = g_account_manager->DeleteUser(request->uid(), user_name,
                                             request->account());
    if (!res) {
      response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
    }
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::DeleteQos(
    grpc::ServerContext* context, const crane::grpc::DeleteQosRequest* request,
    crane::grpc::DeleteQosReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  bool contains_all = std::ranges::any_of(
      request->qos_list(),
      [](const std::string& s) { return absl::AsciiStrToUpper(s) == "ALL"; });

  if (contains_all && request->force()) {
    auto errors = g_account_manager->PurgeAllQos(request->uid());
    for (auto& err : errors) {
      response->mutable_rich_error_list()->Add()->CopyFrom(err);
    }
  } else if (contains_all && !request->force()) {
    response->set_ok(false);
    auto* err = response->mutable_rich_error_list()->Add();
    err->set_description("all");
    err->set_code(CraneErrCode::ERR_NOT_FORCE);
    return grpc::Status::OK;
  } else {
    for (const auto& qos_name : request->qos_list()) {
      auto res = g_account_manager->DeleteQos(request->uid(), qos_name);
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      }
    }
  }

  response->set_ok(response->rich_error_list().empty());
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::DeleteWckey(
    grpc::ServerContext* context,
    const crane::grpc::DeleteWckeyRequest* request,
    crane::grpc::DeleteWckeyReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  if (absl::AsciiStrToUpper(request->name()) == "ALL" && request->force()) {
    auto errors = g_account_manager->PurgeAllWckeys(request->uid());
    for (auto& err : errors) {
      response->mutable_rich_error()->CopyFrom(err);
    }
    response->set_ok(errors.empty());
    return grpc::Status::OK;
  }

  if (absl::AsciiStrToUpper(request->name()) == "ALL" && !request->force()) {
    response->set_ok(false);
    response->mutable_rich_error()->set_description("all");
    response->mutable_rich_error()->set_code(CraneErrCode::ERR_NOT_FORCE);
    return grpc::Status::OK;
  }

  auto res = g_account_manager->DeleteWckey(
      request->uid(), request->name(), request->user_name(), request->force());
  if (!res) {
    response->mutable_rich_error()->CopyFrom(res.error());
    response->set_ok(false);
  } else {
    response->set_ok(true);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::BlockAccountOrUser(
    grpc::ServerContext* context,
    const crane::grpc::BlockAccountOrUserRequest* request,
    crane::grpc::BlockAccountOrUserReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready");
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  CraneExpectedRich<void> res;
  std::unordered_set<std::string> entity_list{request->entity_list().begin(),
                                              request->entity_list().end()};

  switch (request->entity_type()) {
  case crane::grpc::Account:
    if (request->entity_list().empty()) {
      const auto account_map_ptr = g_account_manager->GetAllAccountInfo();
      for (const auto& [account_name, account] : *account_map_ptr) {
        if (account_name == "ROOT" || account->deleted) continue;
        entity_list.insert(account_name);
      }
    }

    for (const auto& account_name : entity_list) {
      res = g_account_manager->BlockAccount(request->uid(), account_name,
                                            request->block());
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      }
    }
    break;
  case crane::grpc::User:
    if (request->entity_list().empty()) {
      auto account_ptr =
          g_account_manager->GetExistedAccountInfo(request->account());
      if (!account_ptr) {
        response->set_ok(false);
        auto* new_err_record = response->mutable_rich_error_list()->Add();
        new_err_record->set_description(request->account());
        new_err_record->set_code(CraneErrCode::ERR_INVALID_ACCOUNT);
        return grpc::Status::OK;
      }

      entity_list.insert(account_ptr->users.begin(), account_ptr->users.end());
    }

    for (const auto& user_name : entity_list) {
      res = g_account_manager->BlockUser(request->uid(), user_name,
                                         request->account(), request->block());
      if (!res) {
        response->mutable_rich_error_list()->Add()->CopyFrom(res.error());
      }
    }
    break;
  default:
    std::unreachable();
  }

  if (response->rich_error_list().empty()) {
    response->set_ok(true);
  } else {
    response->set_ok(false);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ResetUserCredential(
    grpc::ServerContext* context,
    const crane::grpc::ResetUserCredentialRequest* request,
    crane::grpc::ResetUserCredentialReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::unordered_set<std::string> user_list{request->user_list().begin(),
                                            request->user_list().end()};

  if (request->user_list().empty()) {
    const auto user_map_ptr = g_account_manager->GetAllUserInfo();
    for (const auto& [username, user] : *user_map_ptr) {
      if (user->deleted) continue;
      user_list.insert(username);
    }
  }

  for (const auto& username : user_list) {
    auto result =
        g_account_manager->ResetUserCertificate(request->uid(), username);
    if (!result) {
      response->mutable_rich_error_list()->Add()->CopyFrom(result.error());
    }
  }

  if (!response->rich_error_list().empty()) {
    response->set_ok(false);
  } else {
    response->set_ok(true);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryTxnLog(
    grpc::ServerContext* context,
    const crane::grpc::QueryTxnLogRequest* request,
    crane::grpc::QueryTxnLogReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::unordered_map<std::string, std::string> conditions;
  if (!request->actor().empty()) conditions.emplace("actor", request->actor());
  if (!request->target().empty())
    conditions.emplace("target", request->target());
  if (!request->action().empty())
    conditions.emplace("action", request->action());
  if (!request->info().empty()) conditions.emplace("info", request->info());

  auto result = g_account_manager->QueryTxnList(
      request->uid(), conditions,
      request->time_interval().lower_bound().seconds(),
      request->time_interval().upper_bound().seconds());
  if (!result) {
    response->set_ok(false);
    response->set_code(result.error());
  } else {
    response->set_ok(true);
    for (auto& txn : result.value()) {
      auto* new_txn = response->add_txn_log_list();
      new_txn->set_actor(txn.actor);
      new_txn->set_target(txn.target);
      new_txn->set_action(txn.action);
      new_txn->set_creation_time(txn.creation_time);
      new_txn->set_info(txn.info);
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::AddOrModifyLicenseResource(
    grpc::ServerContext* context,
    const crane::grpc::AddOrModifyLicenseResourceRequest* request,
    crane::grpc::AddOrModifyLicenseResourceReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto result = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!result) {
    response->set_ok(false);
    response->mutable_rich_err()->set_code(result.error());
    return grpc::Status::OK;
  }

  std::vector<std::string> clusters{request->clusters().begin(),
                                    request->clusters().end()};

  std::unordered_map<crane::grpc::LicenseResource::Field, std::string>
      operators;
  for (const auto& operator_ : request->operators()) {
    const auto field = operator_.operator_field();
    if (!operators.emplace(field, operator_.value()).second &&
        field == crane::grpc::LicenseResource::Flags) {
      response->set_ok(false);
      response->mutable_rich_err()->CopyFrom(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM, "Specify resource Flags only once"));
      return grpc::Status::OK;
    }
  }

  CraneExpectedRich<void> operator_result;

  if (request->is_add())
    operator_result = g_license_manager->AddLicenseResource(
        request->resource_name(), request->server(), clusters, operators);
  else
    operator_result = g_license_manager->ModifyLicenseResource(
        request->resource_name(), request->server(), clusters, operators);

  if (!operator_result) {
    response->set_ok(false);
    response->mutable_rich_err()->CopyFrom(operator_result.error());
  } else {
    response->set_ok(true);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::DeleteLicenseResource(
    grpc::ServerContext* context,
    const crane::grpc::DeleteLicenseResourceRequest* request,
    crane::grpc::DeleteLicenseResourceReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto result = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!result) {
    response->set_ok(false);
    response->mutable_rich_err()->set_code(result.error());
    return grpc::Status::OK;
  }

  if (absl::AsciiStrToUpper(request->resource_name()) == "ALL" &&
      request->force()) {
    auto errors = g_license_manager->PurgeAllLicenseResources();
    if (!errors.empty()) {
      response->set_ok(false);
      response->mutable_rich_err()->CopyFrom(errors.front());
    } else {
      response->set_ok(true);
    }
    return grpc::Status::OK;
  }

  if (absl::AsciiStrToUpper(request->resource_name()) == "ALL" &&
      !request->force()) {
    response->set_ok(false);
    response->mutable_rich_err()->set_description("all");
    response->mutable_rich_err()->set_code(CraneErrCode::ERR_NOT_FORCE);
    return grpc::Status::OK;
  }

  std::vector<std::string> clusters{request->clusters().begin(),
                                    request->clusters().end()};
  auto del_result = g_license_manager->RemoveLicenseResource(
      request->resource_name(), request->server(), clusters);
  if (!del_result) {
    response->set_ok(false);
    response->mutable_rich_err()->CopyFrom(del_result.error());
  } else {
    response->set_ok(true);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryLicenseResource(
    grpc::ServerContext* context,
    const crane::grpc::QueryLicenseResourceRequest* request,
    crane::grpc::QueryLicenseResourceReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  std::vector<std::string> clusters{request->clusters().begin(),
                                    request->clusters().end()};
  std::list<LicenseResourceInDb> res_resources;
  auto result = g_license_manager->QueryLicenseResource(
      request->resource_name(), request->server(), clusters, &res_resources);

  if (!result) {
    response->set_ok(false);
    response->mutable_rich_err()->CopyFrom(result.error());
    return grpc::Status::OK;
  } else {
    response->set_ok(true);
  }

  auto* mutable_license_resources = response->mutable_license_resource_list();
  for (const auto& license_resource : res_resources) {
    auto* mutable_license_resource = mutable_license_resources->Add();
    mutable_license_resource->set_resource_name(license_resource.name);
    mutable_license_resource->set_server(license_resource.server);
    mutable_license_resource->set_server_type(license_resource.server_type);
    mutable_license_resource->set_description(license_resource.description);
    mutable_license_resource->set_count(license_resource.total_resource_count);
    mutable_license_resource->set_type(license_resource.type);
    mutable_license_resource->set_last_consumed(license_resource.last_consumed);
    mutable_license_resource->set_allocated(license_resource.allocated);
    mutable_license_resource->set_flags(license_resource.flags);

    auto* mutable_cluster_resources =
        mutable_license_resource->mutable_cluster_resource_info();
    for (const auto& [cluster_name, allowed] :
         license_resource.cluster_resources) {
      mutable_cluster_resources->emplace(cluster_name, allowed);
    }
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::QueryClusterInfo(
    grpc::ServerContext* context,
    const crane::grpc::QueryClusterInfoRequest* request,
    crane::grpc::QueryClusterInfoReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  // Preserve public node/partition reads, including clients without a Crane
  // account. Additional reservation/cleanup facts require caller identity;
  // management and allocation permissions belong to their respective RPCs.
  if (request->include_reservations() ||
      request->include_allocation_cleanup()) {
    if (!request->has_uid())
      return {grpc::StatusCode::INVALID_ARGUMENT, "uid is required"};
    if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
      return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};
  }
  *response = g_job_scheduler->QueryClusterInfo(*request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::CreateReservation(
    grpc::ServerContext* context,
    const crane::grpc::CreateReservationRequest* request,
    crane::grpc::CreateReservationReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    response->set_ok(false);
    response->set_reason(CraneErrStr(res.error()));
    return grpc::Status::OK;
  }

  *response = g_job_scheduler->CreateResv(*request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::DeleteReservation(
    grpc::ServerContext* context,
    const crane::grpc::DeleteReservationRequest* request,
    crane::grpc::DeleteReservationReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    response->set_ok(false);
    response->set_reason(CraneErrStr(res.error()));
    return grpc::Status::OK;
  }

  if (absl::AsciiStrToUpper(request->reservation_name()) == "ALL" &&
      request->force()) {
    *response = g_job_scheduler->PurgeAllReservations();
    return grpc::Status::OK;
  }

  if (absl::AsciiStrToUpper(request->reservation_name()) == "ALL" &&
      !request->force()) {
    response->set_ok(false);
    response->set_reason("Use --force to delete all reservations");
    return grpc::Status::OK;
  }

  *response = g_job_scheduler->DeleteResv(*request);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::PowerStateChange(
    grpc::ServerContext* context,
    const crane::grpc::PowerStateChangeRequest* request,
    crane::grpc::PowerStateChangeReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  CRANE_INFO("Received power state change request for node {}: {}",
             request->craned_id(),
             crane::grpc::CranedPowerState_Name(request->state()));

  if (!g_meta_container->UpdateNodePowerState(request->craned_id(),
                                              request->state())) {
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (g_config.Plugin.Enabled && g_plugin_client != nullptr) {
    std::vector<crane::grpc::plugin::CranedEventInfo> event_list;
    crane::grpc::plugin::CranedEventInfo event;

    absl::Time now = absl::Now();
    int64_t seconds = absl::ToUnixSeconds(now);
    int32_t nanos = static_cast<int32_t>(absl::ToUnixNanos(now) % 1000000000);

    auto timestamp = std::make_unique<::google::protobuf::Timestamp>();
    timestamp->set_seconds(seconds);
    timestamp->set_nanos(nanos);

    event.set_cluster_name(g_config.CraneClusterName);
    event.set_node_name(request->craned_id());
    event.set_reason(request->reason());
    event.set_allocated_start_time(timestamp.release());

    event.set_power_state(request->state());

    event_list.emplace_back(event);

    g_plugin_client->NodeEventHookAsync(std::move(event_list));
  }

  response->set_ok(true);
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::EnableAutoPowerControl(
    grpc::ServerContext* context,
    const crane::grpc::EnableAutoPowerControlRequest* request,
    crane::grpc::EnableAutoPowerControlReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  crane::grpc::EnableAutoPowerControlRequest normalized_request = *request;
  normalized_request.clear_craned_ids();
  std::list<CranedId> craned_ids(request->craned_ids().begin(),
                                 request->craned_ids().end());
  CanonicalizeCranedIdList(&craned_ids);
  for (const auto& craned_id : craned_ids)
    normalized_request.add_craned_ids(craned_id);
  request = &normalized_request;

  CRANE_INFO(
      "Received enable auto power control request for {} nodes, enable: {}",
      request->craned_ids_size(), request->enable());

  auto res = g_account_manager->CheckUidIsAdmin(request->uid());
  if (!res) {
    for (const auto& craned_id : request->craned_ids()) {
      response->add_not_modified_nodes(craned_id);
      if (res.error() == CraneErrCode::ERR_INVALID_USER) {
        response->add_not_modified_reasons("User is not a user of Crane");
      } else if (res.error() == CraneErrCode::ERR_USER_NO_PRIVILEGE) {
        response->add_not_modified_reasons("User has insufficient privilege");
      }
    }
    return grpc::Status::OK;
  }

  if (!g_config.Plugin.Enabled || g_plugin_client == nullptr) {
    for (const auto& craned_id : request->craned_ids()) {
      response->add_not_modified_nodes(craned_id);
      response->add_not_modified_reasons("Plugin is not enabled");
    }
    return grpc::Status::OK;
  }

  auto craned_meta_map = g_meta_container->GetCranedMetaMapConstPtr();

  std::vector<std::string> valid_nodes;
  valid_nodes.reserve(request->craned_ids_size());

  for (const auto& craned_id : request->craned_ids()) {
    auto it = craned_meta_map->find(craned_id);
    if (it == craned_meta_map->end()) {
      response->add_not_modified_nodes(craned_id);
      response->add_not_modified_reasons("Node not found");
    } else {
      valid_nodes.emplace_back(craned_id);
    }
  }

  for (const auto& craned_id : valid_nodes) {
    CRANE_INFO("Modifying auto power control status for node {}: enable={}",
               craned_id, request->enable());

    // Use CRANE_NONE as a placeholder to leave the control state unchanged
    // while toggling auto-power control
    g_plugin_client->UpdatePowerStateHookAsync(
        craned_id, crane::grpc::CranedControlState::CRANE_NONE,
        request->enable());

    response->add_modified_nodes(craned_id);
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::SignUserCertificate(
    grpc::ServerContext* context,
    const crane::grpc::SignUserCertificateRequest* request,
    crane::grpc::SignUserCertificateResponse* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (!g_config.ListenConf.TlsConfig.AllowedNodes.empty()) {
    std::string client_address = context->peer();
    std::vector<std::string> str_list = absl::StrSplit(client_address, ":");
    if (str_list.size() < 2) {
      CRANE_ERROR("Invalid client address format: {}", client_address);
      response->set_ok(false);
      response->set_reason(crane::grpc::ErrCode::ERR_INVALID_PARAM);
      return grpc::Status::OK;
    }

    std::string hostname;
    bool resolve_result = false;
    if (str_list[0] == "ipv4") {
      ipv4_t addr;
      if (!crane::StrToIpv4(str_list[1], &addr)) {
        CRANE_ERROR("Failed to parse ipv4 address: {}", str_list[1]);
        response->set_ok(false);
        response->set_reason(crane::grpc::ErrCode::ERR_INVALID_PARAM);
        return grpc::Status::OK;
      }
      resolve_result = crane::ResolveHostnameFromIpv4(addr, &hostname);
    } else {
      ipv6_t addr;
      if (!crane::StrToIpv6(str_list[1], &addr)) {
        CRANE_ERROR("Failed to parse ipv6 address: {}", str_list[1]);
        response->set_ok(false);
        response->set_reason(crane::grpc::ErrCode::ERR_INVALID_PARAM);
        return grpc::Status::OK;
      }
      resolve_result = crane::ResolveHostnameFromIpv6(addr, &hostname);
    }

    if (!resolve_result) {
      CRANE_ERROR("Failed to resolve hostname for address: {}", client_address);
      response->set_ok(false);
      response->set_reason(crane::grpc::ErrCode::ERR_INVALID_PARAM);
      return grpc::Status::OK;
    }

    if (!g_config.ListenConf.TlsConfig.AllowedNodes.contains(hostname)) {
      CRANE_DEBUG(
          "User {} tried to access from host {}, the host is not allowed.",
          request->uid(), hostname);
      response->set_ok(false);
      response->set_reason(crane::grpc::ErrCode::ERR_PERMISSION_USER);
      return grpc::Status::OK;
    }
  }

  auto result = g_account_manager->SignUserCertificate(
      request->uid(), request->csr_content(), request->alt_names());
  if (!result) {
    response->set_ok(false);
    response->set_reason(result.error());
  } else {
    response->set_ok(true);
    response->set_certificate(result.value());
  }

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ConfirmUserCertificate(
    grpc::ServerContext* context,
    const crane::grpc::ConfirmUserCertificateRequest* request,
    crane::grpc::ConfirmUserCertificateResponse* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};
  if (!g_config.ListenConf.TlsConfig.Enabled) {
    response->set_ok(true);
    return grpc::Status::OK;
  }

  auto serial = VerifyCertAndUID_(context, request->uid());
  if (!serial) {
    return grpc::Status{grpc::StatusCode::UNAUTHENTICATED, serial.error()};
  }

  auto result =
      g_account_manager->ConfirmUserCertificate(request->uid(), serial.value());
  if (!result) {
    response->set_ok(false);
    response->set_reason(result.error());
  } else {
    response->set_ok(true);
  }
  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::AttachContainerStep(
    grpc::ServerContext* context,
    const crane::grpc::AttachContainerStepRequest* request,
    crane::grpc::AttachContainerStepReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  // Validate request
  if (request->job_id() == 0 || request->step_id() == 0) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description("Invalid job id or step id");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (request->tty() && request->stderr()) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description("Cannot attach both tty and stderr");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (!(request->stdout() || request->stderr() || request->stdin())) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description(
        "At least one of stdout, stderr, or stdin must be attached");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  *response = g_job_scheduler->AttachContainerStep(*request);

  return grpc::Status::OK;
}

grpc::Status CraneCtldServiceImpl::ExecInContainerStep(
    grpc::ServerContext* context,
    const crane::grpc::ExecInContainerStepRequest* request,
    crane::grpc::ExecInContainerStepReply* response) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return grpc::Status{grpc::StatusCode::UNAVAILABLE,
                        "CraneCtld Server is not ready"};

  // Validate request
  if (request->job_id() == 0 || request->step_id() == 0) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description("Invalid job id or step id");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (request->command_size() == 0) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description("Command cannot be empty");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (request->tty() && request->stderr()) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description("Cannot exec with both tty and stderr");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (!(request->stdout() || request->stderr() || request->stdin())) {
    auto* err = response->mutable_status();
    err->set_code(CraneErrCode::ERR_INVALID_PARAM);
    err->set_description(
        "At least one of stdout, stderr, or stdin must be enabled");
    response->set_ok(false);
    return grpc::Status::OK;
  }

  if (auto msg = CheckCertAndUIDAllowed_(context, request->uid()); msg)
    return {grpc::StatusCode::UNAUTHENTICATED, msg.value()};

  *response = g_job_scheduler->ExecInContainerStep(*request);

  return grpc::Status::OK;
}

std::expected<std::string, std::string> CraneCtldServiceImpl::VerifyCertAndUID_(
    const grpc::ServerContext* context, uint32_t uid) {
  auto cert = context->auth_context()->FindPropertyValues("x509_pem_cert");
  if (cert.empty()) return std::unexpected("Certificate is empty");

  std::string certificate = std::string(cert[0].data(), cert[0].size());

  auto result = util::ParseCertificate(certificate);
  if (!result) return std::unexpected(result.error());

  if (!g_vault_client->IsCertAllowed(result.value().second))
    return std::unexpected("Certificate has expired");

  std::vector<std::string> cn_parts = absl::StrSplit(result.value().first, '.');
  if (cn_parts.empty() || cn_parts[0].empty())
    return std::unexpected("Certificate is invalid");

  try {
    auto parsed_uid = static_cast<uint32_t>(std::stoul(cn_parts[0]));
    if (parsed_uid != uid) return std::unexpected("Uid mismatch");
  } catch (const std::invalid_argument&) {
    return std::unexpected("Certificate contains an invalid UID");
  } catch (const std::out_of_range&) {
    return std::unexpected("Certificate UID is out of range");
  } catch (const std::exception&) {
    return std::unexpected("Parse uid unknown error");
  }

  if (g_account_manager && g_account_manager->IsCertificatePendingRevocation(
                               uid, result.value().second)) {
    return std::unexpected("Certificate has been revoked");
  }

  return result.value().second;
}

std::optional<std::string> CraneCtldServiceImpl::CheckCertAndUIDAllowed_(
    const grpc::ServerContext* context, uint32_t uid) {
  if (!g_config.ListenConf.TlsConfig.Enabled) return std::nullopt;

  auto serial = VerifyCertAndUID_(context, uid);
  if (!serial) return serial.error();

  if (g_account_manager) {
    g_account_manager->ConfirmUserCertificateIfPending(uid, serial.value());
  }

  return std::nullopt;
}

grpc::Status CraneCtldServiceImpl::QueryJobSummary(
    ::grpc::ServerContext* context,
    const ::crane::grpc::QueryJobSummaryRequest* request,
    ::grpc::ServerWriter<::crane::grpc::QueryJobSummaryReply>* writer) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld Server is not ready"};

  if (!g_db_client->JobSummaryEnabled()) {
    return {grpc::StatusCode::UNIMPLEMENTED,
            "Job summary requires MongoDB >= 4.4"};
  }

  return g_db_client->QueryJobSummary(request, writer);
}

grpc::Status CraneCtldServiceImpl::QueryJobSizeSummary(
    ::grpc::ServerContext* context,
    const ::crane::grpc::QueryJobSizeSummaryRequest* request,
    ::grpc::ServerWriter<::crane::grpc::QueryJobSizeSummaryReply>* writer) {
  if (!g_runtime_status.srv_ready.load(std::memory_order_acquire))
    return {grpc::StatusCode::UNAVAILABLE, "CraneCtld Server is not ready"};

  crane::grpc::QueryJobSizeSummaryRequest normalized_request = *request;
  AddCranedIdsOfAliases(normalized_request.mutable_filter_nodename_list());

  bool ok = g_db_client->QueryJobSizeSummary(&normalized_request, writer);
  if (!ok) {
    return {grpc::StatusCode::INTERNAL, "QueryJobSizeSummary failed"};
  }
  return grpc::Status::OK;
}

std::shared_ptr<StreamWriterProxy> CtldServer::GetStreamProxy(
    const std::string& cfored_name) {
  util::lock_guard guard(m_stream_proxy_mtx_);
  auto& proxy = m_cfored_stream_proxy_map_[cfored_name];
  if (!proxy) proxy = std::make_shared<StreamWriterProxy>();
  return proxy;
}

InteractiveMeta CtldServer::MakeInteractiveMeta(
    const std::string& cfored_name) {
  std::weak_ptr<StreamWriterProxy> proxy_weak_ptr = GetStreamProxy(cfored_name);
  InteractiveMeta meta{};
  meta.cfored_name = cfored_name;
  meta.cb_step_res_allocated =
      [proxy_weak_ptr](const StepInteractiveMeta::StepResAllocArgs& arg) {
        if (auto proxy = proxy_weak_ptr.lock(); proxy) {
          proxy->WithWriter([&](CforedStreamWriter& writer) {
            writer.WriteJobResAllocReply(arg);
          });
        }
      };
  meta.cb_step_cancel = [proxy_weak_ptr](
                            StepInteractiveMeta::StepCancelArgs const& args) {
    auto& [job_id, step_id, final_status, final_exit_code] = args;
    CRANE_TRACE("[Step #{}.{}] Sending JobCancelRequest in job_cancel", job_id,
                step_id);
    if (auto proxy = proxy_weak_ptr.lock(); proxy) {
      proxy->RequestCancel(job_id, step_id, {final_status, final_exit_code});
    }
  };
  meta.cb_step_completed =
      [this, proxy_weak_ptr](StepInteractiveMeta::StepCompeteArgs const& args) {
        auto& [job_id, step_id, send_completion_ack, cfored_name, final_status,
               final_exit_code] = args;
        CRANE_TRACE("[Step #{}.{}] The completion callback of has been called.",
                    job_id, step_id);
        if (auto proxy = proxy_weak_ptr.lock(); proxy) {
          if (send_completion_ack) {
            proxy->Complete(job_id, step_id, {final_status, final_exit_code});
          } else {
            proxy->RecordCompletionResult(job_id, step_id,
                                          {final_status, final_exit_code});
          }
        } else {
          CRANE_ERROR(
              "[Step #{}.{}] Stream writer of has been destroyed. "
              "JobCompletionAckReply will not be sent.",
              job_id, step_id);
        }

        m_mtx_.Lock();

        // If cfored disconnected, the cfored_name should have be
        // removed from the map and the job completion callback is
        // generated from cleaning the remaining jobs by calling
        // g_job_scheduler->TerminateJob(), we should ignore this
        // callback since the job id has already been cleaned.
        auto iter = m_cfored_running_jobs_.find(cfored_name);
        if (iter != m_cfored_running_jobs_.end()) {
          auto& cfored_job_map = iter->second;
          auto job_iter = cfored_job_map.find(job_id);
          if (job_iter != cfored_job_map.end()) {
            auto& step_set = job_iter->second;
            bool present = step_set.erase(step_id);
            if (step_set.empty()) cfored_job_map.erase(job_iter);
            if (!present) {
              CRANE_ERROR(
                  "[Step #{}.{}] not found in cfored {} running job map "
                  "when handling job completion callback.",
                  job_id, step_id, cfored_name);
            }
          } else {
            CRANE_ERROR(
                "Job #{} not found in cfored {} running job map when "
                "handling job completion callback.",
                job_id, cfored_name);
          }
        }
        m_mtx_.Unlock();
      };

  return meta;
}

void CtldServer::RestoreInteractiveStep(CommonStepInCtld* step) {
  if (step->type != crane::grpc::Interactive ||
      IsFinishedStepStatus(step->Status()))
    return;
  const auto& stored = step->StepToCtld().interactive_meta();
  step->ia_meta = MakeInteractiveMeta(stored.cfored_name());
  step->ia_meta->interactive_type = stored.interactive_type();
  {
    util::lock_guard guard(m_mtx_);
    m_cfored_running_jobs_[stored.cfored_name()][step->job_id].insert(
        step->StepId());
  }
  // Completing steps have already passed the transition that notifies crun.
  // Re-issue the idempotent cancellation even if cfored has not registered yet.
  if (step->Status() == crane::grpc::Completing) {
    step->ia_meta->has_been_cancelled_on_front_end = true;
    const auto final_status =
        step->PendingFinalStatus().value_or(crane::grpc::JobStatus::Completed);
    const uint32_t final_exit_code = step->PendingFinalStatus().has_value()
                                         ? step->PendingFinalExitCode()
                                         : 0U;
    step->ia_meta->cb_step_cancel(
        {step->job_id, step->StepId(), final_status, final_exit_code});
    step->ia_meta->cb_step_completed({step->job_id, step->StepId(), false,
                                      stored.cfored_name(), final_status,
                                      final_exit_code});
  }
}

void CtldServer::Start(const Config::CraneCtldListenConf& listen_conf) {
  std::string cranectld_listen_addr = listen_conf.CraneCtldListenAddr;

  // internal
  m_internal_service_impl_ = std::make_unique<CtldForInternalServiceImpl>(this);
  grpc::ServerBuilder internal_builder;
  ServerBuilderSetKeepAliveArgs(&internal_builder);

  if (g_config.CompressedRpc) ServerBuilderSetCompression(&internal_builder);

  if (listen_conf.TlsConfig.Enabled)
    ServerBuilderAddTcpTlsListeningPort(
        &internal_builder, cranectld_listen_addr,
        listen_conf.CraneCtldForInternalListenPort,
        listen_conf.TlsConfig.InternalCerts, listen_conf.TlsConfig.CaContent);
  else
    ServerBuilderAddTcpInsecureListeningPort(
        &internal_builder, cranectld_listen_addr,
        listen_conf.CraneCtldForInternalListenPort);

  internal_builder.RegisterService(m_internal_service_impl_.get());

  m_internal_server_ = internal_builder.BuildAndStart();
  if (!m_internal_server_) {
    CRANE_ERROR("Cannot start internal gRPC server!");
    std::exit(1);
  }

  // external
  m_service_impl_ = std::make_unique<CraneCtldServiceImpl>(this);
  grpc::ServerBuilder builder;
  ServerBuilderSetKeepAliveArgs(&builder);

  if (g_config.CompressedRpc) ServerBuilderSetCompression(&builder);

  if (listen_conf.TlsConfig.Enabled) {
    ServerBuilderAddTcpTlsListeningPort(
        &builder, cranectld_listen_addr, listen_conf.CraneCtldListenPort,
        listen_conf.TlsConfig.ExternalCerts, listen_conf.TlsConfig.CaContent);
  } else {
    ServerBuilderAddTcpInsecureListeningPort(&builder, cranectld_listen_addr,
                                             listen_conf.CraneCtldListenPort);
  }

  builder.RegisterService(m_service_impl_.get());

  m_server_ = builder.BuildAndStart();
  if (!m_server_) {
    CRANE_ERROR("Cannot start gRPC server!");
    std::exit(1);
  }

  CRANE_INFO("CraneCtld is listening on {}:{} and {}:{} and Tls is {}",
             cranectld_listen_addr, listen_conf.CraneCtldListenPort,
             cranectld_listen_addr, listen_conf.CraneCtldForInternalListenPort,
             listen_conf.TlsConfig.Enabled);

  // Avoid the potential deadlock error in underlying absl::mutex
  std::thread signal_waiting_thread(
      [p_server = m_server_.get(),
       p_internal_server = m_internal_server_.get()] {
        util::SetCurrentThreadName("SIG_Waiter");

        std::unique_lock<std::mutex> lk(s_signal_cv_mtx_);
        s_signal_cv_.wait(lk);

        CRANE_TRACE(
            "SIGINT or SIGTERM captured. Calling Shutdown() on grpc server...");

        // craned_keeper MUST be shutdown before GrpcServer.
        // Otherwise, once GrpcServer is shut down, the main thread stops and
        // g_craned_keeper.reset() is called. The Shutdown here and reset() in
        // the main thread will access g_craned_keeper simultaneously and a race
        // condition will occur.
        g_craned_keeper->Shutdown();

        auto ddl = std::chrono::seconds(1);
        p_internal_server->Shutdown(std::chrono::system_clock::now() + ddl);
        p_server->Shutdown(std::chrono::system_clock::now() + ddl);
      });
  signal_waiting_thread.detach();

  signal(SIGINT, &CtldServer::signal_handler_func);
  signal(SIGTERM, &CtldServer::signal_handler_func);
}

}  // namespace Ctld
