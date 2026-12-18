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

#include <grpcpp/server_context.h>

#include <deque>
#include <set>

#include "CtldPublicDefs.h"
// Precompiled header comes first!

#include "Account/AccountDefs.h"
#include "crane/Lock.h"
#include "protos/Crane.grpc.pb.h"
#include "protos/Crane.pb.h"

namespace Ctld {

using crane::grpc::Craned;
using grpc::Channel;
using grpc::Server;

struct StepCompletionResult {
  std::optional<crane::grpc::JobStatus> status{std::nullopt};
  uint32_t exit_code{0};
};

class CforedStreamWriter {
 private:
  using Mutex = absl::Mutex;
  using LockGuard = absl::MutexLock;

  using StreamCtldReply = crane::grpc::StreamCtldReply;

 public:
  explicit CforedStreamWriter(
      grpc::ServerReaderWriter<crane::grpc::StreamCtldReply,
                               crane::grpc::StreamCforedRequest>* stream)
      : m_stream_(stream), m_valid_(true) {}

  bool WriteJobIdReply(
      pid_t calloc_pid,
      std::expected<std::pair<job_id_t, step_id_t>, std::string> res) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::JOB_ID_REPLY);
    auto* job_id_reply = reply.mutable_payload_job_id_reply();
    if (res.has_value()) {
      job_id_reply->set_ok(true);
      job_id_reply->set_pid(calloc_pid);
      auto [job_id, step_id] = res.value();
      job_id_reply->set_job_id(job_id);
      job_id_reply->set_step_id(step_id);
    } else {
      job_id_reply->set_ok(false);
      job_id_reply->set_pid(calloc_pid);
      job_id_reply->set_failure_reason(std::move(res.error()));
    }

    return m_stream_->Write(reply);
  }

  bool WriteJobResAllocReply(
      const StepInteractiveMeta::StepResAllocArgs& args) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::JOB_RES_ALLOC_REPLY);
    auto& [job_id, step_id, allocated_res_info_expt] = args;
    auto* job_res_alloc_reply = reply.mutable_payload_job_res_alloc_reply();
    job_res_alloc_reply->set_job_id(job_id);
    job_res_alloc_reply->set_step_id(step_id);
    CRANE_TRACE("[Step #{}.{}] WriteJobResAllocReply called", job_id, step_id);

    if (allocated_res_info_expt.has_value()) {
      job_res_alloc_reply->set_ok(true);
      auto& res_info = allocated_res_info_expt.value();
      job_res_alloc_reply->set_allocated_craned_regex(
          res_info.allocated_craned_regex);
      job_res_alloc_reply->mutable_craned_ids()->Assign(
          res_info.allocated_craned_ids.begin(),
          res_info.allocated_craned_ids.end());
      for (auto& [craned_name, tasks] : res_info.craned_task_map) {
        auto& craned_res_info_pb =
            (*job_res_alloc_reply->mutable_craned_task_map())[craned_name];
        craned_res_info_pb.mutable_task_ids()->Assign(tasks.begin(),
                                                      tasks.end());
      }
      job_res_alloc_reply->set_ntasks_total(res_info.ntasks_total);
    } else {
      job_res_alloc_reply->set_ok(false);
      job_res_alloc_reply->set_failure_reason(
          std::move(allocated_res_info_expt.error()));
    }

    return m_stream_->Write(reply);
  }

  bool WriteJobCompletionAckReply(job_id_t job_id, step_id_t step_id,
                                  const StepCompletionResult& result = {}) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;
    CRANE_TRACE("Sending JobCompletionAckReply to cfored of job id {}", job_id);
    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::JOB_COMPLETION_ACK_REPLY);

    auto* job_completion_ack = reply.mutable_payload_job_completion_ack();
    job_completion_ack->set_job_id(job_id);
    job_completion_ack->set_step_id(step_id);
    if (result.status.has_value()) {
      job_completion_ack->set_status(*result.status);
      job_completion_ack->set_exit_code(result.exit_code);
    }

    return m_stream_->Write(reply);
  }

  bool WriteJobCancelRequest(job_id_t job_id, step_id_t step_id) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::JOB_CANCEL_REQUEST);

    auto* job_cancel_req = reply.mutable_payload_job_cancel_request();
    job_cancel_req->set_job_id(job_id);
    job_cancel_req->set_step_id(step_id);

    return m_stream_->Write(reply);
  }

  bool WriteCforedRegistrationAck(const std::expected<void, std::string>& res,
                                  bool step_accept_ack_protocol) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::CFORED_REGISTRATION_ACK);

    auto* cfored_reg_ack = reply.mutable_payload_cfored_reg_ack();
    if (res.has_value()) {
      cfored_reg_ack->set_ok(true);
      cfored_reg_ack->set_pending_step_recovery(step_accept_ack_protocol);
      cfored_reg_ack->set_step_accept_ack_protocol(step_accept_ack_protocol);
    } else {
      cfored_reg_ack->set_ok(false);
      cfored_reg_ack->set_failure_reason(res.error());
    }

    return m_stream_->Write(reply);
  }

  bool WriteStepAcceptAckReply(job_id_t job_id, step_id_t step_id, bool ok,
                               const std::string& failure_reason = {}) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::STEP_ACCEPT_ACK_REPLY);

    auto* step_accept_ack = reply.mutable_payload_step_accept_ack_reply();
    step_accept_ack->set_job_id(job_id);
    step_accept_ack->set_step_id(step_id);
    step_accept_ack->set_ok(ok);
    if (!ok) step_accept_ack->set_failure_reason(failure_reason);

    return m_stream_->Write(reply);
  }

  bool WriteCforedGracefulExitAck() {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::CFORED_GRACEFUL_EXIT_ACK);

    auto* cfored_graceful_exit_ack = reply.mutable_payload_graceful_exit_ack();
    cfored_graceful_exit_ack->set_ok(true);

    return m_stream_->Write(reply);
  }

  /*
   * Write a STEP_META_REPLY to the cfored stream
   * IN:  ok             - true if step metadata was found and permitted
   * IN:  failure_reason - human-readable failure message when ok is false
   * IN:  step           - step metadata to return (valid when ok is true)
   * IN:  pid            - cattach client PID for reply routing
   * RET: true on success, false if the stream write fails or is invalidated
   */
  bool WriteStepMetaReply(
      bool ok, const std::string& failure_reason,
      const crane::grpc::StepToCtld& step, int32_t pid,
      const std::unordered_map<CranedId, std::set<task_id_t>>& craned_task_map =
          {}) {
    LockGuard guard(&m_stream_mtx_);
    if (!m_valid_) return false;

    StreamCtldReply reply;
    reply.set_type(StreamCtldReply::STEP_META_REPLY);
    auto* task_meta_reply = reply.mutable_payload_step_meta_reply();
    task_meta_reply->set_ok(ok);
    task_meta_reply->set_failure_reason(failure_reason);
    task_meta_reply->set_cattach_pid(pid);
    auto* si = task_meta_reply->mutable_step_info();
    si->set_pty(step.has_interactive_meta() && step.interactive_meta().pty());
    if (step.has_io_meta() && step.io_meta().has_input_task_id()) {
      // Explicit input_task_id set by crun (new path, preferred).
      si->set_input_task_id(step.io_meta().input_task_id());
    } else if (step.has_io_meta() &&
               !step.io_meta().input_file_pattern().empty()) {
      // Fallback: crun only sets input_file_pattern as a string (e.g. "0").
      // If the pattern is a pure non-negative integer and within [0, ntasks),
      // it represents an exclusive-stdin task ID; propagate it to
      // CattachStepInfo so that cattach can enter read-only mode correctly.
      const auto& pattern = step.io_meta().input_file_pattern();
      if (!pattern.empty() &&
          std::all_of(pattern.begin(), pattern.end(), ::isdigit)) {
        uint64_t task_id = std::stoull(pattern);
        if (task_id < static_cast<uint64_t>(step.ntasks())) {
          si->set_input_task_id(static_cast<uint32_t>(task_id));
        }
      }
    }
    si->set_ntasks(step.ntasks());
    si->set_node_num(step.node_num());
    si->set_nodelist(step.nodelist());
    // Populate per-node task map into CattachStepInfo for --layout output and
    // cfored stdin routing.  The outer StepMetaReply.craned_task_map has been
    // removed; cfored now reads the map from step_info directly.
    for (const auto& [craned_name, tasks] : craned_task_map) {
      auto& pb_node_tasks = (*si->mutable_craned_task_map())[craned_name];
      pb_node_tasks.mutable_task_ids()->Assign(tasks.begin(), tasks.end());
    }

    return m_stream_->Write(reply);
  }

  void Invalidate() {
    LockGuard guard(&m_stream_mtx_);
    m_valid_ = false;
  }

 private:
  Mutex m_stream_mtx_;

  bool m_valid_;

  grpc::ServerReaderWriter<crane::grpc::StreamCtldReply,
                           crane::grpc::StreamCforedRequest>* m_stream_
      ABSL_GUARDED_BY(m_stream_mtx_);
};

/* Proxy that holds the current CforedStreamWriter for one cfored connection.
 * When cfored reconnects, SetWriter() atomically replaces the writer so all
 * pending callbacks continue to route through the new stream without needing
 * to update every stored callback lambda. */
class StreamWriterProxy {
 public:
  /* Replace the underlying stream writer with a new one on cfored reconnect.
   * IN: writer - new CforedStreamWriter for the reconnected cfored stream
   * RET: none
   */
  void SetWriter(std::shared_ptr<CforedStreamWriter> writer) {
    absl::MutexLock lock(&mtx_);
    writer_ = std::move(writer);
    for (const auto& [job_id, step_id] : cancellations_)
      writer_->WriteJobCancelRequest(job_id, step_id);
    for (auto it = completions_.begin(); it != completions_.end();) {
      if (writer_->WriteJobCompletionAckReply(it->first.first, it->first.second,
                                              it->second)) {
        RememberAck_(it->first, it->second);
        it = completions_.erase(it);
      } else {
        ++it;
      }
    }
  }

  /* Execute a callback with the current writer if it is still valid.
   * The lock is held for the duration of func to prevent concurrent
   * replacement of the writer while the callback is running.
   * IN: func - callable that receives a CforedStreamWriter reference
   * RET: none
   */
  template <typename Func>
  void WithWriter(Func&& func) {
    absl::MutexLock lock(&mtx_);
    if (writer_) func(*writer_);
  }

  bool HasPendingCancel(job_id_t job_id, step_id_t step_id) {
    absl::MutexLock lock(&mtx_);
    return cancellations_.contains({job_id, step_id});
  }

  // Allocation layouts are delivered once on the live connection. They are
  // not retained or replayed to a reconnected stream.
  void Allocate(const StepInteractiveMeta::StepResAllocArgs& allocation) {
    absl::MutexLock lock(&mtx_);
    if (!writer_ || !writer_->WriteJobResAllocReply(allocation)) {
      // No allocation payload is retained. If the live delivery cannot even
      // be attempted, keep a small cancellation so the next reconnect ends
      // the waiting session instead of leaving it stranded.
      cancellations_.emplace(allocation.job_id, allocation.step_id);
    }
  }

  // Keep cancellation until the frontend's completion request confirms it
  // was received. A successful gRPC Write alone does not establish delivery.
  void RequestCancel(job_id_t job_id, step_id_t step_id,
                     StepCompletionResult result = {}) {
    absl::MutexLock lock(&mtx_);
    if (result.status.has_value())
      completion_results_[{job_id, step_id}] = result;
    cancellations_.emplace(job_id, step_id);
    if (writer_) writer_->WriteJobCancelRequest(job_id, step_id);
  }

  void RecordCompletionResult(job_id_t job_id, step_id_t step_id,
                              StepCompletionResult result) {
    absl::MutexLock lock(&mtx_);
    if (result.status.has_value())
      completion_results_[{job_id, step_id}] = result;
  }

  void AcknowledgeCancel(job_id_t job_id, step_id_t step_id) {
    absl::MutexLock lock(&mtx_);
    cancellations_.erase({job_id, step_id});
  }

  void Complete(job_id_t job_id, step_id_t step_id,
                StepCompletionResult result = {}) {
    absl::MutexLock lock(&mtx_);
    const StepKey key{job_id, step_id};
    if (!result.status) {
      if (auto it = completion_results_.find(key);
          it != completion_results_.end())
        result = it->second;
      else if (auto it = completions_.find(key); it != completions_.end())
        result = it->second;
      else if (auto it = recent_acks_.find(key); it != recent_acks_.end())
        result = it->second;
    }
    completion_results_.erase(key);
    if (!writer_ ||
        !writer_->WriteJobCompletionAckReply(job_id, step_id, result)) {
      completions_[key] = result;
      return;
    }
    RememberAck_(key, result);
    completions_.erase(key);
  }

 private:
  using StepKey = std::pair<job_id_t, step_id_t>;
  // A successful write may be lost on disconnect. Retain the result for
  // explicit retries only. Unsent ACKs are replayed separately by SetWriter.
  void RememberAck_(StepKey key, StepCompletionResult result)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(mtx_) {
    constexpr size_t kRecentAckLimit = 4096;
    if (!result.status || !recent_acks_.insert_or_assign(key, result).second)
      return;
    ack_order_.push_back(key);
    if (ack_order_.size() > kRecentAckLimit) {
      recent_acks_.erase(ack_order_.front());
      ack_order_.pop_front();
    }
  }

  absl::Mutex mtx_;
  std::shared_ptr<CforedStreamWriter> writer_ ABSL_GUARDED_BY(mtx_);
  std::map<StepKey, StepCompletionResult> recent_acks_ ABSL_GUARDED_BY(mtx_);
  std::deque<StepKey> ack_order_ ABSL_GUARDED_BY(mtx_);
  std::set<StepKey> cancellations_ ABSL_GUARDED_BY(mtx_);
  std::map<StepKey, StepCompletionResult> completions_ ABSL_GUARDED_BY(mtx_);
  std::map<StepKey, StepCompletionResult> completion_results_
      ABSL_GUARDED_BY(mtx_);
};

class CtldServer;

class CtldForInternalServiceImpl final
    : public crane::grpc::CraneCtldForInternal::Service {
 public:
  explicit CtldForInternalServiceImpl(CtldServer* server)
      : m_ctld_server_(server) {}

  grpc::Status StepStatusChange(
      grpc::ServerContext* context,
      const crane::grpc::StepStatusChangeRequest* request,
      crane::grpc::StepStatusChangeReply* response) override;

  grpc::Status CranedTriggerReverseConn(
      grpc::ServerContext* context,
      const crane::grpc::CranedTriggerReverseConnRequest* request,
      google::protobuf::Empty* response) override;

  grpc::Status CranedRegister(
      grpc::ServerContext* context,
      const crane::grpc::CranedRegisterRequest* request,
      crane::grpc::CranedRegisterReply* response) override;

  grpc::Status CranedPing(grpc::ServerContext* context,
                          const crane::grpc::CranedPingRequest* request,
                          crane::grpc::CranedPingReply* response) override;

  grpc::Status UpdateNodeDrainState(
      grpc::ServerContext* context,
      const crane::grpc::UpdateNodeDrainStateRequest* request,
      crane::grpc::UpdateNodeDrainStateReply* response) override;

  grpc::Status QueryCranedInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryCranedInfoRequest* request,
      crane::grpc::QueryCranedInfoReply* response) override;

  grpc::Status CforedStream(
      grpc::ServerContext* context,
      grpc::ServerReaderWriter<crane::grpc::StreamCtldReply,
                               crane::grpc::StreamCforedRequest>* stream)
      override;

  grpc::Status BroadcastMpiEndpoint(
      grpc::ServerContext* context,
      const crane::grpc::mpi::BroadcastMpiEndpointRequest* request,
      crane::grpc::mpi::BroadcastMpiEndpointReply* response) override;

 private:
  CtldServer* m_ctld_server_;
};

class CraneCtldServiceImpl final : public crane::grpc::CraneCtld::Service {
 public:
  explicit CraneCtldServiceImpl(CtldServer* server) : m_ctld_server_(server) {}

  grpc::Status SubmitBatchJob(
      grpc::ServerContext* context,
      const crane::grpc::SubmitBatchJobRequest* request,
      crane::grpc::SubmitBatchJobReply* response) override;

  grpc::Status SubmitContainerStep(
      grpc::ServerContext* context,
      const crane::grpc::SubmitContainerStepRequest* request,
      crane::grpc::SubmitContainerStepReply* response) override;

  // This gRPC is for testing purposes only
  grpc::Status SubmitBatchJobs(
      grpc::ServerContext* context,
      const crane::grpc::SubmitBatchJobsRequest* request,
      crane::grpc::SubmitBatchJobsReply* response) override;

  grpc::Status CancelJob(grpc::ServerContext* context,
                         const crane::grpc::CancelJobRequest* request,
                         crane::grpc::CancelJobReply* response) override;

  grpc::Status RequeueJob(grpc::ServerContext* context,
                          const crane::grpc::RequeueJobRequest* request,
                          crane::grpc::RequeueJobReply* response) override;

  grpc::Status QueryJobsInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryJobsInfoRequest* request,
      crane::grpc::QueryJobsInfoReply* response) override;

  grpc::Status QueryJobStates(
      grpc::ServerContext* context,
      const crane::grpc::QueryJobStatesRequest* request,
      crane::grpc::QueryJobStatesReply* response) override;

  grpc::Status QueryCranedInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryCranedInfoRequest* request,
      crane::grpc::QueryCranedInfoReply* response) override;

  grpc::Status QueryPartitionInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryPartitionInfoRequest* request,
      crane::grpc::QueryPartitionInfoReply* response) override;

  grpc::Status QueryReservationInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryReservationInfoRequest* request,
      crane::grpc::QueryReservationInfoReply* response) override;

  grpc::Status QueryLicensesInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryLicensesInfoRequest* request,
      crane::grpc::QueryLicensesInfoReply* response) override;

  grpc::Status ModifyJob(grpc::ServerContext* context,
                         const crane::grpc::ModifyJobRequest* request,
                         crane::grpc::ModifyJobReply* response) override;

  grpc::Status ModifyJobsExtraAttrs(
      grpc::ServerContext* context,
      const crane::grpc::ModifyJobsExtraAttrsRequest* request,
      crane::grpc::ModifyJobsExtraAttrsReply* response) override;

  grpc::Status ResetNextJobId(
      grpc::ServerContext* context,
      const crane::grpc::ResetNextJobIdRequest* request,
      crane::grpc::ResetNextJobIdReply* response) override;

  grpc::Status ResetNextStepDbId(
      grpc::ServerContext* context,
      const crane::grpc::ResetNextStepDbIdRequest* request,
      crane::grpc::ResetNextStepDbIdReply* response) override;

  grpc::Status PurgeJobHistory(
      grpc::ServerContext* context,
      const crane::grpc::PurgeJobHistoryRequest* request,
      crane::grpc::PurgeJobHistoryReply* response) override;

  grpc::Status ModifyNode(
      grpc::ServerContext* context,
      const crane::grpc::ModifyCranedStateRequest* request,
      crane::grpc::ModifyCranedStateReply* response) override;

  grpc::Status CreateNodes(grpc::ServerContext* context,
                           const crane::grpc::CreateNodesRequest* request,
                           crane::grpc::CreateNodesReply* response) override;

  grpc::Status DeleteNodes(grpc::ServerContext* context,
                           const crane::grpc::DeleteNodesRequest* request,
                           crane::grpc::DeleteNodesReply* response) override;

  grpc::Status ModifyPartitionAcl(
      grpc::ServerContext* context,
      const crane::grpc::ModifyPartitionAclRequest* request,
      crane::grpc::ModifyPartitionAclReply* response) override;

  grpc::Status ResetPartitionAcl(
      grpc::ServerContext* context,
      const crane::grpc::ResetPartitionAclRequest* request,
      crane::grpc::ResetPartitionAclReply* response) override;

  grpc::Status QueryTraceConfig(
      grpc::ServerContext* context,
      const crane::grpc::QueryTraceConfigRequest* request,
      crane::grpc::QueryTraceConfigReply* response) override;

  grpc::Status SetTraceConfig(
      grpc::ServerContext* context,
      const crane::grpc::SetTraceConfigRequest* request,
      crane::grpc::SetTraceConfigReply* response) override;

  grpc::Status AddAccount(grpc::ServerContext* context,
                          const crane::grpc::AddAccountRequest* request,
                          crane::grpc::AddAccountReply* response) override;

  grpc::Status AddUser(grpc::ServerContext* context,
                       const crane::grpc::AddUserRequest* request,
                       crane::grpc::AddUserReply* response) override;

  grpc::Status AddQos(grpc::ServerContext* context,
                      const crane::grpc::AddQosRequest* request,
                      crane::grpc::AddQosReply* response) override;

  grpc::Status AddWckey(grpc::ServerContext* context,
                        const crane::grpc::AddWckeyRequest* request,
                        crane::grpc::AddWckeyReply* response) override;

  grpc::Status ModifyAccount(
      grpc::ServerContext* context,
      const crane::grpc::ModifyAccountRequest* request,
      crane::grpc::ModifyAccountReply* response) override;

  grpc::Status ModifyUser(grpc::ServerContext* context,
                          const crane::grpc::ModifyUserRequest* request,
                          crane::grpc::ModifyUserReply* response) override;

  grpc::Status ModifyQos(grpc::ServerContext* context,
                         const crane::grpc::ModifyQosRequest* request,
                         crane::grpc::ModifyQosReply* response) override;

  grpc::Status ModifyDefaultWckey(
      grpc::ServerContext* context,
      const crane::grpc::ModifyDefaultWckeyRequest* request,
      crane::grpc::ModifyDefaultWckeyReply* response) override;

  grpc::Status QueryAccountInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryAccountInfoRequest* request,
      crane::grpc::QueryAccountInfoReply* response) override;

  grpc::Status QueryUserInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryUserInfoRequest* request,
      crane::grpc::QueryUserInfoReply* response) override;

  grpc::Status QueryWckeyInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryWckeyInfoRequest* request,
      crane::grpc::QueryWckeyInfoReply* response) override;

  grpc::Status QueryQosInfo(grpc::ServerContext* context,
                            const crane::grpc::QueryQosInfoRequest* request,
                            crane::grpc::QueryQosInfoReply* response) override;

  grpc::Status DeleteAccount(
      grpc::ServerContext* context,
      const crane::grpc::DeleteAccountRequest* request,
      crane::grpc::DeleteAccountReply* response) override;

  grpc::Status DeleteUser(grpc::ServerContext* context,
                          const crane::grpc::DeleteUserRequest* request,
                          crane::grpc::DeleteUserReply* response) override;

  grpc::Status DeleteQos(grpc::ServerContext* context,
                         const crane::grpc::DeleteQosRequest* request,
                         crane::grpc::DeleteQosReply* response) override;

  grpc::Status DeleteWckey(grpc::ServerContext* context,
                           const crane::grpc::DeleteWckeyRequest* request,
                           crane::grpc::DeleteWckeyReply* response) override;

  grpc::Status BlockAccountOrUser(
      grpc::ServerContext* context,
      const crane::grpc::BlockAccountOrUserRequest* request,
      crane::grpc::BlockAccountOrUserReply* response) override;

  grpc::Status ResetUserCredential(
      grpc::ServerContext* context,
      const crane::grpc::ResetUserCredentialRequest* request,
      crane::grpc::ResetUserCredentialReply* response) override;

  grpc::Status QueryTxnLog(grpc::ServerContext* context,
                           const crane::grpc::QueryTxnLogRequest* request,
                           crane::grpc::QueryTxnLogReply* response) override;

  grpc::Status AddOrModifyLicenseResource(
      grpc::ServerContext* context,
      const crane::grpc::AddOrModifyLicenseResourceRequest* request,
      crane::grpc::AddOrModifyLicenseResourceReply* response) override;

  grpc::Status DeleteLicenseResource(
      grpc::ServerContext* context,
      const crane::grpc::DeleteLicenseResourceRequest* request,
      crane::grpc::DeleteLicenseResourceReply* response) override;

  grpc::Status QueryLicenseResource(
      grpc::ServerContext* context,
      const crane::grpc::QueryLicenseResourceRequest* request,
      crane::grpc::QueryLicenseResourceReply* response) override;

  grpc::Status QueryClusterInfo(
      grpc::ServerContext* context,
      const crane::grpc::QueryClusterInfoRequest* request,
      crane::grpc::QueryClusterInfoReply* response) override;

  grpc::Status CreateReservation(
      grpc::ServerContext* context,
      const crane::grpc::CreateReservationRequest* request,
      crane::grpc::CreateReservationReply* response) override;

  grpc::Status DeleteReservation(
      grpc::ServerContext* context,
      const crane::grpc::DeleteReservationRequest* request,
      crane::grpc::DeleteReservationReply* response) override;

  grpc::Status PowerStateChange(
      grpc::ServerContext* context,
      const crane::grpc::PowerStateChangeRequest* request,
      crane::grpc::PowerStateChangeReply* response) override;

  grpc::Status EnableAutoPowerControl(
      grpc::ServerContext* context,
      const crane::grpc::EnableAutoPowerControlRequest* request,
      crane::grpc::EnableAutoPowerControlReply* response) override;

  grpc::Status SignUserCertificate(
      grpc::ServerContext* context,
      const crane::grpc::SignUserCertificateRequest* request,
      crane::grpc::SignUserCertificateResponse* response) override;

  grpc::Status ConfirmUserCertificate(
      grpc::ServerContext* context,
      const crane::grpc::ConfirmUserCertificateRequest* request,
      crane::grpc::ConfirmUserCertificateResponse* response) override;

  grpc::Status AttachContainerStep(
      grpc::ServerContext* context,
      const crane::grpc::AttachContainerStepRequest* request,
      crane::grpc::AttachContainerStepReply* response) override;

  grpc::Status ExecInContainerStep(
      grpc::ServerContext* context,
      const crane::grpc::ExecInContainerStepRequest* request,
      crane::grpc::ExecInContainerStepReply* response) override;

  ::grpc::Status QueryJobSummary(
      ::grpc::ServerContext* context,
      const ::crane::grpc::QueryJobSummaryRequest* request,
      ::grpc::ServerWriter<::crane::grpc::QueryJobSummaryReply>* writer)
      override;
  grpc::Status QueryJobSizeSummary(
      ::grpc::ServerContext* context,
      const ::crane::grpc::QueryJobSizeSummaryRequest* request,
      ::grpc::ServerWriter<::crane::grpc::QueryJobSizeSummaryReply>* writer)
      override;

 private:
  static std::expected<std::string, std::string> VerifyCertAndUID_(
      const grpc::ServerContext* context, uint32_t uid);
  static std::optional<std::string> CheckCertAndUIDAllowed_(
      const grpc::ServerContext* context, uint32_t uid);

  CtldServer* m_ctld_server_;
};

/***
 * Note: There should be only ONE instance of CtldServer!!!!
 */
class CtldServer {
 public:
  /***
   * User must make sure that this constructor is called only once!
   */
  CtldServer() = default;

  // Session routes exist during scheduler recovery, before RPC admission.
  void Start(const Config::CraneCtldListenConf& listen_conf);
  void RestoreInteractiveStep(CommonStepInCtld* step);

  void Wait() { m_server_->Wait(); }

 private:
  InteractiveMeta MakeInteractiveMeta(const std::string& cfored_name);
  std::shared_ptr<StreamWriterProxy> GetStreamProxy(
      const std::string& cfored_name);

  template <typename K, typename V,
            typename Hash = absl::container_internal::hash_default_hash<K>>
  using HashMap = absl::flat_hash_map<K, V, Hash>;

  template <typename K,
            typename Hash = absl::container_internal::hash_default_hash<K>>
  using HashSet = absl::flat_hash_set<K, Hash>;

  using Mutex = util::mutex;

  // internal
  Mutex m_mtx_;
  HashMap<std::string /* cfored_name */,
          HashMap<job_id_t, std::unordered_set<step_id_t>>>
      m_cfored_running_jobs_ ABSL_GUARDED_BY(m_mtx_);

  Mutex m_stream_proxy_mtx_;
  HashMap<std::string /* cfored_name */, std::shared_ptr<StreamWriterProxy>>
      m_cfored_stream_proxy_map_ ABSL_GUARDED_BY(m_stream_proxy_mtx_);

  std::unique_ptr<CtldForInternalServiceImpl> m_internal_service_impl_;
  std::unique_ptr<Server> m_internal_server_;

  friend class CtldForInternalServiceImpl;
  friend class CforedStreamTest;

  // external
  std::unique_ptr<CraneCtldServiceImpl> m_service_impl_;
  std::unique_ptr<Server> m_server_;

  inline static std::mutex s_signal_cv_mtx_;
  inline static std::condition_variable s_signal_cv_;
  static void signal_handler_func(int) { s_signal_cv_.notify_one(); };

  friend class CraneCtldServiceImpl;
};

}  // namespace Ctld

inline std::unique_ptr<Ctld::CtldServer> g_ctld_server;
