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

#include "PmixUcxClient.h"

#include "crane/Logger.h"

namespace pmix {

#ifdef HAVE_UCX

PmixUcxStub::~PmixUcxStub() { Close(); }

void PmixUcxStub::Close() {
  if (!m_ep_) return;

  ucp_request_param_t param{};
  param.op_attr_mask = UCP_OP_ATTR_FIELD_FLAGS;
  param.flags = UCP_EP_CLOSE_FLAG_FORCE;

  void* req = ucp_ep_close_nbx(m_ep_, &param);

  if (UCS_PTR_IS_PTR(req)) {
    ucs_status_t st = UCS_INPROGRESS;
    while (st == UCS_INPROGRESS) {
      ucp_worker_progress(m_client_->m_ucp_worker_);
      st = ucp_request_check_status(req);
    }
    ucp_request_free(req);
  } else if (UCS_PTR_IS_ERR(req)) {
    CRANE_WARN("ucp_ep_close_nbx error: {}",
               ucs_status_string(UCS_PTR_STATUS(req)));
  }
  m_ep_ = nullptr;
}

void PmixUcxStub::SendMessage_(PmixUcxMsgType type, std::string data,
                               AsyncCallback callback) {
  std::unique_lock lock(m_outbox_->mutex);
  if (!m_outbox_->wake) {
    lock.unlock();
    callback(false);
    return;
  }
  m_outbox_->pending.push_back(std::make_unique<PmixSendCtx>(
      this, type, std::move(data), std::move(callback)));
  m_outbox_->wake();
}

bool PmixUcxClient::PostSends() {
  decltype(m_outbox_->pending) pending;
  {
    std::lock_guard lock(m_outbox_->mutex);
    if (!m_outbox_->wake) return false;
    pending.swap(m_outbox_->pending);
  }
  for (auto& ctx : pending) {
    auto* peer = ctx->peer;
    peer->Post_(ctx.release());
  }
  return true;
}

void PmixUcxClient::StopSending() {
  std::lock_guard lock(m_outbox_->mutex);
  // Wake while holding the lock so the loop cannot close the handle early.
  if (m_outbox_->wake) m_outbox_->wake();
  m_outbox_->wake = {};
  for (auto& ctx : m_outbox_->pending)
    m_send_cb_queue_.enqueue({std::move(ctx->callback), false});
  m_outbox_->pending.clear();
}

void PmixUcxStub::Post_(PmixSendCtx* ctx) {
  if (!m_ep_) {
    ucp_ep_params_t ep_params{};
    ep_params.field_mask = UCP_EP_PARAM_FIELD_REMOTE_ADDRESS |
                           UCP_EP_PARAM_FIELD_ERR_HANDLING_MODE;
    ep_params.err_mode = UCP_ERR_HANDLING_MODE_PEER;
    ep_params.address =
        reinterpret_cast<const ucp_address_t*>(m_address_.data());
    auto status = ucp_ep_create(m_client_->m_ucp_worker_, &ep_params, &m_ep_);
    if (status != UCS_OK) {
      m_ep_ = nullptr;
      SendHandle_(nullptr, status, ctx);
      return;
    }
    m_address_.clear();
  }
  const ucp_tag_t tag = (static_cast<uint64_t>(ctx->type) << kTagTypeShift) | 1;
  ucp_request_param_t param{};
  param.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK | UCP_OP_ATTR_FIELD_USER_DATA;
  param.cb.send = SendHandle_;
  param.user_data = ctx;
  void* request = ucp_tag_send_nbx(m_ep_, ctx->buffer.data(),
                                   ctx->buffer.size(), tag, &param);
  if (!UCS_PTR_IS_PTR(request))
    SendHandle_(nullptr, UCS_PTR_STATUS(request), ctx);
}

void PmixUcxStub::SendHandle_(void* request, ucs_status_t status,
                              void* user_data) {
  std::unique_ptr<PmixSendCtx> ctx(static_cast<PmixSendCtx*>(user_data));
  if (status != UCS_OK)
    CRANE_ERROR("UCX send failed: {}", ucs_status_string(status));
  auto* client = ctx->peer->m_client_;
  client->m_send_cb_queue_.enqueue(
      {std::move(ctx->callback), status == UCS_OK});
  if (client->m_notify_fn_) client->m_notify_fn_();
  if (request) ucp_request_free(request);
}

#  define PMIX_STUB_SEND(msg_type, req_obj, cb)                  \
    do {                                                         \
      std::string _data;                                         \
      if (!(req_obj).SerializeToString(&_data)) {                \
        CRANE_ERROR("Failed to serialize " #req_obj);            \
        (cb)(false);                                             \
        return;                                                  \
      }                                                          \
      SendMessage_((msg_type), std::move(_data), std::move(cb)); \
    } while (0)

void PmixUcxStub::SendPmixRingMsgNoBlock(
    const crane::grpc::mpi::pmix::SendPmixRingMsgReq& req, AsyncCallback cb) {
  PMIX_STUB_SEND(PmixUcxMsgType::PMIX_UCX_SEND_PMIX_RING_MSG, req, cb);
}
void PmixUcxStub::PmixTreeUpwardForwardNoBlock(
    const crane::grpc::mpi::pmix::PmixTreeUpwardForwardReq& req,
    AsyncCallback cb) {
  PMIX_STUB_SEND(PmixUcxMsgType::PMIX_UCX_TREE_UPWARD_FORWARD, req, cb);
}
void PmixUcxStub::PmixTreeDownwardForwardNoBlock(
    const crane::grpc::mpi::pmix::PmixTreeDownwardForwardReq& req,
    AsyncCallback cb) {
  PMIX_STUB_SEND(PmixUcxMsgType::PMIX_UCX_TREE_DOWNWARD_FORWARD, req, cb);
}
void PmixUcxStub::PmixDModexRequestNoBlock(
    const crane::grpc::mpi::pmix::PmixDModexRequestReq& req, AsyncCallback cb) {
  PMIX_STUB_SEND(PmixUcxMsgType::PMIX_UCX_DMDEX_REQUEST, req, cb);
}
void PmixUcxStub::PmixDModexResponseNoBlock(
    const crane::grpc::mpi::pmix::PmixDModexResponseReq& req,
    AsyncCallback cb) {
  PMIX_STUB_SEND(PmixUcxMsgType::PMIX_UCX_DMDEX_RESPONSE, req, cb);
}
#  undef PMIX_STUB_SEND

std::shared_ptr<PmixStub> PmixUcxClient::CreateStub(
    const CranedId&, const std::string& addr_bytes) {
  return std::make_shared<PmixUcxStub>(this, m_outbox_, addr_bytes);
}

#endif
}  // namespace pmix
