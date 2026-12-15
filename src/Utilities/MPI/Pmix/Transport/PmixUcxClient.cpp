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

PmixUcxStub::PmixUcxStub(PmixUcxClient* client) : m_client_(client) {}

PmixUcxStub::~PmixUcxStub() { Close(); }

void PmixUcxStub::Close() {
  std::lock_guard lock(m_mutex_);
  if (!m_ep_) return;

  ucp_request_param_t param{};
  param.op_attr_mask = UCP_OP_ATTR_FIELD_FLAGS;
  param.flags = UCP_EP_CLOSE_FLAG_FORCE;

  // MULTI mode: no external lock required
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
  std::unique_lock lock(m_mutex_);
  if (!m_ep_) {
    lock.unlock();
    callback(false);
    return;
  }
  const ucp_tag_t tag =
      (static_cast<uint64_t>(type) << kTagTypeShift) | (1ULL & kTagLowMask);

  auto* ctx = new PmixSendCtx{std::move(callback), std::move(data), m_client_};
  const void* buf = ctx->buffer.data();
  const size_t len = ctx->buffer.size();

  ucp_request_param_t param{};
  param.op_attr_mask = UCP_OP_ATTR_FIELD_CALLBACK | UCP_OP_ATTR_FIELD_USER_DATA;
  param.cb.send = SendHandle_;
  param.user_data = ctx;

  // MULTI mode: direct call, thread-safe
  void* req = ucp_tag_send_nbx(m_ep_, buf, len, tag, &param);

  ucp_worker_signal(m_client_->m_ucp_worker_);

  if (req == nullptr || req == reinterpret_cast<void*>(UCS_OK)) {
    m_client_->m_send_cb_queue_.enqueue({std::move(ctx->callback), true});
    delete ctx;
    if (m_client_->m_notify_fn_) m_client_->m_notify_fn_();
  } else if (UCS_PTR_IS_ERR(req)) {
    CRANE_ERROR("ucp_tag_send_nbx failed: {}",
                ucs_status_string(UCS_PTR_STATUS(req)));
    m_client_->m_send_cb_queue_.enqueue({std::move(ctx->callback), false});
    delete ctx;
    if (m_client_->m_notify_fn_) m_client_->m_notify_fn_();
  }
  // else: async — SendHandle_ is responsible for enqueuing + notification
}

void PmixUcxStub::SendHandle_(void* request, ucs_status_t status,
                              void* user_data) {
  auto* ctx = static_cast<PmixSendCtx*>(user_data);
  if (ctx) {
    if (status != UCS_OK) {
      CRANE_ERROR("UCX async send failed: {}", ucs_status_string(status));
    }
    if (ctx->client) {
      ctx->client->m_send_cb_queue_.enqueue(
          {std::move(ctx->callback), status == UCS_OK});
      if (ctx->client->m_notify_fn_) ctx->client->m_notify_fn_();
    } else {
      ctx->callback(status == UCS_OK);
    }
    delete ctx;
  }
  if (UCS_PTR_IS_PTR(request)) ucp_request_free(request);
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
    const CranedId& craned_id, const std::string& addr_bytes) {
  if (m_ucp_worker_ == nullptr) {
    CRANE_WARN("UCX worker not initialized yet for peer {}", craned_id);
    return nullptr;
  }

  const auto* server_addr =
      reinterpret_cast<const ucp_address_t*>(addr_bytes.data());

  auto stub = std::make_shared<PmixUcxStub>(this);

  ucp_ep_params_t ep_params{};
  ep_params.field_mask =
      UCP_EP_PARAM_FIELD_REMOTE_ADDRESS | UCP_EP_PARAM_FIELD_ERR_HANDLING_MODE;
  ep_params.err_mode = UCP_ERR_HANDLING_MODE_PEER;
  ep_params.address = server_addr;

  ucs_status_t status = ucp_ep_create(m_ucp_worker_, &ep_params, &stub->m_ep_);
  if (status != UCS_OK) {
    CRANE_ERROR("ucp_ep_create for {} failed: {}", craned_id,
                ucs_status_string(status));
    return nullptr;
  }

  return stub;
}

#endif
}  // namespace pmix
