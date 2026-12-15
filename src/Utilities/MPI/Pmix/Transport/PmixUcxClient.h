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

#include "PmixClient.h"
#include "Types.h"
#include "concurrentqueue/concurrentqueue.h"
#include "protos/mpi/Pmix.grpc.pb.h"

#ifdef HAVE_UCX
#  include <ucp/api/ucp.h>
#endif

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

namespace pmix {

class PmixUcxClient;

#ifdef HAVE_UCX

struct PmixSendCtx {
  AsyncCallback callback;
  std::string buffer;  // owned — valid until SendHandle_ fires
  PmixUcxClient* client{nullptr};
};
#endif

class PmixUcxStub : public PmixStub {
 public:
  explicit PmixUcxStub(PmixUcxClient* client);

#ifdef HAVE_UCX
  ~PmixUcxStub() override;

  void SendPmixRingMsgNoBlock(
      const crane::grpc::mpi::pmix::SendPmixRingMsgReq& request,
      AsyncCallback callback) override;

  void PmixTreeUpwardForwardNoBlock(
      const crane::grpc::mpi::pmix::PmixTreeUpwardForwardReq& request,
      AsyncCallback callback) override;

  void PmixTreeDownwardForwardNoBlock(
      const crane::grpc::mpi::pmix::PmixTreeDownwardForwardReq& request,
      AsyncCallback callback) override;

  void PmixDModexRequestNoBlock(
      const crane::grpc::mpi::pmix::PmixDModexRequestReq& request,
      AsyncCallback callback) override;

  void PmixDModexResponseNoBlock(
      const crane::grpc::mpi::pmix::PmixDModexResponseReq& request,
      AsyncCallback callback) override;

 private:
  // Serialize payload → apply tag → post async send
  void SendMessage_(PmixUcxMsgType type, std::string data,
                    AsyncCallback callback);

  static void SendHandle_(void* request, ucs_status_t status, void* user_data);

  void Close();
  std::mutex m_mutex_;
  PmixUcxClient* m_client_;  // non-owning
  ucp_ep_h m_ep_{nullptr};

  friend class PmixUcxClient;
#endif  // HAVE_UCX
};

class PmixUcxClient : public PmixClient {
 public:
  explicit PmixUcxClient(const StepInfo& step)
      : PmixClient(step.node_list, step.craned_id) {}

#ifdef HAVE_UCX
  ~PmixUcxClient() override { CloseEndpoints(); }
  void CloseEndpoints() {
    // A modex callback can retain a stub past worker shutdown.
    ClearEndpoints(
        [](PmixStub& stub) { static_cast<PmixUcxStub&>(stub).Close(); });
    m_ucp_worker_ = nullptr;
  }

  void InitUcxWorker(ucp_worker_h worker) { m_ucp_worker_ = worker; }

  void SetNotifyFn(std::function<void()> fn) { m_notify_fn_ = std::move(fn); }

  void DrainSendCallbacks() {
    std::pair<AsyncCallback, bool> item;
    while (m_send_cb_queue_.try_dequeue(item)) {
      item.first(item.second);
    }
  }

 private:
  std::shared_ptr<PmixStub> CreateStub(const CranedId& id,
                                       const std::string& addr_bytes) override;
  ucp_worker_h m_ucp_worker_{nullptr};

  moodycamel::ConcurrentQueue<std::pair<AsyncCallback, bool>> m_send_cb_queue_;

  std::function<void()> m_notify_fn_;

  friend class PmixUcxStub;
#endif  // HAVE_UCX
};
}  // namespace pmix
