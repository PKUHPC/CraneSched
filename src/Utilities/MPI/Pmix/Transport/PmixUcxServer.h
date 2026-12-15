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

#include "Collective/CollectiveManager.h"
#include "ModexManager.h"
#include "PmixAsyncServer.h"
#include "StepControlClient.h"
#include "Types.h"
#include "concurrentqueue/concurrentqueue.h"
#include "uvw/async.h"
#include "uvw/loop.h"
#include "uvw/poll.h"

#ifdef HAVE_UCX
#  include <ucp/api/ucp.h>

#endif

#include <atomic>
#include <deque>
#include <thread>
#include <unordered_set>

namespace pmix {

class PmixUcxServer;
class PmixUcxClient;

#ifdef HAVE_UCX
struct PmixUcxReq {
  PmixUcxMsgType type{};
  std::string data;
  PmixUcxServer* self{nullptr};
  void* handle{};
  ucs_status_t status{};
};
#endif

class PmixUcxServiceImpl {
 public:
  explicit PmixUcxServiceImpl(ModexManager* dmodex_mgr,
                              CollectiveManager* pmix_state)
      : m_modex_manager_(dmodex_mgr), m_collective_manager_(pmix_state) {}

#ifdef HAVE_UCX
  void SendPmixRingMsg(const std::string& data);
  void PmixTreeUpwardForward(const std::string& data);
  void PmixTreeDownwardForward(const std::string& data);
  void PmixDModexRequest(const std::string& data);
  void PmixDModexResponse(const std::string& data);
#endif

 private:
  ModexManager* m_modex_manager_;
  CollectiveManager* m_collective_manager_;
};

class PmixUcxServer : public PmixAsyncServer {
 public:
#ifdef HAVE_UCX
  // main_uvw_loop — the PmixServer's primary uvw loop used to create the
  //   cross-thread async handle (m_pmix_async_).
  // ucx_client — the companion UCX client; injected here so Init() never
  //   needs to call PmixServer::GetInstance().
  explicit PmixUcxServer(ModexManager* dmodex_mgr,
                         CollectiveManager* pmix_state,
                         mpi::StepControlClient* craned_client,
                         uvw::loop* main_uvw_loop, PmixUcxClient* ucx_client)
      : m_modex_manager_(dmodex_mgr),
        m_collective_manager_(pmix_state),
        m_step_client_(craned_client),
        m_main_uvw_loop_(main_uvw_loop),
        m_ucx_client_(ucx_client) {}

  ~PmixUcxServer() override { Shutdown(); }

  bool Init(const Config& config) override;
  void Shutdown() override;
  void Wait() override {}

 private:
  bool InitWorker_();
  void DestroyWorker_();
  void OnUcxReadable_();

  void RegisterReceivesAllTypes_();
  void RegisterReceivesForType_(PmixUcxMsgType type, int count);

  static void RecvHandle_(void* request, ucs_status_t status,
                          const ucp_tag_recv_info_t* info, void* user_data);

  void EvCleanUcxProcessReqQueueCb_();

  void DrainReceives_();

  ucp_context_h m_ucp_context_{nullptr};
  ucp_worker_h m_ucp_worker_{nullptr};
  ucp_address_t* m_ucx_addr_{nullptr};
  size_t m_ucx_alen_{0};
  int m_server_fd_{-1};

  std::unique_ptr<PmixUcxServiceImpl> m_service_impl_;

  ModexManager* m_modex_manager_;
  CollectiveManager* m_collective_manager_;
  mpi::StepControlClient* m_step_client_;
  uvw::loop* m_main_uvw_loop_{nullptr};   // injected, not owned
  PmixUcxClient* m_ucx_client_{nullptr};  // injected, not owned

  std::shared_ptr<uvw::loop> m_ucx_loop_;
  std::thread m_ucx_thread_;
  std::shared_ptr<uvw::poll_handle> m_ucx_poll_;
  std::shared_ptr<uvw::async_handle> m_ucx_async_;

  std::shared_ptr<uvw::async_handle> m_pmix_async_;

  moodycamel::ConcurrentQueue<PmixUcxReq*> m_req_queue_;

  // Only the progress loop (or Init/Shutdown outside its lifetime) owns
  // the handles. A completion may arrive before the post returns.
  std::deque<PmixUcxReq*> m_completed_;
  std::unordered_set<void*> m_receives_;
  std::atomic<bool> m_shutdown_{false};

  friend class PmixUcxServiceImpl;
#endif
};

}  // namespace pmix
