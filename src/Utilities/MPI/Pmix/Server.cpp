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

#include "Server.h"

#ifdef HAVE_PMIX
#  include <pmix.h>
#endif

#include <algorithm>

#include "Collective/Collective.h"
#include "Transport/PmixGrpcClient.h"
#include "Transport/PmixGrpcServer.h"

#ifdef HAVE_UCX
#  include "Transport/PmixUcxClient.h"
#  include "Transport/PmixUcxServer.h"
#endif

#include "absl/strings/str_split.h"
#include "absl/synchronization/blocking_counter.h"
#include "crane/OS.h"
#include "crane/String.h"
#include "fmt/printf.h"

namespace pmix {

// Singleton definition — one per process, set by Init(), cleared by
// ~PmixServer().
#ifdef HAVE_PMIX
std::atomic<PmixServer*> PmixServer::s_instance_{nullptr};
#endif

PmixServer::~PmixServer() { Shutdown_(); }

void PmixServer::Shutdown_() {
#ifdef HAVE_PMIX
  m_published_client_.store(nullptr, std::memory_order_release);
  if (m_uvw_thread_.joinable()) {
    m_shutdown_handle_->send();
    m_uvw_thread_.join();
  }

  DeregisterErrHandler_();

  // Drain all active collectives and pending dmodex requests before destroying
  // PmixClient.  Any in-flight gRPC callbacks that still hold a
  // shared_ptr<Collective> (via 'self') will see a stale seq and take the
  // early-return path, so they will NOT dereference the raw m_pmix_client_
  // pointer after it is reset below.
  if (m_collective_manager_) m_collective_manager_->AbortAll();
  if (m_modex_manager_) m_modex_manager_->DrainAllRequests();

  // Only finalize when PMIx_server_init() succeeded. Init() leaves teardown to
  // ~PmixServer() so StepInstance::ResetMpiRuntime() can drain concurrent
  // DeliverMpiEndpoints() calls before releasing peer transport state.
  if (m_pmix_inited_) {
    // Deregister the nspace before finalizing so that PMIx forces all pending
    // client connections (including those waiting for in-flight fence/modex
    // operations) to be torn down.  Without this, PMIx_server_finalize() can
    // block indefinitely when a peer's kRing message arrived just before
    // PMIx_Abort was called, leaving a collective stuck in PROGRESS state with
    // no local contribution ever coming.
    if (m_nspace_registered_ && !m_step_info_.nspace.empty()) {
      // PMIx_server_deregister_nspace() returns void; completion is signalled
      // exclusively through the callback (PmixOperationCallback →
      // BlockingCounter).
      absl::BlockingCounter bc(1);
      PMIx_server_deregister_nspace(m_step_info_.nspace.c_str(),
                                    PmixOperationCallback, &bc);
      bc.Wait();
      m_nspace_registered_ = false;
    }
    int rc = PMIx_server_finalize();
    if (rc != PMIX_SUCCESS)
      CRANE_ERROR("Failed to finalize PMIx server: {}", PMIx_Error_string(rc));
    m_pmix_inited_ = false;
  }

  // Clear the singleton before tearing down members so callbacks cannot observe
  // partially destroyed state.
  PmixServer* expected = this;
  s_instance_.compare_exchange_strong(expected, nullptr);

  m_pmix_async_server_.reset();
  m_modex_manager_.reset();
  m_collective_manager_.reset();
  m_pmix_client_.reset();
  m_step_client_.reset();

  CRANE_TRACE("[Step#{}.{}] Finalize PmixServer.", m_step_info_.job_id,
              m_step_info_.step_id);

  if (!m_step_info_.server_tmpdir.empty())
    util::os::DeleteFolders(m_step_info_.server_tmpdir);
#endif
}

bool PmixServer::Init(const Config& config, const crane::grpc::StepToD& step) {
  m_enable_slurm_compatible_env_ = config.EnableSlurmCompatibleEnv;
#ifdef HAVE_PMIX
  CRANE_TRACE("[Step#{}.{}] Initializing PmixServer...", step.job_id(),
              step.step_id());
  m_uvw_loop_ = uvw::loop::create();

  if (!InfoSet_(config, step)) return false;

  if (!PmixInit_()) return false;

  // ConnInit_ creates m_pmix_client_ and m_step_client_ first, then
  // injects them into m_modex_manager_ and m_collective_manager_.
  if (!ConnInit_(config)) goto err_conn;

  CRANE_TRACE("[Step#{}.{}] PmixServer conn initialized.", step.job_id(),
              step.step_id());

  m_cleanup_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();

  m_cleanup_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        // Periodically clean up timed-out direct-modex requests.
        m_modex_manager_->CleanupTimeoutRequests();
        // Periodically abort collectives that have been stalled too long.
        m_collective_manager_->CleanupTimedOut(m_timeout_);
      });

  m_cleanup_timer_handle_->start(m_timeout_, m_timeout_);

  m_shutdown_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_shutdown_handle_->on<uvw::async_event>(
      [](const uvw::async_event&, uvw::async_handle& handle) {
        handle.parent().walk([](auto&& resource) { resource.close(); });
        handle.parent().stop();
      });
  m_uvw_thread_ = std::thread([this] {
    util::SetCurrentThreadName("PmixLoop");
    m_uvw_loop_->run();
  });

  if (!JobSet_()) goto err_thread;

  CRANE_INFO("Launch the PMIx server, dir: {}, version {}.{}.{}",
             m_step_info_.server_tmpdir, PMIX_VERSION_MAJOR, PMIX_VERSION_MINOR,
             PMIX_VERSION_RELEASE);

  // Only register the singleton after full initialization succeeds.
  s_instance_.store(this);
  return true;

err_thread:
err_conn:
  // Stop publishing the peer client immediately, but defer Shutdown_() to
  // ~PmixServer() so StepInstance::ResetMpiRuntime() can drain any in-flight
  // DeliverMpiEndpoints() -> ReceivePeers() calls before transport teardown.
  m_published_client_.store(nullptr, std::memory_order_release);
  return false;
#else
  CRANE_ERROR("PMIx support is not enabled in this build.");
  return false;
#endif
}

#ifdef HAVE_PMIX
bool PmixServer::ConnInit_(const Config& config) {
  // Phase 1: Create the transport client and craned client so they can be
  // injected into state objects in Phase 2.
  m_step_client_ = std::make_unique<mpi::StepControlClient>(
      m_step_info_.job_id, m_step_info_.step_id, m_step_info_.craned_id,
      m_step_info_.node_list, crane::grpc::mpi::PROTOCOL_PMIX);
  m_step_client_->InitChannelAndStub(config.CranedUnixSocketPath);

  if (m_step_info_.pmix_direct_conn_ucx == "true") {
#  ifdef HAVE_UCX
    m_pmix_client_ = std::make_unique<PmixUcxClient>(m_step_info_.node_num);
    CRANE_TRACE(
        "Using UCX for PMIx communication as CranePmixDirectConnUcx is set to "
        "true.");
#  else
    CRANE_ERROR(
        "UCX support is not enabled in this build, cannot use UCX for PMIx "
        "communication.");
    return false;
#  endif
  } else {
    m_pmix_client_ =
        std::make_unique<PmixGrpcClient>(m_step_info_.node_num, config);
    CRANE_TRACE("Using gRPC for PMIx communication as default.");
  }

  // Phase 2: Create state objects now that the client pointers are available,
  // injecting them so the objects never need to call GetInstance().
  m_modex_manager_ = std::make_unique<ModexManager>(
      m_step_info_, m_pmix_client_.get(), m_timeout_);
  m_collective_manager_ = std::make_unique<CollectiveManager>(
      m_step_info_, m_pmix_client_.get(), m_step_client_.get());

  // Phase 3: Create and initialize the async server.
  if (m_step_info_.pmix_direct_conn_ucx == "true") {
#  ifdef HAVE_UCX
    auto* ucx_client = dynamic_cast<PmixUcxClient*>(m_pmix_client_.get());
    m_pmix_async_server_ = std::make_unique<PmixUcxServer>(
        m_modex_manager_.get(), m_collective_manager_.get(),
        m_step_client_.get(), m_uvw_loop_.get(), ucx_client);
#  endif
  } else {
    m_pmix_async_server_ = std::make_unique<PmixGrpcServer>(
        m_modex_manager_.get(), m_collective_manager_.get(),
        m_step_client_.get());
  }

  // Publish the client before registering the listening endpoint so peer
  // deliveries arriving during ConnInit_ observe initialized state safely.
  m_published_client_.store(m_pmix_client_.get(), std::memory_order_release);
  if (!m_pmix_async_server_->Init(config)) return false;

  // Ensure all peer stubs are ready before proceeding.
  if (!m_pmix_client_->WaitAllStubReady()) {
    CRANE_ERROR(
        "Not all PMIx stubs are ready after waiting, node_num={}, "
        "channel_count={}",
        m_step_info_.node_num, m_pmix_client_->GetChannelCount());
    return false;
  }

  return true;
}

bool PmixServer::PmixInit_() {
  if (!util::os::CreateFolders(m_step_info_.server_tmpdir)) return false;

  if (!m_step_info_.cli_tmpdir.empty()) {
    if (!util::os::CreateFolders(m_step_info_.cli_tmpdir)) return false;
  }

  pmix_status_t rc;

  pmix_info_t* server_info;
  int server_info_size = 2;
  if (PMIX_VERSION_MAJOR < 5) ++server_info_size;
#  ifdef PMIX_HOSTNAME_KEEP_FQDN
  ++server_info_size;
#  endif

  PMIX_INFO_CREATE(server_info, server_info_size);
  int index = 0;
  if (PMIX_VERSION_MAJOR < 5)
    PMIX_INFO_LOAD(&server_info[index++], PMIX_USERID, &m_step_info_.uid,
                   PMIX_UINT32);
#  ifdef PMIX_HOSTNAME_KEEP_FQDN
  // PMIx 5 otherwise shortens FQDN node-map entries. Its legacy peer encoding
  // sends local node keys only when the server and namespace hostnames match.
  bool keep_fqdn = true;
  PMIX_INFO_LOAD(&server_info[index++], PMIX_HOSTNAME_KEEP_FQDN, &keep_fqdn,
                 PMIX_BOOL);
#  endif

  PMIX_INFO_LOAD(&server_info[index++], PMIX_SERVER_TMPDIR,
                 m_step_info_.server_tmpdir.c_str(), PMIX_STRING);
  PMIX_INFO_LOAD(&server_info[index], PMIX_HOSTNAME,
                 m_step_info_.node_hostnames[m_step_info_.node_id].c_str(),
                 PMIX_STRING);
  rc = PMIx_server_init(PmixServerCallbacks::Module(), server_info,
                        server_info_size);
  PMIX_INFO_FREE(server_info, server_info_size);
  if (PMIX_SUCCESS != rc) {
    CRANE_ERROR("Pmix Server Init failed with error {}", PMIx_Error_string(rc));
    return false;
  }
  // Mark PMIx as initialized so the destructor knows it must finalize.
  m_pmix_inited_ = true;

  m_errhandler_ref_ = PmixServerCallbacks::RegisterErrHandler();

  return true;
}

void PmixServer::DeregisterErrHandler_() {
  if (!m_pmix_inited_ || !m_errhandler_ref_) return;
  PmixServerCallbacks::DeregisterErrHandler(*m_errhandler_ref_);
  m_errhandler_ref_.reset();
}

#endif

#ifdef HAVE_PMIX
pmix_status_t PmixServer::Abort(const pmix_proc_t* /*pmix_proc*/,
                                void* /*server_object*/, int status,
                                const char msg[], pmix_proc_t /*pmix_procs*/[],
                                size_t /*nprocs*/, pmix_op_cbfunc_t cbfunc,
                                void* cbdata) {
  CRANE_WARN("PMIx Abort invoked: status={}, msg={}", status, msg);
  // Complete pending collectives before terminating the step so PMIx shutdown
  // cannot wait for contributions from ranks that have already exited.
  if (m_collective_manager_) m_collective_manager_->AbortAll();
  if (m_modex_manager_) m_modex_manager_->DrainAllRequests();
  if (m_step_client_) m_step_client_->TerminateSteps();
  if (cbfunc) cbfunc(PMIX_SUCCESS, cbdata);
  return PMIX_SUCCESS;
}

pmix_status_t PmixServer::FenceNb(const pmix_proc_t procs_v2[], size_t nprocs,
                                  const pmix_info_t info[], size_t ninfo,
                                  char* data, size_t ndata,
                                  pmix_modex_cbfunc_t cbfunc, void* cbdata) {
  CRANE_DEBUG("FenceNb: nprocs={}, ndata={}", nprocs, ndata);

  std::vector<pmix_proc_t> procs;
  procs.reserve(nprocs);
  bool collect = false;

  for (size_t i = 0; i < nprocs; i++) procs.emplace_back(procs_v2[i]);

  if (info != nullptr) {
    for (size_t i = 0; i < ninfo; i++) {
      if (strncmp(info[i].key, PMIX_COLLECT_DATA, PMIX_MAX_KEYLEN) == 0) {
        collect = true;
        break;
      }
    }
  }

  if (data == nullptr && ndata > 0) {
    CRANE_ERROR("FenceNb: non-zero ndata={} but null data pointer", ndata);
    cbfunc(PMIX_ERROR, nullptr, 0, cbdata, nullptr, nullptr);
    return PMIX_ERROR;
  }

  auto* srv = this;
  CollectiveType type = ParseCollectiveType(srv->GetFenceType());
  if (type == CollectiveType::kInvalid) {
    type =
        (collect && ndata > 0) ? CollectiveType::kRing : CollectiveType::kTree;
  }

  CRANE_TRACE("FenceNb: selected collective type={}", ToString(type));

  auto coll = srv->GetCollectiveManager()->GetCollective(type, procs);
  if (!coll) {
    CRANE_ERROR("FenceNb: failed to obtain collective object for type={}",
                ToString(type));
    cbfunc(PMIX_ERROR, nullptr, 0, cbdata, nullptr, nullptr);
    return PMIX_ERROR;
  }

  std::string local_data;
  if (data != nullptr && ndata > 0) local_data.assign(data, ndata);
  if (!coll->Contribute(local_data, cbfunc, cbdata)) {
    CRANE_ERROR("FenceNb: failed to contribute local data to collective");
    cbfunc(PMIX_ERROR, nullptr, 0, cbdata, nullptr, nullptr);
    return PMIX_ERROR;
  }

  return PMIX_SUCCESS;
}

pmix_status_t PmixServer::DModex(const pmix_proc_t* proc,
                                 const pmix_info_t* /*info*/, size_t /*ninfo*/,
                                 pmix_modex_cbfunc_t cbfunc, void* cbdata) {
  if (!proc || !cbfunc) return PMIX_ERR_BAD_PARAM;
  if (!m_modex_manager_) return PMIX_ERR_INIT;
  CRANE_DEBUG("DModex: proc=[{}:{}]", proc->nspace, proc->rank);
  if (!m_modex_manager_->Get(proc->nspace, static_cast<int>(proc->rank), cbfunc,
                             cbdata)) {
    CRANE_ERROR("DModex: Get failed for [{}:{}]", proc->nspace, proc->rank);
    // A synchronous error leaves completion to PMIx. Only accepted requests
    // transfer callback ownership to ModexManager.
    return PMIX_ERROR;
  }
  return PMIX_SUCCESS;
}
#endif

namespace {
class PmixRuntime final : public mpi::Runtime {
 public:
  bool Init(const mpi::Config& config,
            const crane::grpc::StepToD& step) override {
    m_config_ = config;
    m_nodes_.assign(step.nodelist().begin(), step.nodelist().end());
    return m_server_.Init(config, step);
  }
  std::optional<mpi::LaunchInfo> PrepareTask(uint32_t rank) override {
    auto env = m_server_.SetupFork(rank);
    if (!env) return std::nullopt;
    mpi::LaunchInfo launch;
    launch.env = std::move(*env);
    return launch;
  }
  bool ReceivePeers(
      const std::vector<std::pair<CranedId, std::string>>& peers) override {
    auto* client = m_server_.GetPmixClient();
    if (!client) return false;
    for (const auto& [id, port] : peers) {
      if (id == m_config_.CranedIdOfThisNode ||
          std::ranges::find(m_nodes_, id) == m_nodes_.end() ||
          !m_config_.CranedIdToNodeHostname.contains(id) ||
          !m_config_.CranedIdToNodeAddr.contains(id))
        return false;
    }
    for (const auto& [id, port] : peers) client->EmplacePmixStub(id, port);
    return true;
  }
  void TaskExited(uint32_t) override {}
  bool Failed() const override { return m_server_.Failed(); }

 private:
  mpi::Config m_config_;
  std::vector<CranedId> m_nodes_;
  pmix::PmixServer m_server_;
};
}  // namespace
std::unique_ptr<mpi::Runtime> CreateRuntime() {
  return std::make_unique<PmixRuntime>();
}

}  // namespace pmix
