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

#include "Callbacks.h"

#ifdef HAVE_PMIX

#  include <pmix.h>

#  include "Collective/Collective.h"
#  include "Server.h"
#  include "absl/synchronization/blocking_counter.h"
#  include "crane/Logger.h"

namespace pmix {
// PMIx invokes these adapters through its C ABI callback table.
#  ifdef HAVE_PMIX
extern "C" {

static int ClientConnectedWrapper(const pmix_proc_t* p, void* s,
                                  pmix_op_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::ClientConnected(p, s, cb, d);
}
static pmix_status_t ClientFinalizedWrapper(const pmix_proc_t* p, void* s,
                                            pmix_op_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::ClientFinalized(p, s, cb, d);
}
static pmix_status_t AbortWrapper(const pmix_proc_t* p, void* s, int st,
                                  const char m[], pmix_proc_t ps[], size_t np,
                                  pmix_op_cbfunc_t cb, void* d) {
  auto* server = PmixServer::GetInstance();
  if (!server) return PMIX_ERR_INIT;
  return server->Abort(p, s, st, m, ps, np, cb, d);
}
static pmix_status_t FenceNbWrapper(const pmix_proc_t pv[], size_t np,
                                    const pmix_info_t inf[], size_t ni,
                                    char* data, size_t nd,
                                    pmix_modex_cbfunc_t cb, void* d) {
  auto* server = PmixServer::GetInstance();
  if (!server) return PMIX_ERR_INIT;
  return server->FenceNb(pv, np, inf, ni, data, nd, cb, d);
}
static pmix_status_t DModexWrapper(const pmix_proc_t* p,
                                   const pmix_info_t inf[], size_t ni,
                                   pmix_modex_cbfunc_t cb, void* d) {
  auto* server = PmixServer::GetInstance();
  if (!server) return PMIX_ERR_INIT;
  return server->DModex(p, inf, ni, cb, d);
}
static pmix_status_t JobControlWrapper(const pmix_proc_t* p,
                                       const pmix_proc_t t[], size_t nt,
                                       const pmix_info_t d2[], size_t nd,
                                       pmix_info_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::JobControl(p, t, nt, d2, nd, cb, d);
}
static pmix_status_t PublishWrapper(const pmix_proc_t* p,
                                    const pmix_info_t inf[], size_t ni,
                                    pmix_op_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::Publish(p, inf, ni, cb, d);
}
static pmix_status_t LookupWrapper(const pmix_proc_t* p, char** k,
                                   const pmix_info_t inf[], size_t ni,
                                   pmix_lookup_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::Lookup(p, k, inf, ni, cb, d);
}
static pmix_status_t UnpublishWrapper(const pmix_proc_t* p, char** k,
                                      const pmix_info_t inf[], size_t ni,
                                      pmix_op_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::Unpublish(p, k, inf, ni, cb, d);
}
static pmix_status_t SpawnWrapper(const pmix_proc_t* p, const pmix_info_t inf[],
                                  size_t ni, const pmix_app_t apps[], size_t na,
                                  pmix_spawn_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::Spawn(p, inf, ni, apps, na, cb, d);
}
static pmix_status_t ConnectWrapper(const pmix_proc_t p[], size_t np,
                                    const pmix_info_t inf[], size_t ni,
                                    pmix_op_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::Connect(p, np, inf, ni, cb, d);
}
static pmix_status_t DisconnectWrapper(const pmix_proc_t p[], size_t np,
                                       const pmix_info_t inf[], size_t ni,
                                       pmix_op_cbfunc_t cb, void* d) {
  return pmix::PmixServerCallbacks::Disconnect(p, np, inf, ni, cb, d);
}
void PmixApplicationCallback(pmix_status_t st, pmix_info_t inf[], size_t ni,
                             void* cbd, pmix_op_cbfunc_t cb, void* cd) {
  pmix::PmixServerCallbacks::AppCb(st, inf, ni, cbd, cb, cd);
}
void PmixOperationCallback(pmix_status_t st, void* cd) {
  pmix::PmixServerCallbacks::OpCb(st, cd);
}

}  // extern "C"

// PMIx server module struct — references only the extern "C" wrappers above.
static pmix_server_module_t s_crane_pmix_module = {
    .client_connected = ClientConnectedWrapper,
    .client_finalized = ClientFinalizedWrapper,
    .abort = AbortWrapper,
    .fence_nb = FenceNbWrapper,
    .direct_modex = DModexWrapper,
    .publish = PublishWrapper,
    .lookup = LookupWrapper,
    .unpublish = UnpublishWrapper,
    .spawn = SpawnWrapper,
    .connect = ConnectWrapper,
    .disconnect = DisconnectWrapper,
    .job_control = JobControlWrapper,
};

#  endif  // HAVE_PMIX

#  ifdef HAVE_PMIX
pmix_server_module_t* PmixServerCallbacks::Module() {
  return &s_crane_pmix_module;
}
#  endif

int PmixServerCallbacks::ClientConnected(const pmix_proc_t* proc,
                                         void* /*server_object*/,
                                         pmix_op_cbfunc_t cbfunc,
                                         void* cbdata) {
  CRANE_DEBUG("ClientConnected: proc=[{}:{}]", proc->nspace, proc->rank);
  if (cbfunc) cbfunc(PMIX_SUCCESS, cbdata);
  return PMIX_SUCCESS;
}

pmix_status_t PmixServerCallbacks::ClientFinalized(const pmix_proc_t* proc,
                                                   void* /*server_object*/,
                                                   pmix_op_cbfunc_t cbfunc,
                                                   void* cbdata) {
  CRANE_DEBUG("ClientFinalized: proc=[{}:{}]", proc->nspace, proc->rank);
  if (cbfunc) cbfunc(PMIX_SUCCESS, cbdata);
  return PMIX_SUCCESS;
}

pmix_status_t PmixServerCallbacks::JobControl(
    const pmix_proc_t* /*proct*/, const pmix_proc_t* /*targets*/,
    size_t /*ntargets*/, const pmix_info_t* /*directives*/, size_t /*ndirs*/,
    pmix_info_cbfunc_t cbfunc, void* cbdata) {
  CRANE_DEBUG("JobControl called (not supported)");
  // PMIx spec requires the completion callback to always be invoked, even when
  // the operation is not supported, so the caller is not left waiting forever.
  if (cbfunc)
    cbfunc(PMIX_ERR_NOT_SUPPORTED, nullptr, 0, cbdata, nullptr, nullptr);
  return PMIX_ERR_NOT_SUPPORTED;
}

pmix_status_t PmixServerCallbacks::Publish(const pmix_proc_t*,
                                           const pmix_info_t[], size_t,
                                           pmix_op_cbfunc_t, void*) {
  return PMIX_ERR_NOT_SUPPORTED;
}

pmix_status_t PmixServerCallbacks::Lookup(const pmix_proc_t*, char**,
                                          const pmix_info_t[], size_t,
                                          pmix_lookup_cbfunc_t, void*) {
  return PMIX_ERR_NOT_SUPPORTED;
}

pmix_status_t PmixServerCallbacks::Unpublish(const pmix_proc_t*, char**,
                                             const pmix_info_t[], size_t,
                                             pmix_op_cbfunc_t, void*) {
  return PMIX_ERR_NOT_SUPPORTED;
}

pmix_status_t PmixServerCallbacks::Spawn(const pmix_proc_t*,
                                         const pmix_info_t[], size_t,
                                         const pmix_app_t[], size_t,
                                         pmix_spawn_cbfunc_t, void*) {
  return PMIX_ERR_NOT_SUPPORTED;
}

pmix_status_t PmixServerCallbacks::Connect(const pmix_proc_t[], size_t,
                                           const pmix_info_t[], size_t,
                                           pmix_op_cbfunc_t, void*) {
  return PMIX_ERR_NOT_SUPPORTED;
}

pmix_status_t PmixServerCallbacks::Disconnect(const pmix_proc_t[], size_t,
                                              const pmix_info_t[], size_t,
                                              pmix_op_cbfunc_t, void*) {
  return PMIX_ERR_NOT_SUPPORTED;
}

void PmixServerCallbacks::AppCb(pmix_status_t status, pmix_info_t[] /*info*/,
                                size_t /*ninfo*/, void* provided_cbdata,
                                pmix_op_cbfunc_t /*cbfunc*/, void* /*cbdata*/) {
  auto* bc = reinterpret_cast<absl::BlockingCounter*>(provided_cbdata);
  bc->DecrementCount();
  CRANE_DEBUG("AppCb: status={}: {}", status, PMIx_Error_string(status));
}

void PmixServerCallbacks::OpCb(pmix_status_t status, void* cbdata) {
  auto* bc = reinterpret_cast<absl::BlockingCounter*>(cbdata);
  bc->DecrementCount();
  CRANE_DEBUG("OpCb: status={}: {}", status, PMIx_Error_string(status));
}

namespace {

struct EventHandlerResult {
  absl::BlockingCounter done{1};
  pmix_status_t status{PMIX_SUCCESS};
  size_t ref{0};
};

extern "C" {
static void EventHandlerOpComplete(pmix_status_t status, void* data) {
  auto* result = static_cast<EventHandlerResult*>(data);
  result->status = status;
  result->done.DecrementCount();
}

static void EventHandlerRegistered(pmix_status_t status, size_t ref,
                                   void* data) {
  static_cast<EventHandlerResult*>(data)->ref = ref;
  EventHandlerOpComplete(status, data);
}

static void ErrHandler(size_t /*evhdlr_registration_id*/, pmix_status_t status,
                       const pmix_proc_t* source, pmix_info_t[] /*info*/,
                       size_t /*ninfo*/, pmix_info_t* /*results*/,
                       size_t /*nresults*/,
                       pmix_event_notification_cbfunc_fn_t cbfunc,
                       void* cbdata) {
  // Per PMIx RFC0002, the resource manager passes a NULL source for
  // system-wide events and internal PMIx server errors.  Guard before
  // dereferencing to avoid a crash in those cases.
  if (source != nullptr) {
    CRANE_ERROR("PMIx error handler invoked: status={}, source=[{}:{}]", status,
                source->nspace, source->rank);
  } else {
    CRANE_ERROR(
        "PMIx error handler invoked: status={}, source=[system/internal]",
        status);
  }
  // PMIx can deliver a cached event during registration, before Init completes.
  if (auto* server = PmixServer::GetInstance();
      server && server->GetStepControlClient()) {
    server->GetStepControlClient()->TerminateSteps();
  }
  // Signal PMIx that this event handler has completed.  Per the PMIx event
  // notification specification this call is mandatory: omitting it permanently
  // blocks the PMIx progress thread and prevents any subsequent event handlers
  // from executing.
  if (cbfunc)
    cbfunc(PMIX_EVENT_ACTION_COMPLETE, nullptr, 0, nullptr, nullptr, cbdata);
}
}  // extern "C"

}  // namespace

std::optional<size_t> PmixServerCallbacks::RegisterErrHandler() {
  EventHandlerResult result;
  // A completion callback keeps registration on the PMIx progress thread.
  auto submit = [&result] {
    return PMIx_Register_event_handler(nullptr, 0, nullptr, 0, ErrHandler,
                                       EventHandlerRegistered, &result);
  };
#  if PMIX_VERSION_MAJOR < 4
  submit();
#  else
  const auto rc = submit();
  if (rc != PMIX_SUCCESS) {
    CRANE_WARN(
        "PMIx event registration returned without a handler reference: {}",
        PMIx_Error_string(rc));
    return std::nullopt;
  }
#  endif
  result.done.Wait();
  if (result.status != PMIX_SUCCESS) {
    CRANE_ERROR("Failed to register PMIx event handler: {}",
                PMIx_Error_string(result.status));
    return std::nullopt;
  }
  return result.ref;
}

void PmixServerCallbacks::DeregisterErrHandler(size_t ref) {
#  if PMIX_VERSION_MAJOR < 4
  // PMIx 3 returns void and may return before deregistration completes.
  EventHandlerResult result;
  PMIx_Deregister_event_handler(ref, EventHandlerOpComplete, &result);
  result.done.Wait();
  const auto rc = result.status;
#  else
  const auto rc = PMIx_Deregister_event_handler(ref, nullptr, nullptr);
#  endif
  if (rc != PMIX_SUCCESS) {
    CRANE_ERROR("Failed to deregister PMIx event handler: {}",
                PMIx_Error_string(rc));
  }
}

}  // namespace pmix

#endif  // HAVE_PMIX
