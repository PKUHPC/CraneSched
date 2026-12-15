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

#include "PmixGrpcServer.h"

#include "Collective/Collective.h"
#include "ModexManager.h"
#include "Server.h"
#include "crane/GrpcHelper.h"

namespace pmix {

#ifdef HAVE_PMIX
grpc::ServerUnaryReactor* PmixGrpcServiceImpl::SendPmixRingMsg(
    grpc::CallbackServerContext* context,
    const ::crane::grpc::mpi::pmix::SendPmixRingMsgReq* request,
    crane::grpc::mpi::pmix::SendPmixRingMsgReply* response) {
  CRANE_TRACE("RPC SendPmixRingMsg received: seq={}, contrib_id={}, from={}",
              request->pmix_ring_msg_hdr().seq(),
              request->pmix_ring_msg_hdr().contrib_id(),
              request->pmix_ring_msg_hdr().craned_id());

  auto* reactor = context->DefaultReactor();

  std::vector<pmix_proc_t> procs;

  for (const auto& proc : request->pmix_procs()) {
    pmix_proc_t tmp_proc;
    auto& nspace_str = proc.nspace();
    snprintf(tmp_proc.nspace, sizeof(tmp_proc.nspace), "%s",
             nspace_str.c_str());
    tmp_proc.rank = proc.rank();
    procs.emplace_back(tmp_proc);
  }

  std::shared_ptr<pmix::Collective> coll =
      m_collective_manager_->GetCollective(pmix::CollectiveType::kRing, procs);

  if (!coll) {
    response->set_ok(false);
    reactor->Finish(Status::OK);
    return reactor;
  }

  auto result =
      coll->ProcessRingRequest(request->pmix_ring_msg_hdr(), request->msg());
  response->set_ok(result);

  reactor->Finish(Status::OK);
  return reactor;
}

grpc::ServerUnaryReactor* PmixGrpcServiceImpl::PmixTreeUpwardForward(
    grpc::CallbackServerContext* context,
    const crane::grpc::mpi::pmix::PmixTreeUpwardForwardReq* request,
    crane::grpc::mpi::pmix::PmixTreeUpwardForwardReply* response) {
  CRANE_TRACE(
      "RPC PmixTreeUpwardForward received: from={}, seq={}, data_size={}",
      request->peer_host(), request->seq(), request->msg().size());

  auto* reactor = context->DefaultReactor();

  std::vector<pmix_proc_t> procs;
  for (const auto& proc : request->pmix_procs()) {
    pmix_proc_t tmp_proc;
    auto& nspace_str = proc.nspace();
    snprintf(tmp_proc.nspace, sizeof(tmp_proc.nspace), "%s",
             nspace_str.c_str());
    tmp_proc.rank = proc.rank();
    procs.emplace_back(tmp_proc);
  }

  std::shared_ptr<pmix::Collective> coll =
      m_collective_manager_->GetCollective(pmix::CollectiveType::kTree, procs);

  if (!coll) {
    response->set_ok(false);
    reactor->Finish(Status::OK);
    return reactor;
  }

  auto result = coll->TreeCollectiveChild(request->peer_host(), request->seq(),
                                          request->msg());
  response->set_ok(result);

  reactor->Finish(Status::OK);
  return reactor;
}

grpc::ServerUnaryReactor* PmixGrpcServiceImpl::PmixTreeDownwardForward(
    grpc::CallbackServerContext* context,
    const crane::grpc::mpi::pmix::PmixTreeDownwardForwardReq* request,
    crane::grpc::mpi::pmix::PmixTreeDownwardForwardReply* response) {
  CRANE_TRACE(
      "RPC PmixTreeDownwardForward received: from={}, seq={}, data_size={}",
      request->peer_host(), request->seq(), request->msg().size());

  auto* reactor = context->DefaultReactor();

  std::vector<pmix_proc_t> procs;
  for (const auto& proc : request->pmix_procs()) {
    pmix_proc_t tmp_proc;
    auto& nspace_str = proc.nspace();
    snprintf(tmp_proc.nspace, sizeof(tmp_proc.nspace), "%s",
             nspace_str.c_str());
    tmp_proc.rank = proc.rank();
    procs.emplace_back(tmp_proc);
  }

  std::shared_ptr<pmix::Collective> coll =
      m_collective_manager_->GetCollective(pmix::CollectiveType::kTree, procs);

  if (!coll) {
    response->set_ok(false);
    reactor->Finish(Status::OK);
    return reactor;
  }

  auto result = coll->TreeCollectiveParent(request->peer_host(), request->seq(),
                                           request->msg());
  response->set_ok(result);

  reactor->Finish(Status::OK);
  return reactor;
}

grpc::ServerUnaryReactor* PmixGrpcServiceImpl::PmixDModexRequest(
    grpc::CallbackServerContext* context,
    const crane::grpc::mpi::pmix::PmixDModexRequestReq* request,
    crane::grpc::mpi::pmix::PmixDModexRequestReply* response) {
  CRANE_TRACE(
      "RPC PmixDModexRequest received: from={}, seq={}, nspace={}, rank={}",
      request->craned_id(), request->seq_num(), request->pmix_proc().nspace(),
      request->pmix_proc().rank());

  auto* reactor = context->DefaultReactor();

  pmix_proc_t proc;
  auto& nspace_str = request->pmix_proc().nspace();
  snprintf(proc.nspace, sizeof(proc.nspace), "%s", nspace_str.c_str());
  proc.rank = request->pmix_proc().rank();

  response->set_ok(m_modex_manager_->HandleRequest(request->seq_num(),
                                                   request->craned_id(), proc,
                                                   request->local_namespace()));
  reactor->Finish(Status::OK);
  return reactor;
}

grpc::ServerUnaryReactor* PmixGrpcServiceImpl::PmixDModexResponse(
    grpc::CallbackServerContext* context,
    const crane::grpc::mpi::pmix::PmixDModexResponseReq* request,
    crane::grpc::mpi::pmix::PmixDModexResponseReply* response) {
  CRANE_TRACE(
      "RPC PmixDModexResponse received: from={}, seq={}, status={}, "
      "data_size={}",
      request->craned_id(), request->seq_num(), request->status(),
      request->data().size());

  auto* reactor = context->DefaultReactor();

  m_modex_manager_->HandleResponse(request->seq_num(), request->craned_id(),
                                   request->data(), request->status());

  response->set_ok(true);
  reactor->Finish(Status::OK);
  return reactor;
}

bool PmixGrpcServer::Init(const Config& config) {
  m_service_impl_ = std::make_unique<PmixGrpcServiceImpl>(
      m_modex_manager_, m_collective_manager_);

  grpc::ServerBuilder builder;
  ServerBuilderSetKeepAliveArgs(&builder);

  if (config.CompressedRpc) ServerBuilderSetCompression(&builder);

  std::string listen_addr = "0.0.0.0";
  int selected_port = 0;
  if (config.UseTls) {
    ServerBuilderAddTcpTlsListeningRandomPort(&builder, listen_addr,
                                              config.TlsCerts, &selected_port);
  } else {
    ServerBuilderAddTcpInsecureListeningRandomPort(&builder, listen_addr,
                                                   &selected_port);
  }

  builder.RegisterService(m_service_impl_.get());

  m_server_ = builder.BuildAndStart();
  if (!m_server_ || selected_port == 0) {
    CRANE_ERROR("Failed to bind port for PMIx direct connection");
    return false;
  }

  auto result = m_step_client_->ReportEndpoint(std::to_string(selected_port));
  if (!result) {
    CRANE_ERROR("Failed to broadcast PMIx port");
    return false;
  }

  CRANE_INFO("PMIx direct connection is listening on [{}:{}]", listen_addr,
             selected_port);

  return true;
}

#endif

}  // namespace pmix