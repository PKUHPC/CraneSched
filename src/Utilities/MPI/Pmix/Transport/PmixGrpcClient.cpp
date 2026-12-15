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

#include "PmixGrpcClient.h"

#include "crane/GrpcHelper.h"
#include "crane/Logger.h"
#include "crane/String.h"
#include "grpcpp/support/channel_arguments.h"

namespace pmix {

void PmixGrpcStub::SendPmixRingMsgNoBlock(
    const crane::grpc::mpi::pmix::SendPmixRingMsgReq& request,
    AsyncCallback callback) {
  auto context = std::make_shared<grpc::ClientContext>();
  auto reply = std::make_shared<crane::grpc::mpi::pmix::SendPmixRingMsgReply>();

  m_stub_->async()->SendPmixRingMsg(
      context.get(), &request, reply.get(),
      [context, reply, callback](grpc::Status status) {
        callback(status.ok() && reply->ok());
      });
}

void PmixGrpcStub::PmixTreeUpwardForwardNoBlock(
    const crane::grpc::mpi::pmix::PmixTreeUpwardForwardReq& request,
    AsyncCallback callback) {
  auto context = std::make_shared<grpc::ClientContext>();
  auto reply =
      std::make_shared<crane::grpc::mpi::pmix::PmixTreeUpwardForwardReply>();

  m_stub_->async()->PmixTreeUpwardForward(
      context.get(), &request, reply.get(),
      [context, reply, callback](grpc::Status status) {
        callback(status.ok() && reply->ok());
      });
}

void PmixGrpcStub::PmixTreeDownwardForwardNoBlock(
    const crane::grpc::mpi::pmix::PmixTreeDownwardForwardReq& request,
    AsyncCallback callback) {
  auto context = std::make_shared<grpc::ClientContext>();
  auto reply =
      std::make_shared<crane::grpc::mpi::pmix::PmixTreeDownwardForwardReply>();
  m_stub_->async()->PmixTreeDownwardForward(
      context.get(), &request, reply.get(),
      [context, reply, callback](grpc::Status status) {
        callback(status.ok() && reply->ok());
      });
}

void PmixGrpcStub::PmixDModexRequestNoBlock(
    const crane::grpc::mpi::pmix::PmixDModexRequestReq& request,
    AsyncCallback callback) {
  auto context = std::make_shared<grpc::ClientContext>();
  auto reply =
      std::make_shared<crane::grpc::mpi::pmix::PmixDModexRequestReply>();
  m_stub_->async()->PmixDModexRequest(
      context.get(), &request, reply.get(),
      [context, reply, callback](grpc::Status status) {
        callback(status.ok() && reply->ok());
      });
}

void PmixGrpcStub::PmixDModexResponseNoBlock(
    const crane::grpc::mpi::pmix::PmixDModexResponseReq& request,
    AsyncCallback callback) {
  auto context = std::make_shared<grpc::ClientContext>();
  auto reply =
      std::make_shared<crane::grpc::mpi::pmix::PmixDModexResponseReply>();
  m_stub_->async()->PmixDModexResponse(
      context.get(), &request, reply.get(),
      [context, reply, callback](grpc::Status status) {
        callback(status.ok() && reply->ok());
      });
}

std::shared_ptr<PmixStub> PmixGrpcClient::CreateStub(const CranedId& craned_id,
                                                     const std::string& port) {
  const auto hostname = m_config_.CranedIdToNodeHostname.find(craned_id);
  const auto address = m_config_.CranedIdToNodeAddr.find(craned_id);
  if (craned_id == m_config_.CranedIdOfThisNode ||
      hostname == m_config_.CranedIdToNodeHostname.end() ||
      address == m_config_.CranedIdToNodeAddr.end() ||
      hostname->second.empty() || address->second.empty()) {
    CRANE_ERROR("Missing PMIx peer configuration or invalid peer ID: {}",
                craned_id);
    return nullptr;
  }

  std::shared_ptr<grpc::Channel> channel;
  grpc::ChannelArguments channel_args;
  if (m_config_.UseTls) {
    // Short hostnames are qualified in the same way as for node registration.
    SetTlsTargetNameOverride(
        &channel_args,
        util::TlsHostname(hostname->second, m_config_.DomainSuffix));
    channel = CreateTcpTlsCustomChannelByIp(address->second, port,
                                            m_config_.TlsCerts, channel_args);
  } else {
    channel =
        CreateTcpInsecureCustomChannel(address->second, port, channel_args);
  }

  return std::make_shared<PmixGrpcStub>(channel);
}

}  // namespace pmix
