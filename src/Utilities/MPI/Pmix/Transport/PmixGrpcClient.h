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
#include "protos/mpi/Pmix.grpc.pb.h"

namespace pmix {
class PmixGrpcStub : public PmixStub {
 public:
  explicit PmixGrpcStub(const std::shared_ptr<grpc::Channel>& channel)
      : m_stub_(crane::grpc::mpi::pmix::Pmix::NewStub(channel)) {}

  ~PmixGrpcStub() override = default;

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
  std::unique_ptr<crane::grpc::mpi::pmix::Pmix::Stub> m_stub_;
};

class PmixGrpcClient : public PmixClient {
 public:
  PmixGrpcClient(const StepInfo& step, const Config& config)
      : PmixClient(step.node_list, step.craned_id), m_config_(config) {}

 private:
  std::shared_ptr<PmixStub> CreateStub(const CranedId& id,
                                       const std::string& port) override;
  Config m_config_;
};

}  // namespace pmix
