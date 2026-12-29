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

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <unordered_map>
#include <unordered_set>

#include "Collective/Collective.h"
#include "crane/Network.h"
#include "crane/PublicHeader.h"

namespace pmix {

using AsyncCallback = std::function<void(bool)>;

class PmixStub {
 public:
  virtual ~PmixStub() = default;

  virtual void SendPmixRingMsgNoBlock(
      const crane::grpc::mpi::pmix::SendPmixRingMsgReq& request,
      AsyncCallback callback) = 0;

  virtual void PmixTreeUpwardForwardNoBlock(
      const crane::grpc::mpi::pmix::PmixTreeUpwardForwardReq& request,
      AsyncCallback callback) = 0;

  virtual void PmixTreeDownwardForwardNoBlock(
      const crane::grpc::mpi::pmix::PmixTreeDownwardForwardReq& request,
      AsyncCallback callback) = 0;

  virtual void PmixDModexRequestNoBlock(
      const crane::grpc::mpi::pmix::PmixDModexRequestReq& request,
      AsyncCallback callback) = 0;

  virtual void PmixDModexResponseNoBlock(
      const crane::grpc::mpi::pmix::PmixDModexResponseReq& request,
      AsyncCallback callback) = 0;
};

class PmixClient {
 public:
  PmixClient(const std::vector<CranedId>& nodes, const CranedId& self) {
    for (const auto& id : nodes)
      if (id != self) m_peers_.try_emplace(id);
  }
  virtual ~PmixClient() = default;

  // Install one complete snapshot. Retries must not replace live endpoints.
  bool SetEndpoints(
      const std::vector<std::pair<CranedId, std::string>>& peers) {
    std::lock_guard lock(m_mutex_);
    if (peers.size() != m_peers_.size()) return false;
    std::unordered_set<CranedId> seen;
    for (const auto& [id, address] : peers) {
      auto it = m_peers_.find(id);
      if (address.empty() || it == m_peers_.end() || !seen.insert(id).second ||
          (m_ready_ && it->second.address != address))
        return false;
    }
    if (!m_ready_) {
      for (const auto& [id, address] : peers) m_peers_.at(id).address = address;
      m_ready_ = true;
      m_cv_.notify_all();
    }
    return true;
  }

  void CancelWait() {
    std::lock_guard lock(m_mutex_);
    m_cancelled_ = true;
    m_cv_.notify_all();
  }

  bool WaitForEndpoints(std::chrono::seconds timeout) {
    std::unique_lock lock(m_mutex_);
    const bool woke = m_cv_.wait_for(lock, timeout, [this] {
      return m_cancelled_ || m_peers_.empty() || m_ready_;
    });
    return woke && !m_cancelled_ && (m_peers_.empty() || m_ready_);
  }

  // Direct modex and subgroup collectives may address any member of the step.
  std::shared_ptr<PmixStub> GetPmixStub(const CranedId& id) {
    std::lock_guard lock(m_mutex_);
    auto it = m_peers_.find(id);
    if (!m_ready_ || it == m_peers_.end()) return nullptr;
    auto& peer = it->second;
    if (!peer.stub) peer.stub = CreateStub(id, peer.address);
    return peer.stub;
  }

 protected:
  virtual std::shared_ptr<PmixStub> CreateStub(const CranedId& id,
                                               const std::string& address) = 0;
  void ClearEndpoints(auto close) {
    decltype(m_peers_) peers;
    {
      std::lock_guard lock(m_mutex_);
      peers.swap(m_peers_);
      m_ready_ = false;
    }
    for (auto& [id, peer] : peers)
      if (peer.stub) close(*peer.stub);
  }

 private:
  struct Peer {
    std::string address;
    std::shared_ptr<PmixStub> stub;
  };
  std::unordered_map<CranedId, Peer> m_peers_;
  std::mutex m_mutex_;
  std::condition_variable m_cv_;
  bool m_ready_{false};
  bool m_cancelled_{false};
};

}  // namespace pmix
