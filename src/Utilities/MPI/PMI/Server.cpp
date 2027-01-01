/**
 * Copyright (c) 2026 Peking University and Peking University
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

#include <fcntl.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>

#include "PMI/ServerInternal.h"
#include "StepControlClient.h"
#include "crane/Logger.h"
#include "crane/String.h"
#include "fmt/format.h"

namespace pmi {

std::string BuildProcessMapping(const crane::grpc::StepToD& step) {
  struct Block {
    uint32_t first_node;
    uint32_t node_count;
    int ranks_per_node;
  };
  std::vector<Block> blocks;
  // Consecutive equally sized nodes share one tuple, keeping large regular
  // allocations within PMI2_MAX_VALLEN. Repeated runs still encode cyclic or
  // nonuniform layouts without assuming a particular scheduler distribution.
  for (int rank = 0; rank < step.task_node_list_size();) {
    auto node = step.task_node_list(rank);
    int begin = rank++;
    while (rank < step.task_node_list_size() &&
           step.task_node_list(rank) == node)
      ++rank;
    int count = rank - begin;
    if (!blocks.empty() &&
        blocks.back().first_node + blocks.back().node_count == node &&
        blocks.back().ranks_per_node == count)
      ++blocks.back().node_count;
    else
      blocks.push_back({node, 1, count});
  }
  std::string result = "(vector";
  for (const auto& block : blocks)
    result += fmt::format(",({},{},{})", block.first_node, block.node_count,
                          block.ranks_per_node);
  result += ')';
  return result;
}

Server::Server() : impl_(std::make_unique<Impl>()) {}
Server::~Server() = default;

bool Server::Init(const mpi::Config& config, const crane::grpc::StepToD& step,
                  std::function<void()> on_failure,
                  std::chrono::seconds timeout) {
  auto& s = *impl_;
  std::unique_lock lock(s.m_mutex_);
  if (s.m_wake_fd_ >= 0 || timeout <= std::chrono::seconds::zero() ||
      step.task_node_list_size() == 0)
    return false;
  std::set<CranedId> unique_nodes(step.nodelist().begin(),
                                  step.nodelist().end());
  if (unique_nodes.size() != static_cast<size_t>(step.nodelist_size()))
    return false;
  auto it = std::ranges::find(step.nodelist(), config.CranedIdOfThisNode);
  if (it == step.nodelist().end()) return false;
  s.m_node_ = it - step.nodelist().begin();
  s.m_local_size_ = 0;
  s.m_local_ranks_.resize(step.task_node_list_size());
  s.m_local_rank_list_.clear();
  std::vector<uint32_t> node_task_counts(step.nodelist_size());
  uint32_t task_rank = 0;
  for (auto node : step.task_node_list()) {
    if (node >= step.nodelist_size()) return false;
    ++node_task_counts[node];
    if (node == s.m_node_) {
      s.m_local_ranks_[task_rank] = s.m_local_size_;
      if (!s.m_local_rank_list_.empty()) s.m_local_rank_list_ += ',';
      s.m_local_rank_list_ += std::to_string(task_rank);
      ++s.m_local_size_;
    }
    ++task_rank;
  }

  s.m_config_ = config;
  s.m_step_ = step;
  s.m_timeout_ = timeout;
  s.m_on_failure_ = std::move(on_failure);
  // Legacy Open MPI PMI-2 components parse this as a numeric job.step pair.
  s.m_jobid_ = fmt::format("{}.{}", step.job_id(), step.step_id());
  auto mapping = BuildProcessMapping(step);
  if (mapping.size() >= kMaxValue) return false;
  s.m_job_attrs_ = {
      {"PMI_process_mapping", std::move(mapping)},
      {"universeSize", std::to_string(step.task_node_list_size())}};
  s.m_wake_fd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  if (s.m_wake_fd_ < 0) return false;
  std::vector<CranedId> members;
  std::vector<uint32_t> subtree_sizes;
  for (int index = 0; index < step.nodelist_size(); ++index)
    if (node_task_counts[index] > 0) {
      members.push_back(step.nodelist(index));
      subtree_sizes.push_back(node_task_counts[index]);
    }
  auto member = std::ranges::find(members, config.CranedIdOfThisNode);
  if (member != members.end()) {
    for (size_t child = members.size(); child-- > 1;)
      subtree_sizes[(child - 1) / 2] += subtree_sizes[child];
    auto index = static_cast<size_t>(member - members.begin());
    if (index > 0) s.m_parent_ = members[(index - 1) / 2];
    for (auto child : {index * 2 + 1, index * 2 + 2})
      if (child < members.size()) {
        s.m_child_order_.push_back(members[child]);
        s.m_child_task_counts_.emplace(members[child], subtree_sizes[child]);
      }
  }
  grpc::ServerBuilder builder;
  ServerBuilderSetKeepAliveArgs(&builder);
  if (config.CompressedRpc) ServerBuilderSetCompression(&builder);
  int port = 0;
  if (config.UseTls)
    ServerBuilderAddTcpTlsListeningRandomPort(&builder, "0.0.0.0",
                                              config.TlsCerts, &port);
  else
    ServerBuilderAddTcpInsecureListeningRandomPort(&builder, "0.0.0.0", &port);
  builder.RegisterService(&s);
  s.m_rpc_server_ = builder.BuildAndStart();
  if (!s.m_rpc_server_ || port == 0) return false;
  s.m_port_ = std::to_string(port);
  lock.unlock();
  s.m_io_thread_ = std::thread([&s] { s.IoLoop_(); });
  if (s.m_local_size_ > 0)
    s.m_collective_thread_ = std::thread([&s] { s.CollectiveLoop_(); });
  return true;
}

std::optional<mpi::LaunchInfo> Server::PrepareTask(uint32_t rank) {
  auto& s = *impl_;
  std::lock_guard lock(s.m_mutex_);
  if (s.m_wake_fd_ < 0 || s.m_failed_ || s.m_stopping_ ||
      rank >= s.m_step_.task_node_list_size() ||
      s.m_step_.task_node_list(rank) != s.m_node_ ||
      s.m_clients_.contains(rank))
    return std::nullopt;
  int fds[2];
  if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds) != 0)
    return std::nullopt;
  if (fcntl(fds[0], F_SETFL, O_NONBLOCK) == -1) {
    close(fds[0]);
    close(fds[1]);
    return std::nullopt;
  }
  auto client = std::make_unique<Impl::Client>();
  client->fd = fds[0];
  client->rank = rank;
  s.m_clients_.emplace(rank, std::move(client));
  mpi::LaunchInfo launch;
  launch.fd = fds[1];
  const uint32_t local_rank = s.m_local_ranks_[rank];
  launch.env = {{"PMI_FD", std::to_string(launch.fd)},
                {"PMI_RANK", std::to_string(rank)},
                {"PMI_SIZE", std::to_string(s.m_step_.task_node_list_size())},
                {"PMI_JOBID", s.m_jobid_},
                {"PMI_LOCAL_RANK", std::to_string(local_rank)},
                {"PMI_LOCAL_SIZE", std::to_string(s.m_local_size_)},
                {"CRANE_PMI_LOCAL_RANKS", s.m_local_rank_list_}};
  s.Wake_();
  return launch;
}

bool Server::ReceivePeers(
    const std::vector<std::pair<CranedId, std::string>>& peers) {
  auto& s = *impl_;
  std::lock_guard lock(s.m_mutex_);
  if (s.m_wake_fd_ < 0 || !s.m_rpc_server_ || s.m_failed_ || s.m_stopping_ ||
      peers.size() + 1 != static_cast<size_t>(s.m_step_.nodelist_size()))
    return false;
  const auto& config = s.m_config_;
  std::map<CranedId, std::string> ports;
  for (const auto& [id, port] : peers) {
    const auto number = ParseNumber(port);
    if (id == config.CranedIdOfThisNode || !number || *number == 0 ||
        *number > 65535 || !config.CranedIdToNodeHostname.contains(id) ||
        !config.CranedIdToNodeAddr.contains(id) ||
        !ports.emplace(id, port).second)
      return false;
  }
  if (!s.m_peer_ports_.empty()) return s.m_peer_ports_ == ports;
  for (const auto& id : s.m_step_.nodelist())
    if (id != config.CranedIdOfThisNode && !ports.contains(id)) return false;

  for (const auto& [id, port] : ports) {
    if (s.m_parent_ != id && !s.m_child_task_counts_.contains(id)) continue;
    grpc::ChannelArguments args;
    std::shared_ptr<grpc::Channel> channel;
    if (config.UseTls) {
      SetTlsTargetNameOverride(
          &args, util::TlsHostname(config.CranedIdToNodeHostname.at(id),
                                   config.DomainSuffix));
      channel = CreateTcpTlsCustomChannelByIp(config.CranedIdToNodeAddr.at(id),
                                              port, config.TlsCerts, args);
    } else {
      channel = CreateTcpInsecureCustomChannel(config.CranedIdToNodeAddr.at(id),
                                               port, args);
    }
    s.m_peers_.emplace(id, crane::grpc::mpi::pmi::Pmi::NewStub(channel));
  }
  s.m_peer_ports_ = std::move(ports);
  s.m_cv_.notify_all();
  return true;
}
void Server::BeginTermination() {
  std::lock_guard lock(impl_->m_mutex_);
  impl_->m_terminating_ = true;
}

void Server::TaskExited(uint32_t rank) {
  auto& s = *impl_;
  std::lock_guard lock(s.m_mutex_);
  auto it = s.m_clients_.find(rank);
  if (it == s.m_clients_.end()) return;
  it->second->exited = true;
  if (!it->second->finalized && (it->second->contacted || s.m_any_contacted_))
    s.Fail_("rank exited before Finalize", rank);
}
bool Server::Failed() const {
  auto& s = *impl_;
  std::lock_guard lock(s.m_mutex_);
  return s.m_failed_;
}
bool Server::ShouldPreserveTaskExitCode(uint32_t rank) const {
  auto& s = *impl_;
  std::lock_guard lock(s.m_mutex_);
  if (!s.m_failed_) return true;
  return s.m_faulting_rank_.has_value() && *s.m_faulting_rank_ == rank;
}
std::string Server::Port() const { return impl_->m_port_; }

Server::Impl::~Impl() {
  auto deadline = std::chrono::system_clock::now();
  {
    std::lock_guard lock(m_mutex_);
    // The last local rank can finalize while a child is still reading its
    // collective result. Let completed replies drain within the RPC budget.
    if (!m_failed_ && !m_terminating_ &&
        (m_completed_delta_ || m_ring_.completed))
      deadline += m_timeout_;
    m_stopping_ = true;
    if (m_outgoing_context_) m_outgoing_context_->TryCancel();
    Wake_();
    m_cv_.notify_all();
  }
  // Do not hold the state lock while gRPC joins handlers waiting on that
  // lock.
  if (m_rpc_server_) m_rpc_server_->Shutdown(deadline);
  if (m_collective_thread_.joinable()) m_collective_thread_.join();
  if (m_io_thread_.joinable()) m_io_thread_.join();
  if (m_wake_fd_ >= 0) close(m_wake_fd_);
}

void Server::Impl::Wake_() const {
  uint64_t one = 1;
  if (m_wake_fd_ >= 0) (void)write(m_wake_fd_, &one, sizeof(one));
}

std::optional<uint32_t> Server::Impl::FindUnfinalizedExitedRank_() const {
  for (const auto& [rank, client] : m_clients_) {
    if (client->exited && !client->finalized) return rank;
  }
  return std::nullopt;
}

void Server::Impl::Fail_(std::string_view reason,
                         std::optional<uint32_t> faulting_rank) {
  if (m_failed_ || m_stopping_) return;
  if (m_terminating_) {
    // A scheduler-initiated disconnect must wake pending collectives without
    // broadcasting a second, competing terminal cause.
    m_stopping_ = true;
    if (m_outgoing_context_) m_outgoing_context_->TryCancel();
    m_cv_.notify_all();
    Wake_();
    return;
  }
  CRANE_ERROR("[Step #{}.{}] PMI-2 failure: {}", m_step_.job_id(),
              m_step_.step_id(), reason);
  m_failed_ = true;
  m_faulting_rank_ = faulting_rank;
  m_cv_.notify_all();
  Wake_();
}

uint32_t Server::Impl::ProtocolVersion_() const {
  return m_protocol_ ? static_cast<uint32_t>(*m_protocol_) : 0;
}

void Server::Impl::IoLoop_() {
  std::vector<pollfd> fds;
  std::vector<Client*> active;
  for (;;) {
    fds.clear();
    active.clear();
    fds.push_back({m_wake_fd_, POLLIN, 0});
    {
      std::lock_guard lock(m_mutex_);
      if (m_stopping_ || m_failed_) break;
      for (auto& [rank, c] : m_clients_) {
        if (c->fd < 0) continue;
        short events = POLLIN;
        if (!c->output.empty()) events |= POLLOUT;
        fds.push_back({c->fd, events, 0});
        active.push_back(c.get());
      }
    }
    int rc = poll(fds.data(), fds.size(), 100);
    if (rc < 0 && errno == EINTR) continue;
    std::lock_guard lock(m_mutex_);
    if (rc < 0) {
      Fail_("poll failed");
      continue;
    }
    uint64_t count;
    if (fds[0].revents & POLLIN) (void)read(m_wake_fd_, &count, sizeof(count));
    for (size_t i = 0; i < active.size(); ++i) {
      auto& c = *active[i];
      if (c.fd < 0) continue;
      auto events = fds[i + 1].revents;
      if (events & (POLLIN | POLLHUP)) {
        char buffer[8192];
        auto bytes = recv(c.fd, buffer, sizeof(buffer), 0);
        if (bytes > 0) {
          c.contacted = true;
          m_any_contacted_ = true;
          if (const auto early = FindUnfinalizedExitedRank_();
              early.has_value()) {
            Fail_("peer rank exited before PMI initialization", *early);
            break;
          }
          const auto now = std::chrono::steady_clock::now();
          if (!c.initialized && c.deadline && now >= *c.deadline) {
            Fail_("client initialization timed out");
            break;
          }
          if (c.input.empty() && (c.initialized || !c.deadline))
            c.deadline = now + m_timeout_;
          c.input.append(buffer, bytes);
          Decode_(c);
        } else if (bytes == 0 || (errno != EINTR && errno != EAGAIN &&
                                  errno != EWOULDBLOCK)) {
          close(std::exchange(c.fd, -1));
          c.exited = true;
          if (!c.finalized && (c.contacted || m_any_contacted_))
            Fail_("client disconnected before Finalize", c.rank);
        }
      }
      if (c.fd >= 0 && !c.output.empty() && (events & POLLOUT)) {
        auto bytes = send(c.fd, c.output.data(), c.output.size(), MSG_NOSIGNAL);
        if (bytes > 0)
          c.output.erase(0, bytes);
        else if (bytes < 0 && errno != EINTR && errno != EAGAIN &&
                 errno != EWOULDBLOCK)
          Fail_("client write failed");
      }
      if (c.fd >= 0 && c.closing && c.output.empty())
        close(std::exchange(c.fd, -1));
      if ((!c.initialized || !c.input.empty() || c.waiting) && !c.closing &&
          c.deadline && std::chrono::steady_clock::now() >= *c.deadline)
        Fail_("client request timed out");
      if (c.fd >= 0 && (events & (POLLERR | POLLNVAL)))
        Fail_("client channel failed");
    }
  }
  // Invoke scheduler code outside the protocol lock. It may synchronously
  // request task cleanup, which calls back into TaskExited().
  bool report;
  {
    std::lock_guard lock(m_mutex_);
    for (auto& [rank, c] : m_clients_)
      if (c->fd >= 0) close(std::exchange(c->fd, -1));
    report = m_failed_;
  }
  if (report) {
    if (m_on_failure_) m_on_failure_();
    // Propagate only along tree edges. Each server reports failure once, so
    // cancellation reaches all ranks without an all-to-all RPC storm.
    std::vector<std::shared_ptr<crane::grpc::mpi::pmi::Pmi::Stub>> neighbors;
    {
      std::lock_guard lock(m_mutex_);
      for (const auto& [id, stub] : m_peers_) neighbors.push_back(stub);
    }
    for (const auto& stub : neighbors) {
      grpc::ClientContext context;
      context.set_deadline(std::chrono::system_clock::now() +
                           std::chrono::seconds(2));
      crane::grpc::mpi::pmi::AbortRequest request;
      crane::grpc::mpi::pmi::AbortReply reply;
      request.set_job_id(m_step_.job_id());
      request.set_step_id(m_step_.step_id());
      request.set_craned_id(m_config_.CranedIdOfThisNode);
      (void)stub->Abort(&context, request, &reply);
    }
  }
}

namespace {
class PmiRuntime final : public mpi::Runtime {
 public:
  bool Init(const mpi::Config& config,
            const crane::grpc::StepToD& step) override {
    if (!m_server_.Init(config, step, config.OnPmiFailure)) return false;
    mpi::StepControlClient control(
        step.job_id(), step.step_id(), config.CranedIdOfThisNode,
        std::vector<CranedId>(step.nodelist().begin(), step.nodelist().end()),
        crane::grpc::mpi::PROTOCOL_PMI);
    control.InitChannelAndStub(config.CranedUnixSocketPath);
    return control.ReportEndpoint(m_server_.Port());
  }
  std::optional<mpi::LaunchInfo> PrepareTask(uint32_t rank) override {
    return m_server_.PrepareTask(rank);
  }
  bool ReceivePeers(
      const std::vector<std::pair<CranedId, std::string>>& peers) override {
    return m_server_.ReceivePeers(peers);
  }
  void BeginTermination() override { m_server_.BeginTermination(); }
  void TaskExited(uint32_t rank) override { m_server_.TaskExited(rank); }
  bool Failed() const override { return m_server_.Failed(); }
  bool ShouldPreserveTaskExitCode(uint32_t rank) const override {
    return m_server_.ShouldPreserveTaskExitCode(rank);
  }

 private:
  Server m_server_;
};
}  // namespace
std::unique_ptr<mpi::Runtime> CreateRuntime() {
  return std::make_unique<PmiRuntime>();
}

}  // namespace pmi
