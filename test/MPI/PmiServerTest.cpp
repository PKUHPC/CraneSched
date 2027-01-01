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
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>

#include "PMI/Codec.h"
#include "PMI/Server.h"
#include "StepControlClient.h"
#include "Transport.h"
#include "protos/Crane.grpc.pb.h"
#include "protos/mpi/Pmi.grpc.pb.h"

extern char** environ;

namespace {
using namespace std::chrono_literals;

// Spawn without running allocation/setenv after fork: gRPC already has threads
// whose allocator and environment locks must not be inherited by test code.
class Clients {
 public:
  ~Clients() {
    for (auto pid : pids_) {
      kill(pid, SIGKILL);
      waitpid(pid, nullptr, 0);
    }
  }
  bool Start(mpi::LaunchInfo launch, const char* mapping,
             const char* mode = "normal",
             const char* client = PMI2_TEST_CLIENT) {
    constexpr int kClientFd = 198;
    launch.env["PMI_FD"] = std::to_string(kClientFd);
    launch.env["EXPECTED_MAPPING"] = mapping;
    std::vector<std::string> env;
    for (char** e = environ; *e; ++e) {
      std::string entry(*e);
      if (!launch.env.contains(entry.substr(0, entry.find('='))))
        env.push_back(std::move(entry));
    }
    for (const auto& [key, value] : launch.env)
      env.push_back(key + '=' + value);
    std::vector<char*> envp;
    for (auto& entry : env) envp.push_back(entry.data());
    envp.push_back(nullptr);
    posix_spawn_file_actions_t actions;
    if (posix_spawn_file_actions_init(&actions) != 0) return false;
    int rc = posix_spawn_file_actions_adddup2(&actions, launch.fd, kClientFd);
    char* argv[] = {const_cast<char*>(client), const_cast<char*>(mode),
                    nullptr};
    pid_t pid;
    if (rc == 0)
      rc = posix_spawn(&pid, client, &actions, nullptr, argv, envp.data());
    posix_spawn_file_actions_destroy(&actions);
    launch.Close();
    if (rc != 0) return false;
    pids_.push_back(pid);
    return true;
  }
  void ExpectExit(int expected = 0) {
    auto deadline = std::chrono::steady_clock::now() + 10s;
    for (auto it = pids_.begin(); it != pids_.end();) {
      int status{};
      auto pid = waitpid(*it, &status, WNOHANG);
      if (pid == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
        continue;
      }
      ASSERT_EQ(pid, *it) << "PMI client did not finish in time";
      it = pids_.erase(it);
      ASSERT_TRUE(WIFEXITED(status));
      EXPECT_EQ(WEXITSTATUS(status), expected);
    }
  }

 private:
  std::vector<pid_t> pids_;
};

mpi::Config Config() {
  mpi::Config config;
  config.CranedIdOfThisNode = "node0";
  config.CranedIdToNodeHostname = {{"node0", "localhost"}};
  config.CranedIdToNodeAddr = {{"node0", "127.0.0.1"}};
  return config;
}
crane::grpc::StepToD Step(uint32_t id = 3) {
  crane::grpc::StepToD step;
  step.set_job_id(42);
  step.set_step_id(id);
  step.add_nodelist("node0");
  step.add_task_node_list(0);
  return step;
}
void StartCluster(const crane::grpc::StepToD& step,
                  std::vector<std::unique_ptr<pmi::Server>>& servers,
                  std::function<void()> on_failure = {},
                  std::chrono::seconds timeout = 3s,
                  bool check_peer_retries = false) {
  mpi::Config config;
  for (const auto& id : step.nodelist()) {
    config.CranedIdToNodeHostname[id] = "localhost";
    config.CranedIdToNodeAddr[id] = "127.0.0.1";
  }
  servers.clear();
  for (const auto& id : step.nodelist()) {
    config.CranedIdOfThisNode = id;
    auto server = std::make_unique<pmi::Server>();
    ASSERT_TRUE(server->Init(config, step, on_failure, timeout));
    servers.push_back(std::move(server));
  }
  for (size_t i = 0; i < servers.size(); ++i) {
    std::vector<std::pair<CranedId, std::string>> peers;
    for (size_t j = 0; j < servers.size(); ++j)
      if (i != j) peers.emplace_back(step.nodelist(j), servers[j]->Port());
    ASSERT_TRUE(servers[i]->ReceivePeers(peers));
    if (check_peer_retries) {
      EXPECT_TRUE(servers[i]->ReceivePeers(peers));
      auto changed = peers;
      changed.front().second = changed.front().second == "1" ? "2" : "1";
      EXPECT_FALSE(servers[i]->ReceivePeers(changed));
    }
  }
}
bool WaitFor(const std::atomic<unsigned>& count, unsigned expected,
             std::chrono::milliseconds limit = 5s) {
  auto deadline = std::chrono::steady_clock::now() + limit;
  while (count.load() < expected && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(10ms);
  return count.load() == expected;
}
std::string Read(int fd) {
  pollfd pfd{fd, POLLIN, 0};
  if (poll(&pfd, 1, 2000) <= 0) return {};
  char buf[4096];
  auto n = recv(fd, buf, sizeof(buf), 0);
  return n > 0 ? std::string(buf, n) : std::string{};
}
void Send(int fd, std::string_view message) {
  ASSERT_EQ(send(fd, message.data(), message.size(), MSG_NOSIGNAL),
            message.size());
}

grpc::Status ExchangeFence(crane::grpc::mpi::pmi::Pmi::Stub& stub,
                           grpc::ClientContext& context,
                           const crane::grpc::mpi::pmi::FenceRequest& request,
                           crane::grpc::mpi::pmi::FenceReply& reply) {
  auto stream = stub.Fence(&context);
  stream->Write(request);
  stream->WritesDone();
  crane::grpc::mpi::pmi::FenceReply part;
  while (stream->Read(&part)) reply.MergeFrom(part);
  return stream->Finish();
}
}  // namespace

TEST(Pmi1Codec, ParsesAndEncodesLinesAndRejectsMalformedFields) {
  auto fields =
      pmi::pmi1::Codec::ParseLine("cmd=put kvsname=42.3 key=rank value=0\n");
  ASSERT_TRUE(fields);
  EXPECT_EQ(fields->at("cmd"), "put");
  EXPECT_EQ(fields->at("value"), "0");
  auto line = pmi::pmi1::Codec::EncodeLine("put_result",
                                           {{"rc", "0"}, {"value", "a=b"}});
  ASSERT_TRUE(line);
  EXPECT_EQ(*line, "cmd=put_result rc=0 value=a=b\n");
  EXPECT_FALSE(pmi::pmi1::Codec::ParseLine("cmd=put key=x key=y value=z\n"));
  EXPECT_FALSE(pmi::pmi1::Codec::ParseLine("cmd=put key\n"));
  EXPECT_FALSE(pmi::pmi1::Codec::ParseLine("cmd=put key=x\nextra\n"));
}

TEST(Pmi1Codec, PreservesTerminalKvsValuesAndEscapesReplies) {
  // Open MPI s1 replaces base64 padding with spaces before appending '-'.
  auto fields = pmi::pmi1::Codec::ParseLine(
      "cmd=put kvsname=42.3 key=modex value=cG1peA  -\n");
  ASSERT_TRUE(fields);
  EXPECT_EQ(fields->at("value"), "cG1peA  -");
  auto reply = pmi::pmi1::Codec::EncodeLine(
      "get_result", {{"rc", "0"}, {"value", "cG1peA  -"}});
  ASSERT_TRUE(reply);
  EXPECT_EQ(*reply, "cmd=get_result rc=0 value=cG1peA\\ \\ -\n");
  auto decoded = pmi::pmi1::Codec::ParseLine(*reply);
  ASSERT_TRUE(decoded);
  EXPECT_EQ(decoded->at("value"), fields->at("value"));
  EXPECT_FALSE(pmi::pmi1::Codec::ParseLine(
      "cmd=put key=x value=" + std::string(1024, ' ') + "\n"));
  EXPECT_FALSE(pmi::pmi1::Codec::ParseLine("cmd=put key=x value=a\rb\n"));
}

TEST(Pmi2Server, RealClientInitializesExchangesDataAndFinalizes) {
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(), {}, 3s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  EXPECT_NE(fcntl(launch->fd, F_GETFD) & FD_CLOEXEC, 0);
  EXPECT_EQ(launch->env.at("PMI_JOBID"), "42.3");
  Clients clients;
  ASSERT_TRUE(clients.Start(std::move(*launch), "(vector,(0,1,1))"));
  clients.ExpectExit();
  server.TaskExited(0);
}

TEST(Pmi2Server, Pmi1ClientInitializesAndExchangesKvsAcrossRanks) {
  auto step = Step(8);
  step.add_task_node_list(0);
  step.add_task_node_list(0);
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), step, {}, 3s));
  Clients clients;
  for (uint32_t rank = 0; rank < 3; ++rank) {
    auto launch = server.PrepareTask(rank);
    ASSERT_TRUE(launch);
    ASSERT_TRUE(clients.Start(std::move(*launch), "unused", "normal",
                              PMI1_TEST_CLIENT));
  }
  clients.ExpectExit();
  for (uint32_t rank = 0; rank < 3; ++rank) server.TaskExited(rank);
}

TEST(Pmi1Client, NativeApiExchangesKvsAcrossNodesWithNoncontiguousCliques) {
  auto step = Step(18);
  step.add_nodelist("node1");
  for (uint32_t node : {1, 0, 1}) step.add_task_node_list(node);
  std::vector<std::unique_ptr<pmi::Server>> servers;
  ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers));
  Clients clients;
  for (uint32_t rank = 0; rank < 4; ++rank) {
    auto launch = servers[rank % 2]->PrepareTask(rank);
    ASSERT_TRUE(launch);
    EXPECT_EQ(launch->env.at("CRANE_PMI_LOCAL_RANKS"),
              rank % 2 == 0 ? "0,2" : "1,3");
    ASSERT_TRUE(clients.Start(std::move(*launch), "unused", "normal",
                              PMI1_API_TEST_CLIENT));
  }
  clients.ExpectExit();
  EXPECT_FALSE(servers[0]->Failed());
  EXPECT_FALSE(servers[1]->Failed());
}

TEST(Pmi2Server, NonMpiTasksExitAndDisconnectWithoutFailure) {
  // Single-node non-MPI tasks that never contact PMI must exit cleanly.
  {
    auto step = Step(18);
    step.add_task_node_list(0);
    std::atomic<unsigned> failures{};
    pmi::Server server;
    ASSERT_TRUE(server.Init(Config(), step, [&] { ++failures; }, 3s));
    auto launch0 = server.PrepareTask(0);
    auto launch1 = server.PrepareTask(1);
    ASSERT_TRUE(launch0);
    ASSERT_TRUE(launch1);
    launch0.reset();
    launch1.reset();
    server.TaskExited(0);
    server.TaskExited(1);
    std::this_thread::sleep_for(150ms);
    EXPECT_FALSE(server.Failed());
    EXPECT_EQ(failures.load(), 0U);
  }

  // Multi-node non-MPI step closing PMI_FD across the tree must not fail.
  {
    auto step = Step(20);
    step.add_nodelist("node1");
    step.add_nodelist("node2");
    step.add_task_node_list(1);
    step.add_task_node_list(2);
    std::atomic<unsigned> failures{};
    std::vector<std::unique_ptr<pmi::Server>> servers;
    ASSERT_NO_FATAL_FAILURE(
        StartCluster(step, servers, [&] { ++failures; }, 2s));
    for (uint32_t rank = 0; rank < 3; ++rank) {
      auto launch = servers[rank]->PrepareTask(rank);
      ASSERT_TRUE(launch);
      launch.reset();
      servers[rank]->TaskExited(rank);
    }
    std::this_thread::sleep_for(150ms);
    for (const auto& s : servers) EXPECT_FALSE(s->Failed());
    EXPECT_EQ(failures.load(), 0U);
  }
}

TEST(Pmi2Server, MarksFailedWhenTaskExitsBeforeFinalize) {
  auto step = Step(19);
  step.add_task_node_list(0);
  std::atomic<unsigned> failures{};
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), step, [&] { ++failures; }, 3s));
  auto launch0 = server.PrepareTask(0);
  auto launch1 = server.PrepareTask(1);
  ASSERT_TRUE(launch0);
  ASSERT_TRUE(launch1);
  Send(launch0->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  ASSERT_NE(Read(launch0->fd).find("rc=0"), std::string::npos);
  EXPECT_FALSE(server.Failed());
  server.TaskExited(0);
  EXPECT_TRUE(server.Failed());
  EXPECT_TRUE(server.ShouldPreserveTaskExitCode(0));
  EXPECT_FALSE(server.ShouldPreserveTaskExitCode(1));
  EXPECT_TRUE(WaitFor(failures, 1));
}

TEST(Pmi2Server, EarlyExitedRankTriggersFailureWhenPeerContactsPmi) {
  auto step = Step(21);
  step.add_task_node_list(0);
  std::atomic<unsigned> failures{};
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), step, [&] { ++failures; }, 3s));
  auto launch0 = server.PrepareTask(0);
  auto launch1 = server.PrepareTask(1);
  ASSERT_TRUE(launch0);
  ASSERT_TRUE(launch1);
  // Rank 0 crashes before contacting PMI; server stays healthy until rank 1
  // initiates PMI communication.
  launch0.reset();
  server.TaskExited(0);
  std::this_thread::sleep_for(100ms);
  EXPECT_FALSE(server.Failed());

  Send(launch1->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  EXPECT_TRUE(WaitFor(failures, 1));
  EXPECT_TRUE(server.Failed());
  EXPECT_TRUE(server.ShouldPreserveTaskExitCode(0));
  EXPECT_FALSE(server.ShouldPreserveTaskExitCode(1));
}

TEST(Pmi2Server, RejectsMixedProtocolsOnOneNode) {
  auto step = Step(9);
  step.add_task_node_list(0);
  std::atomic<unsigned> failures{};
  pmi::Server server;
  // Keep server timeout far above the assertion window so an initialization
  // timeout cannot mask a broken protocol-version check.
  ASSERT_TRUE(server.Init(Config(), step, [&] { ++failures; }, 30s));
  auto pmi1_launch = server.PrepareTask(0);
  auto pmi2_launch = server.PrepareTask(1);
  ASSERT_TRUE(pmi1_launch);
  ASSERT_TRUE(pmi2_launch);
  Send(pmi1_launch->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  const auto init_reply = Read(pmi1_launch->fd);
  ASSERT_NE(init_reply.find("cmd=response_to_init"), std::string::npos);
  ASSERT_NE(init_reply.find("rc=0"), std::string::npos);
  EXPECT_FALSE(server.Failed());
  Send(pmi2_launch->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  EXPECT_TRUE(WaitFor(failures, 1, 2s));
  EXPECT_TRUE(server.Failed());
}

TEST(Pmi2Server, RejectsMixedProtocolsAcrossNodesAtFence) {
  auto step = Step(10);
  step.add_nodelist("node1");
  step.add_task_node_list(1);

  // Isolate the parent-side Fence RPC rejection: negotiate PMI-1 locally
  // first, then verify a PMI-2 child fence is rejected with
  // FAILED_PRECONDITION immediately (well below the 30s server timeout).
  {
    auto config = Config();
    config.CranedIdToNodeHostname["node1"] = "localhost";
    config.CranedIdToNodeAddr["node1"] = "127.0.0.1";
    pmi::Server parent;
    ASSERT_TRUE(parent.Init(config, step, {}, 30s));
    ASSERT_TRUE(parent.ReceivePeers({{"node1", "1"}}));
    auto local_launch = parent.PrepareTask(0);
    ASSERT_TRUE(local_launch);
    Send(local_launch->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
    const auto reply_line = Read(local_launch->fd);
    ASSERT_NE(reply_line.find("cmd=response_to_init"), std::string::npos);
    ASSERT_NE(reply_line.find("rc=0"), std::string::npos);

    auto stub = crane::grpc::mpi::pmi::Pmi::NewStub(grpc::CreateChannel(
        "127.0.0.1:" + parent.Port(), grpc::InsecureChannelCredentials()));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + 2s);
    crane::grpc::mpi::pmi::FenceRequest request;
    crane::grpc::mpi::pmi::FenceReply reply;
    request.set_job_id(step.job_id());
    request.set_step_id(step.step_id());
    request.set_craned_id("node1");
    request.set_epoch(0);
    grpc::ClientContext missing_version;
    missing_version.set_deadline(std::chrono::system_clock::now() + 2s);
    EXPECT_EQ(
        ExchangeFence(*stub, missing_version, request, reply).error_code(),
        grpc::StatusCode::INVALID_ARGUMENT);
    request.set_pmi_version(2);
    EXPECT_EQ(ExchangeFence(*stub, context, request, reply).error_code(),
              grpc::StatusCode::FAILED_PRECONDITION);
  }

  // Confirm both handshakes before exercising the cross-node barrier.
  std::atomic<unsigned> failures{};
  std::vector<std::unique_ptr<pmi::Server>> servers;
  ASSERT_NO_FATAL_FAILURE(
      StartCluster(step, servers, [&] { ++failures; }, 30s));
  auto pmi1_launch = servers[0]->PrepareTask(0);
  auto pmi2_launch = servers[1]->PrepareTask(1);
  ASSERT_TRUE(pmi1_launch);
  ASSERT_TRUE(pmi2_launch);
  Send(pmi1_launch->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  ASSERT_NE(Read(pmi1_launch->fd).find("rc=0"), std::string::npos);
  Send(pmi2_launch->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  ASSERT_NE(Read(pmi2_launch->fd).find("rc=0"), std::string::npos);
  Send(pmi2_launch->fd, "23    cmd=fullinit;pmirank=1;");
  ASSERT_NE(Read(pmi2_launch->fd).find("rank=1;"), std::string::npos);
  ASSERT_EQ(failures.load(), 0U);
  Send(pmi1_launch->fd, "cmd=barrier_in\n");
  Send(pmi2_launch->fd, "14    cmd=kvs-fence;");
  EXPECT_TRUE(WaitFor(failures, 2, 3s));
}

TEST(Pmi2Runtime, AnnouncesEndpointThroughCranedUnixSocket) {
  struct Craned final : crane::grpc::Craned::Service {
    std::filesystem::path directory;
    std::unique_ptr<grpc::Server> server;
    std::atomic<bool> announced{false};
    std::atomic<unsigned> failures{};
    ~Craned() override {
      if (server) server->Shutdown();
      std::error_code error;
      if (!directory.empty()) std::filesystem::remove_all(directory, error);
    }
    grpc::Status BroadcastMpiEndpoint(
        grpc::ServerContext*,
        const crane::grpc::mpi::BroadcastMpiEndpointRequest* request,
        crane::grpc::mpi::BroadcastMpiEndpointReply* reply) override {
      bool valid = request->job_id() == 42 && request->step_id() == 3 &&
                   request->endpoint().craned_id() == "node0" &&
                   request->protocol() == crane::grpc::mpi::PROTOCOL_PMI &&
                   request->craned_ids_size() == 2 &&
                   !request->endpoint().address().empty();
      announced = valid;
      reply->set_ok(valid);
      return grpc::Status::OK;
    }
  } craned;
  char directory[] = "/tmp/crane-pmi2-runtime-XXXXXX";
  ASSERT_NE(mkdtemp(directory), nullptr);
  craned.directory = directory;
  auto config = Config();
  config.CranedUnixSocketPath = craned.directory / "craned.sock";
  config.OnPmiFailure = [&] { ++craned.failures; };
  grpc::ServerBuilder builder;
  builder.AddListeningPort("unix://" + config.CranedUnixSocketPath.string(),
                           grpc::InsecureServerCredentials());
  builder.RegisterService(&craned);
  craned.server = builder.BuildAndStart();
  ASSERT_TRUE(craned.server);
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  auto runtime = mpi::CreateRuntime("pmi2");
  ASSERT_TRUE(runtime);
  ASSERT_TRUE(runtime->Init(config, step));
  EXPECT_TRUE(craned.announced);
  craned.server->Shutdown();
  craned.server.reset();
  auto launch = runtime->PrepareTask(0);
  ASSERT_TRUE(launch);
  Send(launch->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  ASSERT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
  runtime->TaskExited(0);
  EXPECT_TRUE(runtime->Failed());
  EXPECT_TRUE(WaitFor(craned.failures, 1));
}

TEST(Pmi2Server, ThreeNodeTreeExchangesNonuniformRankData) {
  const std::vector<uint32_t> rank_nodes{0, 1, 2, 0};
  crane::grpc::StepToD step;
  step.set_job_id(43);
  step.set_step_id(4);
  for (const auto& id : {"node0", "node1", "node2"}) step.add_nodelist(id);
  for (auto node : rank_nodes) step.add_task_node_list(node);
  std::vector<std::unique_ptr<pmi::Server>> servers;
  ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers, {}, 3s, true));
  Clients clients;
  for (uint32_t rank = 0; rank < rank_nodes.size(); ++rank) {
    auto launch = servers[rank_nodes[rank]]->PrepareTask(rank);
    ASSERT_TRUE(launch);
    ASSERT_TRUE(clients.Start(std::move(*launch), "(vector,(0,3,1),(0,1,1))"));
  }
  clients.ExpectExit();
}

TEST(Pmi2Server, PartialFramesAndPmi1Negotiation) {
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(), {}, 3s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  Send(launch->fd, "cmd=init pmi_version=2 ");
  Send(launch->fd, "pmi_subversion=0\n");
  EXPECT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
  std::string body = "cmd=fullinit;pmirank=0;";
  std::string frame = std::to_string(body.size());
  frame.resize(6, ' ');
  frame += body;
  Send(launch->fd, frame.substr(0, 2));
  Send(launch->fd, frame.substr(2, 7));
  Send(launch->fd, frame.substr(9));
  EXPECT_NE(Read(launch->fd).find("size=1;"), std::string::npos);
  Send(launch->fd, "13    cmd=finalize;");
  EXPECT_NE(Read(launch->fd).find("finalize-response"), std::string::npos);

  pmi::Server legacy;
  ASSERT_TRUE(legacy.Init(Config(), Step(4), {}, 3s));
  auto old = legacy.PrepareTask(0);
  ASSERT_TRUE(old);
  Send(old->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  auto init = Read(old->fd);
  EXPECT_NE(init.find("cmd=response_to_init"), std::string::npos);
  EXPECT_NE(init.find("rc=0"), std::string::npos);
  Send(old->fd, "cmd=get_appnum\n");
  auto appnum = Read(old->fd);
  EXPECT_NE(appnum.find("cmd=appnum"), std::string::npos);
  EXPECT_NE(appnum.find("rc=0"), std::string::npos);
  EXPECT_NE(appnum.find("appnum=-1"), std::string::npos);
  Send(old->fd, "cmd=get key=missing\n");
  auto missing = pmi::pmi1::Codec::ParseLine(Read(old->fd));
  ASSERT_TRUE(missing);
  EXPECT_EQ(missing->at("cmd"), "get_result");
  EXPECT_EQ(missing->at("rc"), "1");
  Send(old->fd, "cmd=unsupported\n");
  auto unsupported = pmi::pmi1::Codec::ParseLine(Read(old->fd));
  ASSERT_TRUE(unsupported);
  EXPECT_EQ(unsupported->at("cmd"), "error");
  EXPECT_EQ(unsupported->at("rc"), "14");
  EXPECT_EQ(unsupported->at("errmsg"), "unsupported_command");
  Send(old->fd, "cmd=finalize\n");
  EXPECT_NE(Read(old->fd).find("cmd=finalize_ack"), std::string::npos);
}

TEST(Pmi2Server, IntegerAttributesPreserveDecodingAndErrorSemantics) {
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(), {}, 3s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  Clients clients;
  ASSERT_TRUE(
      clients.Start(std::move(*launch), "(vector,(0,1,1))", "int-attributes"));
  clients.ExpectExit();
}

TEST(Pmi2Server, CancelledRankDisconnectDoesNotAbortPeer) {
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  std::vector<std::unique_ptr<pmi::Server>> servers;
  std::atomic<unsigned> failures{};
  ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers, [&] { ++failures; }));
  auto rank = servers[0]->PrepareTask(0);
  ASSERT_TRUE(rank);
  Send(rank->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  ASSERT_NE(Read(rank->fd).find("rc=0"), std::string::npos);
  servers[0]->BeginTermination();
  rank->Close();
  servers[0]->TaskExited(0);
  EXPECT_FALSE(servers[0]->Failed());
  servers[0].reset();  // Join the failure broadcaster before checking the peer.
  EXPECT_FALSE(servers[1]->Failed());
  EXPECT_EQ(failures.load(), 0);
}

TEST(Pmi2Server, FinalFenceDrainsWhileChildReadsAfterLocalFinalize) {
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  std::vector<std::unique_ptr<pmi::Server>> servers;
  ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers, {}, 10s));
  auto rank = servers[0]->PrepareTask(0);
  ASSERT_TRUE(rank);
  Send(rank->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  ASSERT_NE(Read(rank->fd).find("rc=0"), std::string::npos);
  auto stub = crane::grpc::mpi::pmi::Pmi::NewStub(grpc::CreateChannel(
      "127.0.0.1:" + servers[0]->Port(), grpc::InsecureChannelCredentials()));
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + 10s);
  auto stream = stub->Fence(&context);
  crane::grpc::mpi::pmi::FenceRequest chunk;
  chunk.set_job_id(step.job_id());
  chunk.set_step_id(step.step_id());
  chunk.set_craned_id("node1");
  chunk.set_pmi_version(1);
  const std::string value(1000, 'v');
  for (int part = 0; part < 8; ++part) {
    chunk.clear_kvs();
    for (int i = 0; i < 1024; ++i)
      (*chunk.mutable_kvs())[std::to_string(part * 1024 + i)] = value;
    chunk.set_more(part != 7);
    ASSERT_TRUE(stream->Write(chunk));
  }
  ASSERT_TRUE(stream->WritesDone());
  Send(rank->fd, "cmd=barrier_in\n");
  ASSERT_NE(Read(rank->fd).find("cmd=barrier_out"), std::string::npos);
  Send(rank->fd, "cmd=finalize\n");
  ASSERT_NE(Read(rank->fd).find("cmd=finalize_ack"), std::string::npos);
  auto shutdown = std::async(std::launch::async, [&] { servers[0].reset(); });
  shutdown.wait_for(100ms);
  crane::grpc::mpi::pmi::FenceReply reply;
  size_t entries = 0;
  while (stream->Read(&reply)) {
    EXPECT_TRUE(reply.ok());
    entries += reply.kvs_size();
  }
  EXPECT_TRUE(stream->Finish().ok());
  EXPECT_EQ(entries, 8192u);
  shutdown.get();
}

TEST(Pmi2Server, LargeFencePreservesOldKeysAndPublishesUpdates) {
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  std::vector<std::unique_ptr<pmi::Server>> servers;
  ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers, {}, 10s));
  Clients clients;
  for (int rank = 0; rank < 2; ++rank) {
    auto launch = servers[rank]->PrepareTask(rank);
    ASSERT_TRUE(launch);
    ASSERT_TRUE(clients.Start(std::move(*launch), "unused", "large-fence"));
  }
  clients.ExpectExit();
}

TEST(Pmi2Server, CompletedFenceRetryDoesNotExposeNextEpochPendingData) {
  auto config = Config();
  config.CranedIdToNodeHostname["node1"] = "localhost";
  config.CranedIdToNodeAddr["node1"] = "127.0.0.1";
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  pmi::Server root, child;
  ASSERT_TRUE(root.Init(config, step, {}, 3s));
  config.CranedIdOfThisNode = "node1";
  ASSERT_TRUE(child.Init(config, step, {}, 3s));
  ASSERT_TRUE(root.ReceivePeers({{"node1", child.Port()}}));
  auto launch = root.PrepareTask(0);
  ASSERT_TRUE(launch);
  Send(launch->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  EXPECT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
  auto stub = crane::grpc::mpi::pmi::Pmi::NewStub(grpc::CreateChannel(
      "127.0.0.1:" + root.Port(), grpc::InsecureChannelCredentials()));

  crane::grpc::mpi::pmi::FenceRequest request;
  request.set_job_id(step.job_id());
  request.set_step_id(step.step_id());
  request.set_craned_id("node1");
  request.set_pmi_version(1);
  for (uint64_t epoch = 0; epoch < 3; ++epoch) {
    auto value = std::to_string(epoch);
    Send(launch->fd, "cmd=put key=local value=" + value + '\n');
    EXPECT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
    Send(launch->fd, "cmd=barrier_in\n");
    if (epoch > 0) {
      // Retry the previous child contribution after the local client has
      // submitted its next value, but before this epoch can complete.
      grpc::ClientContext retry_context;
      retry_context.set_deadline(std::chrono::system_clock::now() + 3s);
      crane::grpc::mpi::pmi::FenceReply retry;
      ASSERT_TRUE(ExchangeFence(*stub, retry_context, request, retry).ok());
      ASSERT_TRUE(retry.ok());
      EXPECT_EQ(retry.kvs().at("local"), std::to_string(epoch - 1));
      EXPECT_EQ(retry.kvs().at("child"), std::to_string(epoch - 1));
    }
    request.set_epoch(epoch);
    (*request.mutable_kvs())["child"] = value;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + 3s);
    crane::grpc::mpi::pmi::FenceReply reply;
    ASSERT_TRUE(ExchangeFence(*stub, context, request, reply).ok());
    ASSERT_TRUE(reply.ok());
    EXPECT_EQ(reply.kvs().at("local"), value);
    EXPECT_EQ(reply.kvs().at("child"), value);
    EXPECT_NE(Read(launch->fd).find("cmd=barrier_out"), std::string::npos);
  }
  Send(launch->fd, "cmd=finalize\n");
  EXPECT_NE(Read(launch->fd).find("cmd=finalize_ack"), std::string::npos);
}

TEST(Pmi2Server, IncompleteInitializationHasBoundedLifetime) {
  auto step = Step();
  step.add_task_node_list(0);
  std::atomic<unsigned> failures{};
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), step, [&] { ++failures; }, 1s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  Send(launch->fd, "cmd=init pmi_version=2 ");
  std::this_thread::sleep_for(600ms);
  Send(launch->fd, "pmi_subversion=0\n");
  EXPECT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
  EXPECT_TRUE(WaitFor(failures, 1, 800ms));
  EXPECT_TRUE(server.Failed());
  // Rank 1 was never prepared, so rejection proves failure blocks new tasks.
  EXPECT_FALSE(server.PrepareTask(1));
}

TEST(Pmi2Server, FailedStepDoesNotPoisonAnotherStep) {
  std::atomic<unsigned> failures{};
  pmi::Server failing, healthy;
  ASSERT_TRUE(failing.Init(Config(), Step(3), [&] { ++failures; }, 1s));
  ASSERT_TRUE(healthy.Init(Config(), Step(4), {}, 3s));
  Clients clients;
  auto stalled = failing.PrepareTask(0);
  auto normal = healthy.PrepareTask(0);
  ASSERT_TRUE(stalled);
  ASSERT_TRUE(normal);
  ASSERT_TRUE(
      clients.Start(std::move(*stalled), "(vector,(0,1,1))", "wait-timeout"));
  // Exercise the healthy step after failure has propagated, not just before
  // the timeout when both servers would still appear usable.
  EXPECT_TRUE(WaitFor(failures, 1));
  ASSERT_TRUE(clients.Start(std::move(*normal), "(vector,(0,1,1))"));
  clients.ExpectExit();
  EXPECT_TRUE(WaitFor(failures, 1));
}

TEST(Pmi2Server, DisconnectPropagatesAcrossTree) {
  auto step = Step();
  step.add_nodelist("node1");
  step.add_nodelist("node2");
  step.add_task_node_list(1);
  step.add_task_node_list(2);
  std::atomic<unsigned> failures{};
  std::vector<std::unique_ptr<pmi::Server>> servers;
  ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers, [&] { ++failures; }, 2s));
  auto launch0 = servers[0]->PrepareTask(0);
  auto launch1 = servers[1]->PrepareTask(1);
  auto disconnected = servers[2]->PrepareTask(2);
  ASSERT_TRUE(launch0);
  ASSERT_TRUE(launch1);
  ASSERT_TRUE(disconnected);
  Send(disconnected->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  ASSERT_NE(Read(disconnected->fd).find("rc=0"), std::string::npos);
  disconnected.reset();
  EXPECT_TRUE(WaitFor(failures, 3));
  EXPECT_TRUE(servers[2]->ShouldPreserveTaskExitCode(2));
  EXPECT_FALSE(servers[0]->ShouldPreserveTaskExitCode(0));
  EXPECT_FALSE(servers[1]->ShouldPreserveTaskExitCode(1));
}

TEST(Pmi2Server, LargeUniformAllocationHasCompactProcessMapping) {
  auto step = Step();
  for (uint32_t node = 1; node < 1000; ++node) {
    step.add_nodelist("node" + std::to_string(node));
    step.add_task_node_list(node);
  }
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), step, {}, 3s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  Clients clients;
  ASSERT_TRUE(
      clients.Start(std::move(*launch), "(vector,(0,1000,1))", "mapping"));
  clients.ExpectExit();
}

TEST(Pmi2Server, InitializationStartsAtFirstContact) {
  std::atomic<unsigned> failures{};
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(), [&] { ++failures; }, 1s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  std::this_thread::sleep_for(1200ms);
  EXPECT_EQ(failures.load(), 0);
  Clients clients;
  ASSERT_TRUE(
      clients.Start(std::move(*launch), "(vector,(0,1,1))", "init-contract"));
  clients.ExpectExit();
  EXPECT_EQ(failures.load(), 0);
}

TEST(Pmi2Server, PartialInitialHandshakeHasBoundedLifetime) {
  std::atomic<unsigned> failures{};
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(), [&] { ++failures; }, 1s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  Send(launch->fd, "cmd=init");
  EXPECT_TRUE(WaitFor(failures, 1));
}

TEST(Pmi2Server, AbortZeroTerminatesAndAllowsExitCallbackReentry) {
  std::atomic<unsigned> failures{};
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(), [&] { ++failures; }, 30s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  // Relay the client's abort while keeping the server's socket open. EOF
  // alone would otherwise trigger the same failure and hide a missing frame.
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, sockets), 0);
  crane::pmi::Transport to_server(std::exchange(launch->fd, sockets[0]), 2s);
  crane::pmi::Transport to_client(sockets[1], 2s);
  Clients clients;
  ASSERT_TRUE(clients.Start(std::move(*launch), "unused", "abort-zero"));
  auto init = to_client.ReceiveLine();
  ASSERT_TRUE(init && to_server.SendLine(*init));
  auto ack = to_server.ReceiveLine();
  ASSERT_TRUE(ack && to_client.SendLine(*ack));
  auto fullinit = to_client.ReceiveFrame();
  ASSERT_TRUE(fullinit && to_server.SendFrame(*fullinit));
  auto response = to_server.ReceiveFrame();
  ASSERT_TRUE(response && to_client.SendFrame(*response));
  auto abort = to_client.ReceiveFrame();
  ASSERT_TRUE(abort);
  auto fields = crane::pmi2::Codec::ParseFrame(*abort);
  ASSERT_TRUE(fields);
  EXPECT_EQ(fields->at("cmd"), "abort");
  EXPECT_EQ(fields->at("isworld"), "FALSE");
  EXPECT_EQ(fields->at("msg"), "intentional native test abort");
  ASSERT_TRUE(to_server.SendFrame(*abort));
  EXPECT_TRUE(WaitFor(failures, 1, 2s));
  clients.ExpectExit(EXIT_FAILURE);
}

TEST(Pmi2Server, RechecksChildVersionAfterLocalNegotiation) {
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  auto config = Config();
  config.CranedIdToNodeHostname["node1"] = "localhost";
  config.CranedIdToNodeAddr["node1"] = "127.0.0.1";

  std::atomic<unsigned> failures{};
  pmi::Server parent;
  ASSERT_TRUE(parent.Init(config, step, [&] { ++failures; }, 3s));
  ASSERT_TRUE(parent.ReceivePeers({{"node1", "1"}}));
  auto launch = parent.PrepareTask(0);
  ASSERT_TRUE(launch);

  // Send two conflicting child Fence RPCs with pmi_version=2 before the local
  // rank negotiates PMI-1.1. Whichever arrives first records node1's PMI-2
  // contribution and parks on the barrier; the second returns INVALID_ARGUMENT
  // immediately, proving the contribution was stored while local protocol was
  // still unnegotiated.
  auto channel = grpc::CreateChannel("127.0.0.1:" + parent.Port(),
                                     grpc::InsecureChannelCredentials());
  auto stub = crane::grpc::mpi::pmi::Pmi::NewStub(channel);

  std::promise<void> conflict_seen;
  auto conflict_future = conflict_seen.get_future();
  auto send_contribution = [&](int i) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + 5s);
    crane::grpc::mpi::pmi::FenceRequest request;
    crane::grpc::mpi::pmi::FenceReply reply;
    request.set_job_id(step.job_id());
    request.set_step_id(step.step_id());
    request.set_craned_id("node1");
    request.set_pmi_version(2);
    (*request.mutable_kvs())["slot"] = std::to_string(i);
    auto status = ExchangeFence(*stub, context, request, reply);
    if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT)
      conflict_seen.set_value();
    return status;
  };
  auto first = std::async(std::launch::async, send_contribution, 0);
  auto second = std::async(std::launch::async, send_contribution, 1);
  ASSERT_EQ(conflict_future.wait_for(5s), std::future_status::ready);

  // Now negotiate PMI-1.1 locally and enter the barrier; CompleteFence_ must
  // detect the cross-node version mismatch against the already-recorded child
  // contribution and fail the step.
  Send(launch->fd, "cmd=init pmi_version=1 pmi_subversion=1\n");
  EXPECT_NE(Read(launch->fd).find("cmd=response_to_init"), std::string::npos);
  Send(launch->fd, "cmd=barrier_in\n");

  auto status0 = first.get();
  auto status1 = second.get();
  const bool one_conflict_one_cancelled =
      (status0.error_code() == grpc::StatusCode::INVALID_ARGUMENT &&
       status1.error_code() == grpc::StatusCode::CANCELLED) ||
      (status1.error_code() == grpc::StatusCode::INVALID_ARGUMENT &&
       status0.error_code() == grpc::StatusCode::CANCELLED);
  EXPECT_TRUE(one_conflict_one_cancelled)
      << "status0=" << status0.error_code()
      << " status1=" << status1.error_code();
  EXPECT_TRUE(WaitFor(failures, 1));
  EXPECT_TRUE(parent.Failed());
}

TEST(Pmi2Server, RingUsesASeparateRoundAndHandlesNonuniformTrees) {
  for (const std::vector<uint32_t> rank_nodes : {std::vector<uint32_t>{0},
                                                 {0, 0, 0},
                                                 {0, 1, 2, 3, 0, 4, 4},
                                                 {1, 3, 3}}) {
    SCOPED_TRACE(::testing::PrintToString(rank_nodes));
    auto step = Step();
    step.clear_task_node_list();
    const auto nodes =
        *std::max_element(rank_nodes.begin(), rank_nodes.end()) + 1;
    for (uint32_t node = 1; node < nodes; ++node)
      step.add_nodelist("node" + std::to_string(node));
    for (auto node : rank_nodes) step.add_task_node_list(node);
    std::vector<std::unique_ptr<pmi::Server>> servers;
    ASSERT_NO_FATAL_FAILURE(StartCluster(step, servers));
    Clients clients;
    for (uint32_t rank = 0; rank < rank_nodes.size(); ++rank) {
      auto launch = servers[rank_nodes[rank]]->PrepareTask(rank);
      ASSERT_TRUE(launch);
      ASSERT_TRUE(clients.Start(std::move(*launch), "unused", "ring"));
    }
    clients.ExpectExit();
  }
}

TEST(Pmi2Server, SlurmRingWireFormatAndCompletedRetries) {
  auto step = Step();
  step.add_nodelist("node1");
  step.add_task_node_list(1);
  auto config = Config();
  config.CranedIdToNodeHostname["node1"] = "localhost";
  config.CranedIdToNodeAddr["node1"] = "127.0.0.1";
  pmi::Server root, child;
  ASSERT_TRUE(root.Init(config, step, {}, 3s));
  config.CranedIdOfThisNode = "node1";
  ASSERT_TRUE(child.Init(config, step, {}, 3s));
  ASSERT_TRUE(root.ReceivePeers({{"node1", child.Port()}}));
  auto launch = root.PrepareTask(0);
  ASSERT_TRUE(launch);
  // Independent raw requests use Slurm's field names, not the client codec.
  Send(launch->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  ASSERT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
  auto frame = [&](std::string body) {
    auto header = std::to_string(body.size());
    header.insert(0, 6 - header.size(), ' ');
    Send(launch->fd, header + body);
  };
  frame("cmd=fullinit;pmirank=0;");
  ASSERT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
  auto stub = crane::grpc::mpi::pmi::Pmi::NewStub(grpc::CreateChannel(
      "127.0.0.1:" + root.Port(), grpc::InsecureChannelCredentials()));
  crane::grpc::mpi::pmi::RingRequest request;
  request.set_job_id(42);
  request.set_step_id(3);
  request.set_craned_id("node1");
  request.set_pmi_version(2);
  request.set_count(1);
  auto call = [&](const auto& input, auto* reply) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + 3s);
    return stub->Ring(&context, input, reply);
  };
  for (uint64_t epoch = 0; epoch < 3; ++epoch) {
    auto value = std::to_string(epoch);
    frame("cmd=ring;ring-count=1;ring-left=local" + value +
          ";ring-right=local" + value + ";");
    if (epoch > 0) {
      crane::grpc::mpi::pmi::RingReply retry;
      ASSERT_TRUE(call(request, &retry).ok());
      EXPECT_EQ(retry.left(), "local" + std::to_string(epoch - 1));
    }
    request.set_epoch(epoch);
    request.set_left("child" + value);
    request.set_right("child" + value);
    crane::grpc::mpi::pmi::RingReply reply;
    ASSERT_TRUE(call(request, &reply).ok());
    ASSERT_TRUE(reply.ok());
    EXPECT_EQ(reply.rank(), 1);
    EXPECT_EQ(reply.left(), "local" + value);
    EXPECT_EQ(reply.right(), "local" + value);
    auto response = Read(launch->fd);
    EXPECT_NE(response.find("cmd=ring-response;"), std::string::npos);
    EXPECT_NE(response.find("ring-count=0;"), std::string::npos);
    EXPECT_NE(response.find("ring-left=child" + value + ";"),
              std::string::npos);
    EXPECT_NE(response.find("ring-right=child" + value + ";"),
              std::string::npos);
    auto conflict = request;
    conflict.set_left("conflicting");
    EXPECT_EQ(call(conflict, &reply).error_code(),
              grpc::StatusCode::INVALID_ARGUMENT);
    auto future = request;
    future.set_epoch(epoch + 2);
    EXPECT_EQ(call(future, &reply).error_code(),
              grpc::StatusCode::FAILED_PRECONDITION);
    auto wrong_version = request;
    wrong_version.set_pmi_version(1);
    EXPECT_EQ(call(wrong_version, &reply).error_code(),
              grpc::StatusCode::FAILED_PRECONDITION);
    auto oversized = request;
    oversized.set_left(std::string(1024, 'x'));
    EXPECT_EQ(call(oversized, &reply).error_code(),
              grpc::StatusCode::INVALID_ARGUMENT);
    auto wrong_count = request;
    wrong_count.set_count(2);
    EXPECT_EQ(call(wrong_count, &reply).error_code(),
              grpc::StatusCode::INVALID_ARGUMENT);
  }
  frame("cmd=finalize;");
  EXPECT_NE(Read(launch->fd).find("finalize-response"), std::string::npos);
}

TEST(Pmi2Server, UnfinishedRingTimesOutOrFailsWhenARankExits) {
  struct Case {
    const char* name;
    bool disconnect;
    std::chrono::seconds server_timeout;
    std::chrono::milliseconds wait_budget;
  };
  // Keep the disconnect case's server timeout well beyond its assertion window
  // so a missed disconnect cannot pass by timing out.
  for (const Case& scenario :
       {Case{"timeout", false, 1s, 5s}, Case{"disconnect", true, 30s, 2s}}) {
    SCOPED_TRACE(scenario.name);
    auto step = Step();
    step.add_task_node_list(0);
    std::atomic<unsigned> failures{};
    pmi::Server server;
    ASSERT_TRUE(server.Init(
        Config(), step, [&] { ++failures; }, scenario.server_timeout));
    auto launch = server.PrepareTask(0);
    ASSERT_TRUE(launch);
    Send(launch->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
    ASSERT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
    Send(launch->fd, "23    cmd=fullinit;pmirank=0;");
    ASSERT_NE(Read(launch->fd).find("rc=0"), std::string::npos);
    const std::string ring = "cmd=ring;ring-count=1;ring-left=x;ring-right=x;";
    auto header = std::to_string(ring.size());
    header.insert(0, 6 - header.size(), ' ');
    Send(launch->fd, header + ring);
    if (scenario.disconnect) launch->Close();
    EXPECT_TRUE(WaitFor(failures, 1, scenario.wait_budget));
    EXPECT_TRUE(server.Failed());
  }
}

TEST(Pmi2Server, KvsGetAcceptsEmptyJobIdAndRejectsOtherJob) {
  pmi::Server server;
  ASSERT_TRUE(server.Init(Config(), Step(20), {}, 3s));
  auto launch = server.PrepareTask(0);
  ASSERT_TRUE(launch);
  Send(launch->fd, "cmd=init pmi_version=2 pmi_subversion=0\n");
  ASSERT_NE(Read(launch->fd).find("rc=0"), std::string::npos);

  auto frame = [&](std::string_view body) {
    auto header = std::to_string(body.size());
    header.insert(0, 6 - header.size(), ' ');
    Send(launch->fd, header + std::string(body));
    return Read(launch->fd);
  };

  ASSERT_NE(frame("cmd=fullinit;pmirank=0;").find("rc=0;"), std::string::npos);
  ASSERT_NE(frame("cmd=kvs-put;key=k1;value=v1;").find("rc=0;"),
            std::string::npos);
  ASSERT_NE(frame("cmd=kvs-fence;").find("rc=0;"), std::string::npos);

  // Slurm PMI2_KVS_Get(NULL, ...) serializes an empty jobid=.
  auto empty_jobid = frame("cmd=kvs-get;jobid=;srcid=-1;key=k1;");
  EXPECT_NE(empty_jobid.find("rc=0;"), std::string::npos) << empty_jobid;
  EXPECT_NE(empty_jobid.find("found=TRUE;"), std::string::npos) << empty_jobid;
  EXPECT_NE(empty_jobid.find("value=v1;"), std::string::npos) << empty_jobid;

  auto explicit_jobid = frame("cmd=kvs-get;jobid=42.20;srcid=-1;key=k1;");
  EXPECT_NE(explicit_jobid.find("rc=0;"), std::string::npos) << explicit_jobid;
  EXPECT_NE(explicit_jobid.find("value=v1;"), std::string::npos)
      << explicit_jobid;

  auto other_jobid = frame("cmd=kvs-get;jobid=99.1;srcid=-1;key=k1;");
  EXPECT_NE(other_jobid.find("rc=3;"), std::string::npos) << other_jobid;
  EXPECT_NE(other_jobid.find("errmsg=invalid job or key;"), std::string::npos)
      << other_jobid;

  ASSERT_NE(frame("cmd=finalize;").find("finalize-response"),
            std::string::npos);
  server.TaskExited(0);
}
