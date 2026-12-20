/**
 * Copyright (c) 2026 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <barrier>
#include <future>
#include <thread>

#include "Pmix/Callbacks.h"
#include "Pmix/Collective/CollectiveManager.h"
#include "Pmix/ModexManager.h"
#include "Pmix/Server.h"
#include "Pmix/Transport/PmixClient.h"
#include "Pmix/Transport/PmixGrpcClient.h"
#include "Pmix/Transport/PmixGrpcServer.h"
#ifdef HAVE_UCX
#  include <unistd.h>

#  include "Pmix/Transport/PmixUcxClient.h"
#endif

namespace {
class Stub final : public pmix::PmixStub {
 public:
  crane::grpc::mpi::pmix::PmixDModexRequestReq request;
  pmix::AsyncCallback completion;
  crane::grpc::mpi::pmix::PmixDModexResponseReq response;
  void PmixDModexRequestNoBlock(
      const crane::grpc::mpi::pmix::PmixDModexRequestReq& value,
      pmix::AsyncCallback callback) override {
    request = value;
    completion = std::move(callback);
  }
  void SendPmixRingMsgNoBlock(const crane::grpc::mpi::pmix::SendPmixRingMsgReq&,
                              pmix::AsyncCallback callback) override {
    callback(true);
  }
  void PmixTreeUpwardForwardNoBlock(
      const crane::grpc::mpi::pmix::PmixTreeUpwardForwardReq&,
      pmix::AsyncCallback callback) override {
    completion = std::move(callback);
  }
  void PmixTreeDownwardForwardNoBlock(
      const crane::grpc::mpi::pmix::PmixTreeDownwardForwardReq&,
      pmix::AsyncCallback callback) override {
    callback(true);
  }
  void PmixDModexResponseNoBlock(
      const crane::grpc::mpi::pmix::PmixDModexResponseReq& value,
      pmix::AsyncCallback callback) override {
    response = value;
    callback(true);
  }
};
class Transport final : public pmix::PmixClient {
 public:
  Transport() : PmixClient({"node0", "node1"}, "node0") {
    SetEndpoints({{"node1", "1234"}});
  }
  explicit Transport(const pmix::StepInfo& step)
      : PmixClient(step.node_list, step.craned_id) {}
  std::shared_ptr<Stub> stub = std::make_shared<Stub>();
  std::atomic<int> creations{};
  std::shared_ptr<pmix::PmixStub> CreateStub(const CranedId&,
                                             const std::string&) override {
    ++creations;
    return stub;
  }
};
pmix::StepInfo Step() {
  pmix::StepInfo step;
  step.nspace = "42.3";
  step.craned_id = "node0";
  step.node_list = {"node0", "node1"};
  step.task_map = {0, 1};
  step.task_num = 2;
  step.node_id = 0;
  return step;
}
struct Completion {
  int calls{0};
  pmix_status_t status{};
  std::string data;
  std::function<void()> reenter;
  static void Callback(pmix_status_t status, const char* data, size_t size,
                       void* context, pmix_release_cbfunc_t release,
                       void* release_data) {
    auto& completion = *static_cast<Completion*>(context);
    ++completion.calls;
    completion.status = status;
    if (data) completion.data.assign(data, size);
    if (completion.reenter) completion.reenter();
    if (release) release(release_data);
  }
};
TEST(PmixTransport, PublishesOneSnapshotAndCreatesOnlyRequestedPeers) {
  auto step = Step();
  step.node_list.push_back("node2");
  Transport transport(step);
  using namespace std::chrono_literals;
  EXPECT_FALSE(transport.SetEndpoints({{"node1", "a"}, {"node1", "b"}}));
  EXPECT_FALSE(transport.SetEndpoints({{"node1", "a"}, {"other", "b"}}));
  EXPECT_FALSE(transport.WaitForEndpoints(0s));
  const std::string address("a\0b", 3);
  ASSERT_TRUE(transport.SetEndpoints({{"node1", "a"}, {"node2", address}}));
  EXPECT_TRUE(transport.WaitForEndpoints(0s));
  EXPECT_FALSE(transport.GetPmixStub("other"));
  EXPECT_EQ(transport.creations, 0);
  std::barrier start(4);
  {
    std::vector<std::jthread> threads;
    for (int i = 0; i < 4; ++i)
      threads.emplace_back([&] {
        start.arrive_and_wait();
        EXPECT_TRUE(transport.GetPmixStub("node2"));
      });
  }
  EXPECT_TRUE(transport.SetEndpoints({{"node2", address}, {"node1", "a"}}));
  EXPECT_FALSE(transport.SetEndpoints({{"node1", "a"}, {"node2", "a"}}));
  EXPECT_TRUE(transport.GetPmixStub("node2"));
  EXPECT_EQ(transport.creations, 1);
}
#ifdef HAVE_UCX
TEST(PmixTransport, UcxRepostsReceivesAndClosesRetainedStub) {
  using namespace std::chrono_literals;
  struct Craned final : crane::grpc::Craned::Service {
    std::promise<std::string> address;
    grpc::Status BroadcastMpiEndpoint(
        grpc::ServerContext*,
        const crane::grpc::mpi::BroadcastMpiEndpointRequest* request,
        crane::grpc::mpi::BroadcastMpiEndpointReply* reply) override {
      address.set_value(request->endpoint().address());
      reply->set_ok(true);
      return grpc::Status::OK;
    }
  } craned;
  auto socket = "/tmp/crane-pmix-ucx-" + std::to_string(getpid()) + ".sock";
  grpc::ServerBuilder builder;
  builder.AddListeningPort("unix://" + socket,
                           grpc::InsecureServerCredentials());
  builder.RegisterService(&craned);
  auto rpc = builder.BuildAndStart();
  ASSERT_TRUE(rpc);
  auto step = Step();
  mpi::StepControlClient control(42, 3, "node0", step.node_list,
                                 crane::grpc::mpi::PROTOCOL_PMIX);
  control.InitChannelAndStub(socket);
  auto loop = uvw::loop::create();
  pmix::PmixUcxClient receiver(step);
  Transport transport;
  Completion completion;
  pmix::ModexManager manager(step, &transport, 5s);
  pmix::PmixUcxServer server(&manager, nullptr, &control, loop.get(),
                             &receiver);
  ASSERT_TRUE(server.Init({}));
  step.craned_id = "node1";
  step.node_id = 1;
  mpi::StepControlClient local(42, 3, "node1", {"node1"},
                               crane::grpc::mpi::PROTOCOL_PMIX);
  pmix::PmixUcxClient client(step);
  pmix::PmixUcxServer sender(nullptr, nullptr, &local, loop.get(), &client);
  ASSERT_TRUE(sender.Init({}));
  ASSERT_TRUE(
      client.SetEndpoints({{"node0", craned.address.get_future().get()}}));
  auto retained = client.GetPmixStub("node0");
  ASSERT_TRUE(retained);
  EXPECT_EQ(client.GetPmixStub("node0"), retained);
  // Send a burst larger than the posted receive window. Reposts may
  // match messages already waiting in UCX and complete inline.
  constexpr int count = 3 * pmix::kInflightPerType;
  for (int i = 0; i < count; ++i) {
    ASSERT_TRUE(manager.Get("42.3", 1, Completion::Callback, &completion));
    crane::grpc::mpi::pmix::PmixDModexResponseReq response;
    response.set_craned_id("node1");
    response.set_seq_num(transport.stub->request.seq_num());
    response.set_status(PMIX_SUCCESS);
    response.set_data("reply");
    retained->PmixDModexResponseNoBlock(response,
                                        [](bool ok) { EXPECT_TRUE(ok); });
  }
  auto deadline = std::chrono::steady_clock::now() + 5s;
  while (completion.calls < count &&
         std::chrono::steady_clock::now() < deadline) {
    uv_run(loop->raw(), UV_RUN_NOWAIT);
    std::this_thread::sleep_for(1ms);
  }
  EXPECT_EQ(completion.calls, count);
  EXPECT_EQ(completion.data, "reply");
  // Shutdown must complete each queued or in-flight send exactly once.
  std::array<int, pmix::kInflightPerType> drained{};
  for (size_t i = 0; i < drained.size(); ++i)
    retained->PmixDModexResponseNoBlock({}, [&, i](bool) { ++drained[i]; });
  sender.Shutdown();
  for (int calls : drained) EXPECT_EQ(calls, 1);
  EXPECT_FALSE(client.GetPmixStub("node0"));
  server.Shutdown();
  loop->run();
  rpc->Shutdown();
  bool failed = false;
  retained->PmixDModexRequestNoBlock({}, [&](bool ok) { failed = !ok; });
  EXPECT_TRUE(failed);
}
#endif

TEST(PmixModex, GrpcAcknowledgesDirectRequestsAndReplies) {
  auto step = Step();
  Transport transport(step);
  Completion completion;
  pmix::ModexManager manager(step, &transport, std::chrono::seconds(5));
  pmix::PmixGrpcServiceImpl service(&manager, nullptr);
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                           &port);
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  ASSERT_TRUE(server);
  pmix::Config config;
  config.CranedIdOfThisNode = "origin";
  config.CranedIdToNodeHostname["node0"] = "localhost";
  config.CranedIdToNodeAddr["node0"] = "127.0.0.1";
  step.craned_id = "origin";
  step.node_list = {"origin", "node1", "node2", "node3",
                    "node4",  "node5", "node0"};
  pmix::PmixGrpcClient client(step, config);
  ASSERT_TRUE(client.SetEndpoints({{"node0", std::to_string(port)},
                                   {"node1", "1"},
                                   {"node2", "2"},
                                   {"node3", "3"},
                                   {"node4", "4"},
                                   {"node5", "5"}}));
  auto peer = client.GetPmixStub("node0");
  ASSERT_TRUE(peer);
  // A PMIx namespace error travels in a separate response. The request RPC
  // must still acknowledge delivery so the sender keeps the request pending.
  crane::grpc::mpi::pmix::PmixDModexRequestReq req;
  req.set_craned_id("node1");
  req.set_local_namespace("unknown");
  req.set_seq_num(42);
  std::promise<bool> sent, replied;
  peer->PmixDModexRequestNoBlock(req, [&](bool ok) { sent.set_value(ok); });
  ASSERT_TRUE(sent.get_future().get());
  EXPECT_EQ(transport.creations, 0);
  ASSERT_TRUE(transport.SetEndpoints({{"node1", "1234"}}));
  manager.Activate();
  EXPECT_EQ(transport.stub->response.seq_num(), 42u);
  EXPECT_EQ(transport.stub->response.status(), PMIX_ERR_INVALID_NAMESPACE);

  ASSERT_TRUE(manager.Get("42.3", 1, Completion::Callback, &completion));
  crane::grpc::mpi::pmix::PmixDModexResponseReq response;
  response.set_craned_id("node1");
  response.set_seq_num(transport.stub->request.seq_num());
  response.set_status(PMIX_SUCCESS);
  response.set_data("a\0b", 3);
  peer->PmixDModexResponseNoBlock(response,
                                  [&](bool ok) { replied.set_value(ok); });
  EXPECT_TRUE(replied.get_future().get());
  EXPECT_EQ(completion.calls, 1);
  EXPECT_EQ(completion.data, std::string("a\0b", 3));
  server->Shutdown();
}

TEST(PmixModex, ResponseCompletesOnceAndPreservesBinaryPayload) {
  Transport transport;
  Completion completion;
  pmix::ModexManager manager(Step(), &transport, std::chrono::seconds(5));
  ASSERT_TRUE(manager.Get("42.3", 1, Completion::Callback, &completion));
  auto seq = transport.stub->request.seq_num();
  manager.HandleResponse(seq, "outsider", "wrong", PMIX_SUCCESS);
  EXPECT_EQ(completion.calls, 0);
  const std::string value("a\0b", 3);
  manager.HandleResponse(seq, "node1", value, PMIX_SUCCESS);
  manager.HandleResponse(seq, "node1", value, PMIX_SUCCESS);
  transport.stub->completion(false);
  EXPECT_EQ(completion.calls, 1);
  EXPECT_EQ(completion.data, value);
}
TEST(PmixModex, TimeoutCallbackCanReenterAndLateFailureDoesNotCompleteAgain) {
  Transport transport;
  Completion completion;
  pmix::ModexManager manager(Step(), &transport, std::chrono::seconds::zero());
  completion.reenter = [&] { manager.CleanupTimeoutRequests(); };
  ASSERT_TRUE(manager.Get("42.3", 1, Completion::Callback, &completion));
  manager.CleanupTimeoutRequests();
  transport.stub->completion(false);
  EXPECT_EQ(completion.calls, 1);
  EXPECT_EQ(completion.status, PMIX_ERR_TIMEOUT);
}
TEST(PmixModex, TransportFailureCompletesOnceBeforeAnyLateResponse) {
  Transport transport;
  Completion completion;
  pmix::ModexManager manager(Step(), &transport, std::chrono::seconds(5));
  ASSERT_TRUE(manager.Get("42.3", 1, Completion::Callback, &completion));
  transport.stub->completion(false);
  manager.HandleResponse(transport.stub->request.seq_num(), "node1", "late",
                         PMIX_SUCCESS);
  EXPECT_EQ(completion.calls, 1);
  EXPECT_EQ(completion.status, PMIX_ERROR);
}
TEST(PmixModex, DestructorDrainsAndLateTransportCallbackDoesNotAccessManager) {
  Transport transport;
  Completion completion;
  {
    pmix::ModexManager manager(Step(), &transport, std::chrono::seconds(5));
    ASSERT_TRUE(manager.Get("42.3", 1, Completion::Callback, &completion));
  }
  ASSERT_EQ(completion.calls, 1);
  EXPECT_EQ(completion.status, PMIX_ERR_TIMEOUT);
  transport.stub->completion(false);
  EXPECT_EQ(completion.calls, 1);
  EXPECT_EQ(completion.status, PMIX_ERR_TIMEOUT);
}
TEST(PmixModex, RejectedRequestDoesNotTransferCallbackOwnership) {
  Transport transport;
  Completion completion;
  pmix::ModexManager manager(Step(), &transport, std::chrono::seconds(5));
  EXPECT_FALSE(manager.Get("other", 1, Completion::Callback, &completion));
  EXPECT_FALSE(manager.Get("42.3", -1, Completion::Callback, &completion));
  EXPECT_FALSE(manager.Get("42.3", 3, Completion::Callback, &completion));
  manager.DrainAllRequests();
  EXPECT_FALSE(manager.Get("42.3", 1, Completion::Callback, &completion));
  EXPECT_EQ(completion.calls, 0);
}
TEST(PmixModex, ConcurrentResponseTimeoutAndFailureCompleteOnce) {
  for (int attempt = 0; attempt < 50; ++attempt) {
    Transport transport;
    std::atomic<int> calls{0};
    pmix::ModexManager manager(Step(), &transport,
                               std::chrono::seconds::zero());
    auto callback = [](pmix_status_t, const char*, size_t, void* context,
                       pmix_release_cbfunc_t release, void* release_data) {
      ++*static_cast<std::atomic<int>*>(context);
      if (release) release(release_data);
    };
    ASSERT_TRUE(manager.Get("42.3", 1, callback, &calls));
    const auto sequence = transport.stub->request.seq_num();
    std::barrier start(4);
    {
      std::jthread response([&] {
        start.arrive_and_wait();
        manager.HandleResponse(sequence, "node1", "value", PMIX_SUCCESS);
      });
      std::jthread timeout([&] {
        start.arrive_and_wait();
        manager.CleanupTimeoutRequests();
      });
      std::jthread failure([&] {
        start.arrive_and_wait();
        transport.stub->completion(false);
      });
      start.arrive_and_wait();
    }
    ASSERT_EQ(calls.load(), 1);
    manager.DrainAllRequests();
    EXPECT_EQ(calls.load(), 1);
  }
}
TEST(PmixModex, ServerRejectsInvalidRequestsWithoutCallingCompletion) {
  Completion completion;
  pmix::PmixServer server;
  EXPECT_EQ(
      server.DModex(nullptr, nullptr, 0, Completion::Callback, &completion),
      PMIX_ERR_BAD_PARAM);
  pmix_proc_t process;
  PMIX_LOAD_PROCID(&process, "42.3", 1);
  EXPECT_EQ(
      server.DModex(&process, nullptr, 0, Completion::Callback, &completion),
      PMIX_ERR_INIT);
  EXPECT_EQ(completion.calls, 0);
}
TEST(PmixCallbacks, MissingServerRejectsWithoutTakingCallbackOwnership) {
  ASSERT_EQ(pmix::PmixServer::GetInstance(), nullptr);
  auto* module = pmix::PmixServerCallbacks::Module();
  Completion completion;
  auto operation_callback = [](pmix_status_t, void* context) {
    ++static_cast<Completion*>(context)->calls;
  };
  EXPECT_EQ(module->abort(nullptr, nullptr, 1, "abort", nullptr, 0,
                          operation_callback, &completion),
            PMIX_ERR_INIT);
  EXPECT_EQ(module->fence_nb(nullptr, 0, nullptr, 0, nullptr, 0,
                             Completion::Callback, &completion),
            PMIX_ERR_INIT);
  EXPECT_EQ(module->direct_modex(nullptr, nullptr, 0, Completion::Callback,
                                 &completion),
            PMIX_ERR_INIT);
  EXPECT_EQ(completion.calls, 0);
}
TEST(PmixCollective, SubgroupFenceConnectsToItsOwnParent) {
  auto step = Step();
  step.node_list = {"node0", "node1", "node2", "node3",
                    "node4", "node5", "node6"};
  step.craned_id = "node6";
  step.node_id = 6;
  step.task_map = {0, 1, 2, 3, 4, 5, 6};
  step.task_num = 7;
  Transport transport(step);
  ASSERT_TRUE(transport.SetEndpoints({{"node0", "0"},
                                      {"node1", "1"},
                                      {"node2", "2"},
                                      {"node3", "3"},
                                      {"node4", "4"},
                                      {"node5", "5"}}));
  pmix::CollectiveManager manager(step, &transport, nullptr);
  std::vector<pmix_proc_t> processes(2);
  PMIX_LOAD_PROCID(&processes[0], "42.3", 0);
  PMIX_LOAD_PROCID(&processes[1], "42.3", 6);
  auto tree = manager.GetCollective(pmix::CollectiveType::kTree, processes);
  ASSERT_TRUE(tree);
  EXPECT_EQ(transport.creations, 0);
  ASSERT_TRUE(tree->Contribute("local", nullptr, nullptr));
  ASSERT_TRUE(transport.stub->completion);
  transport.stub->completion(true);
  EXPECT_TRUE(tree->TreeCollectiveParent("node0", 0, "aggregate"));
  EXPECT_EQ(transport.creations, 1);
  EXPECT_TRUE(transport.GetPmixStub("node0"));
  EXPECT_EQ(transport.creations, 1);
}

TEST(PmixCollective, AbortPreventsLateMessagesFromRecreatingState) {
  Transport transport;
  auto step = Step();
  pmix::CollectiveManager manager(step, &transport, nullptr);
  pmix_proc_t process;
  PMIX_LOAD_PROCID(&process, "42.3", PMIX_RANK_WILDCARD);
  std::vector<pmix_proc_t> processes{process};
  EXPECT_TRUE(manager.GetCollective(pmix::CollectiveType::kTree, processes));
  manager.AbortAll();
  EXPECT_FALSE(manager.GetCollective(pmix::CollectiveType::kTree, processes));
  EXPECT_FALSE(manager.GetCollective(pmix::CollectiveType::kRing, processes));
}
}  // namespace
