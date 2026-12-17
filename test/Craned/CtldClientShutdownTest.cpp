// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <future>
#include <optional>
#include <vector>

#include "../../src/Craned/Core/CranedServer.h"
#include "../../src/Craned/Core/CtldClient.h"
#include "spdlog/sinks/null_sink.h"

namespace Craned {
using namespace std::chrono_literals;

class CtldClientShutdownTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previous_logger_ = g_runtime_status.conn_logger;
    previous_timeout_ = g_config.CranedConf.CtldTimeoutSec;
    previous_ping_interval_ = g_config.CranedConf.PingIntervalSec;
    previous_craned_unix_socket_path_ = g_config.CranedUnixSockPath;
    previous_craned_id_ = g_config.CranedIdOfThisNode;
    previous_craned_res_ = g_config.CranedRes;
    g_config.CranedIdOfThisNode = "crnd-test";
    g_config.CranedRes["crnd-test"] = std::make_shared<ResourceInNodeV3>();
    g_config.CranedConf.CtldTimeoutSec = 30;
    g_config.CranedConf.PingIntervalSec = 3600;
    log_pool_ = std::make_shared<spdlog::details::thread_pool>(32, 1);
    g_runtime_status.conn_logger = std::make_shared<spdlog::async_logger>(
        "ctld-client-shutdown-test",
        std::make_shared<spdlog::sinks::null_sink_mt>(), log_pool_);
    g_thread_pool = std::make_unique<BS::thread_pool>(1);
  }

  void TearDown() override {
    if (g_server) {
      g_server->Shutdown();
      g_server->Wait();
      g_server.reset();
    }
    if (g_ctld_client) g_ctld_client->Shutdown();
    g_ctld_client.reset();
    g_ctld_client_sm.reset();
    g_thread_pool.reset();
    g_runtime_status.conn_logger = previous_logger_;
    g_config.CranedConf.CtldTimeoutSec = previous_timeout_;
    g_config.CranedConf.PingIntervalSec = previous_ping_interval_;
    g_config.CranedUnixSockPath = previous_craned_unix_socket_path_;
    g_config.CranedIdOfThisNode = previous_craned_id_;
    g_config.CranedRes = std::move(previous_craned_res_);
    if (!socket_dir_.empty()) {
      std::error_code error;
      std::filesystem::remove_all(socket_dir_, error);
      EXPECT_FALSE(error) << error.message();
    }
  }

  void StartRegistrationClient() {
    char pattern[] = "/tmp/craned-reconnect-XXXXXX";
    ASSERT_NE(mkdtemp(pattern), nullptr);
    socket_dir_ = pattern;
    g_config.CranedUnixSockPath = socket_dir_ / "craned.sock";
    Config::CranedListenConf listen_conf{};
    listen_conf.CranedListenAddr = "127.0.0.1";
    listen_conf.CranedListenPort = "0";
    listen_conf.UnixSocketListenAddr =
        fmt::format("unix://{}", g_config.CranedUnixSockPath.string());
    g_server = std::make_unique<CranedServer>(listen_conf);
    g_ctld_client = std::make_unique<CtldClient>();
  }

  void TriggerExpiredTimeout(CtldClientStateMachine& machine) {
    {
      absl::MutexLock lock(&machine.m_mtx_);
      machine.m_last_op_time_ = std::chrono::steady_clock::now() - 31s;
    }
    machine.EvTimeout_();
  }

  bool RegistrationStopped(const CtldClientStateMachine& machine) {
    return machine.m_registration_stopped_;
  }

  void SetRegisterRejectCount(CtldClientStateMachine& machine, uint32_t count) {
    absl::MutexLock lock(&machine.m_mtx_);
    machine.m_register_reject_count_ = count;
  }

  void RunDuePing(absl::FunctionRef<bool()> ping) {
    g_ctld_client->m_last_active_time_ =
        std::chrono::steady_clock::now() -
        std::chrono::seconds(g_config.CranedConf.PingIntervalSec);
    g_ctld_client->OnPingTimer_(ping);
  }

  static void CheckSenderShutdown(bool connected) {
    class Controller : public CraneCtldForInternal::Service {
     public:
      Status StepStatusChange(
          grpc::ServerContext*, const crane::grpc::StepStatusChangeRequest*,
          crane::grpc::StepStatusChangeReply* reply) override {
        ++status_changes;
        reply->set_ok(true);
        return Status::OK;
      }

      std::atomic_int status_changes{0};
    };

    // A process-level deadline lets the test detect a stuck Wait() without
    // leaving a worker behind.
    alarm(10);
    Controller controller;
    std::unique_ptr<grpc::Server> server;
    int port = 0;
    if (connected) {
      grpc::ServerBuilder builder;
      builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                               &port);
      builder.RegisterService(&controller);
      server = builder.BuildAndStart();
      if (!server || port == 0) _exit(1);
    }

    g_config.CraneCtldForInternalListenPort = std::to_string(port);
    g_ctld_client_sm = std::make_unique<CtldClientStateMachine>();
    g_ctld_client = std::make_unique<CtldClient>();
    g_ctld_client->InitGrpcChannel("127.0.0.1", "127.0.0.1");
    if (connected && !g_ctld_client->m_ctld_channel_->WaitForConnected(
                         std::chrono::system_clock::now() + 3s)) {
      _exit(2);
    }

    g_ctld_client_sm->EvGrpcConnected();
    g_ctld_client_sm->StopRegistration();
    if (g_ctld_client_sm->IsReadyNow()) _exit(3);
    g_ctld_client->Shutdown();
    // The sender is still behind its startup notification. Queue a late
    // status before letting it take the final batch.
    g_ctld_client->StepStatusChangeAsync(1, 1, crane::grpc::Completed, 0);
    g_ctld_client->StartGrpcCtldConnection();
    g_ctld_client->Wait();
    g_ctld_client->StepStatusChangeAsync(1, 2, crane::grpc::Completed, 0);

    if (!g_ctld_client->GetAllStepStatusChange().empty() ||
        controller.status_changes != (connected ? 1 : 0)) {
      _exit(4);
    }
    g_ctld_client.reset();
    g_ctld_client_sm.reset();
    if (server) server->Shutdown();
    _exit(0);
  }

 private:
  std::shared_ptr<spdlog::details::thread_pool> log_pool_;
  std::shared_ptr<spdlog::async_logger> previous_logger_;
  uint32_t previous_ping_interval_{};
  std::filesystem::path previous_craned_unix_socket_path_;
  std::string previous_craned_id_;
  decltype(g_config.CranedRes) previous_craned_res_;
  std::filesystem::path socket_dir_;
  uint32_t previous_timeout_{};
};

TEST_F(CtldClientShutdownTest, IgnoresConnectionAndHeartbeatEventsAfterStop) {
  int configuration_requests = 0;
  CtldClientStateMachine machine;
  machine.SetActionRequestConfigCb(
      [&](const RegToken&) { ++configuration_requests; });
  machine.StopRegistration();

  machine.EvGrpcConnected();
  machine.EvPingReply(false, "stopped-session");
  g_thread_pool->wait();

  EXPECT_EQ(configuration_requests, 0);
  EXPECT_FALSE(machine.IsReadyNow());
}

enum class LatePingAt {
  Disconnected,
  RequestingConfig,
  Configuring,
  Registering
};

class CtldClientReconnectTest
    : public CtldClientShutdownTest,
      public ::testing::WithParamInterface<LatePingAt> {};

TEST_P(CtldClientReconnectTest, ReconnectsAfterLateHeartbeatFailure) {
  ASSERT_NO_FATAL_FAILURE(StartRegistrationClient());
  std::vector<RegToken> requests;
  CtldClientStateMachine machine;
  machine.SetActionRequestConfigCb(
      [&](const RegToken& token) { requests.push_back(token); });
  const std::string old_session_id = "first-session";

  // Deliver the old heartbeat once during the second connection. Each
  // registration must finish with the token the controller first received.
  auto complete_registration = [&](RegToken token,
                                   std::optional<LatePingAt> late_ping) {
    auto deliver_late_ping = [&](LatePingAt phase) {
      if (late_ping == phase) {
        machine.EvPingReply(false, old_session_id);
        g_thread_pool->wait();
      }
    };
    deliver_late_ping(LatePingAt::RequestingConfig);
    crane::grpc::ConfigureCranedRequest configuration;
    configuration.set_ok(true);
    *configuration.mutable_token() = token;
    configuration.set_session_id(requests.size() == 1 ? old_session_id
                                                      : "second-session");
    ASSERT_TRUE(machine.EvRecvConfigFromCtld(configuration));

    deliver_late_ping(LatePingAt::Configuring);
    ASSERT_TRUE(machine.EvConfigurationDone(
        token, configuration.session_id(), std::set<job_id_t>{},
        std::unordered_map<job_id_t, std::set<step_id_t>>{}));

    deliver_late_ping(LatePingAt::Registering);
    crane::grpc::CranedRegisterReply reply;
    reply.set_ok(true);
    ASSERT_TRUE(machine.EvGetRegisterReply(reply, machine.GetSession()));
    ASSERT_TRUE(machine.IsReadyNow());
  };

  machine.EvGrpcConnected();
  g_thread_pool->wait();
  ASSERT_EQ(requests.size(), 1);
  ASSERT_NO_FATAL_FAILURE(
      complete_registration(requests.front(), std::nullopt));

  g_ctld_client->StopPingCtld();
  machine.EvGrpcConnectionFailed();
  if (GetParam() == LatePingAt::Disconnected)
    machine.EvPingReply(false, old_session_id);
  g_thread_pool->wait();
  ASSERT_EQ(requests.size(), 1);

  machine.EvGrpcConnected();
  g_thread_pool->wait();
  ASSERT_EQ(requests.size(), 2);
  ASSERT_NO_FATAL_FAILURE(complete_registration(requests.back(), GetParam()));
  g_thread_pool->wait();
  ASSERT_EQ(requests.size(), 2);

  // A heartbeat failure for the current, registered node starts recovery.
  machine.EvPingReply(false, machine.GetSession().session_id);
  g_thread_pool->wait();
  EXPECT_FALSE(machine.IsReadyNow());
  EXPECT_EQ(requests.size(), 3);
  RunDuePing([] {
    ADD_FAILURE() << "Sent a heartbeat while recovering registration";
    return true;
  });
}

INSTANTIATE_TEST_SUITE_P(LateHeartbeat, CtldClientReconnectTest,
                         ::testing::Values(LatePingAt::Disconnected,
                                           LatePingAt::RequestingConfig,
                                           LatePingAt::Configuring,
                                           LatePingAt::Registering));

TEST_F(CtldClientShutdownTest,
       FailedPingReturningAfterRegistrationKeepsHeartbeat) {
  ASSERT_NO_FATAL_FAILURE(StartRegistrationClient());
  CtldClientStateMachine machine;
  RegToken token;
  uint32_t session_number = 0;
  std::string session_id;
  machine.SetActionRequestConfigCb([&](const RegToken& t) { token = t; });
  auto begin_registration = [&] {
    machine.EvGrpcConnected();
    g_thread_pool->wait();
    session_id = fmt::format("session-{}", ++session_number);
    crane::grpc::ConfigureCranedRequest configuration;
    configuration.set_ok(true);
    *configuration.mutable_token() = token;
    configuration.set_session_id(session_id);
    return machine.EvRecvConfigFromCtld(configuration) &&
           machine.EvConfigurationDone(
               token, session_id, std::set<job_id_t>{},
               std::unordered_map<job_id_t, std::set<step_id_t>>{});
  };
  crane::grpc::CranedRegisterReply reply;
  reply.set_ok(true);
  ASSERT_TRUE(begin_registration());
  const std::string old_session_id = session_id;
  ASSERT_TRUE(machine.EvGetRegisterReply(reply, machine.GetSession()));

  // An old RPC is already in flight. Schedule the registration reply after
  // its failure event releases the state-machine lock but before it returns
  // the failure to the timer.
  bool registered_again = false;
  RunDuePing([&] {
    g_ctld_client->StopPingCtld();
    machine.EvGrpcConnectionFailed();
    EXPECT_TRUE(begin_registration());
    machine.EvPingReply(false, old_session_id);
    registered_again = machine.EvGetRegisterReply(reply, machine.GetSession());
    return false;
  });
  ASSERT_TRUE(registered_again);
  ASSERT_TRUE(machine.IsReadyNow());

  bool sent = false;
  RunDuePing([&] {
    sent = true;
    return true;
  });
  EXPECT_TRUE(sent)
      << "Registration succeeded but the next heartbeat was suppressed";
}

TEST_F(CtldClientShutdownTest, IgnoresLateEventsInEachHandshakeState) {
  ASSERT_NO_FATAL_FAILURE(StartRegistrationClient());
  enum Phase { RequestingConfig, Configuring, Registering };
  for (auto phase : {RequestingConfig, Configuring, Registering}) {
    SCOPED_TRACE(phase);
    int configuration_requests = 0;
    int configurations = 0;
    int registrations = 0;
    int ready_actions = 0;
    RegToken token;
    CtldClientStateMachine machine;
    machine.SetActionRequestConfigCb([&](const RegToken& requested_token) {
      ++configuration_requests;
      token = requested_token;
    });
    machine.AddActionConfigureCb(
        [&](const CtldClientStateMachine::ConfigureArg&) { ++configurations; },
        CallbackInvokeMode::SYNC, false);
    machine.SetActionRegisterCb(
        [&](const CtldClientStateMachine::RegisterArg&) { ++registrations; });
    machine.SetActionReadyCb([&] { ++ready_actions; });

    machine.EvGrpcConnected();
    g_thread_pool->wait();
    crane::grpc::ConfigureCranedRequest configuration;
    configuration.set_ok(true);
    *configuration.mutable_token() = token;
    configuration.set_session_id("handshake-session");
    std::set<job_id_t> lost_jobs;
    std::unordered_map<job_id_t, std::set<step_id_t>> lost_steps;
    if (phase >= Configuring)
      ASSERT_TRUE(machine.EvRecvConfigFromCtld(configuration));
    const auto session = machine.GetSession();
    if (phase == Registering) {
      ASSERT_TRUE(machine.EvConfigurationDone(token, session.session_id,
                                              lost_jobs, lost_steps));
    }
    g_thread_pool->wait();

    machine.StopRegistration();
    TriggerExpiredTimeout(machine);
    EXPECT_FALSE(machine.EvRecvConfigFromCtld(configuration));
    EXPECT_FALSE(machine.EvConfigurationDone(token, session.session_id,
                                             lost_jobs, lost_steps));
    crane::grpc::CranedRegisterReply reply;
    reply.set_ok(true);
    EXPECT_FALSE(machine.EvGetRegisterReply(reply, session));
    g_thread_pool->wait();

    EXPECT_EQ(configuration_requests, 1);
    EXPECT_EQ(configurations, phase >= Configuring ? 1 : 0);
    EXPECT_EQ(registrations, phase == Registering ? 1 : 0);
    EXPECT_EQ(ready_actions, 0);
    EXPECT_FALSE(machine.IsReadyNow());
  }
}

TEST_F(CtldClientShutdownTest, WaitsForInFlightRegistrationAndSkipsQueuedRpc) {
  CtldClientStateMachine machine;
  absl::Notification rpc_started;
  absl::Notification finish_rpc;
  absl::Notification registration_stopped;
  auto rpc = std::async(std::launch::async, [&] {
    return machine.RunRegistrationRpc([&] {
      rpc_started.Notify();
      if (!finish_rpc.WaitForNotificationWithTimeout(absl::Seconds(8))) {
        return Status(grpc::StatusCode::DEADLINE_EXCEEDED,
                      "test did not release registration");
      }
      return Status::OK;
    });
  });

  const bool started =
      rpc_started.WaitForNotificationWithTimeout(absl::Seconds(3));
  EXPECT_TRUE(started);
  auto stop = std::async(std::launch::async, [&] {
    machine.StopRegistration();
    registration_stopped.Notify();
  });

  auto deadline = std::chrono::steady_clock::now() + 3s;
  while (!RegistrationStopped(machine) &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(1ms);
  }
  EXPECT_TRUE(RegistrationStopped(machine));
  EXPECT_FALSE(registration_stopped.WaitForNotificationWithTimeout(
      absl::Milliseconds(50)));

  finish_rpc.Notify();
  auto result = rpc.get();
  stop.get();
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(result->ok());

  bool queued_rpc_sent = false;
  EXPECT_FALSE(machine
                   .RunRegistrationRpc([&] {
                     queued_rpc_sent = true;
                     return Status::OK;
                   })
                   .has_value());
  EXPECT_FALSE(queued_rpc_sent);
}

TEST_F(CtldClientShutdownTest, DrainsStatusBeforeReadyWhenConnected) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(CheckSenderShutdown(true), ::testing::ExitedWithCode(0), "");
}

TEST_F(CtldClientShutdownTest, DropsStatusBeforeReadyWhenDisconnected) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(CheckSenderShutdown(false), ::testing::ExitedWithCode(0), "");
}

TEST_F(CtldClientShutdownTest,
       RegisterRejectBackoffWakesImmediatelyOnStopRegistration) {
  ASSERT_NO_FATAL_FAILURE(StartRegistrationClient());
  CtldClientStateMachine machine;
  std::atomic_int config_requests{0};
  RegToken token;
  machine.SetActionRequestConfigCb([&](const RegToken& requested_token) {
    token = requested_token;
    ++config_requests;
  });

  machine.EvGrpcConnected();
  g_thread_pool->wait();
  ASSERT_EQ(config_requests.load(), 1);

  crane::grpc::ConfigureCranedRequest cfg;
  cfg.set_ok(true);
  *cfg.mutable_token() = token;
  cfg.set_session_id("reject-backoff-session");
  ASSERT_TRUE(machine.EvRecvConfigFromCtld(cfg));
  ASSERT_TRUE(machine.EvConfigurationDone(
      token, cfg.session_id(), std::set<job_id_t>{},
      std::unordered_map<job_id_t, std::set<step_id_t>>{}));

  // Push backoff count high (1600ms) so StopRegistration() must interrupt the
  // wait rather than letting the timer expire naturally.
  SetRegisterRejectCount(machine, 4);
  crane::grpc::CranedRegisterReply reject_reply;
  reject_reply.set_ok(false);
  EXPECT_FALSE(machine.EvGetRegisterReply(reject_reply, machine.GetSession()));

  const auto stop_start = std::chrono::steady_clock::now();
  machine.StopRegistration();
  const auto stop_elapsed = std::chrono::steady_clock::now() - stop_start;
  g_thread_pool->wait();

  EXPECT_LT(stop_elapsed, 300ms);
  EXPECT_EQ(config_requests.load(), 1);
}

TEST_F(CtldClientShutdownTest,
       DiscardStepAndJobStatusChangesDropsOnlyMatchingEntries) {
  ASSERT_NO_FATAL_FAILURE(StartRegistrationClient());
  g_ctld_client_sm = std::make_unique<CtldClientStateMachine>();
  g_ctld_client->StepStatusChangeAsync(101, 1, crane::grpc::Starting, 0);
  g_ctld_client->StepStatusChangeAsync(101, 2, crane::grpc::Running, 0);
  g_ctld_client->StepStatusChangeAsync(102, 0, crane::grpc::Completed, 0);
  g_ctld_client->StepStatusChangeAsync(103, 1, crane::grpc::Completed, 0);

  g_ctld_client->DiscardStepStatusChanges({{101, {1}}});
  g_ctld_client->DiscardJobStatusChanges({102});

  const auto remaining = g_ctld_client->GetAllStepStatusChange();
  ASSERT_TRUE(remaining.contains(101));
  EXPECT_FALSE(remaining.at(101).contains(1));
  ASSERT_TRUE(remaining.at(101).contains(2));
  EXPECT_EQ(remaining.at(101).at(2), crane::grpc::Running);
  EXPECT_FALSE(remaining.contains(102));
  ASSERT_TRUE(remaining.contains(103));
  EXPECT_EQ(remaining.at(103).at(1), crane::grpc::Completed);
}

}  // namespace Craned
