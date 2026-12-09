// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "../../src/Craned/Supervisor/CranedClient.h"
#include "crane/GrpcHelper.h"

namespace Craned::Supervisor {
namespace {

using namespace std::chrono_literals;

class FakeCranedService final : public crane::grpc::Craned::Service {
 public:
  explicit FakeCranedService(int fail_first_n = 0)
      : fail_first_n_(fail_first_n) {}

  grpc::Status StepStatusChange(
      grpc::ServerContext*, const crane::grpc::StepStatusChangeRequest* request,
      crane::grpc::StepStatusChangeReply* reply) override {
    const int attempt = ++attempts_;
    if (attempt <= fail_first_n_) {
      reply->set_ok(false);
      return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          "CranedServer is not ready");
    }

    {
      std::lock_guard<std::mutex> lock(mu_);
      requests_.push_back(*request);
    }
    cv_.notify_all();
    reply->set_ok(true);
    return grpc::Status::OK;
  }

  bool WaitForRequests(size_t count, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mu_);
    return cv_.wait_for(lock, timeout,
                        [&] { return requests_.size() >= count; });
  }

  std::vector<crane::grpc::StepStatusChangeRequest> Requests() {
    std::lock_guard<std::mutex> lock(mu_);
    return requests_;
  }

  int Attempts() const { return attempts_.load(); }

 private:
  int fail_first_n_{0};
  std::atomic_int attempts_{0};
  std::mutex mu_;
  std::condition_variable cv_;
  std::vector<crane::grpc::StepStatusChangeRequest> requests_;
};

class CranedClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    prev_job_id_ = g_config.JobId;
    prev_step_id_ = g_config.StepId;
    g_config.JobId = 4242;
    g_config.StepId = 0;

    char pattern[] = "/tmp/craned-client-test-XXXXXX";
    ASSERT_NE(mkdtemp(pattern), nullptr);
    temp_dir_ = pattern;
    sock_path_ = temp_dir_ / "craned.sock";
    endpoint_ = fmt::format("unix://{}", sock_path_.string());
  }

  void TearDown() override {
    g_config.JobId = prev_job_id_;
    g_config.StepId = prev_step_id_;
    if (!temp_dir_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(temp_dir_, ec);
    }
  }

  std::unique_ptr<grpc::Server> StartServer(FakeCranedService* service) {
    std::error_code ec;
    std::filesystem::remove(sock_path_, ec);
    grpc::ServerBuilder builder;
    ServerBuilderAddUnixInsecureListeningPort(&builder, endpoint_);
    builder.RegisterService(service);
    return builder.BuildAndStart();
  }

  job_id_t prev_job_id_{0};
  step_id_t prev_step_id_{0};
  std::filesystem::path temp_dir_;
  std::filesystem::path sock_path_;
  std::string endpoint_;
};

TEST_F(CranedClientTest, DrainsFinalStatusAfterShutdownWhenServerRestarts) {
  FakeCranedService first_service;
  auto first_server = StartServer(&first_service);
  ASSERT_NE(first_server, nullptr);

  auto client = std::make_unique<CranedClient>();
  client->InitChannelAndStub(endpoint_);
  client->StepStatusChangeAsync(StepStatus::Running, 0, std::nullopt);
  ASSERT_TRUE(first_service.WaitForRequests(1, 5s));

  first_server->Shutdown();
  first_server->Wait();
  first_server.reset();
  std::error_code ec;
  std::filesystem::remove(sock_path_, ec);

  // Wait past WaitForConnected(3s) so the sender enters the disconnected wait.
  std::this_thread::sleep_for(3500ms);

  client->StepStatusChangeAsync(StepStatus::Completing, 0,
                                std::string("finished"), StepStatus::Completed);
  client->Shutdown();

  std::this_thread::sleep_for(300ms);

  FakeCranedService restarted_service;
  auto restarted_server = StartServer(&restarted_service);
  ASSERT_NE(restarted_server, nullptr);

  client.reset();

  EXPECT_TRUE(restarted_service.WaitForRequests(1, 5s));
  const auto requests = restarted_service.Requests();
  ASSERT_EQ(requests.size(), 1U);
  EXPECT_EQ(requests[0].job_id(), 4242U);
  EXPECT_EQ(requests[0].step_id(), 0U);
  EXPECT_EQ(requests[0].new_status(), StepStatus::Completing);
  EXPECT_TRUE(requests[0].has_final_status());
  EXPECT_EQ(requests[0].final_status(), StepStatus::Completed);
  EXPECT_EQ(requests[0].exit_code(), 0U);
  EXPECT_EQ(requests[0].reason(), "finished");

  restarted_server->Shutdown();
  restarted_server->Wait();
}

TEST_F(CranedClientTest,
       RetriesUnavailableStatusChangeBeforeExitingOnShutdown) {
  FakeCranedService service(/*fail_first_n=*/2);
  auto server = StartServer(&service);
  ASSERT_NE(server, nullptr);

  auto client = std::make_unique<CranedClient>();
  client->InitChannelAndStub(endpoint_);
  client->StepStatusChangeAsync(StepStatus::Completing, 7, std::string("oom"),
                                StepStatus::OutOfMemory);
  client->Shutdown();
  client.reset();

  EXPECT_EQ(service.Attempts(), 3);
  const auto requests = service.Requests();
  ASSERT_EQ(requests.size(), 1U);
  EXPECT_EQ(requests[0].new_status(), StepStatus::Completing);
  EXPECT_TRUE(requests[0].has_final_status());
  EXPECT_EQ(requests[0].final_status(), StepStatus::OutOfMemory);
  EXPECT_EQ(requests[0].exit_code(), 7U);
  EXPECT_EQ(requests[0].reason(), "oom");

  server->Shutdown();
  server->Wait();
}

TEST_F(CranedClientTest, ExitsPromptlyOnShutdownWhenDisconnectedAndQueueEmpty) {
  auto client = std::make_unique<CranedClient>();
  client->InitChannelAndStub(endpoint_);

  std::this_thread::sleep_for(3500ms);

  const auto start = std::chrono::steady_clock::now();
  client->Shutdown();
  client.reset();
  const auto elapsed = std::chrono::steady_clock::now() - start;

  EXPECT_LT(elapsed, 2s);
}

}  // namespace
}  // namespace Craned::Supervisor
