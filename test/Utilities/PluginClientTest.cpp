// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <absl/cleanup/cleanup.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "crane/PluginClient.h"

namespace plugin {
namespace {

class RecordingPluginDService final
    : public crane::grpc::plugin::CranePluginD::Service {
 public:
  grpc::Status StartHook(
      grpc::ServerContext* /*context*/,
      const crane::grpc::plugin::StartHookRequest* request,
      crane::grpc::plugin::StartHookReply* /*reply*/) override {
    if (request->job_info_list_size() == 0) {
      return grpc::Status::OK;
    }
    const auto job_id = request->job_info_list(0).job_id();
    const bool fail_once = !failed_first_start_.exchange(true);
    {
      std::lock_guard lock(mu_);
      events_.push_back(fail_once ? "start_fail:" + std::to_string(job_id)
                                  : "start_ok:" + std::to_string(job_id));
      if (fail_once) {
        first_start_entered_ = true;
      }
    }
    cv_.notify_all();
    if (fail_once) {
      std::unique_lock lock(mu_);
      const bool released = cv_.wait_for(lock, std::chrono::seconds(5), [this] {
        return allow_first_start_return_;
      });
      first_start_barrier_released_.store(released);
      return grpc::Status(grpc::UNAVAILABLE, "transient unavailable");
    }
    return grpc::Status::OK;
  }

  grpc::Status EndHook(grpc::ServerContext* /*context*/,
                       const crane::grpc::plugin::EndHookRequest* request,
                       crane::grpc::plugin::EndHookReply* /*reply*/) override {
    if (request->job_info_list_size() == 0) {
      return grpc::Status::OK;
    }
    const auto job_id = request->job_info_list(0).job_id();
    {
      std::lock_guard lock(mu_);
      events_.push_back("end_ok:" + std::to_string(job_id));
    }
    cv_.notify_all();
    return grpc::Status::OK;
  }

  bool WaitForFirstStartEntered(std::chrono::seconds timeout) {
    std::unique_lock lock(mu_);
    return cv_.wait_for(lock, timeout, [this] { return first_start_entered_; });
  }

  void ReleaseFirstStartReturn() {
    {
      std::lock_guard lock(mu_);
      allow_first_start_return_ = true;
    }
    cv_.notify_all();
  }

  bool FirstStartBarrierReleased() const {
    return first_start_barrier_released_.load();
  }

  bool WaitForEventCount(size_t count, std::chrono::seconds timeout) {
    std::unique_lock lock(mu_);
    return cv_.wait_for(lock, timeout,
                        [this, count] { return events_.size() >= count; });
  }

  std::vector<std::string> Events() const {
    std::lock_guard lock(mu_);
    return events_;
  }

 private:
  std::atomic<bool> failed_first_start_{false};
  std::atomic<bool> first_start_barrier_released_{false};
  bool first_start_entered_{false};
  bool allow_first_start_return_{false};
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::vector<std::string> events_;
};

TEST(PluginClientTest,
     RetriesUnavailableStartHookBeforeCrossThreadEnqueuedHooks) {
  char dir_template[] = "/tmp/crane-plugin-client-test-XXXXXX";
  ASSERT_NE(::mkdtemp(dir_template), nullptr);
  const std::filesystem::path tmp_dir(dir_template);
  const std::string sock_path = (tmp_dir / "plugind.sock").string();
  const std::string endpoint = "unix:" + sock_path;

  const char* prev_env = std::getenv("CRANE_TRACE_HOOK_MAX_REQUEST_BYTES");
  const bool had_prev_env = prev_env != nullptr;
  const std::string saved_env = had_prev_env ? prev_env : "";

  RecordingPluginDService service;
  std::unique_ptr<grpc::Server> server;
  PluginClient client;

  absl::Cleanup cleanup = [&] {
    service.ReleaseFirstStartReturn();
    client.Shutdown();
    if (server) {
      server->Shutdown();
      server->Wait();
    }
    std::filesystem::remove_all(tmp_dir);
    if (had_prev_env) {
      setenv("CRANE_TRACE_HOOK_MAX_REQUEST_BYTES", saved_env.c_str(), 1);
    } else {
      unsetenv("CRANE_TRACE_HOOK_MAX_REQUEST_BYTES");
    }
  };

  grpc::ServerBuilder builder;
  builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);

  client.InitChannelAndStub(endpoint);

  crane::grpc::JobInfo job77;
  job77.set_job_id(77);
  job77.set_requeue_count(0);

  crane::grpc::JobInfo job78;
  job78.set_job_id(78);
  job78.set_requeue_count(0);

  client.StartHookAsync({job77});
  ASSERT_TRUE(service.WaitForFirstStartEntered(std::chrono::seconds(5)));

  // Keep all 3 producer threads alive simultaneously so OS/glibc cannot reuse
  // pthread/TLS slots across producers, while ordering their enqueues via
  // stage latches while StartHook(77) is blocked on the server barrier.
  std::mutex stage_mu;
  std::condition_variable stage_cv;
  int stage = 0;

  auto wait_stage = [&](int target) {
    std::unique_lock lock(stage_mu);
    stage_cv.wait(lock, [&] { return stage >= target; });
  };
  auto advance_stage = [&](int next) {
    {
      std::lock_guard lock(stage_mu);
      stage = next;
    }
    stage_cv.notify_all();
  };

  std::thread t1([&] {
    client.EndHookAsync({job77});
    advance_stage(1);
    wait_stage(3);
  });
  std::thread t2([&] {
    wait_stage(1);
    client.StartHookAsync({job78});
    advance_stage(2);
    wait_stage(3);
  });
  std::thread t3([&] {
    wait_stage(2);
    client.EndHookAsync({job78});
    advance_stage(3);
  });

  EXPECT_NE(t1.get_id(), t2.get_id());
  EXPECT_NE(t2.get_id(), t3.get_id());
  EXPECT_NE(t1.get_id(), t3.get_id());

  t1.join();
  t2.join();
  t3.join();

  service.ReleaseFirstStartReturn();
  ASSERT_TRUE(service.WaitForEventCount(5, std::chrono::seconds(5)));
  EXPECT_TRUE(service.FirstStartBarrierReleased());

  const std::vector<std::string> expected{
      "start_fail:77", "start_ok:77", "end_ok:77", "start_ok:78", "end_ok:78"};
  EXPECT_EQ(service.Events(), expected);
}

}  // namespace
}  // namespace plugin
