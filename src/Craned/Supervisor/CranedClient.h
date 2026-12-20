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

#include "SupervisorPublicDefs.h"
// Precompiled header comes first.

#include "protos/Crane.grpc.pb.h"
#include "protos/Crane.pb.h"

namespace Craned::Supervisor {
class CranedClient {
 public:
  ~CranedClient();
  void Shutdown();
  void InitChannelAndStub(const std::string& endpoint);
  CraneErrCode PrepareStepTermination();
  void StepStatusChangeAsync(
      crane::grpc::JobStatus new_status, uint32_t exit_code,
      std::optional<std::string> reason,
      std::optional<crane::grpc::JobStatus> final_status = std::nullopt,
      bool mpi_failure = false,
      std::optional<int64_t> monotonic_elapsed_ms = std::nullopt);

 private:
  void AsyncSendThread_();
  struct StepStatusChangeQueueElem {
    crane::grpc::JobStatus new_status{};
    uint32_t exit_code{};
    std::optional<std::string> reason;
    std::optional<crane::grpc::JobStatus> final_status;
    bool mpi_failure{false};
    std::optional<int64_t> monotonic_elapsed_ms{std::nullopt};
    google::protobuf::Timestamp timestamp{};
    std::chrono::steady_clock::time_point enqueue_steady_time{};
    int64_t enqueue_ts_ms{};
    int64_t queue_len_at_enqueue{};
  };
  absl::Mutex m_mutex_;
  absl::CondVar m_cv_;
  std::list<StepStatusChangeQueueElem> m_task_status_change_queue_
      ABSL_GUARDED_BY(m_mutex_);

  std::thread m_async_send_thread_;
  bool m_thread_stop_ ABSL_GUARDED_BY(m_mutex_){false};
  int m_finished_tasks_{0};
  std::shared_ptr<grpc::Channel> m_channel_;
  std::shared_ptr<crane::grpc::Craned::Stub> m_stub_;
};

}  // namespace Craned::Supervisor

inline std::unique_ptr<Craned::Supervisor::CranedClient> g_craned_client;
