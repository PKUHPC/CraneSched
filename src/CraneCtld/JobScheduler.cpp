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

#include "JobScheduler.h"

#include <absl/cleanup/cleanup.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_join.h>
#include <absl/time/internal/cctz/src/time_zone_if.h>
#include <google/protobuf/util/time_util.h>

#include <algorithm>
#include <iterator>
#include <limits>
#include <map>
#include <numeric>

#include "Account/AccountManager.h"
#include "Accounting/AccountMetaContainer.h"
#include "Accounting/LicenseManager.h"
#include "CtldPublicDefs.h"
#include "Database/EmbeddedDbClient.h"
#include "Lua/LuaJobHandler.h"
#include "Node/CranedMetaContainer.h"
#include "RpcService/CranedKeeper.h"
#include "RpcService/CtldGrpcServer.h"
#include "crane/OS.h"
#include "crane/PluginClient.h"
#include "crane/PrologEpilogExecutor.h"
#include "crane/Tracing.h"
#include "protos/Crane.pb.h"
#include "protos/PublicDefs.pb.h"

namespace Ctld {
using namespace std::chrono_literals;

namespace {

// Validate before ResourceView multiplication, whose arithmetic is unchecked.
// Admission policies must not invalidate recovered requests or new steps'
// inherited parent requests accepted by older controllers.
CraneExpectedRich<void> ValidateGresRequest_(GresMap& gres, uint32_t node_count,
                                             bool allow_legacy_request) {
  constexpr auto max_count = std::numeric_limits<uint64_t>::max();
  for (const auto& [name, count] : gres) {
    if (!allow_legacy_request && name == "shard" &&
        (count.total != 0 ||
         std::ranges::any_of(count.specified, [](const auto& entry) {
           return entry.second != 0;
         }))) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_RESOURCE,
                        "GRES 'shard' execution is not supported"));
    }
    uint64_t typed_total = 0;
    for (const auto& [type, value] : count.specified) {
      if (value > max_count - typed_total) {
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_INVALID_RESOURCE,
            "GRES '{}' specified type counts overflow uint64", name));
      }
      typed_total += value;
    }
    if (!allow_legacy_request && typed_total > count.total) {
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_RESOURCE,
          "GRES '{}' total is smaller than its specified type counts", name));
    }
    // Legacy requests can have more specified devices than total. Preserve
    // both counts, but still protect their aggregation across nodes.
    if (node_count != 0 &&
        std::max(count.total, typed_total) > max_count / node_count) {
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_RESOURCE,
          "GRES '{}' per-node count multiplied by {} nodes overflows uint64",
          name, node_count));
    }
  }
  // Older controllers persisted zeros even though scheduling ignored them.
  // Drop only zero requirements; legacy total=0 with positive types must retain
  // its specified devices rather than acquire a new meaning during recovery.
  for (auto& [name, count] : gres)
    std::erase_if(count.specified,
                  [](const auto& entry) { return entry.second == 0; });
  std::erase_if(gres, [](const auto& entry) {
    return entry.second.total == 0 && entry.second.specified.empty();
  });
  return {};
}

// Only canonicalize newly admitted wire requests. Keep historical records
// unchanged, but prevent rollback from restoring fresh zero requirements for
// nonexistent devices that the scheduling view has already removed.
void CanonicalizeGresRequest_(crane::grpc::GresMap* wire) {
  auto* names = wire->mutable_name_gres_map();
  for (auto name = names->begin(); name != names->end();) {
    auto* types = name->second.mutable_specified();
    for (auto type = types->begin(); type != types->end();) {
      if (type->second == 0)
        type = types->erase(type);
      else
        ++type;
    }
    // Inherited legacy requests can have total=0 with positive typed counts.
    if (name->second.total() == 0 && types->empty())
      name = names->erase(name);
    else
      ++name;
  }
}

bool ViolatesContainerStepTaskLimit_(const StepInCtld& step) {
  return step.StepToCtld().ntasks_per_node() > 1 ||
         step.ntasks_per_node_min > 1 || step.ntasks_per_node_max > 1 ||
         step.ntasks > step.node_num;
}

std::expected<void, std::string> CheckCpusPerTask(const auto& request) {
  // Check the original request. Both 0.019 and 0.02 round to 5/256 CPU.
  constexpr double kMinCpusPerTask = 0.02;
  if (request.has_cpus_per_task() &&
      (!std::isfinite(request.cpus_per_task()) ||
       request.cpus_per_task() < kMinCpusPerTask)) {
    return std::unexpected(
        fmt::format("Invalid --cpus-per-task: must be finite and at least {}",
                    kMinCpusPerTask));
  }
  return {};
}

std::expected<void, std::string> CheckMpiProtocol(std::string_view protocol) {
  if (!protocol.empty() && protocol != kMpiTypePmix && protocol != kMpiTypePmi2)
    return std::unexpected("Unsupported MPI protocol.");
#ifndef HAVE_PMI2
  if (protocol == kMpiTypePmi2)
    return std::unexpected("PMI-2 support is not compiled in.");
#endif
#ifndef HAVE_PMIX
  if (protocol == kMpiTypePmix)
    return std::unexpected("PMIx support is not compiled in.");
#endif
  return {};
}

std::vector<std::string> FindNodesNotInPartition_(
    const std::unordered_set<std::string>& requested_nodes,
    const PartitionId& partition_id) {
  if (requested_nodes.empty()) return {};

  std::vector<std::string> invalid_nodes;
  invalid_nodes.reserve(requested_nodes.size());
  {
    auto partition = g_meta_container->GetPartitionMetasPtr(partition_id);
    for (const auto& node : requested_nodes) {
      if (!partition->craned_ids.contains(node))
        invalid_nodes.emplace_back(node);
    }
  }

  std::sort(invalid_nodes.begin(), invalid_nodes.end());
  return invalid_nodes;
}

std::vector<std::string> FindUnknownNodes_(
    const std::unordered_set<std::string>& requested_nodes) {
  std::vector<std::string> invalid_nodes;
  invalid_nodes.reserve(requested_nodes.size());
  for (const auto& node : requested_nodes) {
    if (!g_meta_container->CheckCranedAllowed(node))
      invalid_nodes.emplace_back(node);
  }

  std::sort(invalid_nodes.begin(), invalid_nodes.end());
  return invalid_nodes;
}

constexpr size_t kMaxExecutionGroups = 256;

CraneErrCode PrecheckJobControlTargetNodes_(
    job_id_t job_id, const std::vector<CranedId>& target_nodes,
    std::string_view action_gerund, std::string_view action_noun,
    bool require_freezer_support) {
  if (target_nodes.empty()) {
    CRANE_WARN("Job #{} has no target craned when {}", job_id, action_gerund);
    return CraneErrCode::ERR_INVALID_PARAM;
  }
  for (const auto& craned_id : target_nodes) {
    if (!g_meta_container->CheckCranedOnline(craned_id)) {
      CRANE_WARN("Job #{} {} skipped because craned {} is offline.", job_id,
                 action_noun, craned_id);
      return CraneErrCode::ERR_RPC_FAILURE;
    }
    auto stub = g_craned_keeper->GetCranedStub(craned_id);
    if (!stub || stub->Invalid()) {
      CRANE_WARN("Job #{} {} skipped because stub for {} is invalid.", job_id,
                 action_noun, craned_id);
      return CraneErrCode::ERR_RPC_FAILURE;
    }
    if (require_freezer_support) {
      auto node_meta = g_meta_container->GetCranedMetaPtr(craned_id);
      if (node_meta &&
          node_meta->remote_meta.cgroup_freezer_supported.has_value() &&
          !*node_meta->remote_meta.cgroup_freezer_supported) {
        CRANE_WARN(
            "Job #{} suspend rejected because craned {} does not support "
            "cgroup freezer.",
            job_id, craned_id);
        return CraneErrCode::ERR_CGROUP;
      }
    }
  }
  return CraneErrCode::SUCCESS;
}

CraneErrCode BroadcastJobControlToNodes_(
    job_id_t job_id, const std::vector<CranedId>& target_nodes,
    std::string_view rpc_name, std::string_view action_verb,
    absl::FunctionRef<CraneErrCode(CranedStub&)> rpc_fn) {
  absl::Mutex err_mtx;
  CraneErrCode first_node_err = CraneErrCode::SUCCESS;
  absl::BlockingCounter blocking_counter(static_cast<int>(target_nodes.size()));
  for (const auto& craned_id : target_nodes) {
    g_thread_pool->detach_task([&, craned_id]() {
      auto stub = g_craned_keeper->GetCranedStub(craned_id);
      if (!stub || stub->Invalid()) {
        CRANE_WARN("{} stub for {} unavailable for job #{}", rpc_name,
                   craned_id, job_id);
        {
          absl::MutexLock lk(&err_mtx);
          if (first_node_err == CraneErrCode::SUCCESS) {
            first_node_err = CraneErrCode::ERR_RPC_FAILURE;
          }
        }
        blocking_counter.DecrementCount();
        return;
      }

      const CraneErrCode err = rpc_fn(*stub);
      if (err != CraneErrCode::SUCCESS) {
        CRANE_WARN("Failed to {} job #{} on craned {}: {}", action_verb, job_id,
                   craned_id, CraneErrStr(err));
        absl::MutexLock lk(&err_mtx);
        if (first_node_err == CraneErrCode::SUCCESS) {
          first_node_err = err;
        }
      }
      blocking_counter.DecrementCount();
    });
  }
  blocking_counter.Wait();
  return first_node_err;
}

absl::Duration SuspendedDurationForTimeConstraintChange_(const JobInCtld& job) {
  absl::Duration legacy_inferred =
      job.EndTime() - (job.StartTime() + job.time_limit);
  if (legacy_inferred < absl::ZeroDuration())
    legacy_inferred = absl::ZeroDuration();
  return std::max(job.AccumulatedSuspendedDuration(), legacy_inferred);
}

absl::Time EffectiveJobEndTimeAfterTimeConstraintChange_(
    const JobInCtld& job, absl::Duration time_limit, absl::Time deadline_time) {
  absl::Time end_time = job.StartTime() + time_limit +
                        SuspendedDurationForTimeConstraintChange_(job);
  if (deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec))
    end_time = std::min(end_time, deadline_time);

  return end_time;
}

bool IsPendingJobDeadlineExpired(const JobInCtld& job, absl::Time now) {
  return job.deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec) &&
         job.deadline_time <= now;
}

void SnapshotPreemptionRules(SchedulerAlgo::QosPreemptMap& rules) {
  if (rules.empty()) return;
  auto qos = g_account_manager->GetAllQosInfo();
  if (!qos) return;
  for (auto& [name, targets] : rules) {
    auto it = qos->find(name);
    if (it == qos->end() || !it->second || it->second->deleted) continue;
    const auto& preempt = it->second->preempt;
    targets.assign(preempt.begin(), preempt.end());
  }
}

using Resolution = ArrayManager::JobIdSelectorResolution;
using Resolved = Resolution::Resolved;
using Unresolved = ArrayManager::UnresolvedSelector;

// Empty `steps` is the "all steps" sentinel: once a key has been inserted
// with an empty set, later non-empty inputs must not narrow it.
void MergeJobSteps(
    std::unordered_map<job_id_t, std::unordered_set<step_id_t>>& job_steps,
    job_id_t job_id, const std::unordered_set<step_id_t>& steps) {
  auto [it, inserted] = job_steps.try_emplace(job_id);
  if (steps.empty()) {
    it->second.clear();
  } else if (inserted || !it->second.empty()) {
    it->second.insert(steps.begin(), steps.end());
  }
}

}  // namespace

uint32_t JobScheduler::QosSubmitReserveCount_(const JobInCtld& job) {
  if (job.IsArrayChild()) return 0;
  if (!job.IsArrayParent()) return 1;
  return ArrayUtil::EffectiveRunLimit(job.JobToCtld().array_spec());
}

JobScheduler::JobScheduler() {
  if (g_config.PriorityConfig.Type == Config::Priority::Basic) {
    CRANE_INFO("basic priority sorter is selected.");
    m_priority_sorter_ = std::make_unique<BasicPriority>();
  } else if (g_config.PriorityConfig.Type == Config::Priority::MultiFactor) {
    CRANE_INFO("multifactorial priority sorter is selected.");
    m_priority_sorter_ = std::make_unique<MultiFactorPriority>();
  }

  m_node_selection_algo_ =
      std::make_unique<SchedulerAlgo>(m_priority_sorter_.get());
  {
    std::size_t rpc_pool_size =
        g_config.CtldConf.SchedulerRpcThreadPoolSize > 0
            ? g_config.CtldConf.SchedulerRpcThreadPoolSize
            : std::max(g_config.Nodes.size() / kNodePerRpcWorker,
                       kMinRpcWorkerNum);
    CRANE_INFO("Scheduler RPC thread pool size: {}", rpc_pool_size);
    m_rpc_worker_pool_ = std::make_unique<BS::thread_pool>(
        rpc_pool_size, [] { util::SetCurrentThreadName("SchedRpcWorker"); });
  }

  m_array_manager_ = std::make_unique<ArrayManager>();
  m_ctld_hook_executor_ = std::make_unique<util::os::PrologEpilogExecutor>();
}

JobScheduler::~JobScheduler() {
  Shutdown();
  // Callbacks drained after Shutdown may enqueue termination RPCs.
  m_rpc_worker_pool_->wait();
  m_rpc_worker_pool_.reset();
  m_ctld_hook_executor_.reset();
}

void JobScheduler::Shutdown() {
  if (m_thread_stop_.exchange(true)) return;
  if (m_ctld_hook_executor_) m_ctld_hook_executor_->Shutdown();
  if (m_schedule_thread_.joinable()) m_schedule_thread_.join();
  if (m_step_schedule_thread_.joinable()) m_step_schedule_thread_.join();
  if (m_job_release_thread_.joinable()) m_job_release_thread_.join();
  if (m_job_cancel_thread_.joinable()) m_job_cancel_thread_.join();
  if (m_job_submit_thread_.joinable()) m_job_submit_thread_.join();
  if (m_step_submit_thread_.joinable()) m_step_submit_thread_.join();
  if (m_job_status_change_thread_.joinable())
    m_job_status_change_thread_.join();
  if (m_resv_clean_thread_.joinable()) m_resv_clean_thread_.join();
  if (m_job_deadline_timer_thread_.joinable())
    m_job_deadline_timer_thread_.join();
  m_rpc_worker_pool_->wait();
}

bool JobScheduler::Init() {
  using crane::grpc::JobInEmbeddedDb;

  bool ok;
  CraneErrCode err;

  uvw_deadline_loop = uvw::loop::create();
  using DeadlineTimerQueueElem = std::pair<job_id_t, int64_t>;
  std::vector<DeadlineTimerQueueElem> deadline_timer_vec;
  absl::Time infiniteFuture = absl::FromUnixSeconds(kJobMaxTimeStampSec);

  EmbeddedDbClient::DbSnapshot snapshot;
  ok = g_embedded_db_client->RetrieveLastSnapshot(&snapshot);
  if (!ok) {
    CRANE_ERROR("Failed to retrieve embedded DB snapshot!");
    return false;
  }

  EmbeddedDbClient::StepDbSnapshot step_snapshot;
  ok = g_embedded_db_client->RetrieveStepInfo(&step_snapshot);
  if (!ok) {
    CRANE_ERROR("Failed to retrieve embedded DB step snapshot!");
    return false;
  }

  std::unordered_map<ResvId, crane::grpc::CreateReservationRequest>
      resv_req_map;
  if (!g_embedded_db_client->RetrieveReservationInfo(&resv_req_map)) {
    CRANE_ERROR("Failed to retrieve reservation info from embedded DB.");
    return false;
  }
  for (const auto* queue : {&snapshot.pending_queue, &snapshot.running_queue,
                            &snapshot.final_queue}) {
    for (const auto& [_, job] : *queue) {
      m_reservation_creation_order_ =
          std::max(m_reservation_creation_order_.load(),
                   job.runtime_attr().reservation_creation_order());
    }
  }
  std::vector<ResvId> reservation_order;
  std::set<std::pair<ResvId, uint64_t>> failed_reservations;
  for (const auto& [id, request] : resv_req_map) {
    reservation_order.push_back(id);
    m_reservation_creation_order_ = std::max(
        m_reservation_creation_order_.load(), request.creation_order());
  }
  std::ranges::sort(reservation_order);
  for (const auto& id : reservation_order) {
    auto& request = resv_req_map.at(id);
    bool changed = false;
    if (request.creation_order() == 0) {
      request.set_creation_order(++m_reservation_creation_order_);
      changed = true;
    }
    if (!g_meta_container->RestoreReservation(request)) {
      CRANE_ERROR("Failed to restore reservation {}; continuing recovery", id);
      failed_reservations.emplace(id, request.creation_order());
      resv_req_map.erase(id);
      continue;
    }
    {
      auto reservation = g_meta_container->GetResvMetaPtr(id);
      const auto nodes = util::HostNameListToStr(reservation->craned_ids);
      if (request.craned_regex() != nodes ||
          request.node_num() != reservation->craned_ids.size()) {
        request.set_craned_regex(nodes);
        request.set_node_num(reservation->craned_ids.size());
        changed = true;
      }
    }
    if (changed) {
      if (!g_embedded_db_client->UpdateReservationInfo(0, id, request)) {
        CRANE_ERROR("Failed to persist restored reservation {}", id);
        return false;
      }
    }
  }

  auto& running_queue = snapshot.running_queue;
  std::unordered_map<job_id_t, std::unique_ptr<JobInCtld>>
      recovered_running_jobs;
  std::unordered_map<job_id_t, std::vector<job_id_t>>
      recovered_array_child_ids_by_parent;
  struct RecoveredTerminalArrayChild {
    job_id_t parent_id{0};
    array_task_id_t task_id{0};
    job_id_t child_id{0};
    absl::Time start_time{absl::UnixEpoch()};
  };
  struct RecoveredRequeuedArrayChild {
    job_id_t parent_id{0};
    array_task_id_t task_id{0};
    std::unique_ptr<JobInCtld> job;
  };
  std::vector<RecoveredTerminalArrayChild>
      recovered_terminal_array_children_to_track;
  std::vector<RecoveredRequeuedArrayChild>
      recovered_requeued_pending_array_children;
  std::unordered_map<job_id_t, job_db_id_t> deferred_ended_job_db_ids_to_purge;
  std::vector<job_id_t> failed_recovered_running_job_ids;
  auto fail_recovered_running_job = [this, &recovered_running_jobs](
                                        job_id_t job_id, const char* reason) {
    auto job_it = recovered_running_jobs.find(job_id);
    if (job_it == recovered_running_jobs.end()) return true;
    JobInCtld* job = job_it->second.get();
    job->SetStatus(crane::grpc::Failed);
    job->SetEndTime(absl::Now());
    if (job->IsArrayChild() && job->ArrayJobId().has_value()) {
      if (auto track = m_array_manager_->TrackRecoveredTerminalChild(job);
          !track.has_value()) {
        CRANE_ERROR(
            "Failed to track recovered terminal array child #{} for parent "
            "#{}: {}.",
            job_id, job->ArrayJobId().value(), CraneErrStr(track.error()));
        if (track.error() == CraneErrCode::ERR_DB_INSERT_FAILED) {
          return false;
        }
      }
    }
    if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job->JobDbId(),
                                                      job->RuntimeAttr())) {
      CRANE_ERROR(
          "UpdateRuntimeAttrOfJob failed for recovered running job #{} "
          "when marking as FAILED: {}.",
          job_id, reason);
    }
    if (!g_db_client->InsertJob(job)) {
      CRANE_ERROR("InsertJob failed for recovered running job #{} fallback.",
                  job_id);
    }
    if (!g_embedded_db_client->PurgeEndedJobs(
            {{job->JobId(), job->JobDbId()}})) {
      CRANE_ERROR(
          "PurgeEndedJobs failed for recovered running job #{} fallback.",
          job_id);
    }
    recovered_running_jobs.erase(job_it);
    return true;
  };
  if (!running_queue.empty()) {
    CRANE_INFO("{} running job(s) recovered.", running_queue.size());

    for (auto&& [job_db_id, job_in_embedded_db] : running_queue) {
      auto job = std::make_unique<JobInCtld>();
      job->SetFieldsByJobToCtld(job_in_embedded_db.job_to_ctld());
      // Must be called after SetFieldsByJobToCtld!
      job->SetFieldsByRuntimeAttrOfJob(job_in_embedded_db.runtime_attr());
      job_id_t job_id = job->JobId();

      // Job and step checkpoints use separate stores. Apply durable outcomes
      // before deciding whether this allocation still needs running resources.
      auto steps = step_snapshot.steps.find(job_id);
      if (steps != step_snapshot.steps.end() &&
          job->RecoverTerminalStepOutcomes(steps->second)) {
        if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job_db_id,
                                                          job->RuntimeAttr())) {
          CRANE_ERROR("Failed to recover terminal step outcomes for job #{}",
                      job_id);
          return false;
        }
        if (IsFinishedStepStatus(job->Status())) {
          *job_in_embedded_db.mutable_runtime_attr() = job->RuntimeAttr();
          snapshot.final_queue.emplace(job_db_id,
                                       std::move(job_in_embedded_db));
          continue;
        }
      }

      CRANE_TRACE("Restore job #{} from embedded running queue.", job->JobId());
      bool recovery_failed = false;
      for (const auto& node : job->CranedIds()) {
        if (g_meta_container->CheckCranedAllowed(node)) continue;
        CRANE_ERROR(
            "Cannot restore running job #{}: allocated node {} is missing",
            job_id, node);
        job->SetExitCode(ExitCode::EC_CRANED_DOWN);
        recovery_failed = true;
      }
      if (recovery_failed) {
        job->SetRequeueRequested(false);
        failed_recovered_running_job_ids.push_back(job_id);
        recovered_running_jobs.emplace(job_id, std::move(job));
        continue;
      }
      auto result = AcquireJobAttributes(job.get(), true);
      if (!result || job->type == crane::grpc::Interactive) {
        job->SetStatus(crane::grpc::Failed);
        if (result) {
          job->SetExitCode(ExitCode::EC_CRANED_DOWN);
        }
        auto now = absl::Now();
        auto max_end_time = job->EndTime();
        auto end_time = std::min(now, max_end_time);
        job->SetEndTime(end_time);
        const bool should_requeue = job->ShouldRequeue();
        if (!result && !should_requeue) job->SetRequeueRequested(false);
        if (should_requeue && job->IsArrayChild()) {
          job->SetRequeueRequested(true);
        }
        ok = g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job_db_id,
                                                          job->RuntimeAttr());
        if (!ok) {
          CRANE_ERROR(
              "UpdateRuntimeAttrOfJob failed for job #{} when "
              "mark the job as FAILED.",
              job_id);
          return false;
        }

        if (should_requeue && job->IsArrayChild()) {
          // Defer array-child requeue until pending_queue recovery has
          // registered array parents, so parent start evidence is persisted
          // before ResetForRequeue overwrites or purges this child record.
          *job_in_embedded_db.mutable_runtime_attr() = job->RuntimeAttr();
          snapshot.final_queue.emplace(job_db_id,
                                       std::move(job_in_embedded_db));
          continue;
        }

        if (should_requeue) {
          g_db_client->InsertJob(job.get());
          bool requeue_ok = g_embedded_db_client->ResetJobStepIdCounter(job_id);
          if (requeue_ok) {
            job->ResetForRequeue();
            if (job->RequeueCount() >= g_config.CtldConf.MaxRequeueCount) {
              job->SetHeld(true);
            }
            requeue_ok = g_embedded_db_client->UpdateRuntimeAttrOfJob(
                0, job_db_id, job->RuntimeAttr());
          }
          if (requeue_ok) {
            if (job->deadline_time != infiniteFuture)
              deadline_timer_vec.emplace_back(
                  job_id, absl::ToUnixSeconds(job->deadline_time));
            RequeueRecoveredJobIntoPendingQueueLock_(std::move(job));
          } else {
            CRANE_ERROR("[Job #{}] Requeue DB ops failed, dropping.", job_id);
            g_embedded_db_client->PurgeEndedJobs({{job_id, job_db_id}});
          }
          continue;
        }

        if (!result) {
          *job_in_embedded_db.mutable_runtime_attr() = job->RuntimeAttr();
          snapshot.final_queue.emplace(job_db_id,
                                       std::move(job_in_embedded_db));
          CRANE_INFO(
              "Failed to acquire job attributes for restored running job "
              "#{}. "
              "Error Code: {}. "
              "Mark it as FAILED and move it to the ended queue.",
              job_id, CraneErrStr(result.error().code()));
        } else {
          CRANE_INFO("Mark running interactive job {} as FAILED.", job_id);

          ok = g_db_client->InsertJob(job.get());
          if (!ok) {
            CRANE_ERROR(
                "InsertJob failed for job #{} "
                "when recovering running queue.",
                job->JobId());
          }

          ok =
              g_embedded_db_client->PurgeEndedJobs({{job->JobId(), job_db_id}});
          if (!ok) {
            CRANE_ERROR(
                "PurgeEndedJobs failed for job #{} when recovering "
                "running queue.",
                job->JobId());
          }
        }

        // Move this problematic job into ended queue and
        // process next job.
        continue;
      }
      if (job->IsArrayChild()) {
        recovered_array_child_ids_by_parent[job->ArrayJobId().value()]
            .push_back(job_id);
      }
      recovered_running_jobs.emplace(job_id, std::move(job));
    }
  }
  //  Process the pending jobs in the embedded pending queue.
  auto& pending_queue = snapshot.pending_queue;
  const uint64_t recovery_time_sec =
      static_cast<uint64_t>(absl::ToUnixSeconds(absl::Now()));
  if (!pending_queue.empty()) {
    CRANE_INFO("{} pending job(s) recovered.", pending_queue.size());

    for (auto&& [job_db_id, job_in_embedded_db] : pending_queue) {
      auto job = std::make_unique<JobInCtld>();
      job->SetFieldsByJobToCtld(job_in_embedded_db.job_to_ctld());
      // Must be called after SetFieldsByJobToCtld!
      job->SetFieldsByRuntimeAttrOfJob(job_in_embedded_db.runtime_attr());

      job_id_t job_id = job->JobId();

      CRANE_TRACE("Restore job #{} from embedded pending queue.", job->JobId());

      bool mark_job_as_failed = false;

      if (failed_reservations.contains(
              {job->reservation, job->ReservationCreationOrder()})) {
        CRANE_ERROR(
            "Cannot restore pending job #{}: reservation {} failed recovery",
            job_id, job->reservation);
        job->SetExitCode(ExitCode::EC_EXEC_ERR);
        job->SetRequeueRequested(false);
        mark_job_as_failed = true;
      }

      if (job->type == crane::grpc::Interactive) {
        CRANE_INFO("Mark interactive job #{} as FAILED", job_id);
        mark_job_as_failed = true;
      }

      if (!mark_job_as_failed && !AcquireJobAttributes(job.get(), true)) {
        CRANE_ERROR("AcquireJobAttributes failed for job #{}", job_id);
        mark_job_as_failed = true;
      }

      if (!mark_job_as_failed && !CheckJobValidity(job.get(), true)) {
        CRANE_ERROR("CheckJobValidity failed for job #{}", job_id);
        mark_job_as_failed = true;
      }

      bool defer_purge_for_array_tracking = false;
      const bool is_legitimate_requeued_array_child =
          job->IsArrayChild() && job->RequeueCount() > 0 &&
          job->ArrayJobId().has_value() && job->ArrayTaskId().has_value();
      if (job->IsArrayChild() && !is_legitimate_requeued_array_child) {
        if (!mark_job_as_failed) {
          CRANE_ERROR(
              "Recovered array child #{} from pending queue, but array "
              "children must never be pending in the direct-to-running design.",
              job_id);
        }
        mark_job_as_failed = true;
      }

      if (!mark_job_as_failed && !job->IsArrayParent()) {
        const auto& user_ptr =
            g_account_manager->GetExistedUserInfo(job->Username());
        if (!user_ptr) {
          CRANE_ERROR(
              "The current user {} is not in the user list when submitting the "
              "job",
              job->Username());
          mark_job_as_failed = true;
        } else if (!job->IsArrayChild()) {
          // Array parents own submit-slot accounting via
          // RecoverAccountingForRegisteredParents().
          g_account_meta_container->UserAddJob(job->Username());
        }
      }

      if (mark_job_as_failed && job->IsArrayChild() &&
          job->ArrayJobId().has_value() && job->ArrayTaskId().has_value()) {
        recovered_terminal_array_children_to_track.push_back(
            {.parent_id = job->ArrayJobId().value(),
             .task_id = job->ArrayTaskId().value(),
             .child_id = job_id,
             .start_time = absl::UnixEpoch()});
        defer_purge_for_array_tracking = true;
      }

      if (!mark_job_as_failed) {
        if (is_legitimate_requeued_array_child) {
          // Defer enqueueing requeued pending array children until all array
          // parents are registered and parent/task validation succeeds.
          recovered_requeued_pending_array_children.push_back(
              {.parent_id = job->ArrayJobId().value(),
               .task_id = job->ArrayTaskId().value(),
               .job = std::move(job)});
        } else {
          if (job->deadline_time != infiniteFuture) {
            deadline_timer_vec.emplace_back(
                job_id, absl::ToUnixSeconds(job->deadline_time));
          }
          RequeueRecoveredJobIntoPendingQueueLock_(std::move(job));
        }
      } else {
        // If a batch job failed to requeue the job into pending queue due to
        // insufficient resource or other reasons or the job is an interactive
        // job , Mark it as FAILED and move it to the ended queue.
        CRANE_INFO(
            "Failed to requeue job #{}. Mark it as FAILED and "
            "move it to the ended queue.",
            job_id);
        job->SetStatus(crane::grpc::Failed);
        // Set start_time before end_time so SetEndTime's ClampEnd cannot clamp
        // recovery_time_sec forward to a stale future pending estimate. Keep
        // start_time unset in EmbeddedDB for deferred pending array children so
        // replaying final_queue after an aborted Init() does not mistake the
        // synthetic archival timestamp for an actual child start.
        job->SetStartTimeByUnixSecond(
            defer_purge_for_array_tracking ? 0 : recovery_time_sec);
        job->SetEndTimeByUnixSecond(recovery_time_sec);
        ok = g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job_db_id,
                                                          job->RuntimeAttr());
        if (!ok) {
          CRANE_ERROR(
              "UpdateRuntimeAttrOfJob failed for job #{} when "
              "mark the job as FAILED.",
              job_id);
        }
        if (defer_purge_for_array_tracking) {
          job->SetStartTimeByUnixSecond(recovery_time_sec);
        }

        ok = g_db_client->InsertJob(job.get());
        if (!ok) {
          CRANE_ERROR(
              "InsertJob failed for job #{} when recovering pending "
              "queue.",
              job->JobId());
        }

        if (defer_purge_for_array_tracking) {
          deferred_ended_job_db_ids_to_purge[job->JobId()] = job->JobDbId();
        } else {
          ok = g_embedded_db_client->PurgeEndedJobs(
              {{job->JobId(), job->JobDbId()}});
          if (!ok) {
            CRANE_ERROR(
                "PurgeEndedJobs failed for job #{} when recovering "
                "pending queue.",
                job->JobId());
          }
        }
      }
    }
  }

  // Rebuild array parent metadata after all jobs have been recovered.
  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    m_array_manager_->RecoverAccountingForRegisteredParents();

    for (job_id_t job_id : failed_recovered_running_job_ids) {
      if (!fail_recovered_running_job(
              job_id, "reservation or allocated node missing")) {
        return false;
      }
    }

    std::unordered_set<job_id_t> failed_recovered_array_child_ids;
    for (const auto& [parent_id, child_ids] :
         recovered_array_child_ids_by_parent) {
      if (!m_array_manager_->IsRegisteredParent(parent_id)) {
        CRANE_ERROR(
            "Recovered array child for missing parent #{}; child recovery "
            "will fall back to failed-job handling.",
            parent_id);
        failed_recovered_array_child_ids.insert(child_ids.begin(),
                                                child_ids.end());
        continue;
      }
    }
    for (job_id_t child_id : failed_recovered_array_child_ids) {
      if (!fail_recovered_running_job(child_id, "missing array parent")) {
        return false;
      }
    }
  }

  CRANE_INFO("{} step(s) fetched from DB.",
             std::ranges::fold_left(
                 step_snapshot.steps | std::views::values |
                     std::views::transform(
                         [](const auto& step_vec) { return step_vec.size(); }),
                 0, std::plus{}));
  std::unordered_map<job_id_t, std::vector<crane::grpc::StepInEmbeddedDb>>
      invalid_steps;
  std::vector<crane::grpc::StepInEmbeddedDb> completed_steps;
  std::unordered_map<job_id_t, std::vector<step_db_id_t>>
      nonterminal_step_db_ids_by_job;
  std::vector<step_db_id_t> orphaned_recovered_step_db_ids;
  bool mark_job_invalid_db_failed = false;
  auto mark_job_invalid = [this, &recovered_running_jobs,
                           &mark_job_invalid_db_failed](JobInCtld* job) {
    job_id_t job_id = job->JobId();
    CRANE_ERROR(
        "[Job #{}] Running job without a valid daemon step, mark the job as "
        "FAILED!",
        job_id);
    job->SetStatus(crane::grpc::Failed);
    job->SetEndTime(absl::Now());
    if (job->IsArrayChild() && job->ArrayJobId().has_value() &&
        job->ArrayTaskId().has_value()) {
      {
        LockGuard pending_guard(&m_pending_job_map_mtx_);
        // Preserve an explicit confirmed start (array_child_started=true) even
        // when the recovered daemon step fails validation on restart; keep the
        // epoch for unconfirmed or stepless checkpoints.
        const absl::Time effective_start =
            job->IsArrayChildStarted() ? job->StartTime() : absl::UnixEpoch();
        if (auto track = m_array_manager_->TrackRecoveredTerminalChild(
                job->ArrayJobId().value(), job->ArrayTaskId().value(), job_id,
                effective_start);
            !track.has_value()) {
          CRANE_ERROR(
              "Failed to track invalid recovered array child #{} for parent "
              "#{}: {}.",
              job_id, job->ArrayJobId().value(), CraneErrStr(track.error()));
          if (track.error() == CraneErrCode::ERR_DB_INSERT_FAILED) {
            mark_job_invalid_db_failed = true;
            return recovered_running_jobs.end();
          }
        }
      }
    }
    auto ok = g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job->JobDbId(),
                                                           job->RuntimeAttr());
    if (!ok) {
      CRANE_ERROR(
          "[Job #{}] UpdateRuntimeAttrOfJob failed when "
          "mark the job as FAILED.",
          job_id);
    }

    ok = g_db_client->InsertJob(job);
    if (!ok) {
      CRANE_ERROR(
          "InsertJob failed for job #{} when recovering pending "
          "queue.",
          job_id);
    }

    ok = g_embedded_db_client->PurgeEndedJobs({{job->JobId(), job->JobDbId()}});
    if (!ok) {
      CRANE_ERROR(
          "PurgeEndedJobs failed for job #{} when recovering "
          "pending queue.",
          job_id);
    }
    auto it = recovered_running_jobs.find(job_id);
    return recovered_running_jobs.erase(it);
  };
  // Replay retained terminal steps before recovering the active steps.
  for (auto job_it = recovered_running_jobs.begin();
       job_it != recovered_running_jobs.end();) {
    auto& [job_id, job] = *job_it;
    auto it = step_snapshot.steps.find(job_id);
    if (it == step_snapshot.steps.end()) {
      job_it = mark_job_invalid(job.get());
      if (mark_job_invalid_db_failed) return false;
      continue;
    }
    auto& records = it->second;
    std::vector<step_db_id_t> rejected;
    const bool outcome_changed = RecoverJobSteps(*job, records, rejected);
    orphaned_recovered_step_db_ids.insert(orphaned_recovered_step_db_ids.end(),
                                          rejected.begin(), rejected.end());
    if (outcome_changed && !g_embedded_db_client->UpdateRuntimeAttrOfJob(
                               0, job->JobDbId(), job->RuntimeAttr())) {
      CRANE_ERROR("Failed to checkpoint recovered steps for job #{}", job_id);
      return false;
    }
    if (IsFinishedStepStatus(job->Status())) {
      auto record = running_queue.extract(job->JobDbId());
      *record.mapped().mutable_runtime_attr() = job->RuntimeAttr();
      snapshot.final_queue.insert(std::move(record));
      job_it = recovered_running_jobs.erase(job_it);
      continue;  // Archive the remaining terminal records below.
    }
    for (auto& step : records) {
      const auto& attr = step.runtime_attr();
      if (!IsFinishedStepStatus(attr.status())) {
        nonterminal_step_db_ids_by_job[job_id].push_back(attr.step_db_id());
      } else if (attr.requeue_count() == job->RequeueCount() &&
                 attr.step_type() == crane::grpc::DAEMON) {
        // Its live peers still need the daemon checkpoint across restarts.
        if (!g_db_client->InsertRecoveredStep(step)) return false;
        job->DaemonStep()->archive_confirmed = true;
      } else {
        completed_steps.emplace_back(std::move(step));
      }
    }

    // A common-only snapshot is incomplete and must not enter the running
    // indexes, even if other steps were recovered successfully.
    if (!HasDaemonStep(*job)) {
      auto orphaned_it = nonterminal_step_db_ids_by_job.find(job_id);
      if (orphaned_it != nonterminal_step_db_ids_by_job.end())
        orphaned_recovered_step_db_ids.insert(
            orphaned_recovered_step_db_ids.end(), orphaned_it->second.begin(),
            orphaned_it->second.end());
      job_it = mark_job_invalid(job.get());
      if (mark_job_invalid_db_failed) return false;
    } else {
      ++job_it;
    }
    step_snapshot.steps.erase(it);
  }

  for (auto& [job_id, step] : step_snapshot.steps) {
    for (auto& step_info : step) {
      if (IsFinishedStepStatus(step_info.runtime_attr().status())) {
        completed_steps.emplace_back(std::move(step_info));
        continue;
      }
      step_id_t step_id = step_info.runtime_attr().step_id();
      CRANE_ERROR("[Step #{}.{}] without a valid job, dropped.", job_id,
                  step_id);
      invalid_steps[job_id].emplace_back(std::move(step_info));
    }
  }

  if (!snapshot.final_queue.empty()) {
    CRANE_INFO("{} final job(s) might not have been put to mongodb.",
               snapshot.final_queue.size());

    for (auto& [db_id, job_in_embedded_db] : snapshot.final_queue) {
      job_id_t job_id = job_in_embedded_db.runtime_attr().job_id();
      if (job_in_embedded_db.runtime_attr().requeue_requested() &&
          job_in_embedded_db.job_to_ctld().type() != crane::grpc::Batch) {
        CRANE_WARN(
            "Ignoring requeue request for recovered non-batch job #{} "
            "(type={})",
            job_id, static_cast<int>(job_in_embedded_db.job_to_ctld().type()));
        job_in_embedded_db.mutable_runtime_attr()->set_requeue_requested(false);
        if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(
                0, db_id, job_in_embedded_db.runtime_attr())) {
          CRANE_ERROR("Failed to clear requeue request for recovered job #{}",
                      job_id);
          return false;
        }
      }
      if (job_in_embedded_db.runtime_attr().requeue_requested() &&
          failed_reservations.contains(
              {job_in_embedded_db.job_to_ctld().reservation(),
               job_in_embedded_db.runtime_attr()
                   .reservation_creation_order()})) {
        CRANE_ERROR(
            "Cannot requeue recovered job #{}: reservation {} failed recovery",
            job_id, job_in_embedded_db.job_to_ctld().reservation());
        job_in_embedded_db.mutable_runtime_attr()->set_requeue_requested(false);
        if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(
                0, db_id, job_in_embedded_db.runtime_attr())) {
          CRANE_ERROR("Failed to clear requeue request for recovered job #{}",
                      job_id);
          return false;
        }
      }
      const auto& attr = job_in_embedded_db.runtime_attr();
      if (attr.requeue_requested()) {
        bool requeue_array_child_valid = true;
        if (attr.has_array_task()) {
          const bool child_unstarted =
              attr.has_array_child_started() && !attr.array_child_started();
          const absl::Time start_time =
              (!child_unstarted && attr.start_time().seconds() > 0)
                  ? absl::FromUnixSeconds(attr.start_time().seconds())
                  : absl::UnixEpoch();
          // Persist parent start evidence and task materialization BEFORE
          // ResetForRequeue overwrites this child's record in EmbeddedDB.
          LockGuard pending_guard(&m_pending_job_map_mtx_);
          if (auto track = m_array_manager_->RecordRecoveredParentStartForChild(
                  attr.array_task().array_job_id(), attr.array_task().task_id(),
                  job_id, start_time);
              !track.has_value()) {
            CRANE_ERROR(
                "Failed to record recovered requeued array child #{} for "
                "parent #{}: {}.",
                job_id, attr.array_task().array_job_id(),
                CraneErrStr(track.error()));
            if (track.error() == CraneErrCode::ERR_DB_INSERT_FAILED) {
              return false;
            }
            // Parent is missing or task_id is out of range: refuse to requeue
            // an orphan/invalid array child into pending map.
            requeue_array_child_valid = false;
          }
        }
        if (requeue_array_child_valid) {
          auto job = std::make_unique<JobInCtld>();
          job->SetFieldsByJobToCtld(job_in_embedded_db.job_to_ctld());
          job->SetFieldsByRuntimeAttrOfJob(job_in_embedded_db.runtime_attr());

          const bool archived = g_db_client->InsertJob(job.get());
          if (job->IsArrayChild() && !archived) {
            CRANE_ERROR(
                "[Job #{}] Failed to archive recovered requeued array child "
                "before requeue; aborting recovery.",
                job_id);
            return false;
          }
          bool requeue_ok = true;
          const auto terminal_attr = job->RuntimeAttr();
          job->ResetForRequeue();
          if (job->IsArrayChild()) {
            // Reload and validate runtime attributes (account_chain, node
            // filters, resource views) for the requeued Pending attempt before
            // persisting Pending, marking unfinished, or enqueueing.
            if (!AcquireJobAttributes(job.get(), true) ||
                !CheckJobValidity(job.get(), true)) {
              CRANE_ERROR(
                  "[Job #{}] Requeued recovered array child failed attribute "
                  "or validity check; dropping.",
                  job_id);
              requeue_ok = false;
            }
          }
          if (requeue_ok) {
            requeue_ok = g_embedded_db_client->ResetJobStepIdCounter(job_id);
          }
          if (requeue_ok) {
            if (job->RequeueCount() >= g_config.CtldConf.MaxRequeueCount) {
              job->SetHeld(true);
            }
            requeue_ok = g_embedded_db_client->UpdateRuntimeAttrOfJob(
                0, db_id, job->RuntimeAttr());
          }
          if (!requeue_ok) {
            job->SetFieldsByRuntimeAttrOfJob(terminal_attr);
          }
          if (requeue_ok) {
            if (job->IsArrayChild() && job->ArrayJobId().has_value()) {
              LockGuard pending_guard(&m_pending_job_map_mtx_);
              m_array_manager_->TrackRecoveredUnfinishedChild(
                  job->ArrayJobId().value(), job_id);
            }
            if (job->deadline_time != infiniteFuture)
              deadline_timer_vec.emplace_back(
                  job_id, absl::ToUnixSeconds(job->deadline_time));
            RequeueRecoveredJobIntoPendingQueueLock_(std::move(job));
          } else {
            CRANE_ERROR("[Job #{}] Requeue DB ops failed, dropping.", job_id);
            deferred_ended_job_db_ids_to_purge[job_id] = db_id;
          }
          continue;
        }
      }

      if (!g_db_client->CheckJobDbIdExisted(db_id, attr.requeue_count())) {
        bool archived = false;
        if (attr.has_array_task() && attr.status() == crane::grpc::Failed &&
            attr.start_time().seconds() == 0 && attr.end_time().seconds() > 0) {
          crane::grpc::JobInEmbeddedDb archive_copy = job_in_embedded_db;
          archive_copy.mutable_runtime_attr()
              ->mutable_start_time()
              ->set_seconds(attr.end_time().seconds());
          archived = g_db_client->InsertRecoveredJob(archive_copy);
        } else {
          archived = g_db_client->InsertRecoveredJob(job_in_embedded_db);
        }
        if (!archived) {
          CRANE_ERROR("Failed to archive recovered job #{}", job_id);
          return false;
        }
      }
      if (attr.has_array_task()) {
        const bool child_unstarted =
            attr.has_array_child_started() && !attr.array_child_started();
        const absl::Time start_time =
            (!child_unstarted && attr.start_time().seconds() > 0)
                ? absl::FromUnixSeconds(attr.start_time().seconds())
                : absl::UnixEpoch();
        recovered_terminal_array_children_to_track.push_back(
            {.parent_id = attr.array_task().array_job_id(),
             .task_id = attr.array_task().task_id(),
             .child_id = job_id,
             .start_time = start_time});
      }

      deferred_ended_job_db_ids_to_purge[job_id] = db_id;
    }
  }

  std::vector<ArrayManager::FinalizedArrayParent> recovered_final_array_parents;
  std::vector<std::unique_ptr<JobInCtld>> valid_requeued_pending_array_children;
  std::vector<std::unique_ptr<JobInCtld>>
      invalid_requeued_pending_array_children;
  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    std::vector<job_id_t> failed_recovered_array_child_ids;
    for (const auto& [parent_id, child_ids] :
         recovered_array_child_ids_by_parent) {
      if (!m_array_manager_->IsRegisteredParent(parent_id)) continue;

      std::vector<JobInCtld*> children;
      children.reserve(child_ids.size());
      for (job_id_t child_id : child_ids) {
        auto child_it = recovered_running_jobs.find(child_id);
        if (child_it != recovered_running_jobs.end()) {
          children.push_back(child_it->second.get());
        }
      }
      if (children.empty()) continue;

      if (auto bind = m_array_manager_->BindRecoveredRunningChildrenForParent(
              parent_id, children);
          !bind.has_value()) {
        CRANE_ERROR("Failed to bind recovered array children to parent #{}",
                    parent_id);
        if (bind.error() == CraneErrCode::ERR_DB_INSERT_FAILED) {
          return false;
        }
        failed_recovered_array_child_ids.insert(
            failed_recovered_array_child_ids.end(), child_ids.begin(),
            child_ids.end());
      }
    }

    for (job_id_t child_id : failed_recovered_array_child_ids) {
      if (!fail_recovered_running_job(child_id, "array parent bind failed")) {
        return false;
      }
    }

    for (auto& entry : recovered_requeued_pending_array_children) {
      const job_id_t child_id = entry.job->JobId();
      if (!m_array_manager_->IsRegisteredParent(entry.parent_id)) {
        CRANE_ERROR(
            "Recovered requeued pending array child #{} for missing parent "
            "#{}.",
            child_id, entry.parent_id);
        invalid_requeued_pending_array_children.push_back(std::move(entry.job));
        continue;
      }
      if (auto track = m_array_manager_->RecordRecoveredParentStartForChild(
              entry.parent_id, entry.task_id, child_id, absl::UnixEpoch());
          !track.has_value()) {
        CRANE_ERROR(
            "Failed to track recovered requeued pending array child #{} for "
            "parent #{}: {}.",
            child_id, entry.parent_id, CraneErrStr(track.error()));
        if (track.error() == CraneErrCode::ERR_DB_INSERT_FAILED) {
          return false;
        }
        invalid_requeued_pending_array_children.push_back(std::move(entry.job));
        continue;
      }
      m_array_manager_->TrackRecoveredUnfinishedChild(entry.parent_id,
                                                      child_id);
      valid_requeued_pending_array_children.push_back(std::move(entry.job));
    }

    for (const auto& entry : recovered_terminal_array_children_to_track) {
      if (!m_array_manager_->IsRegisteredParent(entry.parent_id)) {
        CRANE_ERROR(
            "Recovered terminal array child #{} for missing parent "
            "#{}.",
            entry.child_id, entry.parent_id);
        continue;
      }
      if (auto track = m_array_manager_->TrackRecoveredTerminalChild(
              entry.parent_id, entry.task_id, entry.child_id, entry.start_time);
          !track.has_value()) {
        CRANE_ERROR(
            "Failed to track recovered terminal pending array child #{} for "
            "parent #{}: {}.",
            entry.child_id, entry.parent_id, CraneErrStr(track.error()));
        if (track.error() == CraneErrCode::ERR_DB_INSERT_FAILED) {
          return false;
        }
      }
    }

    // Surface array parents whose materialization completed entirely in the
    // previous run. TrackRecoveredTerminalChild does not fire OnChildTerminal,
    // so the normal event path cannot finalize them.
    recovered_final_array_parents =
        m_array_manager_->FinalizeAllCompletedParents();
    if (!recovered_final_array_parents.empty()) {
      SpliceFinalArrayParentsFromPendingMapNoLock_(
          recovered_final_array_parents);
    }
  }

  for (auto& job : valid_requeued_pending_array_children) {
    if (job->deadline_time != infiniteFuture) {
      deadline_timer_vec.emplace_back(job->JobId(),
                                      absl::ToUnixSeconds(job->deadline_time));
    }
    RequeueRecoveredJobIntoPendingQueueLock_(std::move(job));
  }
  for (auto& job : invalid_requeued_pending_array_children) {
    const job_id_t job_id = job->JobId();
    const job_db_id_t job_db_id = job->JobDbId();
    job->SetStatus(crane::grpc::Failed);
    job->SetStartTimeByUnixSecond(recovery_time_sec);
    job->SetEndTimeByUnixSecond(recovery_time_sec);
    if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job_db_id,
                                                      job->RuntimeAttr())) {
      CRANE_ERROR(
          "UpdateRuntimeAttrOfJob failed for invalid requeued array child #{}.",
          job_id);
      return false;
    }
    if (!g_db_client->InsertJob(job.get())) {
      CRANE_ERROR("InsertJob failed for invalid requeued array child #{}.",
                  job_id);
      return false;
    }
    if (!g_embedded_db_client->PurgeEndedJobs({{job_id, job_db_id}})) {
      CRANE_ERROR("PurgeEndedJobs failed for invalid requeued array child #{}.",
                  job_id);
    }
  }

  // Purge archived final-queue/terminal child records only after parent
  // recovery metadata (including started state and start_time) has persisted.
  if (!deferred_ended_job_db_ids_to_purge.empty()) {
    ok = g_embedded_db_client->PurgeEndedJobs(
        deferred_ended_job_db_ids_to_purge);
    if (!ok) {
      CRANE_ERROR("Failed to call g_embedded_db_client->PurgeEndedJobs()");
    }
  }

  if (!recovered_final_array_parents.empty()) {
    std::unordered_set<job_id_t> finalized_array_parent_ids;
    finalized_array_parent_ids.reserve(recovered_final_array_parents.size());
    for (const auto& parent : recovered_final_array_parents) {
      finalized_array_parent_ids.emplace(parent.array_job_id);
    }
    std::erase_if(deadline_timer_vec, [&finalized_array_parent_ids](
                                          const DeadlineTimerQueueElem& elem) {
      return finalized_array_parent_ids.contains(elem.first);
    });
    ArrayManager::ProcessFinalParents(recovered_final_array_parents);
  }

  for (auto& [job_id, job] : recovered_running_jobs) {
    RestoreStepServices_(*job, *g_ctld_server);
    PutRecoveredJobIntoRunningQueueLock_(std::move(job));
  }

  {
    std::unordered_map<
        job_id_t, std::vector<std::pair<job_id_t, crane::grpc::DependencyType>>>
        dependee_to_dependents;

    for (const auto& [job_id, job] : m_pending_job_map_) {
      for (const auto& [dep_id, dep_info] : job->Dependencies().deps) {
        const auto& [dep_type, delay_seconds] = dep_info;
        dependee_to_dependents[dep_id].emplace_back(job_id, dep_type);
      }
    }

    std::unordered_set<job_id_t> missing_dependee_ids;

    for (const auto& [dependee_id, dependents] : dependee_to_dependents) {
      if (m_pending_job_map_.contains(dependee_id)) {
        for (const auto& dep_info : dependents) {
          m_pending_job_map_.at(dependee_id)
              ->AddDependent(dep_info.second, dep_info.first);
        }
      } else if (m_running_job_map_.contains(dependee_id)) {
        for (const auto& dep_info : dependents) {
          m_running_job_map_.at(dependee_id)
              ->AddDependent(dep_info.second, dep_info.first);
        }
        continue;
      } else {
        missing_dependee_ids.insert(dependee_id);
      }
    }

    if (!missing_dependee_ids.empty()) {
      CRANE_INFO("Querying MongoDB for {} missing dependee job(s)",
                 missing_dependee_ids.size());

      auto dependee_status_map =
          g_db_client->FetchJobStatus(missing_dependee_ids);

      for (auto& [job_id, job] : m_pending_job_map_) {
        for (const auto& [dep_id, dep_info] : job->Dependencies().deps) {
          if (!missing_dependee_ids.contains(dep_id)) continue;

          const auto& [dep_type, delay_seconds] = dep_info;
          absl::Time event_time = absl::InfiniteFuture();
          auto it = dependee_status_map.find(dep_id);
          if (it != dependee_status_map.end()) {
            const auto& [status, exit_code, time_end, time_start] = it->second;

            switch (dep_type) {
            case crane::grpc::DependencyType::AFTER:
              if (time_start != 0) {
                event_time = absl::FromUnixSeconds(time_start);
              } else if (status == crane::grpc::Cancelled) {
                event_time = absl::FromUnixSeconds(time_end);
              } else {
                CRANE_ERROR(
                    "Dependee Job #{} ended without start or cancel time.",
                    dep_id);
              }
              break;
            case crane::grpc::DependencyType::AFTER_ANY:
              if (time_end != 0) {
                event_time = absl::FromUnixSeconds(time_end);
              } else {
                event_time = absl::Now();
                CRANE_ERROR("Dependee Job #{} ended without end time.", dep_id);
              }
              break;
            case crane::grpc::DependencyType::AFTER_OK:
            case crane::grpc::DependencyType::AFTER_NOT_OK:
              event_time = TerminalDependencyEventTime(
                  dep_type, status, exit_code, absl::FromUnixSeconds(time_end));
              break;
            default:
              std::unreachable();
            }
          } else {
            CRANE_WARN("Dependee Job #{} not found in database.", dep_id);
          }

          AddDependencyEvent(job_id, dep_id, event_time);
        }
      }
    }
  }

  std::vector<step_db_id_t> purged_step_db_ids;
  for (auto& steps : invalid_steps | std::views::values) {
    for (auto& step_info : steps)
      purged_step_db_ids.push_back(step_info.runtime_attr().step_db_id());
  }
  for (auto& step_info : completed_steps) {
    const auto& attr = step_info.runtime_attr();
    if (!g_db_client->InsertRecoveredStep(step_info)) {
      CRANE_ERROR("Failed to archive recovered step #{}.{}",
                  step_info.step_to_ctld().job_id(), attr.step_id());
      return false;
    }
    purged_step_db_ids.push_back(attr.step_db_id());
  }
  purged_step_db_ids.insert(purged_step_db_ids.end(),
                            orphaned_recovered_step_db_ids.begin(),
                            orphaned_recovered_step_db_ids.end());
  g_embedded_db_client->PurgeEndedSteps(purged_step_db_ids);

  for (const auto& [id, _] : failed_reservations) {
    if (!g_embedded_db_client->DeleteReservationInfo(0, id)) {
      CRANE_ERROR("Failed to delete unrecoverable reservation {}", id);
      return false;
    }
  }

  std::shared_ptr<uvw::loop> uvw_release_loop = uvw::loop::create();
  m_job_timer_handle_ = uvw_release_loop->resource<uvw::timer_handle>();
  m_job_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        CleanJobTimerCb_();
      });
  m_job_timer_handle_->start(
      std::chrono::milliseconds(kJobHoldTimerTimeoutMs * 3),
      std::chrono::milliseconds(kJobHoldTimerTimeoutMs));

  m_job_timeout_async_handle_ = uvw_release_loop->resource<uvw::async_handle>();
  m_job_timeout_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        JobTimerAsyncCb_();
      });

  m_clean_job_timer_queue_handle_ =
      uvw_release_loop->resource<uvw::async_handle>();
  m_clean_job_timer_queue_handle_->on<uvw::async_event>(
      [this, loop = uvw_release_loop](const uvw::async_event&,
                                      uvw::async_handle&) {
        CleanJobTimerQueueCb_(loop);
      });

  m_job_release_thread_ = std::thread(
      [this, loop = uvw_release_loop]() { ReleaseJobThread_(loop); });

  std::shared_ptr<uvw::loop> uvw_cancel_loop = uvw::loop::create();
  m_cancel_job_timer_handle_ = uvw_cancel_loop->resource<uvw::timer_handle>();
  m_cancel_job_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        CancelJobTimerCb_();
      });
  m_cancel_job_timer_handle_->start(
      std::chrono::milliseconds(kCancelJobTimeoutMs * 3),
      std::chrono::milliseconds(kCancelJobTimeoutMs));

  m_cancel_job_async_handle_ = uvw_cancel_loop->resource<uvw::async_handle>();
  m_cancel_job_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CancelJobAsyncCb_();
      });

  m_clean_cancel_job_queue_handle_ =
      uvw_cancel_loop->resource<uvw::async_handle>();
  m_clean_cancel_job_queue_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CleanCancelJobQueueCb_();
      });

  m_job_cancel_thread_ = std::thread(
      [this, loop = std::move(uvw_cancel_loop)]() { CancelJobThread_(loop); });

  std::shared_ptr<uvw::loop> uvw_submit_loop = uvw::loop::create();
  m_submit_job_timer_handle_ = uvw_submit_loop->resource<uvw::timer_handle>();
  m_submit_job_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        SubmitJobTimerCb_();
      });
  m_submit_job_timer_handle_->start(
      std::chrono::milliseconds(kSubmitJobTimeoutMs * 3),
      std::chrono::milliseconds(kSubmitJobTimeoutMs));

  m_submit_job_async_handle_ = uvw_submit_loop->resource<uvw::async_handle>();
  m_submit_job_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        SubmitJobAsyncCb_();
      });

  m_clean_submit_job_queue_handle_ =
      uvw_submit_loop->resource<uvw::async_handle>();
  m_clean_submit_job_queue_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CleanSubmitJobQueueCb_();
      });

  m_job_submit_thread_ = std::thread(
      [this, loop = std::move(uvw_submit_loop)]() { SubmitJobThread_(loop); });

  std::shared_ptr<uvw::loop> uvw_submit_step_loop = uvw::loop::create();
  m_submit_step_timer_handle_ =
      uvw_submit_step_loop->resource<uvw::timer_handle>();
  m_submit_step_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        SubmitStepTimerCb_();
      });
  m_submit_step_timer_handle_->start(
      std::chrono::milliseconds(kSubmitJobTimeoutMs * 3),
      std::chrono::milliseconds(kSubmitJobTimeoutMs));

  m_submit_step_async_handle_ =
      uvw_submit_step_loop->resource<uvw::async_handle>();
  m_submit_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        SubmitStepAsyncCb_();
      });

  m_clean_step_submit_queue_handle_ =
      uvw_submit_step_loop->resource<uvw::async_handle>();
  m_clean_step_submit_queue_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CleanStepSubmitQueueCb_();
      });

  m_step_submit_thread_ =
      std::thread([this, loop = std::move(uvw_submit_step_loop)]() {
        StepSubmitThread_(loop);
      });

  std::shared_ptr<uvw::loop> uvw_job_status_change_loop = uvw::loop::create();
  m_job_status_change_timer_handle_ =
      uvw_job_status_change_loop->resource<uvw::timer_handle>();
  m_job_status_change_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        JobStatusChangeTimerCb_();
      });
  m_job_status_change_timer_handle_->start(
      std::chrono::milliseconds(g_config.CtldConf.StatusChangeFlushTimeoutMs *
                                3),
      std::chrono::milliseconds(g_config.CtldConf.StatusChangeFlushTimeoutMs));

  if (g_config.CtldConf.CompletingStepRetryIntervalSec > 0) {
    m_completing_step_retry_timer_handle_ =
        uvw_job_status_change_loop->resource<uvw::timer_handle>();
    m_completing_step_retry_timer_handle_->on<uvw::timer_event>(
        [this](const uvw::timer_event&, uvw::timer_handle&) {
          RetryCompletingSteps_();
        });
    const auto retry_interval =
        std::chrono::seconds(g_config.CtldConf.CompletingStepRetryIntervalSec);
    m_completing_step_retry_timer_handle_->start(retry_interval,
                                                 retry_interval);
  }

  m_job_status_change_async_handle_ =
      uvw_job_status_change_loop->resource<uvw::async_handle>();
  m_job_status_change_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        JobStatusChangeAsyncCb_();
      });

  m_clean_job_status_change_handle_ =
      uvw_job_status_change_loop->resource<uvw::async_handle>();
  m_clean_job_status_change_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CleanJobStatusChangeQueueCb_();
      });

  m_job_status_change_thread_ =
      std::thread([this, loop = std::move(uvw_job_status_change_loop)]() {
        JobStatusChangeThread_(loop);
      });

  std::shared_ptr<uvw::loop> uvw_reservation_loop = uvw::loop::create();

  m_clean_resv_timer_queue_handle_ =
      uvw_reservation_loop->resource<uvw::async_handle>();
  m_clean_resv_timer_queue_handle_->on<uvw::async_event>(
      [this, loop = uvw_reservation_loop](const uvw::async_event&,
                                          uvw::async_handle&) {
        CleanResvTimerQueueCb_(loop);
      });

  m_resv_clean_thread_ = std::thread(
      [this, loop = uvw_reservation_loop]() { CleanResvThread_(loop); });

  for (const auto& [id, request] : resv_req_map) {
    m_resv_timer_queue_.enqueue(ResvTimerQueueElem{
        id,
        absl::FromUnixSeconds(request.start_time_unix_seconds()) +
            absl::Seconds(request.duration_seconds()),
        request.creation_order()});
  }
  if (!resv_req_map.empty()) m_clean_resv_timer_queue_handle_->send();

  m_job_deadline_timer_async_handle_ =
      uvw_deadline_loop->resource<uvw::async_handle>();
  m_job_deadline_timer_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CancelDeadlineJobCb_();
      });
  m_job_deadline_timer_thread_ =
      std::thread([this]() { DeadlineTimerThread_(); });

  m_job_deadline_timer_create_async_handle_ =
      uvw_deadline_loop->resource<uvw::async_handle>();
  m_job_deadline_timer_create_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        CreateDeadlineTimerCb_();
      });

  m_job_deadline_timer_del_async_handle_ =
      uvw_deadline_loop->resource<uvw::async_handle>();
  m_job_deadline_timer_del_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        DelDeadlineTimerCb_();
      });

  if (!deadline_timer_vec.empty()) {
    m_job_deadline_timer_create_queue_.enqueue_bulk(deadline_timer_vec.data(),
                                                    deadline_timer_vec.size());
    m_job_deadline_timer_create_async_handle_->send();
  }

  // Start schedule thread first.
  m_schedule_thread_ = std::thread([this] { ScheduleThread_(); });
  m_step_schedule_thread_ = std::thread([this] { StepScheduleThread_(); });
  return true;
}

// Compile-time and feature-gate pre-submit checks
std::expected<void, std::string> JobScheduler::PreJobSubmitCheck(
    const JobInCtld* job, bool recovering) {
  if (job == nullptr) return std::unexpected("null job pointer");
  if (auto valid = CheckCpusPerTask(job->JobToCtld()); !valid) return valid;
  if (job->gids.empty()) return std::unexpected("GID list must not be empty");
  if (job->gids.size() > kMaxExecutionGroups)
    return std::unexpected("GID list exceeds maximum size");

  if (job->IsContainer()) {
    if (!recovering &&
        (job->requeue_if_failed || job->JobToCtld().requeue_if_failed())) {
      return std::unexpected(
          "container jobs cannot be requeued; --requeue is not supported with "
          "--pod");
    }
    if (!job->pod_meta)
      return std::unexpected("container job requires Pod metadata");
    const auto& pod = *job->pod_meta;
    if (pod.userns &&
        pod.namespace_option.network == crane::grpc::PodJobAdditionalMeta::NODE)
      return std::unexpected(
          "host network mode cannot be used with user namespaces enabled; "
          "pass --userns=false (or --pod-userns=false) to disable user "
          "namespaces");
    auto valid = util::os::ValidateContainerIdentity(
        job->uid, job->gids, pod.userns, pod.run_as_user, pod.run_as_group);
    if (!valid) return valid;

    if (job->JobToCtld().has_batch_meta() &&
        job->JobToCtld().has_container_meta()) {
      return std::unexpected(
          "container job cannot specify both batch metadata and container "
          "metadata");
    }

    if (!job->JobToCtld().has_batch_meta()) {
      const uint32_t requested_ntasks_per_node =
          job->JobToCtld().ntasks_per_node();
      if (requested_ntasks_per_node > 1 ||
          job->ntasks > std::max<uint32_t>(job->node_num_min, 1)) {
        return std::unexpected(
            "container jobs support at most 1 task per node; use --nodes (-N) "
            "to run across multiple nodes");
      }
    }
  }

  if (auto valid = CheckMpiProtocol(job->JobToCtld().interactive_meta().mpi());
      !valid)
    return valid;

  return {};
}

std::expected<void, std::string> JobScheduler::PreStepSubmitCheck(
    const CommonStepInCtld* step) {
  if (step == nullptr) return std::unexpected("null step pointer");
  if (auto valid = CheckCpusPerTask(step->StepToCtld()); !valid) return valid;
  if (step->gids.empty()) return std::unexpected("GID list must not be empty");
  if (step->gids.size() > kMaxExecutionGroups)
    return std::unexpected("GID list exceeds maximum size");
  if (step->type == crane::grpc::JobType::Container) {
    if (ViolatesContainerStepTaskLimit_(*step)) {
      return std::unexpected(
          "container steps support at most 1 task per node (ntasks must not "
          "exceed node count)");
    }
  }

  if (auto valid =
          CheckMpiProtocol(step->StepToCtld().interactive_meta().mpi());
      !valid)
    return valid;

  return {};
}

void JobScheduler::RequeueRecoveredJobIntoPendingQueueLock_(
    std::unique_ptr<JobInCtld> job) {
  // The newly modified QoS resource limits do not apply to jobs that have
  // already been evaluated, which is the same as before the restart.
  if (!job->IsArrayParent()) {
    g_account_meta_container->MallocMetaSubmitResource(
        *job, QosSubmitReserveCount_(*job));
  }

  // The order of LockGuards matters.
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  if (!job->reservation.empty()) {
    bool reservation_deleted;
    {
      auto resv = g_meta_container->GetResvMetaPtr(job->reservation);
      reservation_deleted =
          !resv || resv->creation_order != job->ReservationCreationOrder();
    }
    if (reservation_deleted) {
      job->HoldForDeletedReservation();
      if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
              0, job->JobDbId(), job->RuntimeAttr())) {
        CRANE_ERROR(
            "Failed to persist reservation deletion hold for recovered job #{}",
            job->JobId());
      }
    }
  }
  const bool is_array_parent = job->IsArrayParent();
  if (is_array_parent) {
    m_array_manager_->RegisterParent(job.get());
  }
  m_pending_job_map_.emplace(job->JobId(), std::move(job));
  m_pending_map_cached_size_.store(m_pending_job_map_.size(),
                                   std::memory_order::release);
}

void JobScheduler::PutRecoveredJobIntoRunningQueueLock_(
    std::unique_ptr<JobInCtld> job) {
  // The newly modified QoS resource limits do not apply to jobs that have
  // already been evaluated, which is the same as before the restart.
  g_account_meta_container->MallocMetaResourceToRecoveredRunningJob(*job);

  for (const CranedId& craned_id : job->CranedIds())
    g_meta_container->MallocResourceFromNode(craned_id, job->JobId(),
                                             job->AllocatedRes());
  if (!job->reservation.empty()) {
    std::optional<ResourceV3> resv_allocated_res;
    {
      auto reservation = g_meta_container->GetResvMetaPtr(job->reservation);
      if (reservation &&
          reservation->creation_order == job->ReservationCreationOrder()) {
        resv_allocated_res.emplace();
        for (const auto& [node, res] : job->AllocatedRes().EachNodeResMap())
          if (reservation->craned_ids.contains(node))
            resv_allocated_res->AddResourceInNode(node, res);
      }
    }
    if (resv_allocated_res)
      g_meta_container->MallocResourceFromResv(
          job->reservation, job->ReservationCreationOrder(), job->JobId(),
          *resv_allocated_res);
  }
  if (!job->licenses_count.empty())
    g_license_manager->MallocLicenseWhenRecoverRunning(job->licenses_count);

  // The order of LockGuards matters.
  LockGuard running_guard(&m_running_job_map_mtx_);
  LockGuard indexes_guard(&m_job_indexes_mtx_);

  for (const CranedId& craned_id : job->CranedIds())
    m_node_to_jobs_map_[craned_id].emplace(job->JobId());

  const job_id_t job_id = job->JobId();
  auto index_completing_step = [this, job_id](const StepInCtld* step) {
    if (step != nullptr &&
        step->Status() == crane::grpc::JobStatus::Completing) {
      m_completing_step_ids_[job_id].insert(step->StepId());
    }
  };
  index_completing_step(job->DaemonStep());
  index_completing_step(job->PrimaryStep());
  for (const auto& step : job->Steps() | std::views::values)
    index_completing_step(step.get());

  m_running_job_map_.emplace(job->JobId(), std::move(job));
}

void JobScheduler::ReleaseJobThread_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  util::SetCurrentThreadName("ReleaseJobThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_loop->resource<uvw::idle_handle>();
  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(50ms);
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR("Failed to start the idle event in cancel loop.");
  }

  uvw_loop->run();
}

void JobScheduler::CancelJobThread_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  util::SetCurrentThreadName("CancelJobThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_loop->resource<uvw::idle_handle>();
  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(50ms);
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR("Failed to start the idle event in cancel loop.");
  }

  uvw_loop->run();
}

void JobScheduler::SubmitJobThread_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  util::SetCurrentThreadName("SubmitJobThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_loop->resource<uvw::idle_handle>();
  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(50ms);
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR("Failed to start the idle event in submit loop.");
  }

  uvw_loop->run();
}

void JobScheduler::StepSubmitThread_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  util::SetCurrentThreadName("SubmitStepThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_loop->resource<uvw::idle_handle>();
  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(50ms);
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR("Failed to start the idle event in submit step loop.");
  }

  uvw_loop->run();
}

void JobScheduler::JobStatusChangeThread_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  util::SetCurrentThreadName("JobStatChThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_loop->resource<uvw::idle_handle>();
  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(50ms);
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR(
        "Failed to start the idle event in JobStatusChangeWithReasonAsync "
        "loop.");
  }

  uvw_loop->run();
}

void JobScheduler::DeadlineTimerThread_() {
  util::SetCurrentThreadName("JobDeadlineThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_deadline_loop->resource<uvw::idle_handle>();
  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR("Failed to start the idle event in JobDeadlineTimer loop.");
  }

  uvw_deadline_loop->run();
}

void JobScheduler::CleanResvThread_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  util::SetCurrentThreadName("CleanResvThr");

  std::shared_ptr<uvw::idle_handle> idle_handle =
      uvw_loop->resource<uvw::idle_handle>();

  idle_handle->on<uvw::idle_event>(
      [this](const uvw::idle_event&, uvw::idle_handle& h) {
        if (m_thread_stop_) {
          h.parent().walk([](auto&& h) { h.close(); });
          h.parent().stop();
        }
        std::this_thread::sleep_for(50ms);
      });

  if (idle_handle->start() != 0) {
    CRANE_ERROR("Failed to start the idle event in reservation loop.");
  }

  uvw_loop->run();
}

void JobScheduler::ScheduleThread_() {
  util::SetCurrentThreadName("ScheduleThread");

  std::chrono::steady_clock::time_point schedule_begin;
  std::chrono::steady_clock::time_point schedule_end;
  size_t num_jobs_single_schedule;
  size_t num_jobs_single_execution;

  std::chrono::steady_clock::time_point begin;
  std::chrono::steady_clock::time_point end;

  while (!m_thread_stop_) {
    // Note: In other parts of code, we must avoid the happening of the
    // situation where m_running_job_map_mtx is acquired and then
    // m_pending_job_map_mtx_ needs to be acquired. Deadlock may happen under
    // such a situation.
    m_pending_job_map_mtx_.Lock();

    // Collected once the failed-child cleanup inside the `if` branch finalizes
    // array parents; processed after all scheduler locks are released (below).
    std::vector<ArrayManager::FinalizedArrayParent>
        sched_loop_final_array_parents;
    HashMap<CranedId, std::vector<job_id_t>> sched_loop_jobs_to_free;

    if (!m_pending_job_map_.empty()) {  // all_part_metas is locked here.
      // Running map must be locked before g_meta_container's lock.
      // Otherwise, DEADLOCK may happen because StepStatusChange() locks running
      // map first and then locks g_meta_container.

      // Truncated by 1s.
      // We use the time now as the base time across the whole algorithm.
      absl::Time now = absl::FromUnixSeconds(ToUnixSeconds(absl::Now()));

      CRANE_TRACE_SCOPE_NAMED(sched_cycle, "scheduling/cycle");
      sched_cycle.SetAttribute("crane.dimension", "scheduling");
      sched_cycle.SetAttribute("schedule_interval_ms",
                               static_cast<int64_t>(kJobScheduleIntervalMs));
      size_t pending_queue_depth = m_pending_job_map_.size();
      size_t running_job_count = 0;
      {
        LockGuard running_guard(&m_running_job_map_mtx_);
        running_job_count = m_running_job_map_.size();
      }
      sched_cycle.SetAttribute("pending_queue_depth",
                               static_cast<int64_t>(pending_queue_depth));
      sched_cycle.SetAttribute("pending_queue_depth_begin",
                               static_cast<int64_t>(pending_queue_depth));
      sched_cycle.SetAttribute("running_job_count",
                               static_cast<int64_t>(running_job_count));
      sched_cycle.SetAttribute("running_job_count_begin",
                               static_cast<int64_t>(running_job_count));

      DrainDependencyEventsNoLock_();

      // Phase 1: Build pending_jobs list for scheduling.
      std::vector<std::unique_ptr<PdJobInScheduler>> pending_jobs;
      pending_jobs.reserve(m_pending_job_map_.size());
      for (auto& it : m_pending_job_map_) {
        const auto& job = it.second;

        job->scheduled_nodes.clear();
        if (job->Held()) continue;
        if (job->begin_time > now) {
          job->pending_reason = "BeginTime";
          continue;
        }
        if (!job->Dependencies().is_met(now)) {
          if (job->Dependencies().is_failed()) {
            job->pending_reason = "DependencyNeverSatisfied";
          } else {
            job->pending_reason = "Dependency";
          }
          continue;
        }

        if (job->IsArrayParent()) {
          auto decision =
              m_array_manager_->PrepareParentForMaterialization(*job, now);
          if (!decision.can_materialize) {
            job->pending_reason = decision.pending_reason;
            continue;
          }
          job->pending_reason.clear();
          auto pd = std::make_unique<PdJobInScheduler>(job.get());
          pd->materializes_array_child = true;
          pending_jobs.emplace_back(std::move(pd));
          continue;
        }

        if (IsPendingJobDeadlineExpired(*job, now)) {
          job->pending_reason = "Deadline";
          continue;
        }

        pending_jobs.emplace_back(
            std::make_unique<PdJobInScheduler>(job.get()));
      }

      // ScheduleThread_ is the only thread move jobs from pending to
      // running, so it's safe to release m_pending_job_map_mtx_ before
      // locking m_running_job_map_mtx_.
      m_pending_job_map_mtx_.Unlock();

      m_running_job_map_mtx_.Lock();

      std::vector<std::unique_ptr<RnJobInScheduler>> running_jobs;
      running_jobs.reserve(m_running_job_map_.size());
      for (auto& it : m_running_job_map_) {
        running_jobs.emplace_back(
            std::make_unique<RnJobInScheduler>(it.second.get()));
      }

      // ScheduleThread_ is the only thread start jobs, so it's safe to release
      // m_running_job_map_mtx_ before monitoring resources on nodes.
      m_running_job_map_mtx_.Unlock();

      schedule_begin = std::chrono::steady_clock::now();
      num_jobs_single_schedule =
          std::min((size_t)g_config.ScheduledBatchSize, pending_queue_depth);
      sched_cycle.SetAttribute("attempted_count",
                               static_cast<int64_t>(num_jobs_single_schedule));
      sched_cycle.SetAttribute("eligible_pending_count",
                               static_cast<int64_t>(pending_jobs.size()));

      g_meta_container->StartLogging();

      begin = std::chrono::steady_clock::now();

      {
        CRANE_TRACE_CHILD_NAMED(ns_span, sched_cycle, "scheduling/node_select");
        ns_span.SetAttribute("pending_count",
                             static_cast<int64_t>(pending_jobs.size()));
        SchedulerAlgo::PendingJobGroups pending(
            pending_jobs,
            g_config.Preempt.PreemptType == crane::grpc::PREEMPT_QOS);
        SnapshotPreemptionRules(pending.qos_preempt_map);
        m_node_selection_algo_->NodeSelect(
            now, running_jobs, pending,
            [](const PdJobInScheduler& job) {
              return g_account_meta_container->CheckMetaResource(job);
            },
            [this](std::vector<job_id_t> ids) {
              EnqueuePreemptCancel(std::move(ids));
            });
      }

      end = std::chrono::steady_clock::now();
      CRANE_TRACE(
          "NodeSelect costed {} ms",
          std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
              .count());

      begin = std::chrono::steady_clock::now();
      CRANE_TRACE_CHILD_NAMED(rv_span, sched_cycle,
                              "scheduling/resource_validate");

      // All events reduce resources during scheduling should be handled here.
      // Resource increase(such as job ended) events are not considered here,
      // because they won't lead to schedule failure.
      // NOTICE: Features added in the future which reduce resources on node or
      // reservation should be handled here.
      // Check:
      // 1. for non-reservation jobs, if the allocated nodes are still
      //    available.
      // 2. for reservation jobs:
      // -  If the reservation still exists.
      // -  If the allocated nodes are still in the reservation and the
      //    reservation still has enough resource.

      absl::flat_hash_set<CranedId> unavailable_nodes;
      absl::flat_hash_map<std::optional<ResvId>,
                          absl::flat_hash_map<CranedId, absl::Time>>
          resv_node_reduce_times;
      const auto& res_reduce_events =
          g_meta_container->LockAndGetResReduceEvents();
      for (const auto& event : res_reduce_events) {
        if (event.node_unavailable) {
          unavailable_nodes.insert(event.affected_nodes.begin(),
                                   event.affected_nodes.end());
          continue;
        }
        for (const auto& node : event.affected_nodes) {
          auto it = resv_node_reduce_times[event.reservation]
                        .try_emplace(node, absl::InfiniteFuture())
                        .first;
          it->second = std::min(it->second, event.reduce_time);
        }
      }

      std::vector<std::unique_ptr<JobInCtld>> jobs_to_run;
      LockGuard pending_guard(&m_pending_job_map_mtx_);
      LockGuard running_guard(&m_running_job_map_mtx_);

      const absl::Time dep_check_now =
          absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
      for (auto& job_in_scheduler : pending_jobs) {
        auto it = m_pending_job_map_.find(job_in_scheduler->job_id);
        if (it == m_pending_job_map_.end()) {
          CRANE_TRACE(
              "Pending job #{} not found in pending map, may has been "
              "canceled",
              job_in_scheduler->job_id);
          continue;
        }
        auto& job = it->second;
        if (job->Held()) {
          job->pending_reason = job->HoldReason();
          continue;
        }
        if (!job->Dependencies().is_met(dep_check_now)) {
          job->pending_reason = job->Dependencies().is_failed()
                                    ? "DependencyNeverSatisfied"
                                    : "Dependency";
          continue;
        }
        if (job->reservation != job_in_scheduler->reservation ||
            job->ReservationCreationOrder() !=
                job_in_scheduler->reservation_creation_order ||
            job->time_limit != job_in_scheduler->time_limit)
          continue;
        if (IsPendingJobDeadlineExpired(*job, absl::Now())) {
          job->pending_reason = "Deadline";
          continue;
        }
        job->SetCachedPriority(job_in_scheduler->priority);
        if (!job_in_scheduler->materializes_array_child ||
            !job->IsArrayParentStarted()) {
          job->SetStartTime(job_in_scheduler->start_time);
          job->scheduled_nodes.assign(job_in_scheduler->craned_ids.begin(),
                                      job_in_scheduler->craned_ids.end());
        }
        if (!job_in_scheduler->reason.empty()) {
          job->pending_reason = job_in_scheduler->reason;
          continue;
        }
        absl::Time end_time = job_in_scheduler->end_time;
        bool flex = false;
        if (!job_in_scheduler->reservation.empty()) {
          auto resv_meta =
              g_meta_container->GetResvMetaPtr(job_in_scheduler->reservation);
          if (!resv_meta || resv_meta->creation_order !=
                                job_in_scheduler->reservation_creation_order) {
            job_in_scheduler->reason = "Reservation deleted";
          } else if (absl::Now() >= resv_meta->end_time) {
            job_in_scheduler->reason = "Reservation Expired";
          } else if (resv_meta->flex) {
            flex = true;
          } else if (job_in_scheduler->start_time < resv_meta->start_time ||
                     end_time > resv_meta->end_time) {
            job_in_scheduler->reason = "Resource";
          }
          if (job_in_scheduler->reason.empty()) {
            // Membership may change without reducing FLEX's P+R capacity,
            // but the materialized reservation accounting must still match.
            const auto& reserved =
                job_in_scheduler->resv_allocated_res.EachNodeResMap();
            for (const auto& node : job_in_scheduler->craned_ids) {
              const bool in_reservation = resv_meta->craned_ids.contains(node);
              if (!flex && !in_reservation) {
                job_in_scheduler->reason = "Resource";
                break;
              }
              if (in_reservation != reserved.contains(node)) {
                job_in_scheduler->reason = "Resource changed";
                break;
              }
            }
          }
        }
        if (job_in_scheduler->reason.empty() &&
            (!unavailable_nodes.empty() || !resv_node_reduce_times.empty())) {
          std::optional<ResvId> reservation;
          if (!job_in_scheduler->reservation.empty())
            reservation = job_in_scheduler->reservation;
          auto job_reduce_times = resv_node_reduce_times.find(reservation);
          auto part_reduce_times =
              flex ? resv_node_reduce_times.find(std::nullopt)
                   : resv_node_reduce_times.end();
          for (const CranedId& craned_id : job_in_scheduler->craned_ids) {
            if (unavailable_nodes.contains(craned_id)) {
              job_in_scheduler->reason = "Resource changed";
              break;
            }
            absl::Time reduce_time = absl::InfiniteFuture();
            for (auto resv_it : {job_reduce_times, part_reduce_times}) {
              if (resv_it == resv_node_reduce_times.end()) continue;
              auto node_it = resv_it->second.find(craned_id);
              if (node_it != resv_it->second.end())
                reduce_time = std::min(reduce_time, node_it->second);
            }
            if (reduce_time < end_time) {
              job_in_scheduler->reason = "Resource changed";
              break;
            }
          }
        }
        if (!job_in_scheduler->reason.empty()) {
          job->pending_reason = job_in_scheduler->reason;
          continue;
        }

        bool preempted_still_alive = false;
        for (const auto& preempted : job_in_scheduler->preempted_jobs) {
          auto* rn_ptr = std::get_if<RnJobInScheduler*>(&preempted);
          if (!rn_ptr) continue;
          if (m_running_job_map_.contains((*rn_ptr)->job_id)) {
            preempted_still_alive = true;
            break;
          }
        }
        if (preempted_still_alive) {
          job_in_scheduler->reason = "Waiting for Preemption";
          job->pending_reason = job_in_scheduler->reason;
          continue;
        }

        if (!job_in_scheduler->actual_licenses.empty()) {
          if (!g_license_manager->MallocLicense(
                  job_in_scheduler->actual_licenses)) {
            job->pending_reason = "Licenses";
            continue;
          }
        }

        if (auto result = g_account_meta_container->CheckAndMallocMetaResource(
                *job_in_scheduler);
            !result) {
          if (!job_in_scheduler->actual_licenses.empty()) {
            g_license_manager->FreeLicense(job_in_scheduler->actual_licenses);
          }
          job->pending_reason = result.error();
          continue;
        }

        std::unique_ptr<JobInCtld> child_holder;
        JobInCtld* launch_job = job.get();
        if (job_in_scheduler->materializes_array_child) {
          child_holder = m_array_manager_->MaterializeChildForAllocation(
              job.get(), absl::Now());
          if (!child_holder) {
            if (!job_in_scheduler->actual_licenses.empty()) {
              g_license_manager->FreeLicense(job_in_scheduler->actual_licenses);
            }
            g_account_meta_container->FreeMetaResource(*job_in_scheduler);
            continue;
          }
          launch_job = child_holder.get();
        }

        launch_job->SetCachedPriority(job_in_scheduler->priority);
        launch_job->SetStartTime(job_in_scheduler->start_time);
        launch_job->SetEndTime(end_time);
        launch_job->SetAccumulatedSuspendedDuration(absl::ZeroDuration());
        launch_job->ClearLegacyTimeConstraintResync();
        launch_job->SetCranedIds(std::move(job_in_scheduler->craned_ids));
        launch_job->SetTaskNodeList(job_in_scheduler->craned_id_to_task_num);
        launch_job->SetStepResAvail(job_in_scheduler->allocated_res);
        launch_job->SetAllocatedRes(std::move(job_in_scheduler->allocated_res));
        launch_job->SetAffinityManagers(
            std::move(job_in_scheduler->node_affinities));
        launch_job->SetActualLicenses(
            std::move(job_in_scheduler->actual_licenses));
        launch_job->allocated_res_view.SetToZero();
        launch_job->allocated_res_view += launch_job->AllocatedRes();
        launch_job->nodes_alloc = launch_job->CranedIds().size();

        if (launch_job->PendingSpan().IsActive()) {
          launch_job->PendingSpan().End();
        }

        {
          CRANE_TRACE_MANUAL(lifecycle_span, "job/lifecycle");
          lifecycle_span.SetAttribute("crane.dimension", "lifecycle");
          lifecycle_span.SetAttribute("job_id", launch_job->JobId());
          lifecycle_span.SetAttribute("partition", launch_job->partition_id);
          if (!launch_job->SubmitId().empty())
            lifecycle_span.SetAttribute("crane.submit_id",
                                        launch_job->SubmitId());
          lifecycle_span.SetAttribute(
              "node_count",
              static_cast<int64_t>(launch_job->CranedIds().size()));
          launch_job->SetTraceparent(
              crane::SerializeTraceParent(lifecycle_span.GetContext()));
          launch_job->LifecycleSpan() = std::move(lifecycle_span);
        }

        launch_job->SetStatus(crane::grpc::JobStatus::Configuring);
        launch_job->allocated_craneds_regex =
            util::HostNameListToStr(launch_job->CranedIds());

        for (CranedId const& craned_id : launch_job->CranedIds())
          g_meta_container->MallocResourceFromNode(
              craned_id, launch_job->JobId(), launch_job->AllocatedRes());
        if (launch_job->reservation != "") {
          g_meta_container->MallocResourceFromResv(
              launch_job->reservation, launch_job->ReservationCreationOrder(),
              launch_job->JobId(), job_in_scheduler->resv_allocated_res);
        }

        if (launch_job->ShouldLaunchOnAllNodes()) {
          for (auto const& craned_id : launch_job->CranedIds())
            launch_job->executing_craned_ids.emplace_back(craned_id);
        } else {
          launch_job->executing_craned_ids.emplace_back(
              launch_job->CranedIds().front());
        }

        if (job_in_scheduler->materializes_array_child) {
          jobs_to_run.push_back(std::move(child_holder));
        } else {
          jobs_to_run.push_back(std::move(job));
          m_pending_job_map_.erase(it);
        }
      }

      // Resource has been subtracted, other resource reduce events are
      // allowed now.
      g_meta_container->StopLoggingAndUnlock();

      rv_span.SetAttribute("allocated_count",
                           static_cast<int64_t>(jobs_to_run.size()));
      sched_cycle.SetAttribute("allocated_count",
                               static_cast<int64_t>(jobs_to_run.size()));
      sched_cycle.SetAttribute("pending_queue_depth_end",
                               static_cast<int64_t>(m_pending_job_map_.size()));
      rv_span.End();

      num_jobs_single_execution = jobs_to_run.size();

      end = std::chrono::steady_clock::now();
      CRANE_TRACE(
          "Set job fields costed {} ms",
          std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
              .count());

      // Now we have the ownerships of to-run jobs in jobs_to_run. Add job
      // ids to node maps immediately before CreateCgroupForJobs to ensure
      // that if a CraneD crash, the callback of CranedKeeper can call
      // TerminateJobsOnCraned in which m_node_to_jobs_map_ will be searched
      // and send TerminateJobsOnCraned to appropriate CraneD to release the
      // cgroups.

      // NOTE: If unlock pending_map here, jobs may be unable to be find
      // before transferring to running_map or DB.

      m_job_indexes_mtx_.Lock();
      for (auto& job : jobs_to_run) {
        for (CranedId const& craned_id : job->CranedIds())
          m_node_to_jobs_map_[craned_id].emplace(job->JobId());
      }
      m_job_indexes_mtx_.Unlock();

      Mutex thread_pool_mtx;
      HashSet<job_id_t> alloc_job_failed_job_id_set;
      HashSet<job_id_t> alloc_step_failed_job_id_set;

      // RPC is time-consuming. Clustering rpc to one craned for performance.

      // Map for AllocJobs rpc.
      HashMap<CranedId, std::vector<crane::grpc::JobToD>> craned_alloc_job_map;
      // Map for AllocSteps rpc.
      std::unordered_map<CranedId, std::vector<crane::grpc::StepToD>>
          craned_alloc_steps;

      std::vector<StepInCtld*> step_in_ctld_vec;

      std::vector<std::unique_ptr<JobInCtld>> jobs_failed;

      // Move jobs into running queue.
      CRANE_TRACE_CHILD_NAMED(db_span, sched_cycle, "scheduling/db_persist");
      db_span.SetAttribute("job_count",
                           static_cast<int64_t>(jobs_to_run.size()));

      txn_id_t txn_id{0};
      bool ok = g_embedded_db_client->BeginVariableDbTransaction(&txn_id);
      if (!ok) {
        CRANE_ERROR(
            "JobScheduler failed to start transaction when scheduling.");
        jobs_failed = std::move(jobs_to_run);
      }

      for (auto& job : jobs_to_run) {
        // IMPORTANT: job must be put into running_job_map before any
        // time-consuming operation, otherwise StepStatusChange RPC will come
        // earlier before job is put into running_job_map.
        g_embedded_db_client->UpdateRuntimeAttrOfJob(txn_id, job->JobDbId(),
                                                     job->RuntimeAttr());
      }

      ok = g_embedded_db_client->CommitVariableDbTransaction(txn_id);
      if (!ok) {
        CRANE_ERROR("Embedded database failed to commit manual transaction.");
        jobs_failed = std::move(jobs_to_run);
      }

      for (auto& job : jobs_to_run) {
        job->SetPrimaryStepStatus(crane::grpc::JobStatus::Invalid);
        std::unique_ptr daemon_step = std::make_unique<DaemonStepInCtld>();
        daemon_step->InitFromJob(*job);
        step_in_ctld_vec.push_back(daemon_step.get());
        job->SetDaemonStep(std::move(daemon_step));
      }

      begin = std::chrono::steady_clock::now();
      if (!g_embedded_db_client->AppendSteps(step_in_ctld_vec)) {
        jobs_failed.insert(jobs_failed.end(),
                           std::make_move_iterator(jobs_to_run.begin()),
                           std::make_move_iterator(jobs_to_run.end()));
        jobs_to_run.clear();
        CRANE_ERROR("Failed to append steps to embedded database.");
      } else {
        for (auto& job : jobs_to_run) {
          auto* daemon_step = job->DaemonStep();
          for (CranedId const& craned_id : job->CranedIds()) {
            craned_alloc_job_map[craned_id].push_back(
                daemon_step->GetJobToD(craned_id));
          }
          for (const auto& craned_id : daemon_step->CranedIds())
            craned_alloc_steps[craned_id].emplace_back(
                daemon_step->GetStepToD(craned_id));
        }
      }
      db_span.End();
      end = std::chrono::steady_clock::now();
      CRANE_TRACE(
          "Append steps to embedded DB costed {} ms",
          std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
              .count());

      begin = std::chrono::steady_clock::now();
      // FIXME: Put jobs to running map before sending RPC to craned, or
      // StatusChange will unable to lookup the jobs.
      CRANE_TRACE_CHILD_NAMED(rpc_aj_span, sched_cycle,
                              "scheduling/rpc_alloc_jobs");
      rpc_aj_span.SetAttribute(
          "craned_count", static_cast<int64_t>(craned_alloc_job_map.size()));

      // Build job traceparent map for lifecycle-linked alloc spans
      std::unordered_map<job_id_t, std::string> alloc_traceparents;
      for (auto& job : jobs_to_run) {
        alloc_traceparents[job->JobId()] = job->Traceparent();
      }

      std::latch alloc_job_latch(craned_alloc_job_map.size());
      for (auto&& iter : craned_alloc_job_map) {
        CranedId const& craned_id = iter.first;
        std::vector<crane::grpc::JobToD>& jobs = iter.second;
        const auto task_enqueue_time = std::chrono::steady_clock::now();
        const size_t job_count = jobs.size();
        const CranedId diag_craned_id = craned_id;
        const job_id_t first_job_id = jobs.empty() ? 0 : jobs.front().job_id();
        const job_id_t last_job_id = jobs.empty() ? 0 : jobs.back().job_id();

        m_rpc_worker_pool_->detach_task([&, diag_craned_id, task_enqueue_time,
                                         job_count, first_job_id, last_job_id] {
          const auto task_start_time = std::chrono::steady_clock::now();
          const auto task_wait_ms =
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  task_start_time - task_enqueue_time)
                  .count();
          auto stub = g_craned_keeper->GetCranedStub(craned_id);
          if (stub == nullptr || stub->Invalid()) {
            CRANE_ERROR(
                "AllocJobsDiag craned_id={} job_count={} first_job_id={} "
                "last_job_id={} task_wait_ms={} rpc_status=craned_down "
                "failed_job_count={}",
                diag_craned_id, job_count, first_job_id, last_job_id,
                task_wait_ms, job_count);
            CRANE_TRACE(
                "AllocJobs for jobs [{}] to {} failed: Craned down.",
                absl::StrJoin(
                    jobs | std::views::transform(
                               [](const crane::grpc::JobToD& job_to_d) {
                                 return std::to_string(job_to_d.job_id());
                               }),
                    ","),
                craned_id);
            absl::MutexLock lk(&thread_pool_mtx);
            for (const auto& job_to_d : jobs)
              alloc_job_failed_job_id_set.emplace(job_to_d.job_id());
            alloc_job_latch.count_down();
            return;
          }
          auto err = stub->AllocJobs(jobs);
          if (err.has_value() && err->failed_job_ids().empty()) {
            const char* log_status = "success";
            if (task_wait_ms > 1000) {
              CRANE_WARN(
                  "AllocJobsDiag craned_id={} job_count={} first_job_id={} "
                  "last_job_id={} task_wait_ms={} rpc_status={} "
                  "failed_job_count=0",
                  diag_craned_id, job_count, first_job_id, last_job_id,
                  task_wait_ms, log_status);
            } else {
              CRANE_TRACE(
                  "AllocJobsDiag craned_id={} job_count={} first_job_id={} "
                  "last_job_id={} task_wait_ms={} rpc_status={} "
                  "failed_job_count=0",
                  diag_craned_id, job_count, first_job_id, last_job_id,
                  task_wait_ms, log_status);
            }
            alloc_job_latch.count_down();
            return;
          }
          if (!err.has_value()) {
            CRANE_TRACE(
                "AllocJobs for jobs [{}] to {} failed: Rpc failure.",
                absl::StrJoin(
                    jobs | std::views::transform(
                               [](const crane::grpc::JobToD& job_to_d) {
                                 return std::to_string(job_to_d.job_id());
                               }),
                    ","),
                craned_id);

            thread_pool_mtx.Lock();
            for (const auto& job_to_d : jobs)
              alloc_job_failed_job_id_set.emplace(job_to_d.job_id());
            thread_pool_mtx.Unlock();
          } else {
            CRANE_ERROR("AllocJobs for jobs [{}] to {} failed by Craned.",
                        absl::StrJoin(err->failed_job_ids(), ","), craned_id);

            thread_pool_mtx.Lock();
            for (const auto job_id : err->failed_job_ids())
              alloc_job_failed_job_id_set.emplace(job_id);
            thread_pool_mtx.Unlock();
          }

          // If jobs in task_uid_pairs failed to start, they will be moved to
          // the completed jobs and do the following steps:
          // 1. call g_meta_container->FreeResources() for the failed jobs.
          // 2. Release all cgroups related to these failed jobs.
          // 3. Move these jobs to the completed queue.
          CRANE_ERROR("Craned #{} failed when AllocJobs.", craned_id);

          alloc_job_latch.count_down();
        });
      }
      const auto latch_wait_begin = std::chrono::steady_clock::now();
      alloc_job_latch.wait();
      const auto latch_wait_end = std::chrono::steady_clock::now();
      const auto latch_wait_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              latch_wait_end - latch_wait_begin)
              .count();
      if (latch_wait_ms > 1000) {
        CRANE_WARN("AllocJobsDiag latch_wait_ms={} craned_count={}",
                   latch_wait_ms, craned_alloc_job_map.size());
      } else {
        CRANE_TRACE("AllocJobsDiag latch_wait_ms={} craned_count={}",
                    latch_wait_ms, craned_alloc_job_map.size());
      }
      rpc_aj_span.End();
      end = std::chrono::steady_clock::now();
      CRANE_TRACE(
          "Alloc job costed {} ms",
          std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
              .count());

      begin = std::chrono::steady_clock::now();
      CRANE_TRACE_CHILD_NAMED(rpc_as_span, sched_cycle,
                              "scheduling/rpc_alloc_steps");
      rpc_as_span.SetAttribute("craned_count",
                               static_cast<int64_t>(craned_alloc_steps.size()));

      for (auto it = craned_alloc_steps.begin();
           it != craned_alloc_steps.end();) {
        auto& steps = it->second;
        std::vector<crane::grpc::StepToD> filtered_steps;
        std::erase_if(steps, [&](const crane::grpc::StepToD& step) {
          if (!alloc_job_failed_job_id_set.contains(step.job_id()))
            return false;
          filtered_steps.emplace_back(step);
          return true;
        });
        if (!filtered_steps.empty()) {
          CRANE_ERROR(
              "Filtered AllocSteps [{}] to {} because AllocJobs failed.",
              util::StepToDRangeIdString(filtered_steps), it->first);
        }
        if (steps.empty())
          it = craned_alloc_steps.erase(it);
        else
          ++it;
      }

      std::vector<JobInCtld*> jobs_created;
      jobs_created.reserve(jobs_to_run.size());
      for (auto& job : jobs_to_run) {
        if (!job) continue;
        if (alloc_job_failed_job_id_set.contains(job->JobId())) {
          for (const auto& craned_id : job->CranedIds()) {
            sched_loop_jobs_to_free[craned_id].emplace_back(job->JobId());
          }
          jobs_failed.emplace_back(std::move(job));
          continue;
        }

        jobs_created.emplace_back(job.get());
        m_running_job_map_.emplace(job->JobId(), std::move(job));
      }
      jobs_to_run.clear();

      std::latch alloc_step_latch(craned_alloc_steps.size());
      for (const auto& craned_id : craned_alloc_steps | std::views::keys) {
        m_rpc_worker_pool_->detach_task([&, craned_id] {
          auto stub = g_craned_keeper->GetCranedStub(craned_id);
          auto& steps = craned_alloc_steps[craned_id];
          CRANE_TRACE("Send AllocSteps for [{}] steps to {}",
                      util::StepToDRangeIdString(steps), craned_id);

          if (stub == nullptr || stub->Invalid()) {
            thread_pool_mtx.Lock();
            for (const auto& step_to_d : steps)
              alloc_step_failed_job_id_set.emplace(step_to_d.job_id());
            thread_pool_mtx.Unlock();

            CRANE_DEBUG("AllocSteps for steps [{}] to {} failed: Craned down.",
                        util::StepToDRangeIdString(steps), craned_id);
            auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
            for (const auto& step_to_d : steps) {
              StepCompletingAndStatusChangeAsync(
                  step_to_d.job_id(), step_to_d.step_id(), craned_id,
                  crane::grpc::JobStatus::Failed, ExitCode::EC_CRANED_DOWN,
                  "CranedDown", now);
            }
            alloc_step_latch.count_down();
            return;
          }

          auto err = stub->AllocSteps(steps);
          if (err.has_value() && err->failed_job_step_ids_map().empty()) {
            alloc_step_latch.count_down();
            return;
          }
          if (!err.has_value()) {
            CRANE_DEBUG("AllocSteps for steps [{}] to {} failed: {}.",
                        util::StepToDRangeIdString(steps), craned_id,
                        CraneErrStr(err.error()));

            thread_pool_mtx.Lock();
            for (const auto& step_to_d : steps)
              alloc_step_failed_job_id_set.emplace(step_to_d.job_id());
            thread_pool_mtx.Unlock();
            auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
            for (const auto& step_to_d : steps) {
              StepCompletingAndStatusChangeAsync(
                  step_to_d.job_id(), step_to_d.step_id(), craned_id,
                  crane::grpc::JobStatus::Failed, ExitCode::EC_RPC_ERR,
                  "AllocStepsRpcError", now);
            }
          } else {
            std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
                failed_steps;
            auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
            thread_pool_mtx.Lock();
            for (const auto& [job_id, step_ids] :
                 err->failed_job_step_ids_map()) {
              alloc_step_failed_job_id_set.emplace(job_id);
              failed_steps[job_id].insert(step_ids.steps().begin(),
                                          step_ids.steps().end());
            }
            thread_pool_mtx.Unlock();
            ReportAllocStepsRejected_(craned_id, *err, ExitCode::EC_RPC_ERR,
                                      "AllocStepsRejected", now);
            CRANE_ERROR("AllocSteps for steps [{}] to {} failed by Craned.",
                        util::JobStepsToString(failed_steps), craned_id);
          }

          // Daemon AllocSteps failures are fed back into StepStatusChange.
          // The state machine owns step cleanup, job finalization and FreeJobs.
          CRANE_ERROR("Craned #{} failed when AllocSteps.", craned_id);

          alloc_step_latch.count_down();
        });
      }
      alloc_step_latch.wait();
      rpc_as_span.End();
      end = std::chrono::steady_clock::now();
      CRANE_TRACE(
          "Alloc daemon steps costed {} ms",
          std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
              .count());

      begin = std::chrono::steady_clock::now();

      // Jobs that passed AllocJobs were moved to running map before AllocSteps
      // so synthetic AllocSteps failures can be handled by StepStatusChange.
      // Keep the original success side effects here and only run them for jobs
      // whose daemon AllocSteps completed on all requested nodes.
      for (auto* job : jobs_created) {
        if (alloc_step_failed_job_id_set.contains(job->JobId())) {
          CRANE_ERROR(
              "[Job #{}] daemon AllocSteps failed; skip job-start callbacks "
              "and let StepStatusChange finish cleanup.",
              job->JobId());
          continue;
        }
        if (job->IsArrayChild() && job->ArrayJobId().has_value()) {
          // Keep the parent deadline timer until the array finalizes.
          m_array_manager_->OnChildStarted(job);
        }
        job->TriggerDependencyEvents(crane::grpc::DependencyType::AFTER,
                                     job->StartTime());
        // Start CraneCtld prolog after daemon allocation succeeded.
        // Sets m_ctld_prolog_pending_ on DaemonStep if prolog is configured.
        StartCraneCtldPrologThread(job);
      }

      sched_cycle.SetAttribute("running_job_count_end",
                               static_cast<int64_t>(m_running_job_map_.size()));
      sched_cycle.SetAttribute("allocated_success_count",
                               static_cast<int64_t>(jobs_created.size()));
      sched_cycle.SetAttribute("allocated_failed_count",
                               static_cast<int64_t>(jobs_failed.size()));

      end = std::chrono::steady_clock::now();
      CRANE_TRACE(
          "Run job-start callbacks costed {} ms",
          std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
              .count());

      begin = std::chrono::steady_clock::now();

      // TODO: Refactor here! Add filter chain for post-scheduling stage.
      absl::Time post_sched_time_point = absl::Now();
      for (auto const& craned_id : craned_alloc_job_map | std::views::keys) {
        auto node = g_meta_container->GetCranedMetaPtr(craned_id);
        if (node) node->last_busy_time = post_sched_time_point;
      }

      sched_cycle.SetAttribute("allocated_count",
                               static_cast<int64_t>(jobs_created.size()));
      sched_cycle.SetAttribute("failed_count",
                               static_cast<int64_t>(jobs_failed.size()));

      schedule_end = end;
      CRANE_TRACE(
          "Scheduling {} pending jobs. {} get scheduled. Time elapsed: {}ms",
          num_jobs_single_schedule, num_jobs_single_execution,
          std::chrono::duration_cast<std::chrono::milliseconds>(schedule_end -
                                                                schedule_begin)
              .count());

      // Note: If unlock pending_map here, jobs may be unable to be find
      // before transferring to DB.
      if (!jobs_failed.empty()) {
        // Then handle failed jobs in `jobs_failed_to_create_cg` if there's
        // any.
        begin = std::chrono::steady_clock::now();

        for (auto& job : jobs_failed) {
          for (CranedId const& craned_id : job->CranedIds())
            g_meta_container->FreeResourceFromNode(craned_id, job->JobId());
          if (job->reservation != "")
            g_meta_container->FreeResourceFromResv(
                job->reservation, job->ReservationCreationOrder(),
                job->JobId());
          g_account_meta_container->FreeMetaResource(*job);
          if (!job->licenses_count.empty())
            g_license_manager->FreeLicense(job->licenses_count);
          LockGuard indexes_guard(&m_job_indexes_mtx_);
          for (const CranedId& craned_id : job->CranedIds()) {
            m_node_to_jobs_map_[craned_id].erase(job->JobId());
            if (m_node_to_jobs_map_[craned_id].empty()) {
              m_node_to_jobs_map_.erase(craned_id);
            }
          }
        }

        // Move failed jobs to the completed queue.
        std::unordered_set<JobInCtld*> failed_job_raw_ptrs;
        std::vector<ArrayManager::FinalizedArrayParent>
            failed_final_array_parents;
        for (const auto& job : jobs_failed) {
          failed_job_raw_ptrs.emplace(job.get());
        }
        for (auto& job : jobs_failed) {
          job->SetStatus(crane::grpc::Failed);
          job->SetExitCode(ExitCode::EC_CGROUP_ERR);
          const absl::Time end_time = absl::Now();
          if (job->IsArrayChild()) {
            // Allocation failed before the child ever started; keep start_time
            // unset in EmbeddedDB so recovery replay does not treat the
            // pre-RPC scheduling timestamp as a parent start.
            job->SetStartTimeByUnixSecond(0);
          }
          job->SetEndTime(end_time);
          if (job->IsArrayChild() && job->ArrayJobId().has_value()) {
            auto parents = m_array_manager_->OnChildTerminal(
                job.get(), failed_job_raw_ptrs);
            failed_final_array_parents.insert(
                failed_final_array_parents.end(),
                std::make_move_iterator(parents.begin()),
                std::make_move_iterator(parents.end()));
          }
        }
        SpliceFinalArrayParentsFromPendingMapNoLock_(
            failed_final_array_parents);
        sched_loop_final_array_parents.insert(
            sched_loop_final_array_parents.end(),
            std::make_move_iterator(failed_final_array_parents.begin()),
            std::make_move_iterator(failed_final_array_parents.end()));
        ProcessFinalJobs_(failed_job_raw_ptrs);
        for (auto& job : jobs_failed) {
          job->TriggerDependencyEvents(crane::grpc::DependencyType::AFTER,
                                       job->EndTime());
          job->TriggerTerminalDependencyEvents(job->EndTime());
        }

        // No daemon/primary step will report completion for these jobs. Close
        // the existing frontend cancellation handshake and release its tracking
        // entry before destroying the callbacks stored in the job.
        for (const auto& job : jobs_failed) {
          if (!job->IsInteractive()) continue;
          auto& meta = std::get<InteractiveMeta>(job->meta);
          const bool send_completion_ack = meta.has_been_cancelled_on_front_end;
          meta.has_been_cancelled_on_front_end = true;
          g_thread_pool->detach_task(
              [cancel = meta.cb_step_cancel, complete = meta.cb_step_completed,
               cfored = meta.cfored_name, job_id = job->JobId(),
               send_completion_ack, status = job->Status(),
               exit_code = job->ExitCode()] {
                if (!send_completion_ack)
                  cancel({job_id, kPrimaryStepId, status, exit_code});
                complete({job_id, kPrimaryStepId, send_completion_ack, cfored,
                          status, exit_code});
              });
        }

        // Failed jobs have been handled properly. Free them explicitly.
        jobs_failed.clear();

        end = std::chrono::steady_clock::now();
        CRANE_TRACE(
            "Handling failed jobs costed {} ms",
            std::chrono::duration_cast<std::chrono::milliseconds>(end - begin)
                .count());
      }
    } else {
      m_pending_map_cached_size_.store(m_pending_job_map_.size(),
                                       std::memory_order::release);
      m_pending_job_map_mtx_.Unlock();
    }

    // Persistence & plugin RPC for finalized array parents must run after all
    // scheduler locks are released.
    if (!sched_loop_final_array_parents.empty()) {
      ArrayManager::ProcessFinalParents(sched_loop_final_array_parents);
    }
    for (auto& [craned_id, jobs] : sched_loop_jobs_to_free) {
      m_rpc_worker_pool_->detach_task([craned_id, jobs = std::move(jobs)] {
        auto stub = g_craned_keeper->GetCranedStub(craned_id);
        if (stub && !stub->Invalid()) {
          auto err = stub->FreeJobs(jobs);
          if (err != CraneErrCode::SUCCESS) {
            CRANE_ERROR(
                "Failed to compensate AllocJobs failure with FreeJobs for [{}] "
                "on Node {}",
                absl::StrJoin(jobs, ","), craned_id);
          }
        } else {
          CRANE_ERROR(
              "Failed to compensate AllocJobs failure with FreeJobs for [{}] "
              "on Node {}, stub invalid",
              absl::StrJoin(jobs, ","), craned_id);
        }
      });
    }

    std::this_thread::sleep_for(
        std::chrono::milliseconds(kJobScheduleIntervalMs));
  }
}

void JobScheduler::StepScheduleThread_() {
  util::SetCurrentThreadName("StepSchedThread");
  while (!m_thread_stop_) {
    {
      absl::MutexLock running_lk(&m_running_job_map_mtx_);
      JobAffinityInitQueueElem affinity_init;
      while (m_job_affinity_init_queue_.try_dequeue(affinity_init)) {
        const auto& [craned_id, cpu_numa_map] = affinity_init;
        LockGuard indexes_guard(&m_job_indexes_mtx_);
        auto it = m_node_to_jobs_map_.find(craned_id);
        if (it == m_node_to_jobs_map_.end()) continue;
        for (job_id_t job_id : it->second) {
          auto job = m_running_job_map_.find(job_id);
          if (job != m_running_job_map_.end())
            job->second->InitAffinityManager(craned_id, cpu_numa_map);
        }
      }
      absl::MutexLock step_lk(&m_step_num_mutex_);
      if (!m_job_pending_step_num_map_.empty()) {
        std::vector<job_id_t> jobs_to_remove;
        std::vector<CommonStepInCtld*> scheduled_steps;
        for (auto& [job_id, step_num] : m_job_pending_step_num_map_) {
          // TODO: schedule here
          auto rn_iter = m_running_job_map_.find(job_id);
          if (rn_iter != m_running_job_map_.end()) {
            auto& job = rn_iter->second;
            auto popped_cnt = job->SchedulePendingSteps(&scheduled_steps);
            if ((m_job_pending_step_num_map_[job_id] -= popped_cnt) == 0) {
              jobs_to_remove.push_back(job_id);
            }
          } else {
            jobs_to_remove.push_back(job_id);
            CRANE_ERROR("Job #{} not in Rn queue for step scheduling", job_id);
          }
        }

        for (auto job_id : jobs_to_remove) {
          m_job_pending_step_num_map_.erase(job_id);
        }
        CRANE_TRACE("StepScheduleThread_ scheduled {} steps",
                    scheduled_steps.size());

        auto now = google::protobuf::util::TimeUtil::GetCurrentTime();

        std::unordered_set<CommonStepInCtld*> db_update_failed_steps;
        std::vector<std::tuple<job_id_t, step_id_t, CranedId>>
            db_update_failed_step_nodes;
        for (const auto& step : scheduled_steps) {
          if (!g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
                  0, step->StepDbId(), step->RuntimeAttr())) {
            CRANE_ERROR(
                "[Step #{}.{}] Failed to update step in embedded database.",
                step->job_id, step->StepId());
            db_update_failed_steps.emplace(step);
            for (const auto& craned_id : step->ExecutionNodes()) {
              db_update_failed_step_nodes.emplace_back(
                  step->job_id, step->StepId(), craned_id);
            }
          }
        }

        absl::flat_hash_map<CranedId, std::vector<crane::grpc::StepToD>>
            craned_alloc_steps;
        for (auto* step : scheduled_steps) {
          if (db_update_failed_steps.contains(step)) continue;
          // Register before supervisors start. Endpoint announcements only
          // modify existing entries, so a late RPC cannot resurrect a step
          // after its terminal cleanup erases the rendezvous state.
          RegisterMpiEndpoints_(*step);
          for (const auto& craned_id : step->CranedIds()) {
            craned_alloc_steps[craned_id].emplace_back(
                step->GetStepToD(craned_id));
          }
        }

        // Collect traceparents from running jobs for step scheduling trace
        std::unordered_map<job_id_t, std::string> step_traceparents;
        for (auto* step : scheduled_steps) {
          if (!step_traceparents.contains(step->job_id)) {
            auto it = m_running_job_map_.find(step->job_id);
            if (it != m_running_job_map_.end())
              step_traceparents[step->job_id] = it->second->Traceparent();
          }
        }

        // Trace step scheduling (fills the gap between crun completions)
        for (auto* step : scheduled_steps) {
          auto tp_it = step_traceparents.find(step->job_id);
          if (tp_it != step_traceparents.end()) {
            CRANE_TRACE_SCOPE_FROM_REMOTE(sched_span, "step/schedule",
                                          tp_it->second);
            sched_span.SetAttribute("job_id", step->job_id);
            sched_span.SetAttribute("step_id", step->StepId());
          }
        }

        for (const auto& [job_id, step_id, craned_id] :
             db_update_failed_step_nodes) {
          StepCompletingAndStatusChangeAsync(job_id, step_id, craned_id,
                                             crane::grpc::JobStatus::Failed, 0,
                                             "DbUpdateError", now);
        }

        Mutex thread_pool_mtx;
        std::latch alloc_step_latch(craned_alloc_steps.size());
        for (const auto& craned_id : craned_alloc_steps | std::views::keys) {
          m_rpc_worker_pool_->detach_task([&, craned_id] {
            auto stub = g_craned_keeper->GetCranedStub(craned_id);
            auto& steps = craned_alloc_steps[craned_id];

            if (stub == nullptr || stub->Invalid()) {
              thread_pool_mtx.Lock();
              for (const auto& step : steps)
                StepCompletingAndStatusChangeAsync(
                    step.job_id(), step.step_id(), craned_id,
                    crane::grpc::JobStatus::Failed, 0, "CranedDown", now);

              thread_pool_mtx.Unlock();

              CRANE_DEBUG(
                  "AllocSteps for steps [{}] to {} failed: Craned down.",
                  util::StepToDRangeIdString(steps), craned_id);
              alloc_step_latch.count_down();
              return;
            }

            auto err = stub->AllocSteps(steps);
            if (err.has_value() && err->failed_job_step_ids_map().empty()) {
              alloc_step_latch.count_down();
              return;
            }
            thread_pool_mtx.Lock();
            if (!err.has_value()) {
              CRANE_DEBUG("AllocSteps for steps [{}] to {} failed: {}.",
                          util::StepToDRangeIdString(steps), craned_id,
                          CraneErrStr(err.error()));

              for (const auto& step : steps)
                StepCompletingAndStatusChangeAsync(
                    step.job_id(), step.step_id(), craned_id,
                    crane::grpc::JobStatus::Failed, 0, "AllocRpcError", now);
            } else {
              std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
                  failed_steps;
              for (const auto& [job_id, step_ids] :
                   err->failed_job_step_ids_map()) {
                failed_steps[job_id].insert(step_ids.steps().begin(),
                                            step_ids.steps().end());
              }
              ReportAllocStepsRejected_(craned_id, *err, 0, "AllocRejected",
                                        now);
              CRANE_ERROR("AllocSteps for steps [{}] to {} failed by Craned.",
                          util::JobStepsToString(failed_steps), craned_id);
            }
            thread_pool_mtx.Unlock();
            CRANE_ERROR("Craned #{} failed when AllocSteps.", craned_id);

            alloc_step_latch.count_down();
          });
        }
        alloc_step_latch.wait();
      }
    }
    std::this_thread::sleep_for(100ms);
  }
}

std::future<CraneExpected<job_id_t>> JobScheduler::SubmitJobAsync(
    std::unique_ptr<JobInCtld> job) {
  std::promise<CraneExpected<job_id_t>> promise;
  std::future<CraneExpected<job_id_t>> future = promise.get_future();

  m_submit_job_queue_.enqueue({std::move(job), std::move(promise)});
  m_submit_job_async_handle_->send();

  return std::move(future);
}

std::future<CraneExpected<step_id_t>> JobScheduler::SubmitStepAsync(
    std::unique_ptr<CommonStepInCtld> step) {
  std::promise<CraneExpected<step_id_t>> promise;
  std::future<CraneExpected<step_id_t>> future = promise.get_future();

  m_submit_step_queue_.enqueue({std::move(step), std::move(promise)});
  m_submit_step_async_handle_->send();

  return std::move(future);
}

void JobScheduler::CreateDeadlineTimerCb_() {
  uvw_deadline_loop->update();
  absl::Time now = absl::Now();
  using DeadlineTimerQueueElem = std::pair<job_id_t, int64_t>;
  DeadlineTimerQueueElem elem;
  bool enqueued_expired = false;
  while (m_job_deadline_timer_create_queue_.try_dequeue(elem)) {
    job_id_t job_id = elem.first;
    int64_t deadline_time = elem.second;

    auto it = m_deadline_timer_map_.find(job_id);
    if (it != m_deadline_timer_map_.end()) {
      it->second->close();
      it->second.reset();
      m_deadline_timer_map_.erase(it);
    }

    if (deadline_time <= absl::ToUnixSeconds(now)) {
      CRANE_ERROR("Job #{}'s deadline is earlier than now", job_id);
      m_job_deadline_timer_queue_.enqueue(job_id);
      enqueued_expired = true;
      continue;
    }

    auto deadline_timer = uvw_deadline_loop->resource<uvw::timer_handle>();
    deadline_timer->on<uvw::timer_event>(
        [this, job_id](const uvw::timer_event&, uvw::timer_handle& h) {
          CRANE_TRACE("Pending job #{} reaches its deadline", job_id);
          DelDeadlineTimer_(job_id);
          m_job_deadline_timer_queue_.enqueue(job_id);
          m_job_deadline_timer_async_handle_->send();
        });

    deadline_timer->start(
        std::chrono::seconds(deadline_time - absl::ToUnixSeconds(now)),
        std::chrono::seconds(0));

    m_deadline_timer_map_.emplace(job_id, deadline_timer);
  }
  if (enqueued_expired) m_job_deadline_timer_async_handle_->send();
}

void JobScheduler::DelDeadlineTimer_(job_id_t job_id) {
  auto it = m_deadline_timer_map_.find(job_id);
  if (it != m_deadline_timer_map_.end()) {
    it->second->close();
    it->second.reset();
    m_deadline_timer_map_.erase(it);
  }
}

void JobScheduler::DelDeadlineTimerCb_() {
  job_id_t job_id;
  while (m_job_deadline_timer_del_queue_.try_dequeue(job_id)) {
    DelDeadlineTimer_(job_id);
  }
}

void JobScheduler::CancelDeadlineJobCb_() {
  job_id_t job_id;
  std::vector<DeadlineTimerQueueElem> timers_to_rearm;
  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    while (m_job_deadline_timer_queue_.try_dequeue(job_id)) {
      auto pd_it = m_pending_job_map_.find(job_id);
      if (pd_it == m_pending_job_map_.end()) continue;
      if (!IsPendingJobDeadlineExpired(*pd_it->second, absl::Now())) {
        if (pd_it->second->deadline_time !=
                absl::FromUnixSeconds(kJobMaxTimeStampSec) &&
            !m_deadline_timer_map_.contains(job_id)) {
          timers_to_rearm.emplace_back(
              job_id, absl::ToUnixSeconds(pd_it->second->deadline_time));
        }
        continue;
      }

      if (m_array_manager_->IsRegisteredParent(job_id)) {
        CancelArrayParentNoLock_(job_id, crane::grpc::Deadline,
                                 ExitCode::EC_REACHED_DEADLINE, false);
        continue;
      }

      auto& job = pd_it->second;
      m_cancel_job_queue_.enqueue(CancelPendingJobQueueElem{
          .job = std::move(job),
          .finish_status = crane::grpc::JobStatus::Deadline});
      m_pending_job_map_.erase(pd_it);
    }
    if (!timers_to_rearm.empty()) {
      m_job_deadline_timer_create_queue_.enqueue_bulk(timers_to_rearm.data(),
                                                      timers_to_rearm.size());
    }
  }
  if (!timers_to_rearm.empty() && m_job_deadline_timer_create_async_handle_) {
    m_job_deadline_timer_create_async_handle_->send();
  }
  m_cancel_job_async_handle_->send();
}

std::future<CraneErrCode> JobScheduler::HoldReleaseJobAsync(job_id_t job_id,
                                                            int64_t secs,
                                                            bool by_admin) {
  std::promise<CraneErrCode> promise;
  std::future<CraneErrCode> future = promise.get_future();

  m_job_timer_queue_.enqueue(
      {std::make_tuple(job_id, secs, by_admin), std::move(promise)});
  m_job_timeout_async_handle_->send();

  return std::move(future);
}

// TODO: Refactor to "collect jobs by condition, then apply changes per
// pd/rn state". The current flow looks up a single job_id and branches on
// pending/running/array-parent inline. A cleaner structure would be:
//   1) Resolve the input condition (job_id, array task filters, etc.) into
//      a set of affected jobs (parent + materialized children when needed).
//   2) Apply pd-specific changes (deadline timer, reservation checks at
//      submit-time semantics) and rn-specific changes (RPC to executing
//      craneds) separately based on each job's state.
CraneRichError JobScheduler::ChangeJobTimeConstraint(
    job_id_t job_id, std::optional<int64_t> time_limit_seconds,
    std::optional<int64_t> deadline_time) {
  absl::Time now = absl::Now();
  bool is_pending = false;
  bool is_array_parent = false;
  std::optional<absl::Time> absl_deadline_time =
      deadline_time.transform(absl::FromUnixSeconds);

  if (absl_deadline_time && absl_deadline_time <= now) {
    return FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, "");
  }
  if (time_limit_seconds &&
      !CheckIfTimeLimitSecIsValid(time_limit_seconds.value()))
    return FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, "");

  struct RunningConstraintSyncTarget {
    job_id_t job_id;
    std::vector<CranedId> craned_ids;
    std::optional<int64_t> node_time_limit_seconds;
    std::optional<int64_t> node_deadline_time;
    absl::Duration committed_time_limit;
    absl::Time committed_deadline;
  };
  std::vector<RunningConstraintSyncTarget> running_jobs_craneds;

  {
    // Lock hierarchy: m_step_runtime_mtx_ -> m_pending_job_map_mtx_ ->
    // m_running_job_map_mtx_.
    std::unique_lock persistence_guard(m_step_runtime_mtx_);
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);

    is_pending = false;
    is_array_parent = false;
    running_jobs_craneds.clear();

    JobInCtld* job = nullptr;
    bool found = false;

    auto pd_iter = m_pending_job_map_.find(job_id);
    if (pd_iter != m_pending_job_map_.end()) {
      found = true, is_pending = true, job = pd_iter->second.get();
      if (job->IsArrayParent()) {
        if (!m_array_manager_->IsRegisteredParent(job_id)) {
          CRANE_ERROR(
              "Array parent #{} is in the pending map but missing ArrayMeta.",
              job_id);
          return FormatRichErr(CraneErrCode::ERR_NON_EXISTENT, "");
        }
        is_array_parent = true;
      }

      if (job->reservation != "") {
        auto resv_meta = g_meta_container->GetResvMetaPtr(job->reservation);
        if (!resv_meta ||
            resv_meta->creation_order != job->ReservationCreationOrder())
          return FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                               "Reservation instance '{}' no longer exists",
                               job->reservation);
        auto resv_end_time = resv_meta->end_time;
        if (!resv_meta->flex && time_limit_seconds &&
            resv_end_time <=
                absl::Now() + absl::Seconds(time_limit_seconds.value())) {
          CRANE_DEBUG("Job #{}'s time limit exceeds reservation end time",
                      job_id);
          return FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "Requested time limit extends beyond end time {} of reservation "
              "'{}'",
              absl::FormatTime(resv_end_time), job->reservation);
        }
        if (!resv_meta->flex && absl_deadline_time &&
            resv_end_time <= absl_deadline_time.value()) {
          CRANE_DEBUG("Job #{}'s deadline time exceeds reservation end time",
                      job_id);
          return FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "Deadline {} extends beyond end time {} of reservation '{}'",
              absl::FormatTime(absl_deadline_time.value()),
              absl::FormatTime(resv_end_time), job->reservation);
        }
      }
    }
    if (!found) {
      auto rn_iter = m_running_job_map_.find(job_id);
      if (rn_iter != m_running_job_map_.end()) {
        found = true, job = rn_iter->second.get();
      }
    }

    if (!found) {
      CRANE_DEBUG("Job #{} not in Pd/Rn queue for time limit change!", job_id);
      return FormatRichErr(CraneErrCode::ERR_NON_EXISTENT, "");
    }
    if (IsFinishedStepStatus(job->Status())) {
      CRANE_DEBUG("Job #{} is already terminal (status {}) for time limit edit",
                  job_id, static_cast<int>(job->Status()));
      return FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                           "Job #{} has already terminated", job_id);
    }

    std::vector<JobInCtld*> jobs_to_update{job};

    // Time constraint changes on array parent propagate only to running
    // materialized children. Future children inherit from the parent when
    // they are materialized.
    if (is_array_parent) {
      for (job_id_t child_job_id :
           m_array_manager_->UnfinishedChildJobIdsForParent(job_id)) {
        auto child_it = m_running_job_map_.find(child_job_id);
        if (child_it == m_running_job_map_.end()) continue;
        JobInCtld* child = child_it->second.get();

        jobs_to_update.emplace_back(child);
      }
    }

    std::vector<std::pair<JobInCtld*, crane::grpc::JobToCtld>> pending_updates;
    std::vector<std::tuple<JobInCtld*, absl::Time, absl::Duration>>
        end_time_updates;
    pending_updates.reserve(jobs_to_update.size());
    end_time_updates.reserve(jobs_to_update.size());
    // FIXME: Primary step time metadata may show stale values after job-level
    // time constraint changes.
    for (JobInCtld* target : jobs_to_update) {
      absl::Duration new_time_limit =
          time_limit_seconds ? absl::Seconds(time_limit_seconds.value())
                             : target->time_limit;
      absl::Time new_deadline =
          absl_deadline_time.value_or(target->deadline_time);

      crane::grpc::JobToCtld job_to_ctld = target->JobToCtld();
      if (time_limit_seconds) {
        job_to_ctld.mutable_time_limit()->set_seconds(
            time_limit_seconds.value());
      }
      if (absl_deadline_time) {
        job_to_ctld.mutable_deadline_time()->set_seconds(
            absl::ToUnixSeconds(absl_deadline_time.value()));
      }
      pending_updates.emplace_back(target, std::move(job_to_ctld));

      const bool target_is_running_entry = !(target == job && is_pending);
      if (target_is_running_entry) {
        const absl::Duration suspended_duration =
            SuspendedDurationForTimeConstraintChange_(*target);
        absl::Time new_end_time = EffectiveJobEndTimeAfterTimeConstraintChange_(
            *target, new_time_limit, new_deadline);
        if (auto err = g_meta_container->CheckReservationEndTime(
                target->reservation, target->ReservationCreationOrder(),
                target->AllocatedRes(), target->EndTime(), new_end_time);
            err.code() != CraneErrCode::SUCCESS)
          return err;
        end_time_updates.emplace_back(target, new_end_time, suspended_duration);
        const bool resync = target->NeedsLegacyTimeConstraintResync();
        std::optional<int64_t> node_time_limit_seconds;
        if (time_limit_seconds || resync) {
          node_time_limit_seconds =
              new_time_limit >= absl::Seconds(kJobMaxTimeLimitSec)
                  ? kJobMaxTimeLimitSec
                  : absl::ToInt64Seconds(new_time_limit);
        }
        std::optional<int64_t> node_deadline_time = deadline_time;
        if (!node_deadline_time && resync) {
          node_deadline_time = absl::ToUnixSeconds(new_deadline);
        }
        running_jobs_craneds.push_back(
            {.job_id = target->JobId(),
             .craned_ids = target->executing_craned_ids,
             .node_time_limit_seconds = node_time_limit_seconds,
             .node_deadline_time = node_deadline_time,
             .committed_time_limit = new_time_limit,
             .committed_deadline = new_deadline});
      }
    }

    txn_id_t fixed_txn_id{0};
    if (!g_embedded_db_client->BeginFixedDbTransaction(&fixed_txn_id)) {
      CRANE_ERROR(
          "Failed to begin fixed-db transaction when changing time constraint "
          "of job #{}.",
          job_id);
      return FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "");
    }

    for (const auto& [target, job_to_ctld] : pending_updates) {
      if (!g_embedded_db_client->UpdateJobToCtldIfExists(
              fixed_txn_id, target->JobDbId(), job_to_ctld)) {
        CRANE_ERROR(
            "Failed to persist time constraint change for job #{} in "
            "fixed-db transaction.",
            target->JobId());
        return FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "");
      }
    }

    if (!g_embedded_db_client->CommitFixedDbTransaction(fixed_txn_id)) {
      CRANE_ERROR(
          "Failed to commit fixed-db transaction when changing time "
          "constraint of job #{}.",
          job_id);
      return FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "");
    }

    for (const auto& [target, end_time, suspended_duration] :
         end_time_updates) {
      auto runtime_attr = target->RuntimeAttr();
      runtime_attr.mutable_end_time()->set_seconds(
          absl::ToUnixSeconds(end_time));
      if (!runtime_attr.has_accumulated_suspended_duration() ||
          suspended_duration > target->AccumulatedSuspendedDuration()) {
        const int64_t secs = absl::ToInt64Seconds(suspended_duration);
        const int32_t nanos = static_cast<int32_t>(
            absl::ToInt64Nanoseconds(suspended_duration - absl::Seconds(secs)));
        runtime_attr.mutable_accumulated_suspended_duration()->set_seconds(
            secs);
        runtime_attr.mutable_accumulated_suspended_duration()->set_nanos(nanos);
      }
      if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, target->JobDbId(),
                                                        runtime_attr)) {
        CRANE_ERROR("Failed to persist runtime end_time for job #{}.",
                    target->JobId());
        return FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "");
      }
    }

    for (JobInCtld* target : jobs_to_update) {
      if (time_limit_seconds) {
        const absl::Duration old_time_limit = target->time_limit;
        const absl::Duration new_time_limit =
            absl::Seconds(time_limit_seconds.value());
        target->SetTimeLimit(new_time_limit);
        if (target->Status() != crane::grpc::Pending &&
            new_time_limit != old_time_limit) {
          g_account_meta_container->UpdateRunningWallTime(
              *target, old_time_limit, new_time_limit);
        }
      }
      if (absl_deadline_time) {
        target->deadline_time = absl_deadline_time.value();
        target->MutableJobToCtld()->mutable_deadline_time()->set_seconds(
            absl::ToUnixSeconds(absl_deadline_time.value()));
      }
    }

    for (const auto& [target, end_time, suspended_duration] :
         end_time_updates) {
      if (!target->RuntimeAttr().has_accumulated_suspended_duration() ||
          suspended_duration > target->AccumulatedSuspendedDuration()) {
        target->SetAccumulatedSuspendedDuration(suspended_duration);
      }
      target->SetEndTime(end_time);
      // Mark pending node resync on every committed running-job edit so a
      // failed RPC causes subsequent edits (e.g., deadline-only) to resend
      // both authoritative constraints until all executing nodes acknowledge.
      target->MarkLegacyTimeConstraintResync();
    }

    if (absl_deadline_time) {
      if (is_pending &&
          job->deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
        m_job_deadline_timer_create_queue_.enqueue(
            {job_id, deadline_time.value()});
        m_job_deadline_timer_create_async_handle_->send();
      } else if (is_pending) {
        m_job_deadline_timer_del_queue_.enqueue(job_id);
        m_job_deadline_timer_del_async_handle_->send();
      }
    }
  }

  for (const auto& sync_target : running_jobs_craneds) {
    for (const CranedId& craned_id : sync_target.craned_ids) {
      auto stub = g_craned_keeper->GetCranedStub(craned_id);
      if (!stub || stub->Invalid()) {
        CRANE_ERROR(
            "Failed to get valid stub for craned {} when changing time "
            "constraint of job #{}.",
            craned_id, sync_target.job_id);
        // TODO: Expose partial-applied time-constraint updates to users.
        return FormatRichErr(CraneErrCode::ERR_RPC_FAILURE, "");
      }

      CraneErrCode err = stub->ChangeJobTimeConstraint(
          sync_target.job_id, sync_target.node_time_limit_seconds,
          sync_target.node_deadline_time);
      if (err != CraneErrCode::SUCCESS) {
        CRANE_ERROR(
            "Failed to change time limit or deadline of job #{} on Node {}: {}",
            sync_target.job_id, craned_id, CraneErrStr(err));
        // TODO: Expose partial-applied time-constraint updates to users.
        return FormatRichErr(err, "");
      }
    }
    LockGuard running_guard(&m_running_job_map_mtx_);
    if (auto iter = m_running_job_map_.find(sync_target.job_id);
        iter != m_running_job_map_.end() &&
        iter->second->time_limit == sync_target.committed_time_limit &&
        iter->second->deadline_time == sync_target.committed_deadline) {
      iter->second->ClearLegacyTimeConstraintResync();
    }
  }

  return FormatRichErr(CraneErrCode::SUCCESS, "");
}

std::vector<CraneErrCode> JobScheduler::SuspendRunningJobs(
    const std::vector<task_id_t>& job_ids) {
  std::vector<CraneErrCode> results;
  results.reserve(job_ids.size());
  for (task_id_t job_id : job_ids) {
    // Check if job is pending (cannot be suspended).
    // Lock ordering: pending_guard before running_guard.
    {
      LockGuard pending_guard(&m_pending_job_map_mtx_);
      if (m_pending_job_map_.contains(job_id)) {
        CRANE_TRACE("Job #{} is pending, cannot suspend", job_id);
        results.emplace_back(CraneErrCode::ERR_INVALID_PARAM);
        continue;
      }
    }

    std::shared_ptr<Mutex> op_mtx;
    job_db_id_t expected_db_id = 0;
    int32_t expected_requeue_count = 0;
    {
      LockGuard running_guard(&m_running_job_map_mtx_);
      auto iter = m_running_job_map_.find(job_id);
      if (iter == m_running_job_map_.end()) {
        CRANE_TRACE("Job #{} not in Rn queue for suspend", job_id);
        results.emplace_back(CraneErrCode::ERR_NON_EXISTENT);
        continue;
      }
      op_mtx = iter->second->ControlOpMutex();
      expected_db_id = iter->second->JobDbId();
      expected_requeue_count = iter->second->RequeueCount();
    }

    // Serialize Suspend/Resume/Requeue per job without holding global map locks
    // across network RPCs.
    LockGuard op_guard(op_mtx.get());
    std::vector<CranedId> target_nodes;
    {
      std::unique_lock persistence_guard(m_step_runtime_mtx_);
      LockGuard running_guard(&m_running_job_map_mtx_);
      auto iter = m_running_job_map_.find(job_id);
      if (iter == m_running_job_map_.end() ||
          iter->second->JobDbId() != expected_db_id ||
          iter->second->RequeueCount() != expected_requeue_count) {
        CRANE_TRACE("Job #{} not in Rn queue for suspend", job_id);
        results.emplace_back(CraneErrCode::ERR_NON_EXISTENT);
        continue;
      }

      JobInCtld* job = iter->second.get();
      const bool retry_incomplete_suspend =
          job->Status() == crane::grpc::Suspended &&
          job->IsControlBroadcastIncomplete();
      if ((job->Status() != crane::grpc::Running &&
           !retry_incomplete_suspend) ||
          job->IsContainer()) {
        CRANE_TRACE("Job #{} is not suspendable (status {}, container={})",
                    job_id, static_cast<int>(job->Status()),
                    job->IsContainer());
        results.emplace_back(CraneErrCode::ERR_INVALID_PARAM);
        continue;
      }

      target_nodes = !job->CranedIds().empty() ? job->CranedIds()
                                               : job->executing_craned_ids;
      const CraneErrCode precheck_err = PrecheckJobControlTargetNodes_(
          job_id, target_nodes, "suspending", "suspend",
          /*require_freezer_support=*/true);
      if (precheck_err != CraneErrCode::SUCCESS) {
        results.emplace_back(precheck_err);
        continue;
      }

      if (!retry_incomplete_suspend) {
        const auto prev_status = job->Status();
        const auto prev_suspend_time = job->SuspendTime();
        job->SetStatus(crane::grpc::Suspended);
        job->SetSuspendTime(absl::Now());
        if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job->JobDbId(),
                                                          job->RuntimeAttr())) {
          job->SetStatus(prev_status);
          job->SetSuspendTime(prev_suspend_time);
          CRANE_ERROR("Failed to persist Suspended status for job #{}", job_id);
          results.emplace_back(CraneErrCode::ERR_UPDATE_DATABASE);
          continue;
        }
      }
    }

    // Forward-only broadcast (zero rollback): authoritative state is committed.
    // Surface any node RPC/freezer error and allow an explicit retry to
    // converge remaining online nodes without resetting SuspendTime.
    const std::vector<job_id_t> broadcast_job_ids{job_id};
    const CraneErrCode first_node_err = BroadcastJobControlToNodes_(
        job_id, target_nodes, "SuspendJobs", "suspend",
        [&](CranedStub& stub) { return stub.SuspendJobs(broadcast_job_ids); });

    {
      LockGuard running_guard(&m_running_job_map_mtx_);
      if (auto it = m_running_job_map_.find(job_id);
          it != m_running_job_map_.end() &&
          it->second->JobDbId() == expected_db_id &&
          it->second->RequeueCount() == expected_requeue_count) {
        it->second->SetControlBroadcastIncomplete(first_node_err !=
                                                  CraneErrCode::SUCCESS);
      }
    }

    results.emplace_back(first_node_err);
  }
  return results;
}

std::vector<CraneRichError> JobScheduler::ResumeSuspendedJobs(
    const std::vector<task_id_t>& job_ids) {
  std::vector<CraneRichError> results;
  results.reserve(job_ids.size());
  for (task_id_t job_id : job_ids) {
    std::shared_ptr<Mutex> op_mtx;
    job_db_id_t expected_db_id = 0;
    int32_t expected_requeue_count = 0;
    {
      LockGuard running_guard(&m_running_job_map_mtx_);
      auto iter = m_running_job_map_.find(job_id);
      if (iter == m_running_job_map_.end()) {
        CRANE_TRACE("Job #{} not in Rn queue for resume", job_id);
        results.emplace_back(FormatRichErr(CraneErrCode::ERR_NON_EXISTENT, ""));
        continue;
      }
      op_mtx = iter->second->ControlOpMutex();
      expected_db_id = iter->second->JobDbId();
      expected_requeue_count = iter->second->RequeueCount();
    }

    LockGuard op_guard(op_mtx.get());
    std::vector<CranedId> target_nodes;
    {
      std::unique_lock persistence_guard(m_step_runtime_mtx_);
      LockGuard running_guard(&m_running_job_map_mtx_);
      auto iter = m_running_job_map_.find(job_id);
      if (iter == m_running_job_map_.end() ||
          iter->second->JobDbId() != expected_db_id ||
          iter->second->RequeueCount() != expected_requeue_count) {
        CRANE_TRACE("Job #{} not in Rn queue for resume", job_id);
        results.emplace_back(FormatRichErr(CraneErrCode::ERR_NON_EXISTENT, ""));
        continue;
      }

      JobInCtld* job = iter->second.get();
      const bool retry_incomplete_resume =
          job->Status() == crane::grpc::Running &&
          job->IsControlBroadcastIncomplete();
      if ((job->Status() != crane::grpc::Suspended &&
           !retry_incomplete_resume) ||
          job->IsContainer()) {
        CRANE_TRACE("Job #{} is not resumable (status {}, container={})",
                    job_id, static_cast<int>(job->Status()),
                    job->IsContainer());
        results.emplace_back(
            FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, ""));
        continue;
      }

      target_nodes = !job->CranedIds().empty() ? job->CranedIds()
                                               : job->executing_craned_ids;
      const CraneErrCode precheck_err = PrecheckJobControlTargetNodes_(
          job_id, target_nodes, "resuming", "resume",
          /*require_freezer_support=*/false);
      if (precheck_err != CraneErrCode::SUCCESS) {
        results.emplace_back(FormatRichErr(precheck_err, ""));
        continue;
      }

      if (!retry_incomplete_resume) {
        const auto prev_status = job->Status();
        const auto prev_end_time = job->EndTime();
        const auto prev_suspend_time = job->SuspendTime();
        const auto prev_accumulated_suspended =
            job->AccumulatedSuspendedDuration();

        absl::Duration new_accumulated_suspended =
            SuspendedDurationForTimeConstraintChange_(*job);
        absl::Time new_end_time = prev_end_time;
        if (job->SuspendTime() != absl::InfinitePast()) {
          absl::Duration suspended_duration = absl::Now() - job->SuspendTime();
          if (suspended_duration > absl::ZeroDuration()) {
            new_accumulated_suspended += suspended_duration;
            if (job->time_limit >= absl::Seconds(kJobMaxTimeLimitSec)) {
              new_end_time = job->StartTime() + job->time_limit;
            } else {
              new_end_time = job->StartTime() + job->time_limit +
                             new_accumulated_suspended;
            }

            if (job->deadline_time !=
                absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
              new_end_time = std::min(new_end_time, job->deadline_time);
            }

            if (auto err = g_meta_container->CheckReservationEndTime(
                    job->reservation, job->ReservationCreationOrder(),
                    job->AllocatedRes(), job->EndTime(), new_end_time);
                err.code() != CraneErrCode::SUCCESS) {
              results.emplace_back(std::move(err));
              continue;
            }
          }
        }

        job->SetStatus(crane::grpc::Running);
        job->SetEndTime(new_end_time);
        job->SetAccumulatedSuspendedDuration(new_accumulated_suspended);
        job->SetSuspendTime(absl::InfinitePast());

        if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job->JobDbId(),
                                                          job->RuntimeAttr())) {
          job->SetStatus(prev_status);
          job->SetEndTime(prev_end_time);
          job->SetSuspendTime(prev_suspend_time);
          job->SetAccumulatedSuspendedDuration(prev_accumulated_suspended);
          CRANE_ERROR("Failed to persist resumed runtime attrs for job #{}",
                      job_id);
          results.emplace_back(
              FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, ""));
          continue;
        }
      }
    }

    // Forward-only broadcast (zero rollback): authoritative state is committed.
    // Surface any node RPC/freezer error and allow an explicit retry to
    // converge remaining online nodes without double-counting suspended time.
    const std::vector<job_id_t> broadcast_job_ids{job_id};
    const CraneErrCode first_node_err = BroadcastJobControlToNodes_(
        job_id, target_nodes, "ResumeJobs", "resume",
        [&](CranedStub& stub) { return stub.ResumeJobs(broadcast_job_ids); });

    {
      LockGuard running_guard(&m_running_job_map_mtx_);
      if (auto it = m_running_job_map_.find(job_id);
          it != m_running_job_map_.end() &&
          it->second->JobDbId() == expected_db_id &&
          it->second->RequeueCount() == expected_requeue_count) {
        it->second->SetControlBroadcastIncomplete(first_node_err !=
                                                  CraneErrCode::SUCCESS);
      }
    }

    results.emplace_back(FormatRichErr(first_node_err, ""));
  }
  return results;
}

void JobScheduler::DrainDependencyEventsNoLock_() {
  std::vector<DependencyEvent> dep_events;
  size_t approx_size = m_dependency_event_queue_.size_approx();
  if (approx_size == 0) return;

  dep_events.resize(approx_size);
  size_t actual_size = m_dependency_event_queue_.try_dequeue_bulk(
      dep_events.begin(), approx_size);
  dep_events.resize(actual_size);

  for (const auto& event : dep_events) {
    auto it = m_pending_job_map_.find(event.dependent_job_id);
    if (it == m_pending_job_map_.end()) continue;
    if (event.generation != it->second->DependencyGeneration()) continue;
    it->second->UpdateDependency(event.dependee_job_id, event.event_time);
  }
}

CraneErrCode JobScheduler::ChangeJobPriority(job_id_t job_id, double priority) {
  m_pending_job_map_mtx_.Lock();

  auto pd_iter = m_pending_job_map_.find(job_id);
  if (pd_iter == m_pending_job_map_.end()) {
    m_pending_job_map_mtx_.Unlock();
    CRANE_TRACE("Job #{} not in Pd queue for priority change", job_id);
    return CraneErrCode::ERR_NON_EXISTENT;
  }

  pd_iter->second->mandated_priority = priority;
  m_pending_job_map_mtx_.Unlock();
  return CraneErrCode::SUCCESS;
}

CraneErrCode JobScheduler::ChangeJobDependency(
    job_id_t job_id, const crane::grpc::Dependencies& new_deps) {
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);

  auto pd_iter = m_pending_job_map_.find(job_id);
  if (pd_iter == m_pending_job_map_.end()) {
    CRANE_TRACE("Job #{} not in Pd queue for dependency change", job_id);
    return CraneErrCode::ERR_NON_EXISTENT;
  }

  JobInCtld* job = pd_iter->second.get();
  if (job->CancelRequested() || IsFinishedStepStatus(job->Status()) ||
      (job->IsArrayParent() &&
       (job->ArrayMaterializationComplete() || job->IsArrayParentStarted() ||
        (m_array_manager_ != nullptr &&
         !m_array_manager_->MaterializedChildren(job_id).empty())))) {
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  crane::grpc::Dependencies normalized_deps;
  std::unordered_set<job_id_t> seen_deps;
  if (!new_deps.deps().empty()) {
    normalized_deps.set_is_or(new_deps.is_or());
    for (const auto& dep : new_deps.deps()) {
      if (!crane::grpc::DependencyType_IsValid(dep.type()) ||
          dep.job_id() == 0 || dep.job_id() == job_id ||
          !seen_deps.insert(dep.job_id()).second) {
        return CraneErrCode::ERR_INVALID_PARAM;
      }
      *normalized_deps.add_deps() = dep;
    }
  }

  std::vector<std::tuple<JobInCtld*, crane::grpc::DependencyType, job_id_t>>
      resolved_dependees;
  resolved_dependees.reserve(normalized_deps.deps().size());
  for (const auto& dep : normalized_deps.deps()) {
    JobInCtld* dependee = nullptr;
    if (auto it = m_pending_job_map_.find(dep.job_id());
        it != m_pending_job_map_.end()) {
      dependee = it->second.get();
    } else if (auto it = m_running_job_map_.find(dep.job_id());
               it != m_running_job_map_.end()) {
      dependee = it->second.get();
    } else {
      return CraneErrCode::ERR_MISSING_DEPENDENCY;
    }
    resolved_dependees.emplace_back(dependee, dep.type(), dep.job_id());
  }

  crane::grpc::JobToCtld updated_job_to_ctld = job->JobToCtld();
  if (normalized_deps.deps().empty()) {
    updated_job_to_ctld.clear_dependencies();
  } else {
    *updated_job_to_ctld.mutable_dependencies() = normalized_deps;
  }

  if (!g_embedded_db_client->UpdateJobToCtldIfExists(0, job->JobDbId(),
                                                     updated_job_to_ctld)) {
    CRANE_ERROR("Failed to persist dependency change for job #{}.", job_id);
    return CraneErrCode::ERR_UPDATE_DATABASE;
  }

  for (const auto& old_dep : job->JobToCtld().dependencies().deps()) {
    if (auto it = m_pending_job_map_.find(old_dep.job_id());
        it != m_pending_job_map_.end()) {
      it->second->RemoveDependent(old_dep.type(), job_id);
    } else if (auto it = m_running_job_map_.find(old_dep.job_id());
               it != m_running_job_map_.end()) {
      it->second->RemoveDependent(old_dep.type(), job_id);
    }
  }

  if (normalized_deps.deps().empty()) {
    job->MutableJobToCtld()->clear_dependencies();
  } else {
    *job->MutableJobToCtld()->mutable_dependencies() = normalized_deps;
  }

  job->IncrementDependencyGeneration();
  job->SetDependency(normalized_deps);

  const uint64_t generation = job->DependencyGeneration();
  for (auto [dependee, dep_type, dep_id] : resolved_dependees) {
    if (dep_type == crane::grpc::DependencyType::AFTER &&
        dependee->IsAfterSatisfied()) {
      job->UpdateDependency(dep_id, dependee->StartTime());
    } else {
      dependee->AddDependent(dep_type, job_id, generation);
    }
  }

  const absl::Time now =
      absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  if (!job->Held() && job->begin_time <= now) {
    if (!job->Dependencies().is_met(now)) {
      job->pending_reason = job->Dependencies().is_failed()
                                ? "DependencyNeverSatisfied"
                                : "Dependency";
    } else if (job->pending_reason == "Dependency" ||
               job->pending_reason == "DependencyNeverSatisfied") {
      job->pending_reason.clear();
    }
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode JobScheduler::ChangeJobExtraAttrs(
    job_id_t job_id, const std::string& new_extra_attr) {
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);

  auto pd_iter = m_pending_job_map_.find(job_id);
  JobInCtld* job = nullptr;
  if (pd_iter != m_pending_job_map_.end()) {
    job = pd_iter->second.get();
  } else {
    auto rn_iter = m_running_job_map_.find(job_id);
    if (rn_iter != m_running_job_map_.end()) {
      job = rn_iter->second.get();
    }
  }

  std::vector<JobInCtld*> jobs_to_update;
  std::vector<std::pair<job_id_t, RequeuingJobMeta*>> requeuing_targets;

  if (job == nullptr) {
    if (auto rq_it = m_requeuing_jobs_.find(job_id);
        rq_it != m_requeuing_jobs_.end()) {
      requeuing_targets.emplace_back(rq_it->first, &rq_it->second);
    } else {
      CRANE_DEBUG("Job #{} not in Pd/Rn queue for extra attribute change!",
                  job_id);
      return CraneErrCode::ERR_NON_EXISTENT;
    }
  } else {
    jobs_to_update.emplace_back(job);
    if (job->IsArrayParent()) {
      if (!m_array_manager_->IsRegisteredParent(job_id)) {
        CRANE_ERROR(
            "Array parent #{} is in the pending map but missing ArrayMeta.",
            job_id);
        return CraneErrCode::ERR_NON_EXISTENT;
      }

      // Extra attr changes on array parent propagate to running,
      // requeued-pending, and in-flight requeuing materialized children. Future
      // children inherit from the parent when they are materialized.
      for (job_id_t child_id :
           m_array_manager_->UnfinishedChildJobIdsForParent(job_id)) {
        if (auto child_it = m_running_job_map_.find(child_id);
            child_it != m_running_job_map_.end()) {
          jobs_to_update.emplace_back(child_it->second.get());
          continue;
        }
        if (auto child_it = m_pending_job_map_.find(child_id);
            child_it != m_pending_job_map_.end()) {
          jobs_to_update.emplace_back(child_it->second.get());
          continue;
        }
        if (auto rq_it = m_requeuing_jobs_.find(child_id);
            rq_it != m_requeuing_jobs_.end()) {
          requeuing_targets.emplace_back(rq_it->first, &rq_it->second);
        }
      }
    }
  }

  std::vector<std::tuple<job_id_t, job_db_id_t, crane::grpc::JobToCtld>>
      pending_updates;
  pending_updates.reserve(jobs_to_update.size() + requeuing_targets.size());
  for (JobInCtld* target : jobs_to_update) {
    crane::grpc::JobToCtld job_to_ctld = target->JobToCtld();
    job_to_ctld.set_extra_attr(new_extra_attr);
    pending_updates.emplace_back(target->JobId(), target->JobDbId(),
                                 std::move(job_to_ctld));
  }
  for (const auto& [target_id, meta] : requeuing_targets) {
    crane::grpc::JobToCtld job_to_ctld = meta->job_to_ctld;
    job_to_ctld.set_extra_attr(new_extra_attr);
    pending_updates.emplace_back(target_id, meta->job_db_id,
                                 std::move(job_to_ctld));
  }

  txn_id_t fixed_txn_id{0};
  if (!g_embedded_db_client->BeginFixedDbTransaction(&fixed_txn_id)) {
    CRANE_ERROR(
        "Failed to begin fixed-db transaction when changing extra attrs of job "
        "#{}.",
        job_id);
    return CraneErrCode::ERR_UPDATE_DATABASE;
  }

  for (const auto& [target_id, target_db_id, job_to_ctld] : pending_updates) {
    if (!g_embedded_db_client->UpdateJobToCtldIfExists(
            fixed_txn_id, target_db_id, job_to_ctld)) {
      CRANE_ERROR(
          "Failed to persist extra attrs change for job #{} in fixed-db "
          "transaction.",
          target_id);
      return CraneErrCode::ERR_UPDATE_DATABASE;
    }
  }

  if (!g_embedded_db_client->CommitFixedDbTransaction(fixed_txn_id)) {
    CRANE_ERROR(
        "Failed to commit fixed-db transaction when changing extra attrs of "
        "job "
        "#{}.",
        job_id);
    return CraneErrCode::ERR_UPDATE_DATABASE;
  }

  for (JobInCtld* target : jobs_to_update) {
    target->extra_attr = new_extra_attr;
    target->MutableJobToCtld()->set_extra_attr(new_extra_attr);
  }
  for (auto& [target_id, meta] : requeuing_targets) {
    meta->job_to_ctld.set_extra_attr(new_extra_attr);
    meta->committed_extra_attr = new_extra_attr;
  }

  return CraneErrCode::SUCCESS;
}

std::optional<std::future<CraneRichError>> JobScheduler::JobSubmitLuaCheck(
    JobInCtld* job) {
#ifdef HAVE_LUA
  if (g_config.JobSubmitLuaScript.empty()) return std::nullopt;
  return g_lua_pool->ExecuteLuaScript([job]() {
    return LuaJobHandler::JobSubmit(g_config.JobSubmitLuaScript, job);
  });
#else
  return std::nullopt;
#endif
}

void JobScheduler::JobModifyLuaCheck(
    const crane::grpc::ModifyJobRequest& request,
    crane::grpc::ModifyJobReply* response, std::vector<job_id_t>* job_ids) {
#ifdef HAVE_LUA
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);

  std::vector<std::pair<job_id_t, std::future<CraneRichError>>> futures;
  futures.reserve(request.job_ids().size());
  job_ids->reserve(request.job_ids().size());
  for (const auto& selector : request.job_ids()) {
    job_id_t job_id = selector.job_id();
    auto pd_iter = m_pending_job_map_.find(job_id);
    if (pd_iter != m_pending_job_map_.end()) {
      auto fut = g_lua_pool->ExecuteLuaScript([pd_iter]() {
        return LuaJobHandler::JobModify(g_config.JobSubmitLuaScript,
                                        pd_iter->second.get());
      });
      futures.emplace_back(job_id, std::move(fut));
      continue;
    }

    auto rn_iter = m_running_job_map_.find(job_id);
    if (rn_iter != m_running_job_map_.end()) {
      auto fut = g_lua_pool->ExecuteLuaScript([rn_iter]() {
        return LuaJobHandler::JobModify(g_config.JobSubmitLuaScript,
                                        rn_iter->second.get());
      });
      futures.emplace_back(job_id, std::move(fut));
      continue;
    }

    // Array parents are held in the pending map, so no ArrayManager fallback is
    // needed here.
  }

  for (auto& [job_id, fut] : futures) {
    auto rich_err = fut.get();
    if (rich_err.code() != CraneErrCode::SUCCESS) {
      response->add_not_modified_jobs(job_id);
      if (rich_err.description().empty())
        response->add_not_modified_reasons(CraneErrStr(rich_err.code()));
      else
        response->add_not_modified_reasons(rich_err.description());
    } else {
      job_ids->emplace_back(job_id);
    }
  }
#endif
}

void JobScheduler::CollectJobIdsForModify(
    const crane::grpc::ModifyJobRequest& request,
    crane::grpc::ModifyJobReply* response, std::vector<job_id_t>* job_ids,
    std::optional<uid_t> required_owner_uid) {
  if (request.job_ids().empty()) return;

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_steps;

  auto resolution_view =
      request.job_ids() | ranges::views::transform([this](const auto& sel) {
        return m_array_manager_->ResolveJobIdSelector(sel);
      });

  auto consume_resolution = [&](const Resolution& resolution) {
    if (std::holds_alternative<Resolved>(resolution.outcome)) {
      const auto& r = std::get<Resolved>(resolution.outcome);
      MergeJobSteps(job_steps, r.job_id, r.steps);
      return;
    }

    const auto& u = std::get<Unresolved>(resolution.outcome);
    response->add_not_modified_jobs(u.job_id);
    response->add_not_modified_reasons(fmt::format(
        "Array task {}_{}: {}", u.job_id, u.array_task_id, u.reason));
  };

  auto is_array_parent_with_steps = [this](const auto& kv) {
    return !kv.second.empty() && m_array_manager_->IsRegisteredParent(kv.first);
  };
  auto rejected_parent_view =
      job_steps | ranges::views::filter(is_array_parent_with_steps);

  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    ranges::for_each(resolution_view, consume_resolution);

    ranges::for_each(rejected_parent_view, [&](const auto& kv) {
      response->add_not_modified_jobs(kv.first);
      response->add_not_modified_reasons("Array parent has no steps");
    });
    std::erase_if(job_steps, is_array_parent_with_steps);
  }

  auto resolved_ids =
      job_steps | std::views::keys | ranges::to<std::vector<job_id_t>>();

  if (required_owner_uid) {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);
    std::erase_if(resolved_ids, [&](job_id_t job_id) {
      JobInCtld* job = nullptr;
      auto pd_it = m_pending_job_map_.find(job_id);
      if (pd_it != m_pending_job_map_.end()) {
        job = pd_it->second.get();
      } else {
        auto rn_it = m_running_job_map_.find(job_id);
        if (rn_it != m_running_job_map_.end()) job = rn_it->second.get();
      }

      if (job == nullptr) {
        response->add_not_modified_jobs(job_id);
        response->add_not_modified_reasons(
            fmt::format("Job #{} was not found in pending queue.", job_id));
        return true;
      }

      if (job->uid == *required_owner_uid) return false;

      response->add_not_modified_jobs(job_id);
      response->add_not_modified_reasons("Permission denied");
      return true;
    });
  }

  if (g_config.JobSubmitLuaScript.empty()) {
    *job_ids = std::move(resolved_ids);
  } else {
    crane::grpc::ModifyJobRequest resolved_request(request);
    resolved_request.clear_job_ids();
    for (job_id_t job_id : resolved_ids) {
      resolved_request.add_job_ids()->set_job_id(job_id);
    }
    JobModifyLuaCheck(resolved_request, response, job_ids);
  }
}

CraneExpectedRich<std::future<CraneExpected<job_id_t>>>
JobScheduler::SubmitJobToScheduler(std::unique_ptr<JobInCtld> job) {
  CRANE_TRACE_SCOPE_FROM_REMOTE(validate_span, "submit/validate",
                                job->SubmitTraceparent());

  if (auto valid = PreJobSubmitCheck(job.get()); !valid)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, "{}", valid.error()));

  using crane::grpc::Signal;
  for (const auto& signal : job->JobToCtld().signals()) {
    if (auto valid = util::os::ValidateJobSignal(signal.signal_number(),
                                                 signal.signal_time());
        !valid)
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                           "Invalid --signal {}",
                                           valid.error()));

    if (!Signal::SignalFlag_IsValid(signal.signal_flag()))
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM, "Invalid --signal flag {}",
          static_cast<int>(signal.signal_flag())));

    if (signal.signal_flag() == Signal::BATCH_ONLY &&
        (job->IsInteractive() ||
         std::holds_alternative<InteractiveMeta>(job->meta)))
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Invalid --signal: B: is only supported for batch submissions"));
  }

  if (!job->password_entry->Valid()) {
    CRANE_DEBUG("Uid {} not found on the controller node", job->uid);
    validate_span.SetStatus(crane::StatusCode::kError, "invalid_uid");
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_UID,
                                         "Invalid user ID: {}", job->uid));
  }
  job->SetUsername(job->password_entry->Username());
  validate_span.AddEvent("uid_validated");

  {  // Limit the lifecycle of user_scoped_ptr
    auto user_scoped_ptr =
        g_account_manager->GetExistedUserInfo(job->Username());
    if (!user_scoped_ptr) {
      CRANE_DEBUG("User '{}' not found in the account database",
                  job->Username());
      validate_span.SetStatus(crane::StatusCode::kError, "invalid_user");
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_USER,
          "User '{}' does not exist in the account database", job->Username()));
    }

    if (job->account.empty()) {
      job->account = user_scoped_ptr->default_account;
      job->MutableJobToCtld()->set_account(user_scoped_ptr->default_account);
    } else {
      if (!user_scoped_ptr->account_to_attrs_map.contains(job->account)) {
        CRANE_DEBUG(
            "Account '{}' is not in the user account list when submitting the "
            "job",
            job->account);
        validate_span.SetStatus(crane::StatusCode::kError, "account_mismatch");
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_USER_ACCOUNT_MISMATCH,
            "Invalid --account value '{}': the user does not belong to this "
            "account",
            job->account));
      }
    }
  }
  validate_span.AddEvent("account_validated");

  if (!g_config.Partitions.contains(job->partition_id)) {
    validate_span.SetStatus(crane::StatusCode::kError, "invalid_partition");
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_PARTITION,
        "Invalid --partition value '{}': partition does not exist",
        job->partition_id));
  }

  if (!g_account_manager->CheckUserPermissionToPartition(
          job->Username(), job->account, job->partition_id)) {
    CRANE_DEBUG(
        "User '{}' doesn't have permission to use partition '{}' when using "
        "account '{}'",
        job->Username(), job->partition_id, job->account);
    validate_span.SetStatus(crane::StatusCode::kError, "partition_denied");
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_PARTITION_MISSING,
        "Invalid --partition value '{}': account '{}' is not allowed to use "
        "this partition",
        job->partition_id, job->account));
  }

  auto enable_res = g_account_manager->CheckIfUserOfAccountIsEnabled(
      job->Username(), job->account);
  if (!enable_res) {
    validate_span.SetStatus(crane::StatusCode::kError, "account_disabled");
    return std::unexpected(FormatRichErr(enable_res.error(), "{}",
                                         CraneErrStr(enable_res.error())));
  }

  auto result = g_meta_container->CheckIfAccountIsAllowedInPartition(
      job->partition_id, job->account);
  if (!result) {
    validate_span.SetStatus(crane::StatusCode::kError,
                            "account_not_in_partition");
    return std::unexpected(
        FormatRichErr(result.error(), "{}", CraneErrStr(result.error())));
  }
  validate_span.AddEvent("partition_validated");

  job->SetSubmitTime(absl::Now());

  result = JobScheduler::HandleUnsetOptionalInJobToCtld(job.get());
  if (!result) {
    return std::unexpected(
        FormatRichErr(result.error(), "{}", CraneErrStr(result.error())));
  }

  auto validation_result = JobScheduler::AcquireJobAttributes(job.get());
  validate_span.AddEvent("attributes_acquired");
  if (validation_result)
    validation_result = JobScheduler::CheckJobValidity(job.get());
  validate_span.AddEvent("validity_checked");
  if (validation_result) {
    {
      const auto& user_ptr =
          g_account_manager->GetExistedUserInfo(job->Username());
      if (!user_ptr) {
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_INVALID_USER,
                          "User '{}' does not exist in the account database",
                          job->Username()));
      }

      uint32_t reserve_count = QosSubmitReserveCount_(*job);
      if (reserve_count == 0) {
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "Invalid --array value: the requested array contains no tasks"));
      }

      auto res = g_account_meta_container->TryMallocMetaSubmitResource(
          *job, *user_ptr, reserve_count);
      if (!res) {
        CRANE_DEBUG("The requested QoS resources have reached the limit.");
        return std::unexpected(std::move(res).error());
      }
      g_account_meta_container->UserAddJob(user_ptr->name, reserve_count);
    }
    std::future<CraneExpected<job_id_t>> future =
        g_job_scheduler->SubmitJobAsync(std::move(job));
    return {std::move(future)};
  }

  return std::unexpected(validation_result.error());
}

CraneErrCode JobScheduler::SetHoldForJobInRamAndDb_(job_id_t job_id, bool hold,
                                                    bool by_admin,
                                                    bool from_timer) {
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  auto pd_iter = m_pending_job_map_.find(job_id);
  if (pd_iter == m_pending_job_map_.end()) {
    CRANE_TRACE("Job #{} not in Pd queue for hold/release", job_id);
    return CraneErrCode::ERR_NON_EXISTENT;
  }

  JobInCtld* job = pd_iter->second.get();
  if (from_timer && job->HoldReason() == "ReservationDeleted")
    return CraneErrCode::SUCCESS;
  if (!by_admin && job->Held() && job->RuntimeAttr().held_by_admin())
    return CraneErrCode::ERR_USER_NO_PRIVILEGE;

  const bool was_held = job->Held();
  const bool was_held_by_admin = job->RuntimeAttr().held_by_admin();
  const auto previous_reason = job->RuntimeAttr().hold_reason();
  job->SetHeld(hold, by_admin);
  if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
          0, job->JobDbId(), job->RuntimeAttr())) {
    job->SetHeld(was_held, was_held_by_admin, previous_reason);
    CRANE_ERROR("Failed to update runtime attr of job #{} to DB", job_id);
    return CraneErrCode::ERR_UPDATE_DATABASE;
  }
  return CraneErrCode::SUCCESS;
}

CraneErrCode JobScheduler::TerminateRunningStepNoLock_(
    CommonStepInCtld* step, crane::grpc::TerminateSource terminate_source) {
  auto* common_step = static_cast<CommonStepInCtld*>(step);
  if (step->Status() == crane::grpc::JobStatus::Pending) {
    if (step->type == crane::grpc::Interactive &&
        common_step->ia_meta.has_value()) {
      common_step->ia_meta->has_been_cancelled_on_front_end = true;
      if (terminate_source ==
          crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT) {
        // cfored has already cleaned up this session in kCleanData.
        common_step->ia_meta->cb_step_cancel = nullptr;
        common_step->ia_meta->cb_step_completed = nullptr;
      }
    }
    if (step->job != nullptr) {
      if (auto erased = step->job->EraseStep(step->StepId())) {
        m_cancel_job_queue_.enqueue(
            CancelPendingStepQueueElem{.step = std::move(erased)});
        if (m_cancel_job_async_handle_) m_cancel_job_async_handle_->send();
      }
    }
    return CraneErrCode::SUCCESS;
  }

  bool need_to_be_terminated = false;
  if (step->type == crane::grpc::Interactive) {
    auto& meta = common_step->ia_meta.value();
    if (!meta.has_been_terminated_on_craned) {
      meta.has_been_terminated_on_craned = true;
      need_to_be_terminated = true;
    }
  } else {
    need_to_be_terminated = true;
  }

  if (need_to_be_terminated) {
    if (terminate_source == crane::grpc::TERMINATE_SOURCE_USER_CANCEL)
      QueueMpiCancellation_(*step);
    for (CranedId const& craned_id : step->ExecutionNodes()) {
      m_cancel_job_queue_.enqueue(
          CancelRunningJobQueueElem{.job_id = step->job_id,
                                    .step_id = step->StepId(),
                                    .craned_id = craned_id,
                                    .terminate_source = terminate_source});
      m_cancel_job_async_handle_->send();
    }
  }

  return CraneErrCode::SUCCESS;
}

void JobScheduler::CancelRunningJobNoLock_(
    JobInCtld* job, crane::grpc::TerminateSource terminate_source) {
  job_id_t job_id = job->JobId();
  if (job->Status() == crane::grpc::JobStatus::Configuring) {
    // Daemon step is still being configured on Craned nodes.
    // Record the cancel intent; DaemonStepInCtld::StepStatusChange will
    // act on it once all nodes have reported their configuring status.
    job->SetCancelRequested(true);
    CRANE_INFO(
        "[Job #{}] Cancel requested during Configuring state. Deferring until "
        "all nodes finish configuring.",
        job_id);
    return;
  }

  auto primary_step = job->PrimaryStep();
  if (!primary_step) {
    CRANE_DEBUG(
        "[Job #{}] Primary step not found when cancelling running job, maybe "
        "completing.",
        job_id);
    return;
  }

  if (primary_step->type == crane::grpc::Interactive &&
      primary_step->ia_meta.has_value()) {
    auto& meta = primary_step->ia_meta.value();
    if (!meta.has_been_cancelled_on_front_end) {
      meta.has_been_cancelled_on_front_end = true;
      if (terminate_source == crane::grpc::TERMINATE_SOURCE_USER_CANCEL)
        QueueMpiCancellation_(*primary_step);
      meta.cb_step_cancel({primary_step->job_id, primary_step->StepId()});
      return;
    }
  }

  TerminateRunningStepNoLock_(primary_step, terminate_source);
}

std::vector<job_id_t> JobScheduler::CancelArrayParentNoLock_(
    job_id_t parent_job_id, crane::grpc::JobStatus status, uint32_t exit_code,
    bool terminate_children) {
  m_pending_job_map_mtx_.AssertHeld();
  // Child completion may overtake the queued parent work. Record the result
  // under the same lock before publishing it; the queue carries only the work.
  m_array_manager_->RecordParentTerminalResult(parent_job_id, status,
                                               exit_code);
  m_cancel_job_queue_.enqueue(CancelArrayParentQueueElem{
      .parent_job_id = parent_job_id,
      .terminate_running_children = terminate_children});
  if (!terminate_children) return {};

  auto child_ids =
      m_array_manager_->UnfinishedChildJobIdsForParent(parent_job_id);
  for (job_id_t child_id : child_ids) {
    // Requeued children retain their array membership while waiting for a
    // fresh allocation. Running children are handled by the async parent
    // cancel.
    auto it = m_pending_job_map_.find(child_id);
    if (it == m_pending_job_map_.end()) continue;
    m_cancel_job_queue_.enqueue(CancelPendingJobQueueElem{
        .job = std::move(it->second),
        .finish_status = crane::grpc::JobStatus::Cancelled});
    m_pending_job_map_.erase(it);
  }
  m_pending_map_cached_size_.store(m_pending_job_map_.size(),
                                   std::memory_order_release);
  return child_ids;
}

crane::grpc::CancelJobReply JobScheduler::CancelPendingOrRunningJob(
    const crane::grpc::CancelJobRequest& request) {
  crane::grpc::CancelJobReply reply;

  uint32_t operator_uid = request.operator_uid();

  // When an ordinary user tries to cancel jobs, they are automatically filtered
  // to their own jobs.
  std::string filter_uname = request.filter_username();
  if (filter_uname.empty() &&
      !g_account_manager->CheckUidIsAdmin(operator_uid)) {
    PasswordEntry entry(operator_uid);
    filter_uname = entry.Username();
  }

  auto rng_filter_state = [&](JobInCtld* job) {
    return request.filter_state() == crane::grpc::Invalid ||
           job->Status() == request.filter_state();
  };

  auto rng_filter_partition = [&](JobInCtld* job) {
    return request.filter_partition().empty() ||
           job->partition_id == request.filter_partition();
  };

  auto rng_filter_account = [&](JobInCtld* job) {
    return request.filter_account().empty() ||
           job->account == request.filter_account();
  };

  auto rng_filter_job_name = [&](JobInCtld* job) {
    return request.filter_job_name().empty() ||
           job->name == request.filter_job_name();
  };

  auto rng_filter_user_name = [&](JobInCtld* job) {
    return filter_uname.empty() || job->Username() == filter_uname;
  };

  std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_steps;
  std::unordered_map<job_id_t, std::pair<job_id_t, array_task_id_t>>
      array_selector_by_child_job_id;
  bool has_explicit_job_filter = !request.filter_job_ids().empty();
  std::unordered_set<job_id_t> not_found_job_ids;

  std::unordered_set<std::string> filter_nodes_set(
      std::begin(request.filter_nodes()), std::end(request.filter_nodes()));
  CanonicalizeCranedIdSet(&filter_nodes_set);
  auto rng_filter_nodes = [&](JobInCtld* job) {
    if (request.filter_nodes().empty()) return true;

    for (const auto& node : job->CranedIds())
      if (filter_nodes_set.contains(node)) return true;

    return false;
  };

  auto rng_get_job_id = [](JobInCtld* job) { return job->JobId(); };

  // Maps a child job id back to the user's original selector form
  // (job_id [+ array_task_id]) before writing it into a reply entry. Plain
  // jobs pass through unchanged.
  auto fill_user_id = [&](auto* entry, job_id_t job_id) {
    auto it = array_selector_by_child_job_id.find(job_id);
    if (it != array_selector_by_child_job_id.end()) {
      entry->set_job_id(it->second.first);
      entry->set_array_task_id(it->second.second);
    } else {
      entry->set_job_id(job_id);
    }
  };

  auto add_cancelled = [&](job_id_t job_id) -> crane::grpc::CancelledJobStep* {
    auto* entry = reply.add_cancelled();
    fill_user_id(entry, job_id);
    return entry;
  };

  auto add_not_cancelled = [&](job_id_t job_id, std::string reason) {
    auto* entry = reply.add_not_cancelled();
    fill_user_id(entry, job_id);
    entry->set_reason(std::move(reason));
  };

  auto add_not_cancelled_step = [&](job_id_t job_id, step_id_t step_id,
                                    std::string reason) {
    auto* entry = reply.add_not_cancelled();
    fill_user_id(entry, job_id);
    entry->set_step_id(step_id);
    entry->set_reason(std::move(reason));
  };

  auto fn_cancel_pending_job = [&](job_id_t job_id) {
    CRANE_TRACE("Cancelling pending job #{}", job_id);

    auto it = m_pending_job_map_.find(job_id);
    // A parent earlier in this request may already have removed this child.
    if (it == m_pending_job_map_.end()) return;
    JobInCtld* job = it->second.get();

    auto result = g_account_manager->CheckIfUidHasPermOnUser(
        operator_uid, job->Username(), false);
    if (!result) {
      add_not_cancelled(job_id, "Permission Denied");
      return;
    }

    if (job->IsArrayParent()) {
      if (!m_array_manager_->IsRegisteredParent(job_id)) {
        CRANE_ERROR(
            "Array parent #{} is in the pending map but missing ArrayMeta.",
            job_id);
        add_not_cancelled(job_id, "Job not found");
        not_found_job_ids.erase(job_id);
        return;
      }

      auto step_it = job_steps.find(job_id);
      if (step_it != job_steps.end() && !step_it->second.empty()) {
        for (step_id_t step_id : step_it->second) {
          add_not_cancelled_step(job_id, step_id, "Array parent has no steps");
        }
        not_found_job_ids.erase(job_id);
        return;
      }

      add_cancelled(job_id);
      not_found_job_ids.erase(job_id);

      for (job_id_t child_id : CancelArrayParentNoLock_(
               job_id, crane::grpc::Cancelled, ExitCode::EC_TERMINATED,
               has_explicit_job_filter)) {
        // The parent request owns child cancellation; deduplicate selectors.
        job_steps.erase(child_id);
        not_found_job_ids.erase(child_id);
      }
      m_job_deadline_timer_del_queue_.enqueue(job_id);
      m_job_deadline_timer_del_async_handle_->send();
      m_cancel_job_async_handle_->send();
      return;
    }

    add_cancelled(job_id);

    m_cancel_job_queue_.enqueue(CancelPendingJobQueueElem{
        .job = std::move(it->second),
        .finish_status = crane::grpc::JobStatus::Cancelled});
    m_cancel_job_async_handle_->send();

    m_pending_job_map_.erase(it);
  };

  auto fn_cancel_running_job = [&](JobInCtld* job) {
    job_id_t job_id = job->JobId();

    CRANE_TRACE("Cancelling running job #{}", job_id);

    auto result = g_account_manager->CheckIfUidHasPermOnUser(
        operator_uid, job->Username(), false);
    if (!result) {
      add_not_cancelled(job_id, "Permission Denied");
      return;
    }

    if (!job_steps.contains(job_id) || job_steps[job_id].empty()) {
      add_cancelled(job_id);
      CancelRunningJobNoLock_(job, crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
      return;
    }

    std::vector<CommonStepInCtld*> cancel_steps;
    for (step_id_t step_id : job_steps[job_id]) {
      StepInCtld* step = job->GetStep(step_id);
      if (!step) {
        add_not_cancelled_step(job_id, step_id, "Step not found");
      } else {
        cancel_steps.push_back(static_cast<CommonStepInCtld*>(step));
      }
    }

    if (cancel_steps.empty()) return;

    auto* cancelled_entry = add_cancelled(job_id);
    for (CommonStepInCtld* step : cancel_steps) {
      const step_id_t step_id = step->StepId();
      if (step->type == crane::grpc::Interactive) {
        auto& meta = step->ia_meta.value();
        if (!meta.has_been_cancelled_on_front_end) {
          meta.has_been_cancelled_on_front_end = true;
          QueueMpiCancellation_(*step);
          meta.cb_step_cancel({step->job_id, step_id});
        }
      } else {
        TerminateRunningStepNoLock_(step,
                                    crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
      }
      cancelled_entry->add_steps(step_id);
    }
  };
  auto joined_filters = ranges::views::filter(rng_filter_state) |
                        ranges::views::filter(rng_filter_partition) |
                        ranges::views::filter(rng_filter_account) |
                        ranges::views::filter(rng_filter_user_name) |
                        ranges::views::filter(rng_filter_job_name) |
                        ranges::views::filter(rng_filter_nodes);

  auto resolution_view = request.filter_job_ids() |
                         ranges::views::transform([this](const auto& sel) {
                           return m_array_manager_->ResolveJobIdSelector(sel);
                         });

  auto consume_resolution = [&](const Resolution& resolution) {
    if (std::holds_alternative<Resolved>(resolution.outcome)) {
      const auto& r = std::get<Resolved>(resolution.outcome);
      MergeJobSteps(job_steps, r.job_id, r.steps);
      if (r.array_origin)
        array_selector_by_child_job_id.try_emplace(r.job_id, *r.array_origin);
      return;
    }

    const auto& u = std::get<Unresolved>(resolution.outcome);
    auto* entry = reply.add_not_cancelled();
    entry->set_job_id(u.job_id);
    entry->set_array_task_id(u.array_task_id);
    entry->set_reason(u.reason);
  };

  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);

    ranges::for_each(resolution_view, consume_resolution);

    if (has_explicit_job_filter) {
      ranges::for_each(job_steps | std::views::keys, [&](job_id_t job_id) {
        not_found_job_ids.insert(job_id);
      });
    }

    ranges::any_view<JobInCtld*, ranges::category::forward> pd_input_rng;
    ranges::any_view<JobInCtld*, ranges::category::forward> rn_input_rng;
    if (!has_explicit_job_filter) {
      auto get_raw_ptr = [](auto& ptr) { return ptr.get(); };
      pd_input_rng = m_pending_job_map_ | ranges::views::values |
                     ranges::views::transform(get_raw_ptr);
      rn_input_rng = m_running_job_map_ | ranges::views::values |
                     ranges::views::transform(get_raw_ptr);
    } else {
      auto filter_nullptr = [](auto task_ptr) { return task_ptr != nullptr; };
      pd_input_rng =
          job_steps | ranges::views::keys |
          ranges::views::transform(
              [this, &not_found_job_ids](job_id_t job_id) -> JobInCtld* {
                auto pd_it = m_pending_job_map_.find(job_id);
                if (pd_it != m_pending_job_map_.end()) {
                  not_found_job_ids.erase(job_id);
                  return pd_it->second.get();
                }
                return nullptr;
              }) |
          ranges::views::filter(filter_nullptr);

      rn_input_rng =
          job_steps | ranges::views::keys |
          ranges::views::transform(
              [this, &not_found_job_ids](job_id_t job_id) -> JobInCtld* {
                auto rn_it = m_running_job_map_.find(job_id);
                if (rn_it != m_running_job_map_.end()) {
                  not_found_job_ids.erase(job_id);
                  return rn_it->second.get();
                }
                return nullptr;
              }) |
          ranges::views::filter(filter_nullptr);
    }

    auto pending_job_id_rng = pd_input_rng | joined_filters |
                              ranges::views::transform(rng_get_job_id);

    // Evaluate immediately. fn_cancel_pending_job will change the contents
    // of m_pending_job_map_ and invalidate the end() of
    // pending_task_rng.
    ranges::for_each(pending_job_id_rng | ranges::to<std::vector<job_id_t>>(),
                     fn_cancel_pending_job);

    auto running_job_rng = rn_input_rng | joined_filters;
    ranges::for_each(running_job_rng, fn_cancel_running_job);
  }  // release m_pending_job_map_mtx_ and m_running_job_map_mtx_

  if (has_explicit_job_filter) {
    for (job_id_t job_id : not_found_job_ids) {
      add_not_cancelled(job_id, "Job not found");
    }
  }
  return reply;
}

crane::grpc::RequeueJobReply JobScheduler::RequeueJob(
    const crane::grpc::RequeueJobRequest& request) {
  crane::grpc::RequeueJobReply reply;
  uid_t operator_uid = request.operator_uid();

  std::lock_guard persistence_guard(m_step_runtime_mtx_);
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);

  for (auto job_id : request.job_ids()) {
    auto it = m_running_job_map_.find(job_id);
    if (it == m_running_job_map_.end()) {
      auto pd_it = m_pending_job_map_.find(job_id);
      (*reply.mutable_not_requeued_jobs())[job_id] =
          pd_it != m_pending_job_map_.end() && pd_it->second->IsArrayParent()
              ? "Requeue array parent is not supported"
              : "Job not found or not running";
      continue;
    }

    auto& job = it->second;

    // Permission check
    if (operator_uid != 0 && operator_uid != job->uid) {
      auto result = g_account_manager->CheckIfUidHasPermOnUser(
          operator_uid, job->Username(), false);
      if (!result) {
        (*reply.mutable_not_requeued_jobs())[job_id] = "Permission denied";
        continue;
      }
    }

    // Only batch jobs can be requeued
    if (job->type == crane::grpc::Interactive) {
      (*reply.mutable_not_requeued_jobs())[job_id] =
          "Interactive jobs cannot be requeued";
      continue;
    }
    if (job->type == crane::grpc::Container) {
      (*reply.mutable_not_requeued_jobs())[job_id] =
          "Container jobs cannot be requeued";
      continue;
    }
    if (job->type != crane::grpc::Batch) {
      (*reply.mutable_not_requeued_jobs())[job_id] =
          "Only batch jobs can be requeued";
      continue;
    }

    if (job->JobToCtld().no_requeue()) {
      (*reply.mutable_not_requeued_jobs())[job_id] = "Job requested no requeue";
      continue;
    }

    if (!g_config.CtldConf.JobRequeue && !job->requeue_if_failed) {
      (*reply.mutable_not_requeued_jobs())[job_id] =
          "Job requeue is disabled by configuration";
      continue;
    }

    // Mark for requeue and persist to EmbeddedDB before terminating.
    bool is_configuring = job->Status() == crane::grpc::JobStatus::Configuring;
    bool was_requeue_requested = job->RequeueRequested();
    bool was_cancel_requested = job->CancelRequested();
    job->SetRequeueRequested(true);
    if (is_configuring) job->SetCancelRequested(true);

    if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job->JobDbId(),
                                                      job->RuntimeAttr())) {
      job->SetRequeueRequested(was_requeue_requested);
      if (is_configuring) job->SetCancelRequested(was_cancel_requested);
      (*reply.mutable_not_requeued_jobs())[job_id] =
          "Failed to persist requeue request";
      CRANE_ERROR("[Job #{}] Failed to persist requeue request.", job_id);
      continue;
    }

    if (is_configuring) {
      reply.add_requeued_jobs(job_id);
      CRANE_INFO("[Job #{}] Requeue requested by uid {} during Configuring.",
                 job_id, operator_uid);
      continue;
    }

    auto primary_step = job->PrimaryStep();
    if (primary_step) {
      TerminateRunningStepNoLock_(primary_step);
    } else {
      CRANE_DEBUG(
          "[Job #{}] No primary step when requeueing, may be completing.",
          job_id);
    }

    reply.add_requeued_jobs(job_id);
    CRANE_INFO("[Job #{}] Requeue requested by uid {}.", job_id, operator_uid);
  }

  return reply;
}

CraneExpectedRich<CranedId> JobScheduler::ResolveContainerStepTarget_(
    const ContainerStepTargetQuery& query,
    std::optional<crane::grpc::JobStatus>* current_status) {
  auto set_status = [current_status](crane::grpc::JobStatus status) {
    if (current_status != nullptr) *current_status = status;
  };
  const auto exited_code = query.is_exec
                               ? CraneErrCode::ERR_INVALID_PARAM
                               : CraneErrCode::ERR_CRI_CONTAINER_EXITED;
  auto deny_err = [&query]() {
    return FormatRichErr(CraneErrCode::ERR_PERMISSION_USER,
                         query.is_exec ? "Insufficient permission to exec."
                                       : "Insufficient permission to attach.");
  };

  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);

  if (auto pend_it = m_pending_job_map_.find(query.job_id);
      pend_it != m_pending_job_map_.end()) {
    if (!g_account_manager->CheckIfUidHasPermOnUser(
            query.uid, pend_it->second->Username(), false)) {
      return std::unexpected(deny_err());
    }
    set_status(pend_it->second->Status());
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_CONTAINER_NOT_READY,
                      "Job is still pending. Try again later."));
  }

  auto rn_it = m_running_job_map_.find(query.job_id);
  if (rn_it == m_running_job_map_.end()) {
    return std::unexpected(
        FormatRichErr(exited_code, "Requested job is not running."));
  }

  JobInCtld* job = rn_it->second.get();
  if (!g_account_manager->CheckIfUidHasPermOnUser(query.uid, job->Username(),
                                                  false)) {
    return std::unexpected(deny_err());
  }
  if (!job->IsContainer()) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                      "Requested job is not a container job."));
  }

  if (IsFinishedStepStatus(job->Status())) {
    if (query.step_id == kPrimaryStepId) {
      set_status(job->Status());
    }
    return std::unexpected(
        FormatRichErr(exited_code, "Requested job has already finished."));
  }

  auto* step = job->GetStep(query.step_id);
  if (step == nullptr) {
    if (!query.is_exec && query.step_id == kPrimaryStepId) {
      if (IsFinishedStepStatus(job->PrimaryStepStatus())) {
        set_status(job->PrimaryStepStatus());
        return std::unexpected(FormatRichErr(
            exited_code, "Requested primary step has already finished."));
      }
      if (job->IsAllocationCleaningUp() ||
          job->Status() == crane::grpc::JobStatus::Completing) {
        set_status(crane::grpc::JobStatus::Completing);
        return std::unexpected(
            FormatRichErr(exited_code, "Requested job is completing."));
      }
      if (job->Status() == crane::grpc::JobStatus::Suspended) {
        set_status(crane::grpc::JobStatus::Suspended);
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_CRI_CONTAINER_NOT_READY,
                          "Job is currently suspended."));
      }
      if (job->Status() == crane::grpc::JobStatus::Configuring) {
        set_status(crane::grpc::JobStatus::Configuring);
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_CRI_CONTAINER_NOT_READY,
                          "Job is still configuring. Try again later."));
      }
    }
    return std::unexpected(FormatRichErr(
        exited_code, "Requested step not running, already done?"));
  }

  if (step->type != crane::grpc::JobType::Container ||
      !step->StepToCtld().has_container_meta() ||
      !step->container_meta.has_value()) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                      "Requested step is not a container step."));
  }

  if (query.is_exec && !query.has_command) {
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                         "Command cannot be empty."));
  }

  const auto step_status = step->Status();
  if (IsFinishedStepStatus(step_status)) {
    set_status(step_status);
    return std::unexpected(
        FormatRichErr(exited_code, "Requested step has already finished."));
  }
  if (step_status == crane::grpc::JobStatus::Completing) {
    set_status(crane::grpc::JobStatus::Completing);
    return std::unexpected(FormatRichErr(
        query.is_exec ? CraneErrCode::ERR_CRI_CONTAINER_NOT_READY : exited_code,
        "Step is completing."));
  }
  if (!query.is_exec && job->Status() == crane::grpc::JobStatus::Suspended) {
    set_status(crane::grpc::JobStatus::Suspended);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_CONTAINER_NOT_READY,
                      "Job is currently suspended."));
  }
  if (step_status != crane::grpc::JobStatus::Running &&
      step_status != crane::grpc::JobStatus::Starting) {
    set_status(step_status);
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_CRI_CONTAINER_NOT_READY, "Step is not running."));
  }

  if (!query.is_exec) {
    const auto& container_meta = step->container_meta.value();
    if (query.req_tty && !container_meta.tty) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                        "TTY not enabled when creating this container step."));
    }
    if (query.req_stdin && !container_meta.stdin) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                        "STDIN not opened when creating this container step."));
    }
  }

  auto exec_nodes = step->ExecutionNodes();
  const auto requested_node =
      ResolveCranedIdAlias(std::string(query.node_name));
  if (query.node_name.empty()) {
    if (exec_nodes.size() > 1) {
      set_status(step_status);
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_CRI_MULTIPLE_NODES,
          query.is_exec
              ? "Cannot exec in container running on multiple nodes without "
                "target node name."
              : "Cannot attach to container running on multiple nodes without "
                "target node name."));
    }
    set_status(step_status);
    return *exec_nodes.begin();
  }
  if (exec_nodes.contains(requested_node)) {
    set_status(step_status);
    return requested_node;
  }
  return std::unexpected(
      FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                    "Requested node is not executing this step."));
}

crane::grpc::AttachContainerStepReply JobScheduler::AttachContainerStep(
    const crane::grpc::AttachContainerStepRequest& request) {
  crane::grpc::AttachContainerStepReply response;
  std::optional<crane::grpc::JobStatus> current_status;

  auto target = ResolveContainerStepTarget_({.job_id = request.job_id(),
                                             .step_id = request.step_id(),
                                             .uid = request.uid(),
                                             .node_name = request.node_name(),
                                             .is_exec = false,
                                             .req_tty = request.tty(),
                                             .req_stdin = request.stdin()},
                                            &current_status);
  if (!target.has_value()) {
    *response.mutable_status() = std::move(target.error());
    if (current_status.has_value()) {
      response.set_current_status(*current_status);
    }
    response.set_ok(false);
    return response;
  }

  auto stub = g_craned_keeper->GetCranedStub(*target);
  if (stub == nullptr || stub->Invalid()) {
    *response.mutable_status() = FormatRichErr(CraneErrCode::ERR_RPC_FAILURE,
                                               "Craned is not available.");
    response.set_ok(false);
    return response;
  }

  auto normalized_request = request;
  normalized_request.set_node_name(*target);
  auto reply = stub->AttachContainerStep(normalized_request);
  if (!reply.ok() && !reply.has_current_status() &&
      current_status.has_value()) {
    reply.set_current_status(*current_status);
  }
  return reply;
}

crane::grpc::ExecInContainerStepReply JobScheduler::ExecInContainerStep(
    const crane::grpc::ExecInContainerStepRequest& request) {
  crane::grpc::ExecInContainerStepReply response;

  auto target =
      ResolveContainerStepTarget_({.job_id = request.job_id(),
                                   .step_id = request.step_id(),
                                   .uid = request.uid(),
                                   .node_name = request.node_name(),
                                   .is_exec = true,
                                   .has_command = request.command_size() > 0});
  if (!target.has_value()) {
    *response.mutable_status() = std::move(target.error());
    response.set_ok(false);
    return response;
  }

  auto stub = g_craned_keeper->GetCranedStub(*target);
  if (stub == nullptr || stub->Invalid()) {
    *response.mutable_status() = FormatRichErr(CraneErrCode::ERR_RPC_FAILURE,
                                               "Craned is not available.");
    response.set_ok(false);
    return response;
  }

  auto normalized_request = request;
  normalized_request.set_node_name(*target);
  return stub->ExecInContainerStep(normalized_request);
}

crane::grpc::CreateReservationReply JobScheduler::CreateResv(
    const crane::grpc::CreateReservationRequest& request) {
  crane::grpc::CreateReservationReply reply;

  auto res = CreateResv_(request);
  if (!res.has_value()) {
    reply.set_ok(false);
    reply.set_reason(res.error().description());
  } else {
    reply.set_ok(true);
  }

  return reply;
}

CraneExpectedRich<void> JobScheduler::CreateResv_(
    const crane::grpc::CreateReservationRequest& request) {
  std::vector<std::string> validation_errors;

  std::unordered_set<std::string> allowed_accounts;
  for (const auto& account : request.allowed_accounts()) {
    if (!g_account_manager->GetExistedAccountInfo(account)) {
      validation_errors.push_back(account);
    }
    allowed_accounts.insert(account);
  }
  std::unordered_set<std::string> denied_accounts;
  for (const auto& account : request.denied_accounts()) {
    if (!g_account_manager->GetExistedAccountInfo(account)) {
      validation_errors.push_back(account);
    }
    denied_accounts.insert(account);
  }
  if (!validation_errors.empty()) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_ACCOUNT, "Invalid Accounts: {}",
                      absl::StrJoin(validation_errors, ", ")));
  }

  std::unordered_set<std::string> allowed_users;
  for (const auto& user : request.allowed_users()) {
    if (!g_account_manager->GetExistedUserInfo(user)) {
      validation_errors.push_back(user);
    }
    allowed_users.insert(user);
  }
  std::unordered_set<std::string> denied_users;
  for (const auto& user : request.denied_users()) {
    if (!g_account_manager->GetExistedUserInfo(user)) {
      validation_errors.push_back(user);
    }
    denied_users.insert(user);
  }
  if (!validation_errors.empty()) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_USER, "Invalid Users: {}",
                      absl::StrJoin(validation_errors, ", ")));
  }

  std::list<CranedId> craned_ids;
  if (!request.craned_regex().empty() &&
      !util::ParseHostList(request.craned_regex(), &craned_ids)) {
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_NODE_LIST,
                                         "Invalid craned_regex"));
  }
  CanonicalizeCranedIdList(&craned_ids);
  uint32_t node_num = craned_ids.size();

  absl::Time start_time =
      absl::FromUnixSeconds(request.start_time_unix_seconds());
  absl::Duration duration = absl::Seconds(request.duration_seconds());
  absl::Time end_time = start_time + duration;

  absl::Time now = absl::Now();
  if (end_time <= now)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                      "Reservation end time is in the past"));

  if (start_time < now) CRANE_WARN("Reservation start time is in the past");

  const PartitionId& partition = request.partition();
  if (partition.empty()) {
    if (node_num == 0) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_NODE_LIST,
                        "Nodes must be specified if partition is empty"));
    }
  } else {
    auto all_partitions_meta_map =
        g_meta_container->GetAllPartitionsMetaMapConstPtr();
    if (!all_partitions_meta_map->contains(partition)) {
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARTITION,
                                           "Partition {} not found",
                                           partition));
    }
    const auto part_meta_ptr =
        all_partitions_meta_map->at(partition).GetExclusivePtr();

    if (node_num == 0) {
      // Take all nodes in the partition
      for (CranedId const& craned_id : part_meta_ptr->craned_ids) {
        craned_ids.emplace_back(craned_id);
      }
      if (request.node_num() != 0) {
        // NodeCnt is valid only when craned_regex is empty
        node_num = request.node_num();
        if (craned_ids.size() < node_num) {
          return std::unexpected(FormatRichErr(
              CraneErrCode::ERR_NO_RESOURCE,
              "Not enough nodes in partition {}. Requested: {}, Available: {}",
              partition, node_num, craned_ids.size()));
        }
      } else {
        // All nodes need to be reserved
        node_num = craned_ids.size();
      }
    } else {
      // Check if specified nodes are in the partition
      for (CranedId const& craned_id : craned_ids) {
        if (!part_meta_ptr->craned_ids.contains(craned_id)) {
          validation_errors.push_back(craned_id);
        }
      }
      if (!validation_errors.empty()) {
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_REQUESTED_NODES_NOT_IN_PARTITION,
                          "Nodes not in partition {}: {}", partition,
                          util::HostNameListToStr(validation_errors)));
      }
    }
  }

  // An empty node list would be expanded again when replayed after restart.
  if (node_num == 0)
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_NO_RESOURCE,
                                         "No nodes available for reservation"));

  g_meta_container->LockResReduceEvents();
  auto unlock_res_reduce_events =
      absl::MakeCleanup([&] { g_meta_container->UnlockResReduceEvents(); });
  std::optional<CranedMetaContainer::CranedMetaMapPtr> craned_meta_map;
  std::vector<util::Synchronized<CranedMeta>::ExclusivePtr> craned_meta_vec;
  ResourceV3 allocated_res;
  {
    LockGuard running_guard(&m_running_job_map_mtx_);
    craned_meta_map.emplace(g_meta_container->GetCranedMetaMapPtr());
    std::vector<CranedId> nodes_not_found;
    std::vector<CranedId> nodes_conflicted;
    std::list<CranedId> selected_craned_ids;
    const auto check_node = [&](const CranedId& craned_id,
                                const CranedMeta& meta) {
      for (job_id_t job_id : meta.rn_job_res_map | std::views::keys) {
        const auto& job = m_running_job_map_.at(job_id);
        if (job->EndTime() > start_time) {
          nodes_conflicted.emplace_back(craned_id);
          return false;
        }
      }

      for (const auto& [st, ed] : meta.resv_in_node_map | std::views::values) {
        if (st < end_time && ed > start_time) {
          nodes_conflicted.emplace_back(craned_id);
          return false;
        }
      }
      return true;
    };

    for (CranedId const& craned_id : craned_ids) {
      auto it = (*craned_meta_map)->find(craned_id);
      if (it == (*craned_meta_map)->end()) {
        nodes_not_found.emplace_back(craned_id);
        continue;
      }
      auto craned_meta = it->second.GetExclusivePtr();

      if (!check_node(craned_id, *craned_meta)) continue;

      selected_craned_ids.emplace_back(craned_id);
      if (selected_craned_ids.size() >= node_num) {
        break;
      }
    }

    if (selected_craned_ids.size() < node_num) {
      std::string failed_msg = fmt::format(
          "Not enough nodes available for reservation. "
          "Requested: {}, Available: {}",
          node_num, selected_craned_ids.size());
      if (!nodes_not_found.empty()) {
        failed_msg +=
            ". " + fmt::format("Nodes not found: {}",
                               util::HostNameListToStr(nodes_not_found));
      }
      if (!nodes_conflicted.empty()) {
        failed_msg +=
            ". " +
            fmt::format(
                "Nodes conflicted by running jobs or other reservation: {}",
                util::HostNameListToStr(nodes_conflicted));
      }
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_NO_RESOURCE, "{}", failed_msg));
    }

    // Preserve the existing candidate selection order above. Only the
    // selected members are reordered before retaining their node locks.
    OrderCranedIdListByNodeOrder(&selected_craned_ids);
    for (const CranedId& craned_id : selected_craned_ids) {
      auto craned_meta = (*craned_meta_map)->at(craned_id).GetExclusivePtr();

      if (!check_node(craned_id, *craned_meta)) continue;

      // use static_meta in case of craned dead
      allocated_res.AddResourceInNode(craned_id, craned_meta->static_meta.res);
      craned_meta_vec.emplace_back(std::move(craned_meta));
    }

    if (craned_meta_vec.size() < node_num) {
      std::string failed_msg = fmt::format(
          "Not enough nodes available for reservation. "
          "Requested: {}, Available: {}",
          node_num, craned_meta_vec.size());
      if (!nodes_not_found.empty()) {
        failed_msg +=
            ". " + fmt::format("Nodes not found: {}",
                               util::HostNameListToStr(nodes_not_found));
      }
      if (!nodes_conflicted.empty()) {
        failed_msg +=
            ". " +
            fmt::format(
                "Nodes conflicted by running jobs or other reservation: {}",
                util::HostNameListToStr(nodes_conflicted));
      }
      craned_meta_vec.clear();
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_NO_RESOURCE, "{}", failed_msg));
    }
  }

  // Keep the selected membership, not the partition's candidate set. Recovery
  // must restore the same nodes instead of running node selection again.
  craned_ids.clear();
  for (const auto& [id, _] : allocated_res.EachNodeResMap())
    craned_ids.push_back(id);

  const ResvId& resv_name = request.reservation_name();
  uint64_t creation_order{0};
  {
    auto resv_meta_map = g_meta_container->GetResvMetaMapExclusivePtr();
    if (resv_meta_map->contains(resv_name)) {
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                           "Reservation name already exists"));
    }

    // Persist before publishing the reservation so a failed write leaves no
    // allocation in memory and recovery can retain the original DB record.
    creation_order = ++m_reservation_creation_order_;
    auto persisted = request;
    persisted.set_creation_order(creation_order);
    // Preserve full names, including mixed zero-padding, for recovery.
    persisted.set_craned_regex(absl::StrJoin(craned_ids, ","));
    persisted.set_node_num(craned_ids.size());
    txn_id_t txn_id{0};
    if (!g_embedded_db_client->BeginReservationDbTransaction(&txn_id) ||
        !g_embedded_db_client->UpdateReservationInfo(txn_id, resv_name,
                                                     persisted) ||
        !g_embedded_db_client->CommitReservationDbTransaction(txn_id)) {
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_DB_INSERT_FAILED,
          "Failed to persist selected nodes for reservation {}", resv_name));
    }

    std::vector<CranedId> affected_nodes_vec;
    for (auto& craned_meta : craned_meta_vec) {
      const auto& [it, ok] = craned_meta->resv_in_node_map.emplace(
          resv_name, std::make_pair(start_time, end_time));
      if (!ok) {
        CRANE_ERROR("Failed to insert reservation resource to {}",
                    craned_meta->static_meta.hostname);
      } else {
        affected_nodes_vec.emplace_back(craned_meta->static_meta.hostname);
      }
    }
    craned_meta_vec.clear();
    craned_meta_map.reset();

    g_meta_container->AddResReduceEventsAndUnlock(
        {{.reduce_time = start_time,
          .affected_nodes = std::move(affected_nodes_vec)}});
    std::move(unlock_res_reduce_events).Cancel();

    ResvMeta resv{.name = resv_name,
                  .creation_order = creation_order,
                  .part_id = partition,
                  .start_time = start_time,
                  .end_time = end_time,
                  .flex = request.flex(),
                  .accounts_black_list = allowed_accounts.empty(),
                  .users_black_list = allowed_users.empty(),
                  .accounts = allowed_accounts.empty()
                                  ? std::move(denied_accounts)
                                  : std::move(allowed_accounts),
                  .users = allowed_users.empty() ? std::move(denied_users)
                                                 : std::move(allowed_users),
                  .craned_ids = {craned_ids.begin(), craned_ids.end()},
                  .res_total = allocated_res,
                  .res_avail = allocated_res,
                  .rn_job_res_map = {}};

    const auto& [it, ok] = resv_meta_map->emplace(resv_name, std::move(resv));
    if (!ok) {
      // unreachable
      CRANE_ERROR(
          "Failed to insert reservation meta : Reservation name {} "
          "already exists",
          resv_name);
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Failed to insert reservation meta : Reservation name {} "
          "already exists",
          resv_name));
    }
  }

  m_resv_timer_queue_.enqueue(
      ResvTimerQueueElem{resv_name, end_time, creation_order});
  m_clean_resv_timer_queue_handle_->send();

  return {};
}

CraneExpectedRich<void> JobScheduler::CheckResvUpdateRequest_(
    const crane::grpc::UpdateReservationRequest& request,
    std::list<CranedId>* requested_nodes) {
  if (!request.has_start_time_unix_seconds() &&
      !request.has_end_time_unix_seconds() && !request.has_duration_seconds() &&
      !request.has_accounts() && !request.has_users() && !request.has_flex() &&
      !request.has_craned_regex())
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                      "No reservation attributes specified"));
  if (request.has_end_time_unix_seconds() && request.has_duration_seconds())
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                         "Specify either EndTime or Duration"));
  if (request.has_duration_seconds() && request.duration_seconds() <= 0)
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                         "Duration must be positive"));

  if (request.has_craned_regex()) {
    if (!util::ParseHostList(request.craned_regex(), requested_nodes) ||
        requested_nodes->empty())
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                        "Nodes must be a non-empty host list"));
    CanonicalizeCranedIdList(requested_nodes);
  }

  return CheckResvAccessLists_(request);
}

CraneExpectedRich<void> JobScheduler::CheckResvAccessLists_(
    const crane::grpc::UpdateReservationRequest& request) {
  for (const auto& [list, users] : {std::pair{&request.accounts(), false},
                                    std::pair{&request.users(), true}}) {
    if (!list->allowed().empty() && !list->denied().empty())
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Specify either allowed or denied {}", users ? "users" : "accounts"));
    for (const auto* names : {&list->allowed(), &list->denied()}) {
      for (const auto& name : *names) {
        const bool exists =
            users
                ? static_cast<bool>(g_account_manager->GetExistedUserInfo(name))
                : static_cast<bool>(
                      g_account_manager->GetExistedAccountInfo(name));
        if (!exists)
          return std::unexpected(
              FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, "Invalid {}: {}",
                            users ? "user" : "account", name));
      }
    }
  }
  return {};
}

CraneExpectedRich<void> JobScheduler::ApplyResvAccessUpdate_(
    const crane::grpc::UpdateReservationRequest& request, ResvMeta* updated) {
  if (request.has_accounts()) {
    updated->accounts_black_list = request.accounts().allowed().empty();
    const auto& names = updated->accounts_black_list
                            ? request.accounts().denied()
                            : request.accounts().allowed();
    updated->accounts = {names.begin(), names.end()};
  }
  if (request.has_users()) {
    updated->users_black_list = request.users().allowed().empty();
    const auto& names = updated->users_black_list ? request.users().denied()
                                                  : request.users().allowed();
    updated->users = {names.begin(), names.end()};
  }
  if ((request.has_accounts() || request.has_users()) &&
      updated->accounts.empty() && updated->users.empty())
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_PARAM,
        "Reservation must retain at least one user or account access list"));
  return {};
}

CraneExpectedRich<void> JobScheduler::ApplyResvTimeUpdate_(
    const crane::grpc::UpdateReservationRequest& request, absl::Time now,
    ResvMeta* updated) {
  const auto& name = updated->name;
  const auto old_start = updated->start_time;
  const auto old_end = updated->end_time;
  if (old_end <= now)
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                         "Reservation {} has expired", name));
  if (request.has_start_time_unix_seconds()) {
    if (old_start <= now)
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Cannot change StartTime of reservation {} after it has started",
          name));
    updated->start_time =
        absl::FromUnixSeconds(request.start_time_unix_seconds());
    if (updated->start_time < now)
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                        "StartTime must not be in the past"));
    updated->end_time = updated->start_time + (old_end - old_start);
  }
  if (request.has_end_time_unix_seconds())
    updated->end_time = absl::FromUnixSeconds(request.end_time_unix_seconds());
  if (request.has_duration_seconds())
    updated->end_time =
        updated->start_time + absl::Seconds(request.duration_seconds());
  if (updated->end_time <= updated->start_time || updated->end_time <= now ||
      updated->end_time == absl::InfiniteFuture())
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                      "EndTime must be finite and later than StartTime and the "
                      "current time"));
  return {};
}

namespace {
CraneExpectedRich<void> CheckPendingResvJobForUpdate(const ResvMeta& updated,
                                                     job_id_t job_id,
                                                     const auto& job,
                                                     bool check_nodes,
                                                     absl::Time now) {
  const auto& name = updated.name;
  if (std::max({now, updated.start_time, job.begin_time}) + job.time_limit >
      updated.end_time)
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_EXISTING_JOB,
        "Pending job {} does not fit the updated non-FLEX reservation window",
        job_id));
  if (!check_nodes) return {};
  for (const auto& node : job.included_nodes) {
    if (!updated.craned_ids.contains(node))
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_EXISTING_JOB,
          "Pending job {} requests node {} outside reservation {}", job_id,
          node, name));
  }
  auto partition = g_meta_container->GetPartitionMetasPtr(job.partition_id);
  if (!partition)
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_PARTITION,
        "Partition {} for pending job {} not found", job.partition_id, job_id));

  std::vector<uint64_t> capacities;
  const auto minimum =
      job.req_node_res_view + job.req_task_res_view * job.ntasks_per_node_min;
  for (const auto& [node, resource] : updated.res_total.EachNodeResMap()) {
    if (!partition->craned_ids.contains(node) ||
        (!job.included_nodes.empty() && !job.included_nodes.contains(node)) ||
        job.excluded_nodes.contains(node))
      continue;
    ResourceInNodeV3 feasible;
    if (!minimum.GetFeasibleResourceInNode(resource, &feasible)) continue;
    auto remaining_res = resource;
    remaining_res -= feasible;
    const auto remaining = remaining_res.ToResourceView();
    const auto cpu_capacity =
        static_cast<uint64_t>(remaining.GetCpuCount().raw_value() /
                              job.req_task_res_view.GetCpuCount().raw_value());
    const auto extra =
        std::min(cpu_capacity, remaining / job.req_task_res_view);
    capacities.push_back(std::min<uint64_t>(job.ntasks_per_node_min + extra,
                                            job.ntasks_per_node_max));
  }
  std::ranges::sort(capacities, std::greater<>());
  if (capacities.size() < job.node_num ||
      std::accumulate(capacities.begin(), capacities.begin() + job.node_num,
                      uint64_t{0}) < job.ntasks)
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_EXISTING_JOB,
        "Pending job {} cannot fit the nodes of non-FLEX reservation {}",
        job_id, name));
  return {};
}

CraneExpectedRich<void> CheckRunningResvJobForUpdate(const ResvMeta& updated,
                                                     const JobInCtld& job,
                                                     bool check_nodes,
                                                     absl::Time now) {
  if (job.reservation != updated.name ||
      job.ReservationCreationOrder() != updated.creation_order)
    return {};
  if (job.EndTime() > updated.end_time || now < updated.start_time)
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_EXISTING_JOB,
        "Running job {} does not fit the updated non-FLEX reservation window",
        job.JobId()));
  if (!check_nodes) return {};
  for (const auto& node : job.CranedIds()) {
    if (!updated.craned_ids.contains(node))
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_EXISTING_JOB,
                        "Running job {} uses node {} outside reservation {}",
                        job.JobId(), node, updated.name));
  }
  return {};
}
}  // namespace

CraneExpectedRich<void> JobScheduler::LockAndCheckResvNodes_(
    const ResvMeta& updated, const absl::flat_hash_set<CranedId>& old_nodes,
    CranedMetaContainer::CranedMetaRawMap& craned_meta_map,
    std::vector<util::Synchronized<CranedMeta>::ExclusivePtr>* nodes) {
  const auto& name = updated.name;
  std::list<CranedId> node_ids(updated.craned_ids.begin(),
                               updated.craned_ids.end());
  std::ranges::copy_if(
      old_nodes, std::back_inserter(node_ids),
      [&](const auto& id) { return !updated.craned_ids.contains(id); });
  OrderCranedIdListByNodeOrder(&node_ids);
  for (const auto& id : node_ids) {
    auto it = craned_meta_map.find(id);
    if (it == craned_meta_map.end())
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                           "Node {} not found", id));
    auto node = it->second.GetExclusivePtr();
    if (!updated.craned_ids.contains(id)) {
      nodes->push_back(std::move(node));
      continue;
    }
    if (!updated.part_id.empty() &&
        !std::ranges::contains(node->static_meta.partition_ids,
                               updated.part_id))
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                           "Node {} is not in partition {}", id,
                                           updated.part_id));
    for (const auto& [owner, window] : node->resv_in_node_map) {
      if (owner != name && window.first < updated.end_time &&
          window.second > updated.start_time)
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "Updated reservation overlaps reservation {} on node {}", owner,
            id));
    }
    for (const auto& [job_id, _] : node->rn_job_res_map) {
      const auto& job = m_running_job_map_.at(job_id);
      if (old_nodes.contains(id) && job->reservation == name &&
          job->ReservationCreationOrder() == updated.creation_order)
        continue;
      if (job->EndTime() > updated.start_time)
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_EXISTING_JOB,
            "Updated reservation overlaps running job {} on node {}", job_id,
            id));
    }
    nodes->push_back(std::move(node));
  }
  return {};
}

void JobScheduler::UpdateResvNodeResources_(
    ResvMeta* meta, const absl::flat_hash_set<CranedId>& updated_nodes,
    const std::vector<util::Synchronized<CranedMeta>::ExclusivePtr>& nodes) {
  for (const auto& node : nodes) {
    const auto& id = node->static_meta.hostname;
    const bool added = updated_nodes.contains(id);
    if (added == meta->craned_ids.contains(id)) continue;
    if (added) {
      meta->res_total.AddResourceInNode(id, node->static_meta.res);
      meta->res_avail.AddResourceInNode(id, node->static_meta.res);
    } else {
      meta->res_total.EachNodeResMap().erase(id);
      meta->res_avail.EachNodeResMap().erase(id);
    }
    for (const auto& [job_id, resource] : node->rn_job_res_map) {
      const auto& job = m_running_job_map_.at(job_id);
      if (job->reservation != meta->name ||
          job->ReservationCreationOrder() != meta->creation_order)
        continue;
      auto& reserved = meta->rn_job_res_map.at(job_id);
      if (added) {
        reserved.AddResourceInNode(id, resource);
        meta->res_avail.SubtractResourceInNode(id, resource);
      } else {
        reserved.EachNodeResMap().erase(id);
      }
    }
  }
  meta->craned_ids = updated_nodes;
}

std::vector<CranedMetaContainer::ResReduceEvent>
JobScheduler::MakeResvUpdateReduceEvents_(
    const ResvMeta& updated, absl::Time old_start, absl::Time old_end,
    const absl::flat_hash_set<CranedId>& old_nodes) {
  absl::Time part_reduce_time = absl::InfiniteFuture();
  absl::Time resv_reduce_time = absl::InfiniteFuture();
  if (updated.start_time < old_start) part_reduce_time = updated.start_time;
  if (updated.end_time > old_end)
    part_reduce_time =
        std::min(part_reduce_time, std::max(old_end, updated.start_time));
  if (!updated.flex) {
    if (updated.start_time > old_start) resv_reduce_time = old_start;
    if (updated.end_time < old_end)
      resv_reduce_time =
          std::min(resv_reduce_time, std::max(updated.end_time, old_start));
  }
  std::vector<CranedId> added, removed, retained;
  for (const auto& node : updated.craned_ids)
    (old_nodes.contains(node) ? retained : added).push_back(node);
  for (const auto& node : old_nodes)
    if (!updated.craned_ids.contains(node)) removed.push_back(node);
  std::vector<CranedMetaContainer::ResReduceEvent> reductions;
  if (part_reduce_time != absl::InfiniteFuture() && !retained.empty())
    reductions.push_back(
        {.reduce_time = part_reduce_time, .affected_nodes = retained});
  if (resv_reduce_time != absl::InfiniteFuture() && !retained.empty())
    reductions.push_back({.reservation = updated.name,
                          .reduce_time = resv_reduce_time,
                          .affected_nodes = std::move(retained)});
  if (!added.empty())
    reductions.push_back({.reduce_time = updated.start_time,
                          .affected_nodes = std::move(added)});
  if (!updated.flex && !removed.empty())
    reductions.push_back({.reservation = updated.name,
                          .reduce_time = old_start,
                          .affected_nodes = std::move(removed)});
  return reductions;
}

CraneExpectedRich<void> JobScheduler::CheckResvJobsForUpdate_(
    const ResvMeta& updated, absl::Time old_start, absl::Time old_end,
    bool old_flex, bool nodes_changed, absl::Time now) {
  if (updated.flex) return {};
  const bool restrict_window =
      old_flex || updated.start_time > old_start || updated.end_time < old_end;
  if (restrict_window) {
    for (const auto& [id, job] : m_pending_job_map_) {
      if (job->reservation != updated.name ||
          job->ReservationCreationOrder() != updated.creation_order)
        continue;
      if (auto result =
              CheckPendingResvJobForUpdate(updated, id, *job, old_flex, now);
          !result)
        return result;
    }
    for (const auto& [id, meta] : m_requeuing_jobs_) {
      if (!meta.reservation || meta.job_to_ctld.reservation() != updated.name ||
          meta.reservation->creation_order != updated.creation_order)
        continue;
      if (auto result = CheckPendingResvJobForUpdate(
              updated, id, *meta.reservation, old_flex, now);
          !result)
        return result;
    }
  }
  if (!restrict_window && !nodes_changed) return {};
  for (const auto& [_, job] : m_running_job_map_) {
    if (auto result = CheckRunningResvJobForUpdate(
            updated, *job, old_flex || nodes_changed, now);
        !result)
      return result;
  }
  return {};
}

CraneExpectedRich<void> JobScheduler::PersistResvUpdate_(
    const ResvMeta& updated) {
  const auto& name = updated.name;
  crane::grpc::CreateReservationRequest persisted;
  persisted.set_reservation_name(name);
  persisted.set_creation_order(updated.creation_order);
  persisted.set_start_time_unix_seconds(
      absl::ToUnixSeconds(updated.start_time));
  persisted.set_duration_seconds(
      absl::ToInt64Seconds(updated.end_time - updated.start_time));
  persisted.set_partition(updated.part_id);
  persisted.set_craned_regex(absl::StrJoin(updated.craned_ids, ","));
  persisted.set_node_num(updated.craned_ids.size());
  persisted.set_flex(updated.flex);
  auto* accounts = updated.accounts_black_list
                       ? persisted.mutable_denied_accounts()
                       : persisted.mutable_allowed_accounts();
  accounts->Assign(updated.accounts.begin(), updated.accounts.end());
  auto* users = updated.users_black_list ? persisted.mutable_denied_users()
                                         : persisted.mutable_allowed_users();
  users->Assign(updated.users.begin(), updated.users.end());
  txn_id_t txn_id{0};
  if (!g_embedded_db_client->BeginReservationDbTransaction(&txn_id))
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_UPDATE_DATABASE,
        "Failed to begin update transaction for reservation {}", name));
  bool persisted_ok =
      g_embedded_db_client->UpdateReservationInfo(txn_id, name, persisted);
  if (!g_embedded_db_client->CommitReservationDbTransaction(txn_id))
    persisted_ok = false;
  if (!persisted_ok)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE,
                      "Failed to persist reservation {} update", name));

  return {};
}

CraneExpectedRich<void> JobScheduler::UpdateResv(
    const crane::grpc::UpdateReservationRequest& request) {
  std::list<CranedId> requested_nodes;
  if (auto result = CheckResvUpdateRequest_(request, &requested_nodes); !result)
    return result;

  g_meta_container->LockResReduceEvents();
  absl::Cleanup unlock_events = [] {
    g_meta_container->UnlockResReduceEvents();
  };
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);

  const auto& name = request.reservation_name();
  ResvMeta updated;
  {
    auto meta = g_meta_container->GetResvMetaPtr(name);
    if (!meta)
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_NON_EXISTENT,
                                           "Reservation {} not found", name));
    updated.name = meta->name;
    updated.creation_order = meta->creation_order;
    updated.part_id = meta->part_id;
    updated.start_time = meta->start_time;
    updated.end_time = meta->end_time;
    updated.flex = meta->flex;
    updated.accounts_black_list = meta->accounts_black_list;
    updated.users_black_list = meta->users_black_list;
    updated.accounts = meta->accounts;
    updated.users = meta->users;
    updated.craned_ids = meta->craned_ids;
    if (!request.has_craned_regex() && meta->flex && request.has_flex() &&
        !request.flex())
      updated.res_total = meta->res_total;
  }
  const auto now = absl::FromUnixSeconds(absl::ToUnixSeconds(absl::Now()));
  const auto old_start = updated.start_time;
  const auto old_end = updated.end_time;
  const bool old_flex = updated.flex;
  if (auto result = ApplyResvTimeUpdate_(request, now, &updated); !result)
    return result;
  if (request.has_flex()) updated.flex = request.flex();
  if (auto result = ApplyResvAccessUpdate_(request, &updated); !result)
    return result;

  absl::flat_hash_set<CranedId> previous_nodes;
  if (request.has_craned_regex()) {
    previous_nodes = std::move(updated.craned_ids);
    updated.craned_ids = {requested_nodes.begin(), requested_nodes.end()};
  }
  const auto& old_nodes =
      request.has_craned_regex() ? previous_nodes : updated.craned_ids;
  const bool nodes_changed = old_nodes != updated.craned_ids;
  if (request.has_craned_regex() && old_flex && !updated.flex) {
    for (const auto& id : updated.craned_ids) {
      auto node = g_meta_container->GetCranedMetaPtr(id);
      if (!node)
        return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                                             "Node {} not found", id));
      updated.res_total.AddResourceInNode(id, node->static_meta.res);
    }
  }
  // Check live partition membership before holding node locks.
  if (auto result = CheckResvJobsForUpdate_(updated, old_start, old_end,
                                            old_flex, nodes_changed, now);
      !result)
    return result;

  const bool window_changed =
      old_start != updated.start_time || old_end != updated.end_time;
  std::optional<CranedMetaContainer::CranedMetaMapPtr> craned_meta_map;
  std::vector<util::Synchronized<CranedMeta>::ExclusivePtr> nodes;
  if (window_changed || request.has_craned_regex()) {
    craned_meta_map.emplace(g_meta_container->GetCranedMetaMapPtr());
    if (auto result = LockAndCheckResvNodes_(updated, old_nodes,
                                             **craned_meta_map, &nodes);
        !result)
      return result;
  }

  if (auto result = PersistResvUpdate_(updated); !result) return result;

  {
    auto meta = g_meta_container->GetResvMetaPtr(name);
    CRANE_ASSERT(meta && meta->creation_order == updated.creation_order);
    meta->start_time = updated.start_time;
    meta->end_time = updated.end_time;
    meta->flex = updated.flex;
    meta->accounts_black_list = updated.accounts_black_list;
    meta->users_black_list = updated.users_black_list;
    meta->accounts = std::move(updated.accounts);
    meta->users = std::move(updated.users);
    if (nodes_changed)
      UpdateResvNodeResources_(&*meta, updated.craned_ids, nodes);
    for (auto& node : nodes) {
      if (updated.craned_ids.contains(node->static_meta.hostname))
        node->resv_in_node_map[name] = {updated.start_time, updated.end_time};
      else
        node->resv_in_node_map.erase(name);
    }
  }
  nodes.clear();
  craned_meta_map.reset();
  if (old_end != updated.end_time) {
    m_resv_timer_queue_.enqueue(
        {name, updated.end_time, updated.creation_order});
    m_clean_resv_timer_queue_handle_->send();
  }
  std::vector<CranedMetaContainer::ResReduceEvent> reductions;
  if (window_changed || nodes_changed)
    reductions =
        MakeResvUpdateReduceEvents_(updated, old_start, old_end, old_nodes);
  g_meta_container->AddResReduceEventsAndUnlock(std::move(reductions));
  std::move(unlock_events).Cancel();
  return {};
}

crane::grpc::DeleteReservationReply JobScheduler::DeleteResv(
    const crane::grpc::DeleteReservationRequest& request) {
  crane::grpc::DeleteReservationReply reply;

  const ResvId& resv_name = request.reservation_name();

  auto res = DeleteResvMeta_(resv_name);
  if (res.has_value()) {
    reply.set_ok(true);
  } else {
    reply.set_ok(false);
    reply.set_reason(res.error().description());
  }

  return reply;
}

CraneExpectedRich<void> JobScheduler::DeleteResvMeta_(
    const ResvId& resv_id, std::optional<uint64_t> expected_creation_order,
    std::optional<absl::Time> expected_end_time) {
  g_meta_container->LockResReduceEvents();
  absl::Cleanup unlock_events = [] {
    g_meta_container->UnlockResReduceEvents();
  };
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  absl::flat_hash_set<CranedId> craned_ids;
  uint64_t creation_order;
  {
    auto resv_meta = g_meta_container->GetResvMetaPtr(resv_id);
    CRANE_TRACE("Deleting reservation {}", resv_id);
    if (!resv_meta)
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_NON_EXISTENT, "Reservation {} not found", resv_id));

    creation_order = resv_meta->creation_order;
    if (expected_creation_order && creation_order != *expected_creation_order)
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_NON_EXISTENT,
                        "Reservation {} with creation order {} not found",
                        resv_id, *expected_creation_order));

    if (expected_end_time && resv_meta->end_time != *expected_end_time)
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_NON_EXISTENT,
          "Reservation {} cleanup timer has been superseded", resv_id));

    if (!resv_meta->flex && !resv_meta->rn_job_res_map.empty())
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_EXISTING_JOB,
          "Not allowed to delete reservation {} with running jobs", resv_id));

    craned_ids = resv_meta->craned_ids;
  }

  std::vector<JobInCtld*> pending_jobs;
  for (const auto& [_, job] : m_pending_job_map_) {
    if (job->reservation == resv_id &&
        job->ReservationCreationOrder() == creation_order)
      pending_jobs.push_back(job.get());
  }
  if (!pending_jobs.empty()) {
    txn_id_t txn_id{0};
    if (!g_embedded_db_client->BeginVariableDbTransaction(&txn_id))
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_UPDATE_DATABASE,
          "Failed to begin job hold transaction for reservation {}", resv_id));

    bool ok = true;
    for (const auto* job : pending_jobs) {
      auto runtime_attr = job->RuntimeAttr();
      runtime_attr.set_reservation("");
      runtime_attr.set_reservation_creation_order(0);
      runtime_attr.set_held(true);
      runtime_attr.set_held_by_admin(job->Held() &&
                                     job->RuntimeAttr().held_by_admin());
      runtime_attr.set_hold_reason("ReservationDeleted");
      if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
              txn_id, job->JobDbId(), runtime_attr))
        ok = false;
    }
    if (!g_embedded_db_client->CommitVariableDbTransaction(txn_id)) ok = false;
    if (!ok)
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_UPDATE_DATABASE,
          "Failed to persist job holds for reservation {}", resv_id));

    for (auto* job : pending_jobs) job->HoldForDeletedReservation();
  }

  {
    txn_id_t txn_id{0};
    if (!g_embedded_db_client->BeginReservationDbTransaction(&txn_id))
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_UPDATE_DATABASE,
          "Failed to begin deletion transaction for reservation {}", resv_id));
    bool ok = g_embedded_db_client->DeleteReservationInfo(txn_id, resv_id);
    if (!g_embedded_db_client->CommitReservationDbTransaction(txn_id))
      ok = false;
    if (!ok)
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_UPDATE_DATABASE,
          "Failed to delete reservation {} from database", resv_id));
  }

  g_meta_container->GetResvMetaMapExclusivePtr()->erase(resv_id);
  for (const auto& craned_id : craned_ids) {
    auto craned_meta_ptr = g_meta_container->GetCranedMetaPtr(craned_id);
    if (!craned_meta_ptr) {
      CRANE_ERROR("Node {} not found when deleting reservation {}", craned_id,
                  resv_id);
      continue;
    }

    auto& reservation_resource_map = craned_meta_ptr->resv_in_node_map;
    auto it = reservation_resource_map.find(resv_id);
    if (it == reservation_resource_map.end()) {
      CRANE_ERROR(
          "Reservation not found on node {} when deleting reservation {}",
          craned_id, resv_id);
      continue;
    }
    reservation_resource_map.erase(it);
  }
  g_meta_container->AddResReduceEventsAndUnlock(
      {{.reservation = resv_id,
        .reduce_time = absl::Now(),
        .affected_nodes = {craned_ids.begin(), craned_ids.end()}}});
  std::move(unlock_events).Cancel();
  return {};
}

crane::grpc::DeleteReservationReply JobScheduler::PurgeAllReservations() {
  crane::grpc::DeleteReservationReply reply;

  // Collect all reservation names first
  std::vector<ResvId> resv_names;
  {
    auto resv_meta_map = g_meta_container->GetResvMetaMapConstPtr();
    for (const auto& [name, _] : *resv_meta_map) {
      resv_names.push_back(name);
    }
  }

  std::vector<std::string> failed_reasons;
  for (const auto& name : resv_names) {
    auto res = DeleteResvMeta_(name);
    if (!res) {
      failed_reasons.push_back(res.error().description());
    }
  }

  if (failed_reasons.empty()) {
    reply.set_ok(true);
  } else {
    reply.set_ok(false);
    reply.set_reason(fmt::format("{}", fmt::join(failed_reasons, "; ")));
  }

  return reply;
}

void JobScheduler::CleanJobTimerCb_() {
  m_clean_job_timer_queue_handle_->send();
}

void JobScheduler::JobTimerAsyncCb_() {
  if (m_job_timer_queue_.size_approx() >= kJobHoldTimerBatchNum) {
    m_clean_job_timer_queue_handle_->send();
  }
}

void JobScheduler::CleanJobTimerQueueCb_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  // It's ok to use an approximate size.
  size_t approximate_size = m_job_timer_queue_.size_approx();

  std::vector<JobTimerQueueElem> timer_to_create;
  timer_to_create.resize(approximate_size);

  size_t actual_size = m_job_timer_queue_.try_dequeue_bulk(
      timer_to_create.begin(), approximate_size);

  timer_to_create.resize(actual_size);

  for (auto& [req, promise] : timer_to_create) {
    const auto& [job_id, secs, by_admin] = req;

    CraneErrCode err = SetHoldForJobInRamAndDb_(job_id, secs != 0, by_admin);
    if (err != CraneErrCode::SUCCESS) {
      promise.set_value(err);
      continue;
    }

    auto timer_it = m_job_timer_handles_.find(job_id);
    if (timer_it != m_job_timer_handles_.end()) {
      timer_it->second->close();
      m_job_timer_handles_.erase(timer_it);
    }

    if (secs == 0) {  // Remove timer
      CRANE_TRACE("Remove hold constraint timer for job #{}.", job_id);
    } else if (secs == std::numeric_limits<int64_t>::max()) {
      CRANE_TRACE("Add a hold constraint for job #{} without timer.", job_id);
    } else {  // Set timer
      CRANE_TRACE("Add a hold constraint for job #{} with {}s timer.", job_id,
                  secs);

      auto on_timer_cb = [this, job_id](const uvw::timer_event&,
                                        uvw::timer_handle& handle) {
        CraneErrCode err = SetHoldForJobInRamAndDb_(job_id, false, true, true);
        if (err != CraneErrCode::SUCCESS)
          CRANE_ERROR("Failed to release job #{} after hold.", job_id);

        handle.close();
        m_job_timer_handles_.erase(job_id);
      };

      auto job_timer_handle = uvw_loop->resource<uvw::timer_handle>();
      job_timer_handle->on<uvw::timer_event>(std::move(on_timer_cb));
      job_timer_handle->start(std::chrono::seconds(secs), 0s);
      m_job_timer_handles_[job_id] = std::move(job_timer_handle);
    }

    promise.set_value(err);
  }
}

void JobScheduler::CleanResvTimerQueueCb_(
    const std::shared_ptr<uvw::loop>& uvw_loop) {
  // It's ok to use an approximate size.
  size_t approximate_size = m_resv_timer_queue_.size_approx();

  std::vector<ResvTimerQueueElem> timer_to_create;
  timer_to_create.resize(approximate_size);

  size_t actual_size = m_resv_timer_queue_.try_dequeue_bulk(
      timer_to_create.begin(), approximate_size);

  timer_to_create.resize(actual_size);

  absl::Time now = absl::Now();
  for (const auto& [reservation_id, end_time, creation_order] :
       timer_to_create) {
    {
      auto resv_meta = g_meta_container->GetResvMetaPtr(reservation_id);
      if (!resv_meta || resv_meta->creation_order != creation_order ||
          resv_meta->end_time != end_time)
        continue;
    }

    auto timer_it = m_resv_timer_handles_.find(reservation_id);
    if (timer_it != m_resv_timer_handles_.end()) {
      timer_it->second->close();
      m_resv_timer_handles_.erase(timer_it);
    }

    auto on_timer_cb = [this, reservation_id, creation_order, end_time](
                           const uvw::timer_event&, uvw::timer_handle& handle) {
      auto err = DeleteResvMeta_(reservation_id, creation_order, end_time);

      if (err.has_value() ||
          err.error().code() == CraneErrCode::ERR_NON_EXISTENT) {
        handle.close();
        auto it = m_resv_timer_handles_.find(reservation_id);
        if (it != m_resv_timer_handles_.end() && it->second.get() == &handle)
          m_resv_timer_handles_.erase(it);
      } else if (err.error().code() == CraneErrCode::ERR_EXISTING_JOB) {
        CRANE_TRACE("Reservation {} still has running jobs, retrying cleanup",
                    reservation_id);
      } else {
        CRANE_WARN("Failed to clean up reservation {}: {}", reservation_id,
                   err.error().description());
      }
    };
    auto resv_timer_handle_ = uvw_loop->resource<uvw::timer_handle>();
    resv_timer_handle_->on<uvw::timer_event>(std::move(on_timer_cb));
    const auto remaining =
        std::max(end_time - absl::Now(), absl::ZeroDuration());
    const auto delay = absl::ToChronoMilliseconds(
        absl::Ceil(remaining, absl::Milliseconds(1)));
    // libuv starts relative timers from the loop's cached clock.
    uvw_loop->update();
    resv_timer_handle_->start(delay,
                              std::chrono::seconds(kEraseResvIntervalSec));
    m_resv_timer_handles_[reservation_id] = std::move(resv_timer_handle_);
  }
}

void JobScheduler::CancelJobTimerCb_() {
  m_clean_cancel_job_queue_handle_->send();
}

void JobScheduler::CancelJobAsyncCb_() {
  if (m_cancel_job_queue_.size_approx() >= kCancelJobBatchNum) {
    m_clean_cancel_job_queue_handle_->send();
  }
}

void JobScheduler::CleanCancelJobQueueCb_() {
  // It's ok to use an approximate size.
  size_t approximate_size = m_cancel_job_queue_.size_approx();
  if (approximate_size == 0) return;

  std::vector<CancelJobQueueElem> jobs_to_cancel;
  jobs_to_cancel.reserve(approximate_size);

  // Carry the ownership of JobInCtld for automatic destruction.
  std::vector<std::unique_ptr<JobInCtld>> pending_job_ptr_vec;
  std::vector<std::unique_ptr<CommonStepInCtld>> pending_step_ptr_vec;
  std::vector<CancelArrayParentQueueElem> array_parents_to_cancel;
  HashMap<CranedId,
          std::unordered_map<crane::grpc::TerminateSource,
                             std::unordered_map<job_id_t, std::set<step_id_t>>,
                             absl::Hash<crane::grpc::TerminateSource>>>
      running_job_craned_id_map;

  size_t actual_size = m_cancel_job_queue_.try_dequeue_bulk(
      std::back_inserter(jobs_to_cancel), approximate_size);
  if (actual_size == 0) return;

  // For pending jobs and array parents, finish scheduler-side metadata. For
  // running jobs, batch TerminateSteps RPCs by Craned.
  for (auto& elem : jobs_to_cancel) {
    std::visit(  //
        VariantVisitor{
            [&](CancelPendingJobQueueElem& pd_elem) {
              pd_elem.job->SetStatus(pd_elem.finish_status);
              pending_job_ptr_vec.emplace_back(std::move(pd_elem.job));
            },
            [&](CancelRunningJobQueueElem& rn_elem) {
              running_job_craned_id_map[rn_elem.craned_id]
                                       [rn_elem.terminate_source]
                                       [rn_elem.job_id]
                                           .insert(rn_elem.step_id);
            },
            [&](CancelPendingStepQueueElem& pd_step_elem) {
              pending_step_ptr_vec.emplace_back(std::move(pd_step_elem.step));
            },
            [&](CancelRunningJobByIdElem& id_elem) {
              LockGuard running_guard_for_id(&m_running_job_map_mtx_);
              for (job_id_t jid : id_elem.job_ids) {
                auto job_it = m_running_job_map_.find(jid);
                if (job_it == m_running_job_map_.end()) continue;
                auto& job = job_it->second;
                auto process_step = [&](CommonStepInCtld* step) {
                  for (const CranedId& craned_id : step->ExecutionNodes()) {
                    running_job_craned_id_map[craned_id]
                                             [id_elem.terminate_source][jid]
                                                 .insert(step->StepId());
                  }
                };
                if (job->PrimaryStep()) process_step(job->PrimaryStep());
                for (auto& [sid, step] : job->Steps()) process_step(step.get());
              }
            },
            [&](CancelArrayParentQueueElem& array_elem) {
              array_parents_to_cancel.emplace_back(array_elem);
            },
        },
        elem);
  }

  std::vector<ArrayManager::FinalizedArrayParent> final_array_parents;
  if (!array_parents_to_cancel.empty()) {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);

    absl::Time cancel_time = absl::Now();
    for (const auto& array_elem : array_parents_to_cancel) {
      auto finish_result = m_array_manager_->ApplyParentTerminalResult(
          array_elem.parent_job_id, cancel_time);
      if (!finish_result.parent_found) continue;

      if (array_elem.terminate_running_children) {
        for (job_id_t child_id : finish_result.unfinished_child_job_ids) {
          auto rn_it = m_running_job_map_.find(child_id);
          if (rn_it == m_running_job_map_.end()) continue;
          CancelRunningJobNoLock_(rn_it->second.get(),
                                  crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
        }
      }

      final_array_parents.insert(
          final_array_parents.end(),
          std::make_move_iterator(finish_result.final_parents.begin()),
          std::make_move_iterator(finish_result.final_parents.end()));
    }

    SpliceFinalArrayParentsFromPendingMapNoLock_(final_array_parents);
  }

  auto now = google::protobuf::util::TimeUtil::GetCurrentTime();

  // Process offline craned nodes with timeout check
  for (auto&& [craned_id, terminate_batches] : running_job_craned_id_map) {
    if (!g_meta_container->CheckCranedOnline(craned_id)) {
      for (auto&& [terminate_source, steps] : terminate_batches) {
        (void)terminate_source;
        for (auto [job_id, step_ids] : steps) {
          for (auto step_id : step_ids)
            StepCompletingAndStatusChangeAsync(
                job_id, step_id, craned_id, crane::grpc::JobStatus::Cancelled,
                ExitCode::EC_TERMINATED, "", now);
        }
      }
      continue;
    }
    for (auto&& [terminate_source, steps] : terminate_batches) {
      g_thread_pool->detach_task(
          [id = craned_id, steps_to_cancel = steps, terminate_source]() {
            CRANE_TRACE("Craned {} is going to terminate [{}] with source {}.",
                        id, util::JobStepsToString(steps_to_cancel),
                        static_cast<int>(terminate_source));
            auto stub = g_craned_keeper->GetCranedStub(id);

            if (stub && !stub->Invalid()) {
              stub->TerminateSteps(steps_to_cancel, terminate_source);
            }
          });
    }
  }

  absl::Time cancel_time = absl::Now();

  if (!pending_job_ptr_vec.empty()) {
    for (auto& job : pending_job_ptr_vec) {
      job->SetStartTime(cancel_time);
      job->SetEndTime(cancel_time);
      g_account_meta_container->FreeMetaSubmitResource(
          *job, QosSubmitReserveCount_(*job));

      job->TriggerDependencyEvents(crane::grpc::DependencyType::AFTER,
                                   cancel_time);
      job->TriggerTerminalDependencyEvents(cancel_time);

      if (job->type == crane::grpc::Interactive) {
        auto& meta = std::get<InteractiveMeta>(job->meta);
        // Cancel request may not come from crun/calloc but from ccancel,
        // ask them to exit
        if (!meta.has_been_cancelled_on_front_end) {
          meta.has_been_cancelled_on_front_end = true;
          g_thread_pool->detach_task(
              [cb = meta.cb_step_cancel, job_id = job->JobId(),
               step_id = kPrimaryStepId, status = job->Status(),
               exit_code = job->ExitCode()] {
                cb({job_id, step_id, status, exit_code});
              });
        } else {
          // Cancel request from crun/calloc, reply CompletionAck
          g_thread_pool->detach_task(
              [cb = meta.cb_step_completed, cfored = meta.cfored_name,
               job_id = job->JobId(), step_id = kPrimaryStepId,
               status = job->Status(), exit_code = job->ExitCode()] {
                cb({job_id, step_id, true, cfored, status, exit_code});
              });
        }
      }
    }

    std::unordered_set<JobInCtld*> pd_job_raw_ptrs;

    for (auto& job : pending_job_ptr_vec) pd_job_raw_ptrs.emplace(job.get());

    std::vector<ArrayManager::FinalizedArrayParent> pending_final_array_parents;
    {
      LockGuard pending_guard(&m_pending_job_map_mtx_);
      for (auto& job : pending_job_ptr_vec) {
        if (!job->IsArrayChild() || !job->ArrayJobId().has_value()) continue;
        auto parents =
            m_array_manager_->OnChildTerminal(job.get(), pd_job_raw_ptrs);
        pending_final_array_parents.insert(
            pending_final_array_parents.end(),
            std::make_move_iterator(parents.begin()),
            std::make_move_iterator(parents.end()));
      }
      SpliceFinalArrayParentsFromPendingMapNoLock_(pending_final_array_parents);
    }
    final_array_parents.insert(
        final_array_parents.end(),
        std::make_move_iterator(pending_final_array_parents.begin()),
        std::make_move_iterator(pending_final_array_parents.end()));

    ProcessFinalJobs_(pd_job_raw_ptrs);
  }

  if (!final_array_parents.empty()) {
    ArrayManager::ProcessFinalParents(final_array_parents);
  }

  if (pending_step_ptr_vec.empty()) return;
  for (auto& step : pending_step_ptr_vec) {
    step->SetStatus(crane::grpc::Cancelled);
    step->SetStartTime(cancel_time);
    step->SetEndTime(cancel_time);

    if (step->type == crane::grpc::Interactive) {
      auto& meta = step->ia_meta.value();
      // Cancel request may not come from crun/calloc but from ccancel,
      // ask them to exit
      if (!meta.has_been_cancelled_on_front_end) {
        meta.has_been_cancelled_on_front_end = true;
        if (meta.cb_step_cancel) {
          g_thread_pool->detach_task([cb = meta.cb_step_cancel,
                                      job_id = step->job_id,
                                      step_id = step->StepId()] {
            cb({job_id, step_id, crane::grpc::Cancelled,
                ExitCode::EC_TERMINATED});
          });
        }
      } else if (meta.cb_step_completed) {
        // Cancel request from crun/calloc, reply CompletionAck
        g_thread_pool->detach_task(
            [cb = meta.cb_step_completed, cfored = meta.cfored_name,
             job_id = step->job_id, step_id = step->StepId()] {
              cb({job_id, step_id, true, cfored, crane::grpc::Cancelled,
                  ExitCode::EC_TERMINATED});
            });
      }
    } else if (step->type != crane::grpc::Container) {
      CRANE_ERROR(
          "[Step #{}.{}] Only interactive or container steps support pending "
          "step cancellation.",
          step->job_id, step->StepId());
    }
  }

  std::unordered_set<StepInCtld*> pd_step_raw_ptrs;
  for (auto& step : pending_step_ptr_vec) pd_step_raw_ptrs.emplace(step.get());

  auto result = ArchiveFinalSteps_(pd_step_raw_ptrs);
  if (result.ok) {
    std::vector<step_db_id_t> ids;
    for (const auto* step : pd_step_raw_ptrs) ids.push_back(step->StepDbId());
    PurgeFinalSteps_(ids, &result);
  }
}

void JobScheduler::SubmitJobTimerCb_() {
  m_clean_submit_job_queue_handle_->send();
}

void JobScheduler::SubmitJobAsyncCb_() {
  if (m_submit_job_queue_.size_approx() >= kSubmitJobBatchNum)
    m_clean_submit_job_queue_handle_->send();
}

void JobScheduler::CleanSubmitJobQueueCb_() {
  using SubmitQueueElem = std::pair<std::unique_ptr<JobInCtld>,
                                    std::promise<CraneExpected<job_id_t>>>;
  using DeadlineTimerQueueElem = std::pair<job_id_t, int64_t>;
  // It's ok to use an approximate size.
  size_t approximate_size = m_submit_job_queue_.size_approx();

  std::vector<SubmitQueueElem> accepted_jobs;
  std::vector<JobInCtld*> accepted_job_ptrs;
  std::vector<SubmitQueueElem> rejected_jobs;
  std::vector<DeadlineTimerQueueElem> deadline_timer_vec;
  size_t map_size = m_pending_map_cached_size_.load(std::memory_order_acquire);
  size_t accepted_size;
  size_t rejected_size;

  if (g_config.RejectJobsBeyondCapacity) {
    accepted_size =
        std::min(approximate_size, g_config.PendingQueueMaxSize - map_size);
    rejected_size = approximate_size - accepted_size;
  } else {
    accepted_size = approximate_size;
    rejected_size = 0;
  }

  size_t accepted_actual_size;
  size_t rejected_actual_size;
  absl::Time infiniteFuture = absl::FromUnixSeconds(kJobMaxTimeStampSec);
  // Accept jobs within queue capacity.
  do {
    if (accepted_size == 0) break;
    accepted_jobs.resize(accepted_size);

    accepted_actual_size = m_submit_job_queue_.try_dequeue_bulk(
        accepted_jobs.begin(), accepted_size);
    if (accepted_actual_size == 0) break;
    accepted_jobs.resize(accepted_actual_size);

    accepted_job_ptrs.reserve(accepted_actual_size);

    // The order of element inside the bulk is reverse.
    for (uint32_t i = 0; i < accepted_jobs.size(); i++) {
      uint32_t pos = accepted_jobs.size() - 1 - i;
      auto* job = accepted_jobs[pos].first.get();

      // Add the job to the pending job queue.
      job->SetStatus(crane::grpc::Pending);
      CRANE_ASSERT(job->JobToCtld().time_limit().seconds() ==
                   ToInt64Seconds(job->time_limit));
      CRANE_ASSERT(job->JobToCtld().qos() == job->qos);
      accepted_job_ptrs.emplace_back(job);
    }

    if (!g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
            accepted_job_ptrs)) {
      CRANE_ERROR("Failed to append a batch of jobs to embedded db queue.");
      for (auto& pair : accepted_jobs) {
        g_account_meta_container->FreeMetaSubmitResource(
            *pair.first, QosSubmitReserveCount_(*pair.first));
        pair.second /*promise*/.set_value(
            std::unexpected(CraneErrCode::ERR_DB_INSERT_FAILED));
      }
      break;
    }

    m_pending_job_map_mtx_.Lock();

    std::unordered_map<job_id_t, job_db_id_t> jobs_to_purge;

    for (uint32_t i = 0; i < accepted_jobs.size(); i++) {
      uint32_t pos = accepted_jobs.size() - 1 - i;
      job_id_t id = accepted_jobs[pos].first->JobId();
      auto& job_id_promise = accepted_jobs[pos].second;
      auto* job = accepted_jobs[pos].first.get();
      if (!job->reservation.empty()) {
        bool reservation_deleted;
        {
          auto resv = g_meta_container->GetResvMetaPtr(job->reservation);
          reservation_deleted =
              !resv || resv->creation_order != job->ReservationCreationOrder();
        }
        if (reservation_deleted) {
          job->HoldForDeletedReservation();
          if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
                  0, job->JobDbId(), job->RuntimeAttr())) {
            g_account_meta_container->FreeMetaSubmitResource(
                *job, QosSubmitReserveCount_(*job));
            job_id_promise.set_value(
                std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE));
            jobs_to_purge[id] = job->JobDbId();
            continue;
          }
        }
      }
      std::vector<std::pair<crane::grpc::DependencyType, job_id_t>>
          running_deps;
      for (const auto& [dep_job_id, dep_info] : job->Dependencies().deps) {
        const auto& [dep_type, delay_seconds] = dep_info;
        auto dep_job_it = m_pending_job_map_.find(dep_job_id);
        if (dep_job_it != m_pending_job_map_.end()) {
          dep_job_it->second->AddDependent(dep_type, id);
          continue;
        }
        running_deps.emplace_back(dep_type, dep_job_id);
      }
      if (!running_deps.empty()) {
        bool missing_deps = false;
        {
          LockGuard running_guard(&m_running_job_map_mtx_);
          for (const auto& [dep_type, dep_job_id] : running_deps) {
            auto dep_job_it = m_running_job_map_.find(dep_job_id);
            if (dep_job_it != m_running_job_map_.end()) {
              dep_job_it->second->AddDependent(dep_type, id);
            } else {
              missing_deps = true;
              break;
            }
          }
        }
        if (missing_deps) {
          CRANE_WARN("Job #{} rejected: missing dependencies.", id);
          g_account_meta_container->FreeMetaSubmitResource(
              *job, QosSubmitReserveCount_(*job));
          job_id_promise.set_value(
              std::unexpected(CraneErrCode::ERR_MISSING_DEPENDENCY));
          jobs_to_purge[id] = job->JobDbId();
          continue;
        }
      }
      absl::Time deadline_time = accepted_jobs[pos].first->deadline_time;
      if (deadline_time != infiniteFuture) {
        deadline_timer_vec.emplace_back(id, absl::ToUnixSeconds(deadline_time));
      }

      auto* raw = job;

      // Start pending span to track scheduling wait time.
      // Independent trace (not child of submit) since it outlives
      // submit/request. Linked to submit via crane.submit_id attribute.
      {
        auto* job_ptr = accepted_jobs[pos].first.get();
        CRANE_TRACE_MANUAL(pending_span, "job/pending");
        pending_span.SetAttribute("job_id", job_ptr->JobId());
        if (!job_ptr->SubmitId().empty())
          pending_span.SetAttribute("crane.submit_id", job_ptr->SubmitId());
        job_ptr->PendingSpan() = std::move(pending_span);
      }

      m_pending_job_map_.emplace(id, std::move(accepted_jobs[pos].first));
      if (raw->IsArrayParent()) {
        m_array_manager_->RegisterParent(raw);
      }
      job_id_promise.set_value(id);
    }

    m_pending_map_cached_size_.store(m_pending_job_map_.size(),
                                     std::memory_order_release);
    if (!deadline_timer_vec.empty()) {
      m_job_deadline_timer_create_queue_.enqueue_bulk(
          deadline_timer_vec.data(), deadline_timer_vec.size());
    }
    m_pending_job_map_mtx_.Unlock();

    if (!jobs_to_purge.empty()) {
      if (!g_embedded_db_client->PurgeEndedJobs(jobs_to_purge)) {
        CRANE_ERROR(
            "Failed to purge {} job(s) with missing dependencies from "
            "embedded db.",
            jobs_to_purge.size());
      }
    }

    if (!deadline_timer_vec.empty()) {
      m_job_deadline_timer_create_async_handle_->send();
    }
  } while (false);
  // Reject jobs beyond queue capacity
  do {
    if (rejected_size == 0) break;
    rejected_jobs.resize(rejected_size);

    rejected_actual_size = m_submit_job_queue_.try_dequeue_bulk(
        rejected_jobs.begin(), rejected_size);
    if (rejected_actual_size == 0) break;

    CRANE_TRACE("Rejecting {} jobs...", rejected_actual_size);
    for (size_t i = 0; i < rejected_actual_size; i++) {
      g_account_meta_container->FreeMetaSubmitResource(
          *rejected_jobs[i].first,
          QosSubmitReserveCount_(*rejected_jobs[i].first));
      rejected_jobs[i].second.set_value(
          std::unexpected(CraneErrCode::ERR_BEYOND_JOB_ID));
    }
  } while (false);
}

void JobScheduler::SubmitStepTimerCb_() {
  m_clean_step_submit_queue_handle_->send();
}

void JobScheduler::SubmitStepAsyncCb_() {
  if (m_submit_step_queue_.size_approx() >= kSubmitJobBatchNum)
    m_clean_step_submit_queue_handle_->send();
}

void JobScheduler::CleanStepSubmitQueueCb_() {
  using SubmitQueueElem = std::pair<std::unique_ptr<CommonStepInCtld>,
                                    std::promise<CraneExpected<step_id_t>>>;

  // It's ok to use an approximate size.
  size_t approximate_size = m_submit_step_queue_.size_approx();

  std::vector<SubmitQueueElem> elems;

  if (approximate_size == 0) return;
  elems.resize(approximate_size);

  auto actual_size =
      m_submit_step_queue_.try_dequeue_bulk(elems.begin(), approximate_size);
  if (actual_size == 0) return;
  elems.resize(actual_size);

  // The order of element inside the bulk is reverse.
  for (uint32_t i = 0; i < elems.size(); i++) {
    uint32_t pos = elems.size() - 1 - i;
    elems[pos].first->SetStatus(crane::grpc::Pending);
  }

  std::vector<std::pair<std::unique_ptr<StepInCtld>,
                        std::promise<CraneExpected<step_id_t>>>>
      valid_steps;
  absl::MutexLock lk(&m_running_job_map_mtx_);
  auto now = absl::Now();
  for (uint32_t i = 0; i < elems.size(); i++) {
    uint32_t pos = elems.size() - 1 - i;
    auto& step = elems[pos].first;
    auto it = m_running_job_map_.find(step->job_id);
    if (it != m_running_job_map_.end() && it->second->IsAcceptingNewSteps()) {
      step->job = it->second.get();
      step->SetRequeueCount(it->second->RequeueCount());
      step->SetSubmitTime(now);
      auto ok = HandleUnsetOptionalInStepToCtld(step.get());
      if (ok) ok = AcquireStepAttributes(step.get());
      if (ok) ok = CheckStepValidity(step.get());
      if (ok) {
        valid_steps.emplace_back(step.release(), std::move(elems[pos].second));
      } else {
        elems[pos].second.set_value(std::unexpected{ok.error()});
        step.reset();
      }
    } else {
      elems[pos].second.set_value(
          std::unexpected(CraneErrCode::ERR_INVALID_JOB_ID));
      step.reset();
    }
  }
  std::vector<StepInCtld*> valid_step_ptrs =
      valid_steps | std::views::keys |
      std::views::transform([](const auto& step) { return step.get(); }) |
      std::ranges::to<std::vector<StepInCtld*>>();
  absl::MutexLock step_lk(&m_step_num_mutex_);
  // TODO: Potential performance issue
  if (g_embedded_db_client->AppendSteps(valid_step_ptrs)) {
    for (auto& [step, promise] : valid_steps) {
      promise.set_value(step->StepId());
      m_job_pending_step_num_map_[step->job_id]++;
      step->job->AddStep(std::unique_ptr<CommonStepInCtld>(
          static_cast<CommonStepInCtld*>(step.release())));
    }
  } else {
    for (auto& [step, promise] : valid_steps) {
      promise.set_value(std::unexpected(CraneErrCode::ERR_SYSTEM_ERR));
      step.reset();
    }
    CRANE_ERROR("Failed to append a batch of steps to embedded db queue.");
  }
}

void JobScheduler::StartCraneCtldPrologThread(JobInCtld* job) {
  // CraneCtldProlog runs during the DaemonStep Configuring phase, in parallel
  // with craned node configuration. The DaemonStep's Configuring->Running
  // transition is gated on both AllNodesConfigured() and PrologComplete().
  // Prolog result is reported to the DaemonStep via status change queue using
  // kCtldPrologInternalNodeIndex as craned_id.
  if (!g_config.JobLifecycleHook.CranectldPrologs.empty()) {
    // TODO: cbatch job must be requeue
    job->DaemonStep()->SetCtldPrologPending(true);
    const job_id_t job_id = job->JobId();
    auto run_prolog_args = job->GetControllerHookArgs(false);
    CRANE_TRACE("[Job #{}]: Running CraneCtldProlog as UID {} with timeout {}s",
                job_id, run_prolog_args.run_uid, run_prolog_args.timeout_sec);
    m_ctld_hook_executor_->Submit(
        std::move(run_prolog_args),
        [this, job_id](util::os::PrologEpilogResult result) {
          auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
          if (!result.ok) {
            CRANE_DEBUG("[Job #{}]: CraneCtldProlog failed status={}:{}",
                        job_id, result.exit_code, result.signal_num);
            this->StepCompletingAndStatusChangeAsync(
                job_id, kDaemonStepId, kCtldPrologInternalNodeIndex,
                crane::grpc::JobStatus::Cancelled, ExitCode::EC_PROLOG_ERR,
                "CraneCtldPrologError", now);
          } else {
            CRANE_DEBUG("[Job #{}]: CraneCtldProlog success", job_id);
            this->StepStatusChangeAsync(
                job_id, kDaemonStepId, kCtldPrologInternalNodeIndex,
                crane::grpc::JobStatus::Running, 0, "", now);
          }
        });
  }
}

void JobScheduler::StepStatusChangeAsync(
    job_id_t job_id, step_id_t step_id, const CranedId& craned_index,
    crane::grpc::JobStatus new_status, uint32_t exit_code, std::string reason,
    google::protobuf::Timestamp timestamp,
    std::optional<crane::grpc::JobStatus> final_status, bool mpi_failure,
    bool clamp_to_expected_end, bool node_launch_fault,
    std::string node_drain_reason) {
  EnqueueStepStatus_({.job_id = job_id,
                      .step_id = step_id,
                      .exit_code = exit_code,
                      .new_status = new_status,
                      .craned_index = craned_index,
                      .reason = std::move(reason),
                      .timestamp = std::move(timestamp),
                      .final_status = final_status,
                      .mpi_failure = mpi_failure,
                      .clamp_to_expected_end = clamp_to_expected_end,
                      .node_launch_fault = node_launch_fault,
                      .node_drain_reason = std::move(node_drain_reason)});
}

void JobScheduler::QueueMpiCancellation_(const CommonStepInCtld& step) {
  // Keep the cancellation ordered with reports already accepted from nodes.
  // It records intent only and must not count as a node finishing.
  if (step.Status() == crane::grpc::Running &&
      (step.IsPmi2() || step.IsPmix()) && !step.PendingFinalStatus())
    EnqueueStepStatus_({.job_id = step.job_id,
                        .step_id = step.StepId(),
                        .exit_code = ExitCode::EC_TERMINATED,
                        .new_status = crane::grpc::Cancelled,
                        .mpi_cancel = true});
}

void JobScheduler::EnqueueStepStatus_(JobStatusChangeArg arg) {
  {
    absl::MutexLock lock(&m_job_status_change_queue_mtx_);
    m_job_status_change_incoming_.push_back(std::move(arg));
    m_job_status_change_queue_size_.fetch_add(1, std::memory_order_relaxed);
  }
  if (m_job_status_change_async_handle_)
    m_job_status_change_async_handle_->send();
}

void JobScheduler::StepCompletingAndStatusChangeAsync(
    job_id_t job_id, step_id_t step_id, const CranedId& craned_index,
    crane::grpc::JobStatus terminal_status, uint32_t exit_code,
    std::string reason, google::protobuf::Timestamp timestamp,
    bool node_launch_fault, std::string node_drain_reason) {
  std::string terminal_reason = reason;
  std::string terminal_drain_reason = node_drain_reason;
  {
    absl::MutexLock lock(&m_job_status_change_queue_mtx_);
    m_job_status_change_incoming_.push_back(
        {.job_id = job_id,
         .step_id = step_id,
         .exit_code = exit_code,
         .new_status = crane::grpc::JobStatus::Completing,
         .craned_index = craned_index,
         .reason = std::move(reason),
         .timestamp = timestamp,
         .final_status = terminal_status,
         .clamp_to_expected_end = true,
         .node_launch_fault = node_launch_fault,
         .node_drain_reason = std::move(node_drain_reason)});
    m_job_status_change_incoming_.push_back(
        {.job_id = job_id,
         .step_id = step_id,
         .exit_code = exit_code,
         .new_status = terminal_status,
         .craned_index = craned_index,
         .reason = std::move(terminal_reason),
         .timestamp = std::move(timestamp),
         .clamp_to_expected_end = true,
         .node_launch_fault = node_launch_fault,
         .node_drain_reason = std::move(terminal_drain_reason)});
    m_job_status_change_queue_size_.fetch_add(2, std::memory_order_relaxed);
  }
  if (m_job_status_change_async_handle_)
    m_job_status_change_async_handle_->send();
}

void JobScheduler::ReportAllocStepsRejected_(
    const CranedId& craned_id, const crane::grpc::AllocStepsReply& reply,
    uint32_t default_exit_code, const char* default_reason,
    const google::protobuf::Timestamp& timestamp) {
  absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                      const crane::grpc::AllocStepFailure*>
      failure_details;
  failure_details.reserve(reply.step_failures_size());
  for (const auto& failure : reply.step_failures()) {
    failure_details.try_emplace({failure.job_id(), failure.step_id()},
                                &failure);
  }

  for (const auto& [job_id, step_ids] : reply.failed_job_step_ids_map()) {
    for (const auto step_id : step_ids.steps()) {
      uint32_t exit_code = default_exit_code;
      std::string reason = default_reason;
      bool node_launch_fault = false;
      std::string node_drain_reason;
      if (auto it = failure_details.find({job_id, step_id});
          it != failure_details.end()) {
        const auto* failure = it->second;
        if (failure->exit_code() != 0) exit_code = failure->exit_code();
        if (!failure->reason().empty()) reason = failure->reason();
        node_launch_fault = failure->node_launch_fault();
        node_drain_reason = failure->node_drain_reason();
      }
      StepCompletingAndStatusChangeAsync(
          job_id, step_id, craned_id, crane::grpc::JobStatus::Failed, exit_code,
          std::move(reason), timestamp, node_launch_fault,
          std::move(node_drain_reason));
    }
  }
}

bool JobScheduler::SynthesizeStepStatusIfCranedDown_(
    const CranedId& craned_id,
    const std::unordered_map<job_id_t, std::set<step_id_t>>& steps,
    crane::grpc::JobStatus new_status, uint32_t exit_code, const char* reason) {
  if (g_meta_container->CheckCranedOnline(craned_id)) return false;

  CRANE_ASSERT(new_status == crane::grpc::JobStatus::Completing ||
               new_status == crane::grpc::JobStatus::Completed);

  CRANE_INFO(
      "Craned {} is down; synthesizing {} for [{}] instead of waiting for "
      "the node.",
      craned_id, util::StepStatusToString(new_status),
      util::JobStepsToString(steps));
  auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
  for (const auto& [job_id, step_ids] : steps) {
    for (step_id_t step_id : step_ids) {
      StepStatusChangeAsync(job_id, step_id, craned_id, new_status, exit_code,
                            reason, now, std::nullopt, false,
                            /*clamp_to_expected_end=*/true);
    }
  }

  return true;
}

void JobScheduler::DispatchFreeSteps_(
    CranedId craned_id,
    std::unordered_map<job_id_t, std::set<step_id_t>> steps) {
  if (steps.empty()) return;

  m_rpc_worker_pool_->detach_task(
      [this, craned_id = std::move(craned_id), steps = std::move(steps)] {
        auto synthesize_cleanup_if_down = [this, &craned_id, &steps] {
          return SynthesizeStepStatusIfCranedDown_(
              craned_id, steps, crane::grpc::JobStatus::Completed, 0,
              "CranedDownDuringFreeSteps");
        };
        if (synthesize_cleanup_if_down()) return;

        auto stub = g_craned_keeper->GetCranedStub(craned_id);
        const bool stub_valid = stub && !stub->Invalid();
        if (stub_valid) {
          auto err = stub->FreeSteps(steps);
          if (err == CraneErrCode::SUCCESS) return;
        }

        if (synthesize_cleanup_if_down()) return;

        if (stub_valid) {
          CRANE_ERROR(
              "Failed to FreeSteps for [{}] steps on Node {}. Rpc failure; "
              "keep steps in Completing for periodic retry.",
              util::JobStepsToString(steps), craned_id);
        } else {
          CRANE_ERROR(
              "Failed to FreeSteps for [{}] steps on Node {}, stub invalid; "
              "keep steps in Completing for periodic retry.",
              util::JobStepsToString(steps), craned_id);
        }
      });
}

void JobScheduler::DispatchTerminateSteps_(
    CranedId craned_id, std::unordered_map<job_id_t, std::set<step_id_t>> steps,
    crane::grpc::TerminateSource terminate_source) {
  if (steps.empty()) return;

  m_rpc_worker_pool_->detach_task([this, craned_id = std::move(craned_id),
                                   steps = std::move(steps), terminate_source] {
    auto synthesize_completing_if_down = [this, &craned_id, &steps] {
      return SynthesizeStepStatusIfCranedDown_(
          craned_id, steps, crane::grpc::JobStatus::Completing, 0,
          "CranedDownDuringTerminateSteps");
    };
    if (synthesize_completing_if_down()) return;

    auto stub = g_craned_keeper->GetCranedStub(craned_id);
    const bool stub_valid = stub && !stub->Invalid();
    if (stub_valid) {
      auto err = stub->TerminateSteps(steps, terminate_source);
      if (err == CraneErrCode::SUCCESS) return;
    }

    if (synthesize_completing_if_down()) return;

    if (stub_valid) {
      CRANE_ERROR(
          "Failed to TerminateSteps for [{}] steps on Node {}; waiting "
          "for reconnect/lost-step recovery.",
          util::JobStepsToString(steps), craned_id);
    } else {
      CRANE_ERROR(
          "Failed to TerminateSteps for [{}] steps on Node {}; stub invalid "
          "while Craned is still online.",
          util::JobStepsToString(steps), craned_id);
    }
  });
}

void JobScheduler::HandleExecuteStepsFailure_(
    const CranedId& failed_craned_id,
    const std::unordered_map<job_id_t, std::set<step_id_t>>& steps) {
  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      steps_to_terminate;
  std::unordered_map<job_id_t, std::set<step_id_t>> steps_to_complete;

  {
    LockGuard running_guard(&m_running_job_map_mtx_);
    for (const auto& [job_id, step_ids] : steps) {
      auto job_it = m_running_job_map_.find(job_id);
      if (job_it == m_running_job_map_.end()) continue;

      JobInCtld* job = job_it->second.get();
      for (step_id_t step_id : step_ids) {
        StepInCtld* step = nullptr;
        if (step_id == kDaemonStepId)
          step = job->DaemonStep();
        else
          step = job->GetStep(step_id);
        if (step == nullptr ||
            !step->ExecutionNodes().contains(failed_craned_id) ||
            (step->Status() != crane::grpc::JobStatus::Running &&
             step->Status() != crane::grpc::JobStatus::Completing)) {
          continue;
        }

        steps_to_complete[job_id].insert(step_id);
        step->SetPendingFinalResultIfUnset(crane::grpc::JobStatus::Failed,
                                           ExitCode::EC_RPC_ERR);

        for (const auto& craned_id : step->ExecutionNodes()) {
          steps_to_terminate[craned_id][job_id].insert(step_id);
        }
      }
    }
  }

  for (auto& [craned_id, node_steps] : steps_to_terminate) {
    DispatchTerminateSteps_(std::move(craned_id), std::move(node_steps));
  }

  auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
  for (const auto& [job_id, step_ids] : steps_to_complete) {
    for (step_id_t step_id : step_ids) {
      StepStatusChangeAsync(job_id, step_id, failed_craned_id,
                            crane::grpc::JobStatus::Completing,
                            ExitCode::EC_RPC_ERR, "ExecRpcError", now);
    }
  }
}

void JobScheduler::RetryCompletingSteps_() {
  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      steps_by_craned;

  {
    LockGuard running_guard(&m_running_job_map_mtx_);
    for (auto job_it = m_completing_step_ids_.begin();
         job_it != m_completing_step_ids_.end();) {
      auto running_job_it = m_running_job_map_.find(job_it->first);
      if (running_job_it == m_running_job_map_.end()) {
        job_it = m_completing_step_ids_.erase(job_it);
        continue;
      }

      JobInCtld* job = running_job_it->second.get();
      auto& step_ids = job_it->second;
      for (auto step_it = step_ids.begin(); step_it != step_ids.end();) {
        StepInCtld* step = nullptr;
        if (*step_it == kDaemonStepId)
          step = job->DaemonStep();
        else
          step = job->GetStep(*step_it);

        if (step == nullptr ||
            step->Status() != crane::grpc::JobStatus::Completing) {
          step_it = step_ids.erase(step_it);
          continue;
        }

        for (const CranedId& craned_id : step->RunningNodes())
          steps_by_craned[craned_id][job_it->first].insert(*step_it);
        ++step_it;
      }

      if (step_ids.empty())
        job_it = m_completing_step_ids_.erase(job_it);
      else
        ++job_it;
    }
  }

  if (steps_by_craned.empty()) return;

  CRANE_DEBUG("Retrying FreeSteps for Completing steps on {} Craned nodes.",
              steps_by_craned.size());
  for (auto& [craned_id, steps] : steps_by_craned)
    DispatchFreeSteps_(std::move(craned_id), std::move(steps));
}

void JobScheduler::JobStatusChangeTimerCb_() {
  m_clean_job_status_change_handle_->send();
}

void JobScheduler::JobStatusChangeAsyncCb_() {
  const size_t queue_size =
      m_job_status_change_queue_size_.load(std::memory_order_relaxed);
  if (queue_size >= g_config.CtldConf.StatusChangeBatchNum)
    m_clean_job_status_change_handle_->send();
}

std::optional<std::pair<crane::grpc::JobStatus, uint32_t>>
JobScheduler::JobStatusChangeArg::ApplyTo(
    CommonStepInCtld& step, StepStatusChangeContext& context) const {
  if (mpi_cancel) {
    if (step.RecordMpiCancellation()) context.rn_step_raw_ptrs.insert(&step);
    return std::nullopt;
  }
  return step.StepStatusChange(new_status, exit_code, reason, craned_index,
                               timestamp, &context, final_status, mpi_failure,
                               clamp_to_expected_end, node_launch_fault,
                               node_drain_reason);
}

void JobScheduler::CleanJobStatusChangeQueueCb_() {
  {
    absl::MutexLock lock(&m_job_status_change_queue_mtx_);
    if (m_job_status_change_pending_.empty())
      m_job_status_change_pending_.swap(m_job_status_change_incoming_);
  }

  const size_t queue_size =
      m_job_status_change_queue_size_.load(std::memory_order_relaxed);
  const size_t max_drain_per_tick =
      std::max<uint32_t>(1, g_config.CtldConf.StatusChangeMaxDrainPerTick);
  const size_t drain_size =
      std::min(m_job_status_change_pending_.size(), max_drain_per_tick);

  std::vector<JobStatusChangeArg> args;
  args.reserve(drain_size);
  for (size_t i = 0; i < drain_size; ++i) {
    args.emplace_back(std::move(m_job_status_change_pending_.front()));
    m_job_status_change_pending_.pop_front();
  }
  const size_t actual_size = args.size();
  const size_t previous_queue_size = m_job_status_change_queue_size_.fetch_sub(
      actual_size, std::memory_order_relaxed);
  CRANE_ASSERT(previous_queue_size >= actual_size);
  if (actual_size == 0) {
    if (m_job_status_change_queue_size_.load(std::memory_order_relaxed) > 0)
      m_clean_job_status_change_handle_->send();
    return;
  }
  auto begin_time = std::chrono::steady_clock::now();
  auto state_machine_begin = begin_time;

  CRANE_TRACE_SCOPE_NAMED(sc_span, "status_change/process");
  sc_span.SetAttribute("crane.dimension", "lifecycle");
  sc_span.SetAttribute("batch_size", static_cast<int64_t>(actual_size));
  sc_span.SetAttribute("queue_size_approx", static_cast<int64_t>(queue_size));
  sc_span.SetAttribute("max_drain_per_tick",
                       static_cast<int64_t>(max_drain_per_tick));
  size_t running_transition_count = 0;
  size_t terminal_step_count = 0;
  size_t finished_job_count = 0;
  size_t resource_released_job_count = 0;

  StepStatusChangeContext context{};
  context.rn_step_raw_ptrs.reserve(actual_size);
  context.step_ptrs.reserve(actual_size);
  context.step_raw_ptrs.reserve(actual_size);

  context.job_ptrs.reserve(actual_size);
  context.job_raw_ptrs.reserve(actual_size);
  context.rn_job_raw_ptrs.reserve(actual_size);
  std::vector<ArrayManager::FinalizedArrayParent> final_array_parents;
  final_array_parents.reserve(actual_size);

  std::unique_lock persistence_guard(m_step_runtime_mtx_);
  struct StepRuntimeSnapshot {
    job_id_t job_id;
    step_id_t step_id;
    step_db_id_t db_id;
    crane::grpc::RuntimeAttrOfStep attr;
  };
  struct JobRuntimeSnapshot {
    job_id_t job_id;
    job_db_id_t db_id;
    std::string traceparent;
    crane::grpc::RuntimeAttrOfJob attr;
  };
  std::vector<StepRuntimeSnapshot> rn_steps;
  std::vector<JobRuntimeSnapshot> rn_jobs;
  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);
    LockGuard indexes_guard(&m_job_indexes_mtx_);

    for (auto& arg : args) {
      const job_id_t job_id = arg.job_id;
      const step_id_t step_id = arg.step_id;
      const uint32_t exit_code = arg.exit_code;
      const auto new_status = arg.new_status;
      const CranedId& craned_index = arg.craned_index;
      const std::string& reason = arg.reason;
      auto& timestamp = arg.timestamp;
      if (new_status == crane::grpc::JobStatus::Running) {
        ++running_transition_count;
      }
      if (!arg.mpi_cancel && IsFinishedStepStatus(new_status)) {
        ++terminal_step_count;
      }
      auto iter = m_running_job_map_.find(job_id);
      if (iter == m_running_job_map_.end()) {
        CRANE_WARN(
            "[Job #{}] Ignoring unknown job in CleanJobStatusChangeQueueCb_ "
            "(status: {}).",
            job_id, util::StepStatusToString(new_status));
        continue;
      }

      std::unique_ptr<JobInCtld>& job = iter->second;

      if (arg.clamp_to_expected_end) {
        const absl::Time event_time =
            absl::FromUnixSeconds(timestamp.seconds()) +
            absl::Nanoseconds(timestamp.nanos());
        absl::Time synthetic_bound = job->EndTime();
        if (job->deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec) &&
            job->deadline_time > absl::UnixEpoch()) {
          if (synthetic_bound <= absl::UnixEpoch() ||
              job->deadline_time < synthetic_bound) {
            synthetic_bound = job->deadline_time;
          }
        }
        if (synthetic_bound > absl::UnixEpoch() &&
            job->StartTime() > absl::UnixEpoch() &&
            synthetic_bound < job->StartTime()) {
          synthetic_bound = job->StartTime();
        }
        if (synthetic_bound > absl::UnixEpoch() &&
            event_time > synthetic_bound) {
          timestamp.set_seconds(ToUnixSeconds(synthetic_bound));
          timestamp.set_nanos(0);
          CRANE_DEBUG(
              "[Job #{}] Clamping synthetic step {}.{} timestamp {} to "
              "expected bound {}.",
              job_id, job_id, step_id, absl::FormatTime(event_time),
              absl::FormatTime(synthetic_bound));
        }
      }

      CRANE_TRACE_SCOPE_FROM_REMOTE(sc_job_span, "job/status_change",
                                    job->Traceparent());
      sc_job_span.SetAttribute("job_id", job_id);
      sc_job_span.SetAttribute("step_id", step_id);
      sc_job_span.SetAttribute("new_status", static_cast<int64_t>(new_status));

      std::optional<std::pair<crane::grpc::JobStatus, uint32_t /*exit code*/>>
          job_finished_status{std::nullopt};
      if (job->DaemonStep() != nullptr &&
          step_id == job->DaemonStep()->StepId()) {
        CRANE_TRACE(
            "[Step #{}.{}] Daemon step status change received, status: {}.",
            job->JobId(), step_id, new_status);
        auto* step = job->DaemonStep();
        job_finished_status = step->StepStatusChange(
            new_status, exit_code, reason, craned_index, timestamp, &context,
            arg.clamp_to_expected_end, arg.node_launch_fault,
            arg.node_drain_reason);
      } else {
        CommonStepInCtld* step = job->GetStep(step_id);
        if (step == nullptr) {
          CRANE_WARN(
              "[Step #{}.{}] Ignoring unknown step in StepStatusChange "
              "(status: {}, from: {}, exit_code: {}, reason: {}).",
              job_id, step_id, util::StepStatusToString(new_status),
              craned_index, exit_code, reason);
          continue;
        }

        job_finished_status = arg.ApplyTo(*step, context);
      }

      if (job_finished_status.has_value()) {
        ++finished_job_count;
        CRANE_TRACE("[Job #{}] Completed with status {}.", job_id,
                    job_finished_status.value());

        CRANE_TRACE_SCOPE_FROM_REMOTE(end_span, "job/end", job->Traceparent());
        end_span.SetAttribute("job_id", job->JobId());
        end_span.SetAttribute(
            "status", static_cast<int64_t>(job_finished_status.value().first));
        end_span.SetAttribute(
            "exit_code",
            static_cast<int64_t>(job_finished_status.value().second));
        if (job_finished_status.value().first !=
            crane::grpc::JobStatus::Completed)
          end_span.SetStatus(crane::StatusCode::kError, "job_failed");

        job->SetStatus(job_finished_status.value().first);
        job->SetExitCode(job_finished_status.value().second);

        const absl::Time end_time =
            job->LastStepEndTime() != absl::InfinitePast()
                ? job->LastStepEndTime()
                : absl::FromUnixSeconds(timestamp.seconds()) +
                      absl::Nanoseconds(timestamp.nanos());
        job->SetEndTime(end_time);

        for (const auto& craned_id : job->CranedIds()) {
          context.craned_jobs_to_free[craned_id].emplace_back(job_id);
        }

        bool should_requeue = job->ShouldRequeue();
        {
          CRANE_TRACE_CHILD_NAMED(resource_release_span, sc_span,
                                  "status_change/resource_release");
          resource_release_span.SetAttribute("job_id", job->JobId());
          resource_release_span.SetAttribute(
              "node_count", static_cast<int64_t>(job->CranedIds().size()));
          resource_release_span.SetAttribute(
              "has_reservation", static_cast<bool>(job->reservation != ""));
          resource_release_span.SetAttribute(
              "license_count",
              static_cast<int64_t>(job->licenses_count.size()));

          // Release node-indexed resources common to both normal completion
          // and requeue. Account running/meta resources are released in the
          // branch below because requeue and final completion have different
          // accounting semantics.
          for (CranedId const& craned_id : job->CranedIds()) {
            auto node_to_job_map_it = m_node_to_jobs_map_.find(craned_id);
            if (node_to_job_map_it == m_node_to_jobs_map_.end()) [[unlikely]] {
              CRANE_ERROR("Failed to find craned_id {} in m_node_to_jobs_map_",
                          craned_id);
            } else {
              node_to_job_map_it->second.erase(job_id);
              if (node_to_job_map_it->second.empty()) {
                m_node_to_jobs_map_.erase(node_to_job_map_it);
              }
            }
          }

          for (CranedId const& craned_id : job->CranedIds()) {
            g_meta_container->FreeResourceFromNode(craned_id, job_id);
          }
          if (job->reservation != "")
            g_meta_container->FreeResourceFromResv(
                job->reservation, job->ReservationCreationOrder(),
                job->JobId());
        }
        ++resource_released_job_count;

        if (should_requeue) {
          // Requeue path: free running meta resources (keep submit count), free
          // licenses, and do not trigger dependency events.
          g_account_meta_container->FreeMetaRunningResource(*job);
          if (!job->licenses_count.empty())
            g_license_manager->FreeLicense(job->licenses_count);

          // Collect raw ptr for batch EmbeddedDB write (first write:
          // terminal status). ResetAndRequeueJobs_ handles the reset afterward.
          RequeuingJobMeta meta{.job_db_id = job->JobDbId(),
                                .job_to_ctld = job->JobToCtld()};
          if (!job->reservation.empty()) {
            meta.reservation = std::make_unique<RequeuingResvJob>(*job);
          }
          m_requeuing_jobs_.insert_or_assign(job->JobId(), std::move(meta));
          context.rn_job_raw_ptrs.insert(job.get());
          context.requeue_jobs.emplace_back(std::move(job));
          m_running_job_map_.erase(iter);
        } else {
          // Normal completion path
          job->TriggerTerminalDependencyEvents(job->EndTime());

          g_account_meta_container->FreeMetaResource(*job);
          if (!job->licenses_count.empty())
            g_license_manager->FreeLicense(job->licenses_count);

          if (!g_config.JobLifecycleHook.CranectldEpilogs.empty()) {
            const job_id_t job_id = job->JobId();
            auto run_epilog_ctld_args = job->GetControllerHookArgs(true);
            CRANE_TRACE("Running CraneCtldEpilog as UID {} with timeout {}s",
                        run_epilog_ctld_args.run_uid,
                        run_epilog_ctld_args.timeout_sec);
            m_ctld_hook_executor_->Submit(
                std::move(run_epilog_ctld_args),
                [job_id](util::os::PrologEpilogResult result) {
                  if (!result.ok) {
                    CRANE_DEBUG(
                        "Job #[{}]: CraneCtldEpilog failed status={}:{}",
                        job_id, result.exit_code, result.signal_num);
                  } else {
                    CRANE_DEBUG("Job #[{}]: CraneCtldEpilog success", job_id);
                  }
                });
          }

          context.job_raw_ptrs.insert(job.get());
          if (job->IsArrayChild() && job->ArrayJobId().has_value()) {
            const job_id_t parent_id = job->ArrayJobId().value();
            // Retry parent start persistence BEFORE OnChildTerminal can
            // finalize and erase the parent metadata for the last child.
            if (!m_array_manager_->EnsureParentStartPersisted(parent_id) &&
                job->IsArrayChildStarted()) {
              context.retain_in_embedded_db_job_ids.insert(job->JobId());
            }
            auto parents = m_array_manager_->OnChildTerminal(
                job.get(), context.job_raw_ptrs);
            final_array_parents.insert(final_array_parents.end(),
                                       std::make_move_iterator(parents.begin()),
                                       std::make_move_iterator(parents.end()));
          }
          context.job_ptrs.emplace(std::move(job));

          m_running_job_map_.erase(iter);
        }  // end of normal completion path (else)
      }
    }

    // Keep a compact retry index instead of periodically scanning every running
    // job. Both sets keep their pointed-to steps alive until this callback
    // ends.
    for (const StepInCtld* step : context.rn_step_raw_ptrs) {
      if (step->Status() == crane::grpc::JobStatus::Completing) {
        m_completing_step_ids_[step->job_id].insert(step->StepId());
      } else if (auto it = m_completing_step_ids_.find(step->job_id);
                 it != m_completing_step_ids_.end()) {
        it->second.erase(step->StepId());
        if (it->second.empty()) m_completing_step_ids_.erase(it);
      }
    }
    for (const StepInCtld* step : context.step_raw_ptrs) {
      auto it = m_completing_step_ids_.find(step->job_id);
      if (it == m_completing_step_ids_.end()) continue;
      it->second.erase(step->StepId());
      if (it->second.empty()) m_completing_step_ids_.erase(it);
    }

    rn_steps.reserve(context.rn_step_raw_ptrs.size());
    for (auto* step : context.rn_step_raw_ptrs) {
      if (!context.step_raw_ptrs.contains(step))
        rn_steps.push_back({step->job_id, step->StepId(), step->StepDbId(),
                            step->RuntimeAttr()});
    }
    for (auto* job : context.pending_append_steps_jobs) {
      if (job->IsArrayChild() && job->ArrayJobId().has_value() &&
          !job->IsArrayChildStarted()) {
        m_array_manager_->OnChildStarted(job);
      }
    }
    rn_jobs.reserve(context.rn_job_raw_ptrs.size());
    for (auto* job : context.rn_job_raw_ptrs) {
      context.job_traceparents[job->JobId()] = job->Traceparent();
      if (!context.job_raw_ptrs.contains(job)) {
        rn_jobs.push_back({.job_id = job->JobId(),
                           .db_id = job->JobDbId(),
                           .traceparent = job->Traceparent(),
                           .attr = job->RuntimeAttr()});
      }
    }
    for (auto* job : context.job_raw_ptrs) {
      context.job_traceparents[job->JobId()] = job->Traceparent();
    }
    SpliceFinalArrayParentsFromPendingMapNoLock_(final_array_parents);
  }  // Release m_pending_job_map_mtx_, m_running_job_map_mtx_ and
     // m_job_indexes_mtx_

  // Guarantee node isolation on confirmed node-level launch faults before any
  // requeued job can be re-inserted or scheduled. DrainNodeForFault also marks
  // disconnected nodes so the drain persists across CranedUp reconnects, and is
  // a no-op if craned's own UpdateNodeDrainState RPC already drained the node.
  for (const auto& [craned_id, drain_reason] :
       context.node_launch_fault_drains) {
    if (g_meta_container &&
        !g_meta_container->DrainNodeForFault(craned_id, drain_reason)) {
      CRANE_WARN("Failed to ensure node '{}' is drained after launch fault: {}",
                 craned_id, drain_reason);
    }
  }
  auto state_machine_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - state_machine_begin)
          .count();

  sc_span.SetAttribute("running_transition_count",
                       static_cast<int64_t>(running_transition_count));
  sc_span.SetAttribute("terminal_step_count",
                       static_cast<int64_t>(terminal_step_count));
  sc_span.SetAttribute("finished_job_count",
                       static_cast<int64_t>(finished_job_count));
  sc_span.SetAttribute("resource_released_job_count",
                       static_cast<int64_t>(resource_released_job_count));

  // Populate remaining traceparent lookup entries for RPC worker threads
  {
    LockGuard running_guard(&m_running_job_map_mtx_);
    for (const auto& [craned_id, job_steps] : context.craned_step_exec_map) {
      for (const auto& [job_id, step_ids] : job_steps) {
        if (!context.job_traceparents.contains(job_id)) {
          auto it = m_running_job_map_.find(job_id);
          if (it != m_running_job_map_.end())
            context.job_traceparents[job_id] = it->second->Traceparent();
        }
      }
    }
  }

  auto rpc_fanout_begin = std::chrono::steady_clock::now();
  CRANE_TRACE_CHILD_NAMED(rpc_fanout_span, sc_span, "status_change/rpc_fanout");

  // Batch AppendSteps for primary steps created during the loop.
  if (!context.pending_append_steps_jobs.empty()) {
    std::vector<StepInCtld*> ptrs;
    ptrs.reserve(context.pending_append_steps_jobs.size());
    for (auto* job : context.pending_append_steps_jobs) {
      ptrs.push_back(job->PrimaryStep());
    }

    if (!g_embedded_db_client->AppendSteps(ptrs)) {
      CRANE_ERROR("Batch AppendSteps failed for {} primary steps.",
                  ptrs.size());
      google::protobuf::Timestamp now_ts;
      now_ts.set_seconds(absl::ToUnixSeconds(absl::Now()));
      for (auto* job : context.pending_append_steps_jobs) {
        auto* daemon_step = job->DaemonStep();
        for (const auto& node_id : job->CranedIds()) {
          StepCompletingAndStatusChangeAsync(
              job->JobId(), daemon_step->StepId(), node_id,
              crane::grpc::JobStatus::Failed, ExitCode::EC_RPC_ERR,
              "Batch AppendSteps failed", now_ts);
        }

        auto* primary = job->PrimaryStep();
        for (const auto& node_id : primary->ExecutionNodes()) {
          auto it = context.craned_step_alloc_map.find(node_id);
          if (it == context.craned_step_alloc_map.end()) continue;
          std::erase_if(it->second, [job_id = job->JobId()](const auto& s) {
            return s.job_id() == job_id;
          });
          if (it->second.empty()) context.craned_step_alloc_map.erase(it);
        }
      }
    } else {
      // Standalone crun creates its primary step here, bypassing the pending
      // common-step scheduler. Both paths must register before AllocSteps so
      // endpoint announcements can only update a live rendezvous.
      for (const auto* step : ptrs) RegisterMpiEndpoints_(*step);
    }
  }

  // Fire-and-forget RPCs to craned nodes. Errors are handled via
  // StepCompletingAndStatusChangeAsync which feeds back into the status
  // change queue. No need to block the status change processing thread.
  for (auto& [craned_id, steps] : context.craned_step_alloc_map) {
    m_rpc_worker_pool_->detach_task(
        [this, craned_id, steps = std::move(steps)] {
          auto stub = g_craned_keeper->GetCranedStub(craned_id);
          if (stub && !stub->Invalid()) {
            auto err = stub->AllocSteps(steps);
            if (!err.has_value()) {
              CRANE_ERROR(
                  "Failed to AllocSteps for [{}] steps on Node {}: Rpc failure",
                  util::StepToDRangeIdString(steps), craned_id);
              auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
              for (const auto& step : steps) {
                StepCompletingAndStatusChangeAsync(
                    step.job_id(), step.step_id(), craned_id,
                    crane::grpc::JobStatus::Failed, ExitCode::EC_RPC_ERR,
                    "AllocStepsRpcError", now);
              }
            } else if (!err->failed_job_step_ids_map().empty()) {
              std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
                  failed_steps;
              auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
              for (const auto& [job_id, step_ids] :
                   err->failed_job_step_ids_map()) {
                failed_steps[job_id].insert(step_ids.steps().begin(),
                                            step_ids.steps().end());
              }
              ReportAllocStepsRejected_(craned_id, *err, ExitCode::EC_RPC_ERR,
                                        "AllocRejected", now);
              CRANE_ERROR(
                  "Failed to AllocSteps for [{}] steps on Node {}: rejected "
                  "by Craned",
                  util::JobStepsToString(failed_steps), craned_id);
            }
          } else {
            CRANE_ERROR(
                "Failed to AllocSteps for [{}] steps on Node {}: Craned down",
                util::StepToDRangeIdString(steps), craned_id);
            auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
            for (const auto& step : steps) {
              StepCompletingAndStatusChangeAsync(
                  step.job_id(), step.step_id(), craned_id,
                  crane::grpc::JobStatus::Failed, ExitCode::EC_CRANED_DOWN,
                  "CranedDown", now);
            }
          }
        });
  }

  for (auto& [craned_id, steps] : context.craned_step_free_map) {
    DispatchFreeSteps_(std::move(craned_id), std::move(steps));
  }

  CallPluginHookForStartedJobs_(std::move(context.started_jobs));

  for (auto& [craned_id, steps] : context.craned_step_exec_map) {
    // Collect traceparents before moving steps into lambda
    std::unordered_map<job_id_t, std::string> tp_map;
    for (const auto& [job_id, step_ids] : steps) {
      auto it = context.job_traceparents.find(job_id);
      if (it != context.job_traceparents.end()) tp_map[job_id] = it->second;
    }

    m_rpc_worker_pool_->detach_task([this, craned_id, steps = std::move(steps),
                                     traceparents = std::move(tp_map)] mutable {
      auto stub = g_craned_keeper->GetCranedStub(craned_id);
      auto now = google::protobuf::util::TimeUtil::GetCurrentTime();
      if (stub && !stub->Invalid()) {
        auto first_job_id = steps.begin()->first;
        CRANE_TRACE_SCOPE_NAMED(rpc_span, "job/rpc_execute");
        rpc_span.SetAttribute("job_id", first_job_id);
        rpc_span.SetAttribute("craned_id", std::string(craned_id));

        CraneExpected failed_steps = stub->ExecuteSteps(steps, traceparents);
        if (!failed_steps.has_value()) {
          CRANE_ERROR(
              "ExecuteSteps RPC failed for [{}] steps on Node {}; "
              "terminating affected steps.",
              util::JobStepsToString(steps), craned_id);
          g_thread_pool->detach_task(
              [this, craned_id, steps = std::move(steps)] {
                HandleExecuteStepsFailure_(craned_id, steps);
              });
        } else if (!failed_steps.value().empty()) {
          CRANE_ERROR("Failed to ExecuteStep for [{}] steps on Node {}",
                      util::JobStepsToString(failed_steps.value()), craned_id);
          g_thread_pool->detach_task(
              [this, craned_id, steps = std::move(failed_steps.value())] {
                HandleExecuteStepsFailure_(craned_id, steps);
              });
        }
      } else {
        CRANE_ERROR(
            "Failed to ExecuteStep for [{}] steps on Node {}, craned down.",
            util::JobStepsToString(steps), craned_id);
        for (const auto& [job_id, step_ids] : steps) {
          for (const auto& step_id : step_ids)
            StepCompletingAndStatusChangeAsync(
                job_id, step_id, craned_id, crane::grpc::JobStatus::Failed,
                ExitCode::EC_CRANED_DOWN, "CranedDown", now);
        }
      }
    });
  }

  for (auto& [craned_id, steps] : context.craned_cancel_steps) {
    DispatchTerminateSteps_(std::move(craned_id), std::move(steps));
  }

  for (auto& [craned_id, steps] : context.craned_mpi_failure_steps) {
    DispatchTerminateSteps_(std::move(craned_id), std::move(steps),
                            crane::grpc::TERMINATE_SOURCE_MPI_FAILURE);
  }

  for (auto& [craned_id, jobs] : context.craned_jobs_to_free) {
    auto enqueue_time = std::chrono::steady_clock::now();
    size_t job_count = jobs.size();
    size_t craned_count = context.craned_jobs_to_free.size();
    m_rpc_worker_pool_->detach_task([this, craned_id, jobs = std::move(jobs),
                                     enqueue_time, job_count, craned_count] {
      auto task_begin = std::chrono::steady_clock::now();
      auto task_wait_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              task_begin - enqueue_time)
                              .count();
      auto rpc_begin = std::chrono::steady_clock::now();
      auto stub = g_craned_keeper->GetCranedStub(craned_id);
      bool success{false};
      if (stub && !stub->Invalid()) {
        auto err = stub->FreeJobs(jobs);
        if (err != CraneErrCode::SUCCESS) {
          CRANE_ERROR("Failed to FreeJobs for [{}] on Node {}",
                      absl::StrJoin(jobs, ","), craned_id);
        } else
          success = true;
      } else {
        CRANE_ERROR("Failed to FreeJobs for [{}] on Node {}, stub invalid",
                    absl::StrJoin(jobs, ","), craned_id);
      }
      auto rpc_elapsed_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::steady_clock::now() - rpc_begin)
              .count();
      if (!success || task_wait_ms > 1000 || rpc_elapsed_ms > 1000) {
        CRANE_WARN(
            "FreeJobsFanoutDiag craned_id={} craned_count={} job_count={} "
            "rpc_worker_task_wait_ms={} rpc_elapsed_ms={} success={}",
            craned_id, craned_count, job_count, task_wait_ms, rpc_elapsed_ms,
            success);
      } else {
        CRANE_TRACE(
            "FreeJobsFanoutDiag craned_id={} craned_count={} job_count={} "
            "rpc_worker_task_wait_ms={} rpc_elapsed_ms={} success={}",
            craned_id, craned_count, job_count, task_wait_ms, rpc_elapsed_ms,
            success);
      }
    });
  }

  rpc_fanout_span.End();
  auto rpc_fanout_enqueue_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - rpc_fanout_begin)
          .count();

  CRANE_TRACE_CHILD_NAMED(db_commit_span, sc_span, "status_change/db_commit");

  db_commit_span.SetAttribute("batch_size", static_cast<int64_t>(actual_size));
  db_commit_span.SetAttribute("state_machine_ms", state_machine_ms);
  db_commit_span.SetAttribute("rpc_fanout_enqueue_ms", rpc_fanout_enqueue_ms);
  db_commit_span.SetAttribute("aggregation_pending_jobs",
                              g_db_client->PendingJobAggregationCount());
  db_commit_span.SetAttribute(
      "step_update_count",
      static_cast<int64_t>(context.rn_step_raw_ptrs.size()));
  db_commit_span.SetAttribute(
      "job_update_count", static_cast<int64_t>(context.rn_job_raw_ptrs.size()));
  db_commit_span.SetAttribute("finished_job_count",
                              static_cast<int64_t>(finished_job_count));

  txn_id_t txn_id;
  const size_t db_chunk_size =
      std::max<uint32_t>(1, g_config.CtldConf.StatusChangeDbCommitChunkSize);

  auto step_txn_begin = std::chrono::steady_clock::now();
  db_commit_span.SetAttribute("step_runtime_update_count",
                              static_cast<int64_t>(rn_steps.size()));
  for (size_t begin = 0; begin < rn_steps.size(); begin += db_chunk_size) {
    size_t end = std::min(begin + db_chunk_size, rn_steps.size());
    {
      CRANE_TRACE_CHILD_NAMED(begin_span, db_commit_span,
                              "status_change/db_commit_step_begin");
      begin_span.SetAttribute("chunk_size", static_cast<int64_t>(end - begin));
      auto ok = g_embedded_db_client->BeginStepVarDbTransaction(&txn_id);
      if (!ok) {
        CRANE_ERROR(
            "JobScheduler failed to start step transaction when clean step "
            "status change");
        begin_span.SetStatus(crane::StatusCode::kError,
                             "step_txn_begin_failed");
        db_commit_span.SetStatus(crane::StatusCode::kError,
                                 "step_txn_begin_failed");
        continue;
      }
    }
    {
      CRANE_TRACE_CHILD_NAMED(updates_span, db_commit_span,
                              "status_change/db_commit_step_updates");
      updates_span.SetAttribute("chunk_size",
                                static_cast<int64_t>(end - begin));
      for (size_t i = begin; i < end; ++i) {
        const auto& step = rn_steps[i];
        if (!g_embedded_db_client->UpdateRuntimeAttrOfStep(txn_id, step.db_id,
                                                           step.attr)) {
          CRANE_ERROR("[Job #{}.{}] Failed to call UpdateRuntimeAttrOfStep()",
                      step.job_id, step.step_id);
          updates_span.SetStatus(crane::StatusCode::kError,
                                 "step_update_failed");
        }
      }
    }
    {
      CRANE_TRACE_CHILD_NAMED(commit_span, db_commit_span,
                              "status_change/db_commit_step_commit");
      commit_span.SetAttribute("chunk_size", static_cast<int64_t>(end - begin));
      auto ok = g_embedded_db_client->CommitStepVarDbTransaction(txn_id);
      if (!ok) {
        CRANE_ERROR(
            "JobScheduler failed to commit step transaction when clean step "
            "status change.");
        commit_span.SetStatus(crane::StatusCode::kError,
                              "step_txn_commit_failed");
        db_commit_span.SetStatus(crane::StatusCode::kError,
                                 "step_txn_commit_failed");
      }
    }
  }
  auto step_txn_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::steady_clock::now() - step_txn_begin)
                         .count();
  CRANE_TRACE("Persist step status changes to embedded db cost {} ms",
              step_txn_ms);
  db_commit_span.SetAttribute("step_runtime_update_ms", step_txn_ms);
  bool job_updates_ok = true;
  auto job_txn_begin = std::chrono::steady_clock::now();
  db_commit_span.SetAttribute("job_runtime_update_count",
                              static_cast<int64_t>(rn_jobs.size()));
  for (size_t begin = 0; begin < rn_jobs.size(); begin += db_chunk_size) {
    size_t end = std::min(begin + db_chunk_size, rn_jobs.size());
    {
      CRANE_TRACE_CHILD_NAMED(begin_span, db_commit_span,
                              "status_change/db_commit_job_begin");
      begin_span.SetAttribute("chunk_size", static_cast<int64_t>(end - begin));
      auto ok = g_embedded_db_client->BeginVariableDbTransaction(&txn_id);
      if (!ok) {
        job_updates_ok = false;
        CRANE_ERROR(
            "JobScheduler failed to start job transaction when clean step "
            "status change.");
        begin_span.SetStatus(crane::StatusCode::kError, "job_txn_begin_failed");
        db_commit_span.SetStatus(crane::StatusCode::kError,
                                 "job_txn_begin_failed");
        continue;
      }
    }
    {
      CRANE_TRACE_CHILD_NAMED(updates_span, db_commit_span,
                              "status_change/db_commit_job_updates");
      updates_span.SetAttribute("chunk_size",
                                static_cast<int64_t>(end - begin));
      for (size_t i = begin; i < end; ++i) {
        const auto& job = rn_jobs[i];
        CRANE_TRACE_SCOPE_FROM_REMOTE(commit_span, "job/commit",
                                      job.traceparent);
        commit_span.SetAttribute("job_id", job.job_id);
        if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(txn_id, job.db_id,
                                                          job.attr)) {
          job_updates_ok = false;
          CRANE_ERROR("[Job #{}] Failed to call UpdateRuntimeAttrOfJob()",
                      job.job_id);
          updates_span.SetStatus(crane::StatusCode::kError,
                                 "job_update_failed");
        }
      }
    }
    {
      CRANE_TRACE_CHILD_NAMED(commit_span, db_commit_span,
                              "status_change/db_commit_job_commit");
      commit_span.SetAttribute("chunk_size", static_cast<int64_t>(end - begin));
      auto ok = g_embedded_db_client->CommitVariableDbTransaction(txn_id);
      if (!ok) {
        job_updates_ok = false;
        CRANE_ERROR(
            "JobScheduler failed to commit job transaction when clean step "
            "status change.");
        commit_span.SetStatus(crane::StatusCode::kError,
                              "job_txn_commit_failed");
        db_commit_span.SetStatus(crane::StatusCode::kError,
                                 "job_txn_commit_failed");
      }
    }
  }
  persistence_guard.unlock();
  auto job_txn_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - job_txn_begin)
                        .count();
  CRANE_TRACE("Persist job status changes to embedded db cost {} ms",
              job_txn_ms);
  db_commit_span.SetAttribute("step_txn_ms", step_txn_ms);
  db_commit_span.SetAttribute("job_txn_ms", job_txn_ms);
  db_commit_span.SetAttribute("job_runtime_update_ms", job_txn_ms);
  // Checkpoint live job outcomes before their terminal steps can be purged.
  auto now = std::chrono::steady_clock::now();

  FinalTransferResult final_step_result;
  {
    CRANE_TRACE_CHILD_NAMED(final_steps_span, db_commit_span,
                            "status_change/process_final_steps");
    final_steps_span.SetAttribute(
        "step_count", static_cast<int64_t>(context.step_raw_ptrs.size()));
    final_step_result = ArchiveFinalSteps_(context.step_raw_ptrs);
    final_steps_span.SetAttribute("ok", final_step_result.ok);
    final_steps_span.SetAttribute("persist_ms", final_step_result.persist_ms);
    final_steps_span.SetAttribute("mongo_insert_ms",
                                  final_step_result.mongo_insert_ms);
    if (!final_step_result.ok)
      final_steps_span.SetStatus(crane::StatusCode::kError,
                                 final_step_result.failed_stage);
  }
  auto duration = std::chrono::steady_clock::now() - now;
  CRANE_TRACE(
      "ArchiveFinalSteps_ took {} ms",
      std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());

  now = std::chrono::steady_clock::now();
  // End lifecycle spans for completed jobs (before ownership transfer)
  // Note: only job_raw_ptrs contains truly finished jobs.
  // rn_job_raw_ptrs also includes jobs that just entered Running state,
  // so we must NOT End() lifecycle spans there.
  for (auto* job : context.job_raw_ptrs) {
    if (job->LifecycleSpan().IsActive()) {
      job->LifecycleSpan().SetAttribute("final_status",
                                        static_cast<int64_t>(job->Status()));
      job->LifecycleSpan().End();
    }
  }

  FinalTransferResult final_job_result;
  {
    CRANE_TRACE_CHILD_NAMED(mongo_insert_span, db_commit_span,
                            "status_change/mongo_insert_jobs");
    mongo_insert_span.SetAttribute(
        "job_count", static_cast<int64_t>(context.job_raw_ptrs.size()));
    final_job_result = ProcessFinalJobs_(context.job_raw_ptrs,
                                         context.retain_in_embedded_db_job_ids);
    mongo_insert_span.SetAttribute("ok", final_job_result.ok);
    mongo_insert_span.SetAttribute("persist_ms", final_job_result.persist_ms);
    mongo_insert_span.SetAttribute("mongo_insert_ms",
                                   final_job_result.mongo_insert_ms);
    mongo_insert_span.SetAttribute("mongo_bulk_upsert_ms",
                                   final_job_result.mongo_insert_ms);
    mongo_insert_span.SetAttribute("purge_ms", final_job_result.purge_ms);
    mongo_insert_span.SetAttribute("plugin_hook_enqueue_ms",
                                   final_job_result.plugin_hook_enqueue_ms);
    mongo_insert_span.SetAttribute("aggregation_pending_jobs",
                                   g_db_client->PendingJobAggregationCount());
    if (!final_job_result.ok)
      mongo_insert_span.SetStatus(crane::StatusCode::kError,
                                  final_job_result.failed_stage);
  }
  duration = std::chrono::steady_clock::now() - now;
  CRANE_TRACE(
      "ProcessFinalJobs_ took {} ms",
      std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
  // Keep the terminal evidence while either a live or final job checkpoint
  // is outstanding. Recovery can replay it even if Mongo already has the step.
  PurgeFinalSteps_(
      context.FinishStepArchive(final_step_result.mongo_inserted,
                                final_job_result.ok && job_updates_ok),
      &final_step_result);
  if (!job_updates_ok && final_step_result.ok) {
    final_step_result.ok = false;
    final_step_result.failed_stage = "job_runtime_update_failed";
  }
  // Requeue jobs: archive to MongoDB then reset to Pending in EmbeddedDB.
  // Must run after the batch EmbeddedDB write (first write with terminal
  // status) and outside of running_guard scope.
  for (const auto& job : context.requeue_jobs) {
    g_db_client->InsertJob(job.get());
  }
  auto requeue_final_parents = ResetAndRequeueJobs_(context.requeue_jobs);
  final_array_parents.insert(
      final_array_parents.end(),
      std::make_move_iterator(requeue_final_parents.begin()),
      std::make_move_iterator(requeue_final_parents.end()));
  now = std::chrono::steady_clock::now();
  ArrayManager::ProcessFinalParents(final_array_parents);
  duration = std::chrono::steady_clock::now() - now;
  auto array_parent_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
  CRANE_TRACE("ProcessFinalParents took {} ms", array_parent_ms);

  auto end_time = std::chrono::steady_clock::now();
  auto total_elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              end_time - begin_time)
                              .count();
  db_commit_span.SetAttribute("final_step_persist_ms",
                              final_step_result.persist_ms);
  db_commit_span.SetAttribute("final_step_mongo_insert_ms",
                              final_step_result.mongo_insert_ms);
  db_commit_span.SetAttribute("final_step_purge_ms",
                              final_step_result.purge_ms);
  db_commit_span.SetAttribute("final_job_persist_ms",
                              final_job_result.persist_ms);
  db_commit_span.SetAttribute("final_job_mongo_insert_ms",
                              final_job_result.mongo_insert_ms);
  db_commit_span.SetAttribute("final_job_purge_ms", final_job_result.purge_ms);
  db_commit_span.SetAttribute("plugin_end_hook_enqueue_ms",
                              final_job_result.plugin_hook_enqueue_ms);
  db_commit_span.SetAttribute("array_parent_ms", array_parent_ms);
  db_commit_span.SetAttribute("mongo_insert_ms",
                              final_job_result.mongo_insert_ms);
  db_commit_span.SetAttribute("mongo_bulk_upsert_ms",
                              final_job_result.mongo_insert_ms);
  db_commit_span.SetAttribute("aggregation_pending_jobs",
                              g_db_client->PendingJobAggregationCount());
  db_commit_span.SetAttribute("total_elapsed_ms", total_elapsed_ms);
  if (!final_step_result.ok || !final_job_result.ok) {
    db_commit_span.SetStatus(crane::StatusCode::kError,
                             !final_step_result.ok
                                 ? final_step_result.failed_stage
                                 : final_job_result.failed_stage);
  }
  if (total_elapsed_ms > 1000 || step_txn_ms > 1000 || job_txn_ms > 1000 ||
      final_job_result.mongo_insert_ms > 1000) {
    CRANE_WARN(
        "StatusChangeDbCommitDiag batch_size={} step_update_count={} "
        "job_update_count={} finished_job_count={} step_txn_ms={} "
        "job_txn_ms={} mongo_insert_ms={} total_elapsed_ms={} "
        "db_chunk_size={} max_drain_per_tick={} state_machine_ms={} "
        "rpc_fanout_enqueue_ms={} final_step_persist_ms={} "
        "final_step_mongo_insert_ms={} final_step_purge_ms={} "
        "final_job_persist_ms={} final_job_mongo_insert_ms={} "
        "final_job_purge_ms={} plugin_end_hook_enqueue_ms={} "
        "array_parent_ms={}",
        actual_size, rn_steps.size(), rn_jobs.size(), finished_job_count,
        step_txn_ms, job_txn_ms, final_job_result.mongo_insert_ms,
        total_elapsed_ms, db_chunk_size, max_drain_per_tick, state_machine_ms,
        rpc_fanout_enqueue_ms, final_step_result.persist_ms,
        final_step_result.mongo_insert_ms, final_step_result.purge_ms,
        final_job_result.persist_ms, final_job_result.mongo_insert_ms,
        final_job_result.purge_ms, final_job_result.plugin_hook_enqueue_ms,
        array_parent_ms);
  } else {
    CRANE_TRACE(
        "StatusChangeDbCommitDiag batch_size={} step_update_count={} "
        "job_update_count={} finished_job_count={} step_txn_ms={} "
        "job_txn_ms={} mongo_insert_ms={} total_elapsed_ms={} "
        "db_chunk_size={} max_drain_per_tick={} state_machine_ms={} "
        "rpc_fanout_enqueue_ms={} final_step_persist_ms={} "
        "final_step_mongo_insert_ms={} final_step_purge_ms={} "
        "final_job_persist_ms={} final_job_mongo_insert_ms={} "
        "final_job_purge_ms={} plugin_end_hook_enqueue_ms={} "
        "array_parent_ms={}",
        actual_size, rn_steps.size(), rn_jobs.size(), finished_job_count,
        step_txn_ms, job_txn_ms, final_job_result.mongo_insert_ms,
        total_elapsed_ms, db_chunk_size, max_drain_per_tick, state_machine_ms,
        rpc_fanout_enqueue_ms, final_step_result.persist_ms,
        final_step_result.mongo_insert_ms, final_step_result.purge_ms,
        final_job_result.persist_ms, final_job_result.mongo_insert_ms,
        final_job_result.purge_ms, final_job_result.plugin_hook_enqueue_ms,
        array_parent_ms);
  }
  CRANE_TRACE("Cleaning {} StepStatusChanges cost {} ms.", actual_size,
              total_elapsed_ms);

  const bool has_more =
      m_job_status_change_queue_size_.load(std::memory_order_relaxed) > 0;
  if (has_more) m_clean_job_status_change_handle_->send();
}

crane::grpc::QueryClusterInfoReply JobScheduler::QueryClusterInfo(
    const crane::grpc::QueryClusterInfoRequest& request) {
  if (!request.include_nodes() || !request.include_allocation_cleanup())
    return g_meta_container->QueryClusterInfo(request);

  // Match the scheduler's existing lock order: running jobs before node and
  // reservation metadata. Keep allocation-ending facts and node resource
  // ownership in the same lifetime, including when a job ID is requeued.
  LockGuard running_guard(&m_running_job_map_mtx_);
  AllocationCleanupMap completing_jobs;
  for (const auto& [id, job] : m_running_job_map_)
    if (auto nodes = job->AllocationCleanupNodes(); nodes)
      completing_jobs.emplace(id, std::move(*nodes));
  return g_meta_container->QueryClusterInfo(request, completing_jobs);
}

JobInCtld* JobScheduler::FindLiveJobNoLock_(job_id_t job_id) {
  auto pending_it = m_pending_job_map_.find(job_id);
  if (pending_it != m_pending_job_map_.end()) {
    return pending_it->second.get();
  }
  auto running_it = m_running_job_map_.find(job_id);
  if (running_it != m_running_job_map_.end()) {
    return running_it->second.get();
  }
  return nullptr;
}

JobScheduler::QueryJobSteps JobScheduler::ResolveQuerySelectorsNoLock_(
    const google::protobuf::RepeatedPtrField<crane::grpc::JobIdSelector>&
        selectors,
    bool include_children, bool include_parent) {
  QueryJobSteps job_steps;
  for (const auto& selector : selectors) {
    JobInCtld* selected_job = FindLiveJobNoLock_(selector.job_id());
    std::unordered_set<step_id_t> selector_steps(selector.steps().begin(),
                                                 selector.steps().end());

    if (include_children && !selector.has_array_task_id() &&
        selected_job != nullptr && selected_job->IsArrayParent()) {
      MergeJobSteps(job_steps, selected_job->JobId(), selector_steps);
      for (const auto& [task_id, child_job_id] :
           m_array_manager_->MaterializedChildren(selected_job->JobId())) {
        MergeJobSteps(job_steps, child_job_id, selector_steps);
      }
      continue;
    }

    auto resolution = m_array_manager_->ResolveJobIdSelector(selector);
    if (const auto* resolved = std::get_if<Resolved>(&resolution.outcome)) {
      MergeJobSteps(job_steps, resolved->job_id, resolved->steps);
      continue;
    }

    if (include_parent && selector.has_array_task_id() &&
        selected_job != nullptr && selected_job->IsArrayParent() &&
        !m_array_manager_->MaterializedChildJobId(selected_job->JobId(),
                                                  selector.array_task_id())) {
      auto remaining =
          m_array_manager_->RemainingTaskSpec(selected_job->JobId());
      if (!remaining.has_value() ||
          !ArrayUtil::ContainsTaskId(*remaining, selector.array_task_id())) {
        continue;
      }

      MergeJobSteps(job_steps, selected_job->JobId(), selector_steps);
    }
  }

  return job_steps;
}

void JobScheduler::QueryJobsInRam(
    const crane::grpc::QueryJobsInfoRequest* request,
    std::unordered_map<job_id_t, crane::grpc::JobInfo>* job_info_map,
    size_t num_limit) {
  auto now = absl::Now();
  const auto query_mode = request->mode();
  const bool queue_query = query_mode == crane::grpc::QUERY_JOBS_INFO_QUEUE;
  const bool accounting_query =
      query_mode == crane::grpc::QUERY_JOBS_INFO_ACCOUNTING;
  const bool include_array_parent_container =
      (queue_query || accounting_query) && !request->option_query_steps_only();
  const bool include_live_array_children = queue_query || accounting_query;

  auto job_rng_filter_time = [&](auto* job_ptr) {
    JobInCtld& job = *job_ptr;
    bool has_submit_time_interval = request->has_filter_submit_time_interval();
    bool has_start_time_interval = request->has_filter_start_time_interval();
    bool has_end_time_interval = request->has_filter_end_time_interval();

    bool valid = true;
    if (has_submit_time_interval) {
      const auto& interval = request->filter_submit_time_interval();
      valid &= !interval.has_lower_bound() ||
               job.RuntimeAttr().submit_time() >= interval.lower_bound();
      valid &= !interval.has_upper_bound() ||
               job.RuntimeAttr().submit_time() <= interval.upper_bound();
    }

    if (has_start_time_interval) {
      const auto& interval = request->filter_start_time_interval();
      valid &= !interval.has_lower_bound() ||
               job.RuntimeAttr().start_time() >= interval.lower_bound();
      valid &= !interval.has_upper_bound() ||
               job.RuntimeAttr().start_time() <= interval.upper_bound();
    }

    if (has_end_time_interval) {
      const auto& interval = request->filter_end_time_interval();
      valid &= !interval.has_lower_bound() ||
               job.RuntimeAttr().end_time() >= interval.lower_bound();
      valid &= !interval.has_upper_bound() ||
               job.RuntimeAttr().end_time() <= interval.upper_bound();
    }

    return valid;
  };

  auto name_key = [&](const std::string& name) {
    return request->case_insensitive_names() ? absl::AsciiStrToLower(name)
                                             : name;
  };
  auto name_filter = [&](const auto& names) {
    std::unordered_set<std::string> keys;
    for (const auto& name : names) keys.insert(name_key(name));
    return keys;
  };
  const auto accounts = name_filter(request->filter_accounts());
  const auto qos = name_filter(request->filter_qos());
  const auto names = name_filter(request->filter_job_names());
  const std::unordered_set<uint32_t> uids(request->filter_uids().begin(),
                                          request->filter_uids().end());
  auto job_rng_filter_account = [&](auto* job) {
    return accounts.empty() || accounts.contains(name_key(job->account));
  };
  std::unordered_set<std::string> req_reservations(
      request->filter_reservations().begin(),
      request->filter_reservations().end());
  auto job_rng_filter_reservation = [&](auto* job_ptr) {
    return req_reservations.empty() ||
           req_reservations.contains(job_ptr->reservation);
  };

  bool no_username_constraint = request->filter_users().empty();
  std::unordered_set<std::string> req_users(request->filter_users().begin(),
                                            request->filter_users().end());
  auto job_rng_filter_username = [&](auto* job_ptr) {
    JobInCtld& job = *job_ptr;
    return (no_username_constraint || req_users.contains(job.Username())) &&
           (uids.empty() || uids.contains(job.uid));
  };

  auto job_rng_filter_qos = [&](auto* job) {
    return qos.empty() || qos.contains(name_key(job->qos));
  };
  auto job_rng_filter_name = [&](auto* job) {
    return names.empty() || names.contains(name_key(job->JobToCtld().name()));
  };

  bool no_partitions_constraint = request->filter_partitions().empty();
  std::unordered_set<std::string> req_partitions(
      request->filter_partitions().begin(), request->filter_partitions().end());
  auto job_rng_filter_partition = [&](auto* job_ptr) {
    JobInCtld& job = *job_ptr;
    return no_partitions_constraint ||
           req_partitions.contains(job.partition_id);
  };

  bool no_licenses_constraint = request->filter_licenses().empty();
  std::unordered_set<std::string> req_licenses(
      request->filter_licenses().begin(), request->filter_licenses().end());
  auto job_rng_filter_licenses = [&](auto* job_ptr) {
    if (no_licenses_constraint) return true;
    const auto& submission = job_ptr->JobToCtld();
    for (const auto& license : submission.licenses_count()) {
      if (req_licenses.contains(license.key())) return true;
      if (submission.is_licenses_or()) break;
    }
    return false;
  };

  bool no_ids_constraint = request->filter_job_ids().empty();

  bool no_job_states_constraint = request->filter_states().empty();
  std::unordered_set<int> req_job_states(request->filter_states().begin(),
                                         request->filter_states().end());
  bool no_job_types_constraint = request->filter_job_types().empty();
  std::unordered_set<int> req_job_types(request->filter_job_types().begin(),
                                        request->filter_job_types().end());
  auto job_rng_filter_job_type = [&](auto* job_ptr) {
    return no_job_types_constraint || req_job_types.contains(job_ptr->type);
  };

  bool no_nodename_list_constraint = request->filter_nodename_list().empty();
  std::unordered_set<std::string> req_nodename_list(
      request->filter_nodename_list().begin(),
      request->filter_nodename_list().end());
  CanonicalizeCranedIdSet(&req_nodename_list);
  auto job_rng_filter_nodename_list = [&](auto* job_ptr) {
    if (no_nodename_list_constraint) return true;
    for (const auto& nodename : job_ptr->RuntimeAttr().craned_ids()) {
      if (req_nodename_list.contains(nodename)) return true;
    }
    return false;
  };

  auto job_rng_filter_array_child = [&](auto* job_ptr) {
    return include_live_array_children ||
           request->option_include_completed_jobs() ||
           !job_ptr->IsArrayChild() ||
           std::ranges::any_of(request->filter_job_ids(), [&](const auto& sel) {
             return sel.has_array_task_id() &&
                    job_ptr->RuntimeAttr().array_task().array_job_id() ==
                        sel.job_id() &&
                    job_ptr->RuntimeAttr().array_task().task_id() ==
                        sel.array_task_id();
           });
  };

  auto joined_filters = ranges::views::filter(job_rng_filter_account) |
                        ranges::views::filter(job_rng_filter_reservation) |
                        ranges::views::filter(job_rng_filter_name) |
                        ranges::views::filter(job_rng_filter_partition) |
                        ranges::views::filter(job_rng_filter_username) |
                        ranges::views::filter(job_rng_filter_time) |
                        ranges::views::filter(job_rng_filter_qos) |
                        ranges::views::filter(job_rng_filter_job_type) |
                        ranges::views::filter(job_rng_filter_licenses) |
                        ranges::views::filter(job_rng_filter_nodename_list) |
                        ranges::views::filter(job_rng_filter_array_child);

  LockGuard pending_guard(&m_pending_job_map_mtx_);
  LockGuard running_guard(&m_running_job_map_mtx_);
  const auto req_steps = ResolveQuerySelectorsNoLock_(
      request->filter_job_ids(), include_live_array_children,
      include_array_parent_container);

  auto append_step_fn = [&](auto* step_info_list, StepInCtld* step) {
    if (!step || IsFinishedStepStatus(step->Status())) return;
    auto req_step_it = req_steps.find(step->job_id);
    if (no_ids_constraint || req_step_it == req_steps.end() ||
        req_step_it->second.empty() ||
        req_step_it->second.contains(step->StepId())) {
      auto* step_info = step_info_list->Add();
      step->SetFieldsOfStepInfo(step_info);
      step_info->mutable_elapsed_time()->set_seconds(
          ToInt64Seconds(now - step->StartTime()));
      step_info->mutable_req_total_res_view()->set_cpu_count(
          ConvertCpuCountForClient(step->req_total_res_view.GetCpuCount()));
      step_info->mutable_allocated_res_view()->set_cpu_count(
          ConvertCpuCountForClient(step->AllocatedRes().View().GetCpuCount()));
    }
  };

  auto build_job_info =
      [&](JobInCtld* job_ptr) -> std::optional<crane::grpc::JobInfo> {
    JobInCtld& job = *job_ptr;
    std::optional<crane::grpc::ArraySpec> remaining_array_spec;
    if (job.IsArrayParent()) {
      if ((queue_query || accounting_query) &&
          request->option_query_steps_only()) {
        return std::nullopt;
      }

      if (include_array_parent_container) {
        remaining_array_spec = m_array_manager_->RemainingTaskSpec(job.JobId());
        if (!remaining_array_spec.has_value()) {
          const bool hide_empty_parent =
              queue_query ||
              (accounting_query && !IsFinishedStepStatus(job.Status()));
          if (hide_empty_parent) return std::nullopt;
        }
      }
    }

    const auto state = job.QueryState(now);
    if (!no_job_states_constraint && !req_job_states.contains(state))
      return std::nullopt;

    crane::grpc::JobInfo job_info;
    job.SetFieldsOfJobInfo(&job_info);
    job_info.mutable_elapsed_time()->set_seconds(
        ToInt64Seconds(now - job.StartTime()));
    job_info.mutable_req_total_res_view()->set_cpu_count(
        ConvertCpuCountForClient(job.req_total_res_view.GetCpuCount()));
    job_info.mutable_allocated_res_view()->set_cpu_count(
        ConvertCpuCountForClient(job.allocated_res_view.GetCpuCount()));

    if (remaining_array_spec)
      *job_info.mutable_array_spec() = *remaining_array_spec;
    job_info.set_status(state);
    if (state == crane::grpc::Completing && job.Status() != state) {
      job_info.mutable_elapsed_time()->set_seconds(
          ToInt64Seconds(job.EndTime() - job.StartTime()));
    }

    if (request->omit_steps()) return job_info;
    auto* proto_steps = job_info.mutable_step_info_list();
    append_step_fn(proto_steps, job.DaemonStep());
    append_step_fn(proto_steps, job.PrimaryStep());

    for (const auto& step : job.Steps() | std::views::values) {
      append_step_fn(proto_steps, step.get());
    }
    return job_info;
  };

  auto pending_rng = m_pending_job_map_ | ranges::views::all;
  auto running_rng = m_running_job_map_ | ranges::views::all;
  auto pd_r_rng = ranges::views::concat(pending_rng, running_rng);

  auto filtered_source_rng =
      req_steps | ranges::views::keys |
      ranges::views::transform(
          [this](job_id_t id) { return FindLiveJobNoLock_(id); }) |
      ranges::views::filter([](auto* job_ptr) { return job_ptr != nullptr; });

  auto all_source_rng = pd_r_rng | ranges::views::transform([](auto& it) {
                          return it.second.get();
                        });

  ranges::any_view<JobInCtld*, ranges::category::forward> filtered_job_rng =
      filtered_source_rng | joined_filters;
  ranges::any_view<JobInCtld*, ranges::category::forward> all_job_rng =
      all_source_rng | joined_filters;

  ranges::any_view<JobInCtld*, ranges::category::forward> id_filtered_job_rng =
      no_ids_constraint ? all_job_rng : filtered_job_rng;

  std::priority_queue<crane::grpc::JobInfo, std::vector<crane::grpc::JobInfo>,
                      JobInfoDisplayOrder>
      top_jobs;
  for (JobInCtld* job : id_filtered_job_rng) {
    auto job_info = build_job_info(job);
    if (!job_info.has_value() || num_limit == 0) continue;

    if (top_jobs.size() < num_limit) {
      top_jobs.push(std::move(*job_info));
    } else if (JobInfoDisplayOrder{}(*job_info, top_jobs.top())) {
      top_jobs.pop();
      top_jobs.push(std::move(*job_info));
    }
  }

  while (!top_jobs.empty()) {
    auto job_info = top_jobs.top();
    top_jobs.pop();
    job_info_map->emplace(job_info.job_id(), std::move(job_info));
  }
}

bool JobScheduler::QueryStepAndNodeRegex(
    job_id_t job_id, step_id_t step_id, crane::grpc::StepToCtld* step,
    std::unordered_map<CranedId, std::set<task_id_t>>* craned_task_map) {
  if (step_id == 0) return false;

  LockGuard running_guard(&m_running_job_map_mtx_);
  auto iter = m_running_job_map_.find(job_id);
  if (iter == m_running_job_map_.end()) return false;

  auto* job = iter->second.get();
  if (!job) {
    CRANE_DEBUG("Job {} not found in running job map.", job_id);
    return false;
  }

  if (step_id == kPrimaryStepId) {
    auto* primary_step = job->PrimaryStep();
    if (!primary_step) {
      CRANE_DEBUG("PrimaryStep is null for job {}", job_id);
      return false;
    }

    *step = primary_step->StepToCtld();
    step->set_nodelist(primary_step->allocated_craneds_regex);
    if (craned_task_map) *craned_task_map = primary_step->craned_task_map;
    return true;
  }

  auto step_iter = job->Steps().find(step_id);
  if (step_iter == job->Steps().end()) return false;
  *step = step_iter->second->StepToCtld();
  step->set_nodelist(step_iter->second->allocated_craneds_regex);
  if (craned_task_map) *craned_task_map = step_iter->second->craned_task_map;
  return true;
}

void JobScheduler::QueryJobStates(
    const crane::grpc::QueryJobStatesRequest* request,
    crane::grpc::QueryJobStatesReply* response) {
  const std::unordered_set<int> states(request->filter_states().begin(),
                                       request->filter_states().end());
  std::map<int, uint64_t> counts;
  const auto now = absl::Now();
  auto visit = [&](const JobInCtld& job) {
    std::optional<crane::grpc::ArraySpec> remaining;
    if (job.IsArrayParent()) {
      remaining = m_array_manager_->RemainingTaskSpec(job.JobId());
      if (!remaining) return;
    }
    const auto state = job.QueryState(now);
    if (!states.empty() && !states.contains(state)) return;
    if (request->count_only()) {
      ++counts[state];
      return;
    }
    auto* record = response->add_jobs();
    record->set_job_id(job.JobId());
    record->set_state(state);
    if (job.IsArrayChild())
      *record->mutable_array_task() = job.RuntimeAttr().array_task();
    if (remaining) *record->mutable_pending_array() = std::move(*remaining);
  };
  {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);
    if (request->filter_job_ids().empty()) {
      for (const auto& [id, job] : m_pending_job_map_) visit(*job);
      for (const auto& [id, job] : m_running_job_map_) visit(*job);
    } else {
      for (const auto& [id, steps] : ResolveQuerySelectorsNoLock_(
               request->filter_job_ids(), true, true)) {
        if (auto* job = FindLiveJobNoLock_(id)) visit(*job);
      }
    }
  }
  if (request->count_only()) {
    uint64_t total = 0;
    for (const auto& [state, count] : counts) {
      auto* entry = response->add_state_counts();
      entry->set_state(static_cast<crane::grpc::JobStatus>(state));
      entry->set_count(count);
      total += count;
    }
    response->set_total_count(total);
  } else {
    std::sort(response->mutable_jobs()->begin(),
              response->mutable_jobs()->end(),
              [](const auto& lhs, const auto& rhs) {
                return lhs.job_id() < rhs.job_id();
              });
  }
  response->set_ok(true);
}

std::unordered_set<CranedId> JobScheduler::GetPendingJobIncludedNodes() {
  LockGuard pending_guard(&m_pending_job_map_mtx_);
  std::unordered_set<CranedId> nodes;
  for (const auto& job : m_pending_job_map_ | std::views::values)
    nodes.insert(job->included_nodes.begin(), job->included_nodes.end());
  return nodes;
}

void JobScheduler::QueryRnJobOnCtldForNodeConfig(
    const CranedId& craned_id, crane::grpc::ConfigureCranedRequest* req) {
  LockGuard running_job_guard(&m_running_job_map_mtx_);
  LockGuard indexes_guard(&m_job_indexes_mtx_);

  auto it = m_node_to_jobs_map_.find(craned_id);
  if (it == m_node_to_jobs_map_.end()) return;

  auto& job_steps = *req->mutable_job_steps();
  absl::Time now = absl::Now();

  for (const auto& job_id : it->second) {
    auto job_it = m_running_job_map_.find(job_id);
    if (job_it == m_running_job_map_.end()) continue;

    JobInCtld* job = job_it->second.get();
    auto* daemon_step = job->DaemonStep();
    if (daemon_step == nullptr) {
      CRANE_ERROR(
          "[Job #{}] Running job has no daemon step while configuring craned "
          "{}; skipping malformed job configuration.",
          job_id, craned_id);
      continue;
    }

    absl::Time expected_end_time = job->EndTime();
    if (job->Status() == crane::grpc::JobStatus::Running &&
        expected_end_time < now) {
      CRANE_INFO(
          "[Job #{}] Job reached expected end_time during craned {} offline. "
          "StartTime: {}, TimeLimit: {}s, EndTime: {}, Current: {}. "
          "State will be updated when craned reconnects.",
          job_id, craned_id, absl::FormatTime(job->StartTime()),
          absl::ToInt64Seconds(job->time_limit),
          absl::FormatTime(expected_end_time), absl::FormatTime(now));
    }

    *job_steps[job_id].mutable_job() = daemon_step->GetJobToD(craned_id);
    job_steps[job_id].set_job_suspended(job->Status() ==
                                        crane::grpc::JobStatus::Suspended);
    auto& steps = *job_steps[job_id].mutable_steps();
    auto& step_status = *job_steps[job_id].mutable_step_status();
    if (!IsFinishedStepStatus(daemon_step->Status())) {
      steps[daemon_step->StepId()] = daemon_step->GetStepToD(craned_id);
      step_status[daemon_step->StepId()] = daemon_step->Status();
    }

    if (job->PrimaryStep() &&
        std::ranges::contains(job->PrimaryStep()->ExecutionNodes(),
                              craned_id)) {
      const auto* step = job->PrimaryStep();
      auto primary_to_d = step->GetStepToD(craned_id);
      primary_to_d.mutable_time_limit()->set_seconds(
          job->time_limit >= absl::Seconds(kJobMaxTimeLimitSec)
              ? kJobMaxTimeLimitSec
              : absl::ToInt64Seconds(job->time_limit));
      if (job->deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)) {
        primary_to_d.mutable_deadline_time()->set_seconds(
            absl::ToUnixSeconds(job->deadline_time));
      } else {
        primary_to_d.clear_deadline_time();
      }
      steps[step->StepId()] = std::move(primary_to_d);
      step_status[step->StepId()] = step->Status();
    }
    for (const auto& step : job->Steps() | std::views::values)
      if (std::ranges::contains(step->ExecutionNodes(), craned_id)) {
        steps[step->StepId()] = step->GetStepToD(craned_id);
        step_status[step->StepId()] = step->Status();
      }
  }
}

void JobScheduler::InitMissingJobAffinitiesAsync(
    const CranedId& craned_id, std::shared_ptr<const CpuNumaMap> cpu_numa_map) {
  if (!cpu_numa_map || cpu_numa_map->empty()) return;
  m_job_affinity_init_queue_.enqueue({craned_id, std::move(cpu_numa_map)});
}

void JobScheduler::TerminateStepsOnOtherNodes(
    const std::unordered_map<job_id_t, std::set<step_id_t>>& steps,
    const CranedId& excluded_node) {
  CRANE_INFO("Terminate steps on other nodes: [{}] excluding {}.",
             util::JobStepsToString(steps), excluded_node);

  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      craned_steps_map;
  {
    LockGuard running_job_guard(&m_running_job_map_mtx_);
    LockGuard indexes_guard(&m_job_indexes_mtx_);
    for (const auto& [job_id, step_ids] : steps) {
      auto job_it = m_running_job_map_.find(job_id);
      if (job_it == m_running_job_map_.end()) {
        CRANE_WARN("Job {} not found in running job map.", job_id);
        continue;
      }

      auto& job = job_it->second;
      for (const auto& step_id : step_ids) {
        StepInCtld* step{nullptr};
        if (auto* daemon_step = job->DaemonStep();
            daemon_step != nullptr && daemon_step->StepId() == step_id) {
          step = daemon_step;
        } else if (auto* primary_step = job->PrimaryStep();
                   primary_step != nullptr &&
                   step_id == primary_step->StepId()) {
          step = primary_step;
        } else {
          step = job->GetStep(step_id);
        }

        if (step == nullptr) {
          CRANE_WARN("[Step #{}.{}] Step not found in job.", job_id, step_id);
          continue;
        }

        for (const auto& craned_id : step->ExecutionNodes()) {
          craned_steps_map[craned_id][job_id].insert(step_id);
        }
      }
    }
  }

  for (auto& [craned_id, craned_steps] : craned_steps_map) {
    if (craned_id == excluded_node) continue;
    g_thread_pool->detach_task(
        [craned_id, node_job_steps = std::move(craned_steps)] {
          auto stub = g_craned_keeper->GetCranedStub(craned_id);
          if (stub && !stub->Invalid()) {
            if (auto err = stub->TerminateSteps(node_job_steps);
                err != CraneErrCode::SUCCESS) {
              CRANE_ERROR("Failed to terminate steps [{}] on node {}.",
                          util::JobStepsToString(node_job_steps), craned_id);
            }
          }
        });
  }
}

void SchedulerAlgo::NodeState::UpdateResource(absl::Time start_time,
                                              absl::Time end_time,
                                              const ResourceView& res,
                                              bool is_release) {
  CRANE_ASSERT(part_node_state == nullptr);
  auto update = [&](NodeState* owner, absl::Time start, absl::Time end) {
    if (start >= end) return;
    owner->UpdateResourceInNode(start, end, res, is_release);
    for (auto* selector : owner->selectors)
      selector->UpdateCost(craned_id, start, end, res, is_release);
    if (owner == this) {
      for (auto* reservation : resv_node_states) {
        if (!reservation->flex) continue;
        for (auto* selector : reservation->selectors)
          selector->UpdateCost(craned_id, start, end, res, is_release);
      }
    }
  };
  for (auto* reservation : resv_node_states) {
    if (reservation->resv_end_time <= start_time) continue;
    if (reservation->resv_start_time >= end_time) break;
    update(this, start_time, std::min(end_time, reservation->resv_start_time));
    auto end = std::min(end_time, reservation->resv_end_time);
    update(reservation, std::max(start_time, reservation->resv_start_time),
           end);
    start_time = end;
  }
  update(this, start_time, end_time);
}

bool SchedulerAlgo::LocalScheduler::CalculateRunningNodesAndStartTime_(
    const absl::Time& now, PdJobInScheduler* job,
    const QosPreemptMap& qos_preempt_map,
    const absl::flat_hash_set<job_id_t>& preempting_set) {
  std::vector<NodeState*> nodes_to_sched;
  if (GetNodesAndTrySchedule_(now, job, &nodes_to_sched)) {
    return MaterializeResource_(job);
  }
  if (nodes_to_sched.size() < job->node_num) {
    CRANE_TRACE(
        "Only {} nodes are available for job #{} but {} nodes are required.",
        nodes_to_sched.size(), job->job_id, job->node_num);
    return false;
  }
  if (!qos_preempt_map.empty() &&
      TryPreempt_(now, job, nodes_to_sched, qos_preempt_map, preempting_set)) {
    return true;
  }
  return Backfill_(now, job, nodes_to_sched);
}

bool SchedulerAlgo::LocalScheduler::GetNodesAndTrySchedule_(
    const absl::Time& now, PdJobInScheduler* job,
    std::vector<NodeState*>* nodes_to_sched) {
  // FIXME: Deadline-aware placement should use the effective job end time
  // instead of only start_time + time_limit.
  absl::Time earliest_end_time = now + job->time_limit;

  const ResourceView min_res_view =
      job->req_node_res_view +
      job->req_task_res_view * job->ntasks_per_node_min;
  struct node_info {
    int ntasks_on_node;
    ResourceView res;
    NodeState* node_state;
    bool operator<(const node_info& other) const {
      return ntasks_on_node > other.ntasks_on_node;
    }
  };
  std::priority_queue<node_info> topk_nodes_total;
  int topk_ntasks_sum_total = 0;

  std::priority_queue<node_info> topk_nodes_avail;
  int topk_ntasks_sum_avail = 0;

  auto get_max_tasks = [&](const ResourceView& res_on_node) {
    if (!(min_res_view <= res_on_node)) return 0;
    if (job->req_task_res_view.IsZero()) {
      return static_cast<int>(job->ntasks_per_node_max);
    }

    uint64_t extra_capacity =
        (res_on_node - min_res_view) / job->req_task_res_view;
    uint64_t max_extra = job->ntasks_per_node_max - job->ntasks_per_node_min;
    return static_cast<int>(job->ntasks_per_node_min +
                            std::min(extra_capacity, max_extra));
  };

  for (const auto& node_state :
       m_node_selector_->GetOrderedNodesSet() | std::views::values) {
    const auto& craned_id = node_state->craned_id;
    auto time_avail_res_map = node_state->GetTimeAvailResView();
    // Number of jobs is not less than map size.
    // When condition is true, the craned has too many jobs.
    if (time_avail_res_map.EstimatedSize() >= kAlgoMaxJobNumPerNode) {
      if constexpr (kAlgoTraceOutput) {
        CRANE_TRACE("Craned {} has too many jobs. Skipping this craned.",
                    craned_id);
      }
      continue;
    }

    if (!job->included_nodes.empty() &&
        !job->included_nodes.contains(craned_id)) {
      if constexpr (kAlgoTraceOutput) {
        CRANE_TRACE(
            "Craned {} is not in the nodelist of job #{}. "
            "Skipping this craned.",
            craned_id, job->job_id);
      }
      continue;
    }

    if (!job->excluded_nodes.empty() &&
        job->excluded_nodes.contains(craned_id)) {
      if constexpr (kAlgoTraceOutput) {
        CRANE_TRACE("Job #{} excludes craned {}. Skipping this craned.",
                    job->job_id, craned_id);
      }
      continue;
    }

    int ntasks_on_node_total = get_max_tasks(node_state->res_total);
    if (ntasks_on_node_total == 0) {
      if constexpr (kAlgoTraceOutput) {
        CRANE_TRACE(
            "Job #{} needs more resource than that of craned {}. "
            "Skipping this craned.",
            job->job_id, craned_id);
      }
      continue;
    }

    if (job->reservation.empty() &&
        node_state->earliest_reservation_start < earliest_end_time) {
      job->reason = "Resource Reserved";
    }
    if (!node_state->available) {
      if (job->reason.empty()) {
        job->reason =
            node_state->unmapped_future ? "Node Future" : "Node Down or Drain";
      }
      continue;
    }

    if (job->reason.empty() &&
        time_avail_res_map.EndTime() < earliest_end_time) {
      job->reason = "Resource";
    }

    if (topk_nodes_total.size() < job->node_num ||
        topk_ntasks_sum_total < job->ntasks) {
      topk_ntasks_sum_total += ntasks_on_node_total;
      topk_nodes_total.push(
          node_info{ntasks_on_node_total, node_state->res_total, node_state});
      if (topk_nodes_total.size() > job->node_num) {
        topk_ntasks_sum_total -= topk_nodes_total.top().ntasks_on_node;
        topk_nodes_total.pop();
      }
    }

    // Given N as the required number of nodes,
    // all the nodes that is able to run the job at some time-point will be
    // iterated and the first N nodes will be in the craned_ids_.

    // Find all possible nodes that can run the job now.
    if (job->exclusive) {
      if (!(node_state->res_total <= node_state->res_avail)) {
        continue;
      }
      bool satisfied = true;
      for (const auto& [time, res] : time_avail_res_map) {
        if (time >= earliest_end_time) break;
        if (!(node_state->res_total <= res)) {
          satisfied = false;
          break;
        }
      }
      if (!satisfied) {
        continue;
      }
      topk_ntasks_sum_avail += ntasks_on_node_total;
      topk_nodes_avail.push(
          node_info{ntasks_on_node_total, node_state->res_total, node_state});
      if (topk_nodes_avail.size() > job->node_num) {
        topk_ntasks_sum_avail -= topk_nodes_avail.top().ntasks_on_node;
        topk_nodes_avail.pop();
      }
      if (topk_nodes_avail.size() == job->node_num &&
          topk_ntasks_sum_avail >= job->ntasks) {
        break;
      }
    } else {
      if (get_max_tasks(node_state->res_avail) == 0) {
        continue;
      }

      ResourceView min_res_on_node = node_state->res_avail;

      for (const auto& [time, res] : time_avail_res_map) {
        if (time >= earliest_end_time) break;
        min_res_on_node = ResourceView::Min(min_res_on_node, res);
      }

      int ntasks_on_node_avail = get_max_tasks(min_res_on_node);
      if (ntasks_on_node_avail) {
        topk_ntasks_sum_avail += ntasks_on_node_avail;
        topk_nodes_avail.push(
            node_info{ntasks_on_node_avail, min_res_on_node, node_state});
        if (topk_nodes_avail.size() > job->node_num) {
          topk_ntasks_sum_avail -= topk_nodes_avail.top().ntasks_on_node;
          topk_nodes_avail.pop();
        }
        if (topk_nodes_avail.size() == job->node_num &&
            topk_ntasks_sum_avail >= job->ntasks) {
          break;
        }
      }
    }
  }

  if (topk_nodes_avail.size() == job->node_num &&
      topk_ntasks_sum_avail >= job->ntasks) {
    uint32_t rest_ntasks =
        job->ntasks - job->node_num * job->ntasks_per_node_min;
    while (!topk_nodes_avail.empty()) {
      const auto& info = topk_nodes_avail.top();
      uint32_t ntasks_on_node =
          job->ntasks_per_node_min +
          std::min(rest_ntasks, static_cast<uint32_t>(info.ntasks_on_node) -
                                    job->ntasks_per_node_min);
      ResourceView planned_res;
      if (job->exclusive) {
        planned_res = info.node_state->res_total;
      } else {
        planned_res =
            job->req_node_res_view + job->req_task_res_view * ntasks_on_node;
      }
      job->planned_res.emplace(info.node_state->craned_id,
                               std::move(planned_res));
      job->craned_id_to_task_num[info.node_state->craned_id] = ntasks_on_node;
      rest_ntasks -= ntasks_on_node - job->ntasks_per_node_min;
      topk_nodes_avail.pop();
    }
    CRANE_ASSERT(rest_ntasks == 0);
    job->start_time = now;
    job->craned_ids.clear();
    job->craned_ids.reserve(job->craned_id_to_task_num.size());
    for (const auto& [craned_id, _] : job->craned_id_to_task_num) {
      job->craned_ids.emplace_back(craned_id);
    }
    return true;
  }

  if (topk_nodes_total.size() < job->node_num ||
      topk_ntasks_sum_total < job->ntasks) {
    CRANE_TRACE(
        "Only {} nodes with {} jobs are available for job #{} but {} nodes "
        "with {} jobs are required.",
        topk_nodes_total.size(), topk_ntasks_sum_total, job->job_id,
        job->node_num, job->ntasks);
    return false;
  }

  uint32_t rest_ntasks = job->ntasks - job->node_num * job->ntasks_per_node_min;
  while (!topk_nodes_total.empty()) {
    const auto& info = topk_nodes_total.top();
    uint32_t ntasks_on_node =
        job->ntasks_per_node_min +
        std::min(rest_ntasks, static_cast<uint32_t>(info.ntasks_on_node) -
                                  job->ntasks_per_node_min);
    ResourceView planned_res;
    if (job->exclusive) {
      planned_res = info.node_state->res_total;
    } else {
      planned_res =
          job->req_node_res_view + job->req_task_res_view * ntasks_on_node;
    }
    job->planned_res.emplace(info.node_state->craned_id,
                             std::move(planned_res));
    job->craned_id_to_task_num[info.node_state->craned_id] = ntasks_on_node;
    nodes_to_sched->push_back(info.node_state);
    rest_ntasks -= ntasks_on_node - job->ntasks_per_node_min;
    topk_nodes_total.pop();
  }
  CRANE_ASSERT(rest_ntasks == 0);
  return false;
}

bool SchedulerAlgo::LocalScheduler::Backfill_(
    const absl::Time& now, PdJobInScheduler* job,
    const std::vector<NodeState*>& nodes_to_sched) {
  EarliestStartSubsetSelector scheduler(job, nodes_to_sched);
  if (!scheduler.CalcEarliestStartTime(now, job)) return false;
  return job->start_time != now || MaterializeResource_(job);
}

bool SchedulerAlgo::LocalScheduler::MaterializeResource_(
    PdJobInScheduler* job,
    const std::vector<std::variant<PdJobInScheduler*, RnJobInScheduler*>>*
        resources_to_release) const {
  ResourceV3 allocated_res;
  ResourceV3 resv_allocated_res;
  JobInCtld::NodeAffinityMap node_affinities;
  for (const auto& [craned_id, planned_res] : job->planned_res) {
    const auto* node = m_node_selector_->GetNodeState(craned_id);
    const auto* node_state = node->PhysicalNode();
    ResourceInNodeV3 available_res = node_state->res_avail_v3;
    std::optional<AffinityManager> trial_affinity;

    if (resources_to_release != nullptr) {
      trial_affinity.emplace(node_state->affinity_manager);
      for (const auto& released_job : *resources_to_release) {
        std::visit(
            [&](auto* released) {
              auto it =
                  released->allocated_res.EachNodeResMap().find(craned_id);
              if (it != released->allocated_res.EachNodeResMap().end()) {
                available_res += it->second;
                trial_affinity->ReleaseCpus(it->second.GetCpuSet().core_ids);
              }
            },
            released_job);
      }
    }

    const auto& affinity =
        trial_affinity ? *trial_affinity : node_state->affinity_manager;
    ResourceInNodeV3 feasible_res;
    if (!planned_res.GetFeasibleResourceInNode(available_res, &feasible_res,
                                               &affinity)) {
      CRANE_ERROR(
          "Failed to materialize planned resources for job #{} on craned {}; "
          "resource view and concrete resource state are inconsistent",
          job->job_id, craned_id);
      return false;
    }
    allocated_res.AddResourceInNode(craned_id, feasible_res);
    if (node->part_node_state)
      resv_allocated_res.AddResourceInNode(craned_id, feasible_res);
    const auto& cpu_numa_map = affinity.GetCpuNumaMap();
    const auto& cpu_ids = feasible_res.GetCpuSet().core_ids;
    if (cpu_ids.size() > 1 && cpu_numa_map && !cpu_numa_map->empty())
      node_affinities.emplace(
          craned_id, std::make_unique<AffinityManager>(cpu_numa_map, cpu_ids));
  }

  job->allocated_res = std::move(allocated_res);
  job->resv_allocated_res = std::move(resv_allocated_res);
  job->node_affinities = std::move(node_affinities);
  return true;
}

bool SchedulerAlgo::LocalScheduler::TryPreempt_(
    const absl::Time& now, PdJobInScheduler* job,
    const std::vector<NodeState*>& nodes_to_sched,
    const QosPreemptMap& qos_preempt_map,
    const absl::flat_hash_set<job_id_t>& preempting_set) {
  auto qit = qos_preempt_map.find(job->qos);
  if (qit == qos_preempt_map.end() || qit->second.empty()) return false;

  absl::Time seg_start = now;
  absl::Time seg_end = now + job->time_limit;
  for (const auto* node : nodes_to_sched) {
    if (node->part_node_state && !node->flex) {
      if (seg_start < node->resv_start_time || seg_end > node->resv_end_time)
        return false;
      continue;
    }
    for (const auto* reservation : node->PhysicalNode()->resv_node_states) {
      if (reservation->resv_start_time >= seg_end) break;
      if (reservation != node && reservation->resv_end_time > seg_start)
        return false;
    }
  }

  absl::flat_hash_set<std::variant<PdJobInScheduler*, RnJobInScheduler*>>
      preemptable_set;
  for (const auto* node : nodes_to_sched) {
    for (const auto& qos : qit->second) {
      const auto& qos_job_map = node->PhysicalNode()->qos_job_map;
      auto it = qos_job_map.find(qos);
      if (it != qos_job_map.end()) {
        preemptable_set.insert(it->second.begin(), it->second.end());
      }
    }
  }
  if (preemptable_set.empty()) return false;

  job->preempted_jobs.clear();

  std::vector<std::variant<PdJobInScheduler*, RnJobInScheduler*>> ordered(
      preemptable_set.begin(), preemptable_set.end());
  std::sort(
      ordered.begin(), ordered.end(),
      [&preempting_set](const auto& a, const auto& b) {
        auto is_preempting =
            [&preempting_set](
                const std::variant<PdJobInScheduler*, RnJobInScheduler*>& v) {
              if (auto* rn = std::get_if<RnJobInScheduler*>(&v))
                return preempting_set.contains((*rn)->job_id);
              return false;
            };
        bool ca = is_preempting(a), cb = is_preempting(b);
        if (ca != cb) return ca;

        bool pa = std::holds_alternative<PdJobInScheduler*>(a);
        bool pb = std::holds_alternative<PdJobInScheduler*>(b);
        if (pa != pb) return pa;

        if (pa) {
          auto* x = std::get<PdJobInScheduler*>(a);
          auto* y = std::get<PdJobInScheduler*>(b);
          if (x->qos_priority != y->qos_priority)
            return x->qos_priority < y->qos_priority;
          return x->priority < y->priority;
        } else {
          auto* x = std::get<RnJobInScheduler*>(a);
          auto* y = std::get<RnJobInScheduler*>(b);
          if (x->qos_priority != y->qos_priority)
            return x->qos_priority < y->qos_priority;
          return x->start_time > y->start_time;
        }
      });

  std::vector<PreemptSegTree> seg_trees;
  seg_trees.reserve(nodes_to_sched.size());
  absl::flat_hash_map<CranedId, size_t> node_index;
  node_index.reserve(nodes_to_sched.size());
  for (size_t i = 0; i < nodes_to_sched.size(); ++i) {
    auto* node = nodes_to_sched[i];
    node_index[node->craned_id] = i;
    seg_trees.emplace_back(seg_start, seg_end);

    auto& tree = seg_trees.back();
    const auto tmap = node->GetTimeAvailResView();
    for (auto it = tmap.begin(); it != tmap.end();) {
      absl::Time st = std::max(it->first, seg_start);
      auto nxt = std::next(it);
      absl::Time ed =
          std::min(nxt == tmap.end() ? seg_end : nxt->first, seg_end);
      if (st < ed) tree.Add(st, ed, it->second);
      if (nxt == tmap.end() || nxt->first >= seg_end) break;
      it = nxt;
    }
  }

  const ResourceView min_res_required =
      job->req_node_res_view +
      job->req_task_res_view * job->ntasks_per_node_min;
  auto get_capacity = [&](const ResourceView& available) -> uint32_t {
    if (!(min_res_required <= available)) return 0;
    if (job->req_task_res_view.IsZero()) {
      return job->ntasks_per_node_max;
    }

    uint64_t capacity =
        (available - job->req_node_res_view) / job->req_task_res_view;
    return static_cast<uint32_t>(
        std::min<uint64_t>(capacity, job->ntasks_per_node_max));
  };

  std::vector<uint32_t> node_capacity(nodes_to_sched.size());
  uint64_t total_capacity = 0;
  size_t satisfied_node_count = 0;
  auto get_node_capacity = [&](size_t index) -> uint32_t {
    const ResourceView& available = seg_trees[index].MinResource();
    if (job->exclusive && !(nodes_to_sched[index]->res_total <= available))
      return 0;
    return get_capacity(job->exclusive ? nodes_to_sched[index]->res_total
                                       : available);
  };
  for (size_t i = 0; i < nodes_to_sched.size(); ++i) {
    node_capacity[i] = get_node_capacity(i);
    total_capacity += node_capacity[i];
    if (node_capacity[i] >= job->ntasks_per_node_min) {
      ++satisfied_node_count;
    }
  }

  auto feasible = [&]() {
    return satisfied_node_count == nodes_to_sched.size() &&
           total_capacity >= job->ntasks;
  };

  auto apply_to_tree = [&](size_t index, const absl::Time& st,
                           const absl::Time& ed, const ResourceView& res,
                           bool add) {
    uint32_t old_capacity = node_capacity[index];
    total_capacity -= old_capacity;
    if (old_capacity >= job->ntasks_per_node_min) --satisfied_node_count;

    if (add) {
      seg_trees[index].Add(st, ed, res);
    } else {
      seg_trees[index].Sub(st, ed, res);
    }

    uint32_t new_capacity = get_node_capacity(index);
    node_capacity[index] = new_capacity;
    total_capacity += new_capacity;
    if (new_capacity >= job->ntasks_per_node_min) ++satisfied_node_count;
  };

  auto apply_to_trees = [&](const auto& preempted, bool add) {
    std::visit(
        [&](auto* pj) {
          using JobType = std::remove_pointer_t<decltype(pj)>;
          if constexpr (std::is_same_v<JobType, PdJobInScheduler>) {
            for (const auto& [cid, res] : pj->planned_res) {
              auto ni = node_index.find(cid);
              if (ni == node_index.end()) continue;
              absl::Time st = std::max(pj->start_time, seg_start);
              absl::Time ed = std::min(pj->end_time, seg_end);
              if (st >= ed) continue;
              apply_to_tree(ni->second, st, ed, res, add);
            }
          } else {
            for (const auto& [cid, res] : pj->allocated_res.EachNodeResMap()) {
              auto ni = node_index.find(cid);
              if (ni == node_index.end()) continue;
              absl::Time st = std::max(pj->start_time, seg_start);
              absl::Time ed = std::min(pj->end_time, seg_end);
              if (st >= ed) continue;
              apply_to_tree(ni->second, st, ed, res.ToResourceView(), add);
            }
          }
        },
        preempted);
  };

  int preempt_idx = -1;
  for (size_t i = 0; !feasible() && i < ordered.size(); ++i) {
    apply_to_trees(ordered[i], /*add=*/true);
    preempt_idx = static_cast<int>(i);
  }
  if (!feasible()) {
    return false;
  }

  if (preempt_idx >= 0) {
    job->preempted_jobs.push_back(ordered[preempt_idx]);
    for (int i = preempt_idx - 1; i >= 0; --i) {
      apply_to_trees(ordered[i], /*add=*/false);
      if (!feasible()) {
        apply_to_trees(ordered[i], /*add=*/true);
        job->preempted_jobs.push_back(ordered[i]);
      }
    }
  }

  job->planned_res.clear();
  job->craned_id_to_task_num.clear();
  job->craned_ids.clear();
  job->craned_ids.reserve(nodes_to_sched.size());
  uint32_t remaining_tasks =
      job->ntasks - job->node_num * job->ntasks_per_node_min;
  for (size_t i = 0; i < nodes_to_sched.size(); ++i) {
    const auto* node = nodes_to_sched[i];
    uint32_t task_num =
        job->ntasks_per_node_min +
        std::min<uint32_t>(remaining_tasks,
                           node_capacity[i] - job->ntasks_per_node_min);
    ResourceView planned_res =
        job->exclusive
            ? node->res_total
            : job->req_node_res_view + job->req_task_res_view * task_num;
    job->planned_res.emplace(node->craned_id, std::move(planned_res));
    job->craned_id_to_task_num[node->craned_id] = task_num;
    job->craned_ids.emplace_back(node->craned_id);
    remaining_tasks -= task_num - job->ntasks_per_node_min;
  }
  CRANE_ASSERT(remaining_tasks == 0);
  job->start_time = now;
  if (!MaterializeResource_(job, &job->preempted_jobs)) {
    job->preempted_jobs.clear();
    return false;
  }
  return true;
}

SchedulerAlgo::PendingJobGroups::PendingJobGroups(
    const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
    bool collect_qos)
    : jobs(pending_jobs) {
  for (const auto& job : jobs) {
    partitions.insert(job->partition_id);
    if (!job->reservation.empty())
      reservations[job->reservation].push_back(job.get());
    if (collect_qos) qos_preempt_map.try_emplace(job->qos);
  }
}

void SchedulerAlgo::NodeSelect(
    const absl::Time& now,
    const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
    const PendingJobGroups& pending,
    absl::FunctionRef<std::expected<void, std::string>(const PdJobInScheduler&)>
        check_resources,
    absl::FunctionRef<void(std::vector<job_id_t>)> cancel_preempted) {
  // FIXME: Model active suspension explicitly in scheduler predictions instead
  // of treating the stored end_time as a deterministic release time.
  for (const auto& rn : running_jobs)
    rn->end_time = std::max(rn->end_time, now + absl::Seconds(1));

  {
    absl::flat_hash_map<job_id_t, RnJobInScheduler*> rn_job_id_map;
    rn_job_id_map.reserve(running_jobs.size());
    for (const auto& rn : running_jobs)
      rn_job_id_map.emplace(rn->job_id, rn.get());
    for (auto it = m_preempting_set_.begin(); it != m_preempting_set_.end();) {
      auto rn_it = rn_job_id_map.find(*it);
      if (rn_it == rn_job_id_map.end()) {
        m_preempting_set_.erase(it++);
      } else {
        rn_it->second->end_time = now + absl::Seconds(1);
        ++it;
      }
    }
  }

  // For nodes in partition, reservations and running jobs on node are
  // collected
  absl::flat_hash_map<CranedId, NodeState> node_state_map;

  absl::flat_hash_map<PartitionId, std::vector<CranedId>> part_node_ids_map;
  absl::flat_hash_map<PartitionId, std::vector<NodeState*>>
      part_node_state_ptrs_map;

  {
    auto all_partitions_meta_map =
        g_meta_container->GetAllPartitionsMetaMapConstPtr();

    for (auto& [partition_id, partition_metas] : *all_partitions_meta_map) {
      if (!pending.partitions.contains(partition_id)) {
        continue;  // no pending jobs, skip
      }
      auto part_meta_ptr = partition_metas.GetExclusivePtr();
      part_node_ids_map.emplace(
          partition_id, std::vector<CranedId>{part_meta_ptr->craned_ids.begin(),
                                              part_meta_ptr->craned_ids.end()});
    }
  }

  {
    auto craned_meta_map = g_meta_container->GetCranedMetaMapConstPtr();
    for (const auto& [partition_id, craned_ids] : part_node_ids_map) {
      for (const auto& craned_id : craned_ids) {
        auto it = node_state_map.find(craned_id);
        if (it == node_state_map.end()) {
          auto node_it = craned_meta_map->find(craned_id);
          if (node_it == craned_meta_map->end()) continue;
          auto craned_meta = node_it->second.GetExclusivePtr();
          it = node_state_map
                   .emplace(
                       craned_id,
                       NodeState(
                           craned_id, craned_meta->res_total,
                           craned_meta->alive && !craned_meta->drain,
                           craned_meta->static_meta.flags[NodeFlags::Future] &&
                               !craned_meta->future_mapped))
                   .first;
          it->second.affinity_manager =
              AffinityManager(craned_meta->cpu_numa_map, {});
        }
      }
    }
  }

  for (const auto& job : running_jobs) {
    for (const auto& [craned_id, res] : job->allocated_res.EachNodeResMap()) {
      auto it = node_state_map.find(craned_id);
      if (it == node_state_map.end()) continue;
      it->second.AddAllocatedRes(job->end_time, res);
      it->second.qos_job_map[job->qos].emplace(job.get());
    }
  }

  for (const auto& [partition_id, craned_ids] : part_node_ids_map) {
    auto& node_info_vec = part_node_state_ptrs_map[partition_id];
    node_info_vec.reserve(craned_ids.size());
    for (const auto& craned_id : craned_ids) {
      auto it = node_state_map.find(craned_id);
      if (it == node_state_map.end()) continue;
      node_info_vec.emplace_back(&it->second);
    }
  }

  for (auto& [craned_id, node_state] : node_state_map) {
    node_state.InitTimeAvailResMap(now);
    node_state.affinity_manager.ReleaseCpus(
        node_state.res_avail_v3.GetCpuSet().core_ids);
  }

  // For nodes in reservation, res_avail on node and running jobs are
  // collected
  struct ResvInfo {
    absl::Time end_time;
    uint64_t creation_order;
    bool flex{false};
    absl::flat_hash_map<CranedId, NodeState> nodes;
  };
  absl::flat_hash_map<ResvId, ResvInfo> resv_node_state_map;
  absl::flat_hash_map<std::pair<PartitionId, ResvId>, std::vector<NodeState*>>
      resv_node_state_ptrs_map;

  {
    auto reservation_meta_map = g_meta_container->GetResvMetaMapPtr();
    for (auto& [reservation_id, reservation_meta] : *reservation_meta_map) {
      auto resv_meta = reservation_meta.GetExclusivePtr();
      auto& resv_info = resv_node_state_map[reservation_id];
      resv_info.end_time = resv_meta->end_time;
      resv_info.creation_order = resv_meta->creation_order;
      resv_info.flex = resv_meta->flex;
      if (now >= resv_meta->end_time) {
        continue;
      }
      for (const auto& [craned_id, _] : resv_meta->res_total.EachNodeResMap()) {
        auto node_state_it = node_state_map.find(craned_id);
        if (node_state_it != node_state_map.end()) {
          node_state_it->second.earliest_reservation_start =
              std::min(node_state_it->second.earliest_reservation_start,
                       resv_meta->start_time);
        }
      }
      for (const auto& [craned_id, res] :
           resv_meta->res_total.EachNodeResMap()) {
        auto part_it = node_state_map.find(craned_id);
        if (part_it == node_state_map.end()) continue;
        auto& node =
            resv_info.nodes
                .emplace(craned_id,
                         NodeState(craned_id, res, part_it->second.available))
                .first->second;
        node.part_node_state = &part_it->second;
        node.flex = resv_meta->flex;
        node.resv_start_time = std::max(now, resv_meta->start_time);
        node.resv_end_time = resv_meta->end_time;
        auto& p = part_it->second.time_avail_res_map;
        auto& r = node.time_avail_res_map;
        auto end =
            p.try_emplace(node.resv_end_time,
                          std::prev(p.upper_bound(node.resv_end_time))->second)
                .first;
        auto begin =
            p.try_emplace(
                 node.resv_start_time,
                 std::prev(p.upper_bound(node.resv_start_time))->second)
                .first;
        r.insert(begin, end);
        if (node.resv_start_time > now) r.emplace(now, ResourceView{});
        r.emplace(node.resv_end_time, ResourceView{});
        p.erase(begin, end);
        p.emplace(node.resv_start_time, ResourceView{});
      }
    }
  }

  for (auto& [resv_id, resv_info] : resv_node_state_map) {
    if (now >= resv_info.end_time) continue;
    for (auto& [craned_id, node] : resv_info.nodes) {
      node.part_node_state->resv_node_states.push_back(&node);
      node.res_avail = node.GetTimeAvailResView().begin()->second;
    }
    auto jobs = pending.reservations.find(resv_id);
    if (jobs == pending.reservations.end()) continue;
    for (const auto* job : jobs->second) {
      auto [it, inserted] = resv_node_state_ptrs_map.try_emplace(
          std::make_pair(job->partition_id, resv_id));
      if (!inserted) continue;
      for (auto* part_node : part_node_state_ptrs_map[job->partition_id]) {
        auto resv_node = resv_info.nodes.find(part_node->craned_id);
        if (resv_node != resv_info.nodes.end()) {
          it->second.push_back(&resv_node->second);
        } else if (resv_info.flex) {
          it->second.push_back(part_node);
        }
      }
    }
  }

  for (auto& [craned_id, node_state] : node_state_map) {
    node_state.res_avail = node_state.time_avail_res_map.begin()->second;
    std::ranges::sort(node_state.resv_node_states, {},
                      &NodeState::resv_start_time);
  }

  // Build LocalSchedulers
  // TODO: do it in parallel
  absl::flat_hash_map<PartitionId, LocalScheduler> part_scheduler_map;
  absl::flat_hash_map<std::pair<PartitionId, ResvId>, LocalScheduler>
      resv_scheduler_map;
  for (const auto& [part_id, node_state_ptrs_vec] : part_node_state_ptrs_map) {
    part_scheduler_map[part_id].InitializeNodeSelector<MinCpuTimeRatioFirst>(
        now, node_state_ptrs_vec, node_state_map);
  }
  for (const auto& [resv_id, node_state_ptrs_vec] : resv_node_state_ptrs_map) {
    resv_scheduler_map[resv_id].InitializeNodeSelector<MinCpuTimeRatioFirst>(
        now, node_state_ptrs_vec, node_state_map);
  }

  std::vector<PdJobInScheduler*> job_ptr_vec;
  m_priority_sorter_->GetOrderedJobPtrVec(now, pending.jobs, running_jobs,
                                          g_config.ScheduledBatchSize,
                                          job_ptr_vec);

  g_license_manager->CheckLicenseCountSufficient(&job_ptr_vec);

  // Schedule pending jobs
  // TODO: do it in parallel
  for (const auto& job : job_ptr_vec) {
    if (!job->reason.empty()) continue;

    LocalScheduler* scheduler;
    if (job->reservation.empty()) {
      auto it = part_scheduler_map.find(job->partition_id);
      if (it == part_scheduler_map.end()) {
        job->reason = "Partition Not Found";
        continue;
      }
      scheduler = &part_scheduler_map[job->partition_id];
    } else {
      auto resv_it = resv_node_state_map.find(job->reservation);
      if (resv_it == resv_node_state_map.end() ||
          resv_it->second.creation_order != job->reservation_creation_order) {
        job->reason = "Reservation Not Found";
        continue;
      }
      auto it = resv_scheduler_map.find(
          std::make_pair(job->partition_id, job->reservation));
      if (it == resv_scheduler_map.end()) {
        job->reason = "Reservation Expired";
        continue;
      }
      scheduler = &it->second;
    }

    if (auto result = check_resources(*job); !result) {
      job->reason = result.error();
      continue;
    }

    bool ok = scheduler->CalculateRunningNodesAndStartTime_(
        now, job, pending.qos_preempt_map, m_preempting_set_);

    if (job->start_time == now) {
      job->reason.clear();
    } else {
      if (job->reason.empty()) {
        job->reason = scheduler->has_blocked_job ? "Priority" : "Resource";
      }
      scheduler->has_blocked_job = true;
    }

    if (ok) {
      // FIXME: Keep this consistent with deadline-aware placement once the
      // scheduler uses effective job end time.
      job->end_time = job->start_time + job->time_limit;
      if constexpr (kAlgoTraceOutput) {
        CRANE_TRACE("\t job #{} ExpectedStartTime=now+{}s, EndTime=now+{}s",
                    job->job_id, absl::ToInt64Seconds(job->start_time - now),
                    absl::ToInt64Seconds(job->end_time - now));
      }

      if (job->reservation.empty() ||
          job->start_time < resv_node_state_map.at(job->reservation).end_time) {
        std::vector<job_id_t> preempted_rn_jobs;
        for (const auto& preempted : job->preempted_jobs) {
          scheduler->UpdateNodeSelectorWithPreemptedJob(now, preempted);
          if (std::holds_alternative<PdJobInScheduler*>(preempted)) {
            std::get<PdJobInScheduler*>(preempted)->reason = "Preempted";
            continue;
          }
          auto* rn = std::get<RnJobInScheduler*>(preempted);
          if (!m_preempting_set_.insert(rn->job_id).second) continue;
          CRANE_INFO("Preempting running job #{} for job #{}", rn->job_id,
                     job->job_id);
          preempted_rn_jobs.push_back(rn->job_id);
        }
        // TODO(preempt): dispatch to REQUEUE / SUSPEND queue when supported.
        if (!preempted_rn_jobs.empty())
          cancel_preempted(std::move(preempted_rn_jobs));

        scheduler->UpdateNodeSelectorWithScheduledJob(now, job);
      }
    }
  }
}

JobScheduler::FinalTransferResult JobScheduler::ArchiveFinalSteps_(
    std::unordered_set<StepInCtld*> const& steps) {
  FinalTransferResult result;
  if (steps.empty()) return result;

  const size_t db_chunk_size =
      std::max<uint32_t>(1, g_config.CtldConf.StatusChangeDbCommitChunkSize);
  std::vector<StepInCtld*> step_vec(steps.begin(), steps.end());
  auto persist_begin = std::chrono::steady_clock::now();
  for (size_t begin = 0; begin < step_vec.size(); begin += db_chunk_size) {
    size_t end = std::min(begin + db_chunk_size, step_vec.size());
    txn_id_t txn_id;
    if (!g_embedded_db_client->BeginStepVarDbTransaction(&txn_id)) {
      result.ok = false;
      result.failed_stage = "step_final_txn_begin_failed";
      CRANE_ERROR("Failed to begin final step runtime transaction.");
      break;
    }
    bool chunk_ok = true;
    for (size_t i = begin; i < end; ++i) {
      StepInCtld* step = step_vec[i];
      if (!g_embedded_db_client->UpdateRuntimeAttrOfStep(
              txn_id, step->StepDbId(), step->RuntimeAttr())) {
        chunk_ok = false;
        CRANE_ERROR("Failed to call UpdateRuntimeAttrOfStep() for step #{}.{}",
                    step->job_id, step->StepId());
      }
    }
    auto commit_ok = g_embedded_db_client->CommitStepVarDbTransaction(txn_id);
    if (!chunk_ok) {
      result.ok = false;
      result.failed_stage = "step_final_runtime_update_failed";
      break;
    }
    if (!commit_ok) {
      result.ok = false;
      result.failed_stage = "step_final_txn_commit_failed";
      CRANE_ERROR("Failed to commit final step runtime transaction.");
      break;
    }
  }
  result.persist_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - persist_begin)
                          .count();
  if (!result.ok) return result;

  auto mongo_begin = std::chrono::steady_clock::now();
  if (!g_db_client->InsertSteps(steps)) {
    result.ok = false;
    result.failed_stage = "step_final_mongo_insert_failed";
    CRANE_ERROR("Failed to call g_db_client->InsertSteps() ");
    result.mongo_insert_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - mongo_begin)
            .count();
    return result;
  }
  result.mongo_insert_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - mongo_begin)
          .count();
  result.mongo_inserted = true;
  return result;
}

void JobScheduler::PurgeFinalSteps_(const std::vector<step_db_id_t>& db_ids,
                                    FinalTransferResult* result) {
  if (db_ids.empty()) return;
  auto purge_begin = std::chrono::steady_clock::now();
  if (!g_embedded_db_client->PurgeEndedSteps(db_ids)) {
    result->ok = false;
    result->failed_stage = "step_final_embedded_purge_failed";
    CRANE_ERROR(
        "Failed to call g_embedded_db_client->PurgeEndedSteps() "
        "for final jobs");
  }
  result->purge_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::steady_clock::now() - purge_begin)
                         .count();
}

JobScheduler::FinalTransferResult JobScheduler::ProcessFinalJobs_(
    const std::unordered_set<JobInCtld*>& jobs,
    const std::unordered_set<job_id_t>& retain_in_embedded_db_job_ids) {
  FinalTransferResult result =
      PersistAndTransferJobsToMongodb_(jobs, retain_in_embedded_db_job_ids);
  result.plugin_hook_enqueue_ms = CallPluginHookForFinalJobs_(jobs);
  return result;
}

void JobScheduler::SpliceFinalArrayParentsFromPendingMapNoLock_(
    std::vector<ArrayManager::FinalizedArrayParent>& parents) {
  m_pending_job_map_mtx_.AssertHeld();
  for (auto& bundle : parents) {
    auto it = m_pending_job_map_.find(bundle.array_job_id);
    if (it == m_pending_job_map_.end()) {
      CRANE_ERROR(
          "Finalized array parent #{} is missing from pending map during "
          "splice.",
          bundle.array_job_id);
      continue;
    }
    if (m_job_deadline_timer_del_async_handle_) {
      m_job_deadline_timer_del_queue_.enqueue(bundle.array_job_id);
      m_job_deadline_timer_del_async_handle_->send();
    }
    bundle.parent_job = std::move(it->second);
    m_pending_job_map_.erase(it);
  }
  m_pending_map_cached_size_.store(m_pending_job_map_.size(),
                                   std::memory_order::release);
}

void JobScheduler::CallPluginHookForStartedJobs_(
    std::vector<crane::grpc::JobInfo> jobs) {
  if (!g_config.Plugin.Enabled || g_plugin_client == nullptr || jobs.empty())
    return;
  g_plugin_client->StartHookAsync(std::move(jobs));
}

int64_t JobScheduler::CallPluginHookForFinalJobs_(
    std::unordered_set<JobInCtld*> const& jobs) {
  auto begin = std::chrono::steady_clock::now();
  if (!g_config.Plugin.Enabled || g_plugin_client == nullptr || jobs.empty())
    return 0;

  std::vector<crane::grpc::JobInfo> jobs_post_comp;
  jobs_post_comp.reserve(jobs.size());
  for (JobInCtld* job : jobs) {
    crane::grpc::JobInfo t;
    job->SetFieldsOfJobInfo(&t);
    jobs_post_comp.emplace_back(std::move(t));
  }
  g_plugin_client->EndHookAsync(std::move(jobs_post_comp));
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now() - begin)
      .count();
}

JobScheduler::FinalTransferResult
JobScheduler::PersistAndTransferJobsToMongodb_(
    std::unordered_set<JobInCtld*> const& jobs,
    const std::unordered_set<job_id_t>& retain_in_embedded_db_job_ids) {
  FinalTransferResult result;
  if (jobs.empty()) return result;

  const size_t db_chunk_size =
      std::max<uint32_t>(1, g_config.CtldConf.StatusChangeDbCommitChunkSize);
  std::vector<JobInCtld*> job_vec(jobs.begin(), jobs.end());
  auto persist_begin = std::chrono::steady_clock::now();
  for (size_t begin = 0; begin < job_vec.size(); begin += db_chunk_size) {
    size_t end = std::min(begin + db_chunk_size, job_vec.size());
    txn_id_t txn_id;
    if (!g_embedded_db_client->BeginVariableDbTransaction(&txn_id)) {
      result.ok = false;
      result.failed_stage = "job_final_txn_begin_failed";
      CRANE_ERROR("Failed to begin final job runtime transaction.");
      break;
    }
    bool chunk_ok = true;
    for (size_t i = begin; i < end; ++i) {
      JobInCtld* job = job_vec[i];
      if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(txn_id, job->JobDbId(),
                                                        job->RuntimeAttr())) {
        chunk_ok = false;
        CRANE_ERROR("Failed to call UpdateRuntimeAttrOfJob() for job #{}",
                    job->JobId());
      }
    }
    auto commit_ok = g_embedded_db_client->CommitVariableDbTransaction(txn_id);
    if (!chunk_ok) {
      result.ok = false;
      result.failed_stage = "job_final_runtime_update_failed";
      break;
    }
    if (!commit_ok) {
      result.ok = false;
      result.failed_stage = "job_final_txn_commit_failed";
      CRANE_ERROR("Failed to commit final job runtime transaction.");
      break;
    }
  }
  result.persist_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - persist_begin)
                          .count();
  if (!result.ok) return result;

  for (JobInCtld* job : job_vec) {
    if (job->IsArrayChild() && job->Status() == crane::grpc::Failed &&
        job->StartTimeInUnixSecond() == 0 &&
        job->EndTime() > absl::UnixEpoch()) {
      job->SetStartTime(job->EndTime());
    }
  }

  auto mongo_insert_begin = std::chrono::steady_clock::now();
  if (!g_db_client->InsertJobs(jobs)) {
    result.ok = false;
    result.failed_stage = "job_final_mongo_insert_failed";
    CRANE_ERROR("Failed to call g_db_client->InsertJobs() ");
    result.mongo_insert_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - mongo_insert_begin)
            .count();
    return result;
  }
  result.mongo_insert_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - mongo_insert_begin)
          .count();
  result.mongo_inserted = true;

  std::unordered_map<job_id_t, job_db_id_t> db_ids;
  for (JobInCtld* job : jobs) {
    if (retain_in_embedded_db_job_ids.contains(job->JobId())) continue;
    db_ids[job->JobId()] = job->JobDbId();
  }

  if (!db_ids.empty()) {
    auto purge_begin = std::chrono::steady_clock::now();
    if (!g_embedded_db_client->PurgeEndedJobs(db_ids)) {
      result.ok = false;
      result.failed_stage = "job_final_embedded_purge_failed";
      CRANE_ERROR(
          "Failed to call g_embedded_db_client->PurgeEndedJobs() "
          "for final jobs");
    }
    result.purge_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - purge_begin)
                          .count();
  }

  return result;
}

std::vector<ArrayManager::FinalizedArrayParent>
JobScheduler::ResetAndRequeueJobs_(
    std::vector<std::unique_ptr<JobInCtld>>& jobs) {
  if (jobs.empty()) return {};

  std::vector<std::unique_ptr<JobInCtld>> requeued;
  std::unordered_map<job_id_t, job_db_id_t> drop_ids;
  std::unordered_set<JobInCtld*> dropped_children;
  std::unordered_set<JobInCtld*> dropped_jobs;
  std::vector<ArrayManager::FinalizedArrayParent> final_parents;

  for (auto& job : jobs) {
    job_id_t job_id = job->JobId();
    job_db_id_t job_db_id = job->JobDbId();

    bool ok = true;
    if (job->IsArrayChild() && job->ArrayJobId().has_value()) {
      LockGuard pending_guard(&m_pending_job_map_mtx_);
      // Never let ResetForRequeue overwrite the child's fallback start evidence
      // (start_time + array_child_started=true) while the array parent's start
      // checkpoint is still unpersisted.
      if (!m_array_manager_->EnsureParentStartPersisted(
              job->ArrayJobId().value()) &&
          job->IsArrayChildStarted()) {
        ok = false;
      }
    }
    if (ok) ok = g_embedded_db_client->ResetJobStepIdCounter(job_id);
    if (ok) {
      absl::MutexLock op_guard(job->ControlOpMutex().get());
      std::lock_guard persistence_guard(m_step_runtime_mtx_);
      const auto terminal_attr = job->RuntimeAttr();
      job->ResetForRequeue();
      if (job->RequeueCount() >= g_config.CtldConf.MaxRequeueCount) {
        job->SetHeld(true);
      }
      ok = g_embedded_db_client->UpdateRuntimeAttrOfJob(0, job_db_id,
                                                        job->RuntimeAttr());
      // No new attempt was admitted. Restore the terminal record before
      // notifying dependents, firing hooks, or aggregating an array child's
      // result.
      if (!ok) job->SetFieldsByRuntimeAttrOfJob(terminal_attr);
    }
    if (ok) {
      if (job->RequeueCount() >= g_config.CtldConf.MaxRequeueCount) {
        CRANE_INFO("[Job #{}] Requeued (count: {}), held (limit reached).",
                   job_id, job->RequeueCount());
      } else {
        CRANE_INFO("[Job #{}] Requeued (count: {}).", job_id,
                   job->RequeueCount());
      }
      requeued.emplace_back(std::move(job));
    } else {
      CRANE_ERROR("[Job #{}] Requeue DB ops failed, dropping.", job_id);
      job->TriggerTerminalDependencyEvents(job->EndTime());
      if (job->IsArrayChild()) dropped_children.insert(job.get());
      dropped_jobs.insert(job.get());
      drop_ids[job_id] = job_db_id;
    }
  }

  if (!dropped_jobs.empty()) {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    for (auto* dropped : dropped_jobs) {
      if (auto rq_it = m_requeuing_jobs_.find(dropped->JobId());
          rq_it != m_requeuing_jobs_.end()) {
        if (rq_it->second.committed_extra_attr.has_value()) {
          dropped->extra_attr = *rq_it->second.committed_extra_attr;
          dropped->MutableJobToCtld()->set_extra_attr(
              *rq_it->second.committed_extra_attr);
        }
        m_requeuing_jobs_.erase(rq_it);
      }
    }
    for (auto* child : dropped_children) {
      // Check and retry parent start persistence BEFORE OnChildTerminal can
      // finalize and erase the parent metadata for the last child.
      if (child->ArrayJobId().has_value() &&
          !m_array_manager_->EnsureParentStartPersisted(
              child->ArrayJobId().value()) &&
          child->IsArrayChildStarted()) {
        drop_ids.erase(child->JobId());
        if (child->RequeueRequested()) {
          // This child was already dropped (dependents notified and parent
          // aggregated); clear requeue_requested in EmbeddedDB while keeping
          // start_time and array_child_started intact so restart replays it as
          // a terminal record instead of re-attempting requeue.
          child->SetRequeueRequested(false);
          if (!g_embedded_db_client->UpdateRuntimeAttrOfJob(
                  0, child->JobDbId(), child->RuntimeAttr())) {
            CRANE_ERROR(
                "[Job #{}] Failed to clear requeue_requested on retained "
                "dropped array child.",
                child->JobId());
          }
        }
      }
      auto parents = m_array_manager_->OnChildTerminal(child, dropped_children);
      final_parents.insert(final_parents.end(),
                           std::make_move_iterator(parents.begin()),
                           std::make_move_iterator(parents.end()));
    }
    SpliceFinalArrayParentsFromPendingMapNoLock_(final_parents);
  }

  if (!drop_ids.empty()) g_embedded_db_client->PurgeEndedJobs(drop_ids);
  if (!dropped_jobs.empty()) CallPluginHookForFinalJobs_(dropped_jobs);

  std::vector<DeadlineTimerQueueElem> deadline_timer_vec;
  if (!requeued.empty()) {
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    for (auto& job : requeued) {
      if (auto rq_it = m_requeuing_jobs_.find(job->JobId());
          rq_it != m_requeuing_jobs_.end()) {
        if (rq_it->second.committed_extra_attr.has_value()) {
          job->extra_attr = *rq_it->second.committed_extra_attr;
          job->MutableJobToCtld()->set_extra_attr(
              *rq_it->second.committed_extra_attr);
        }
        m_requeuing_jobs_.erase(rq_it);
      }
      if (!job->reservation.empty()) {
        bool reservation_deleted;
        {
          auto resv = g_meta_container->GetResvMetaPtr(job->reservation);
          reservation_deleted =
              !resv || resv->creation_order != job->ReservationCreationOrder();
        }
        if (reservation_deleted) {
          job->HoldForDeletedReservation();
          if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
                  0, job->JobDbId(), job->RuntimeAttr())) {
            CRANE_ERROR(
                "Failed to persist reservation deletion hold for requeued job "
                "#{}",
                job->JobId());
          }
        }
      }
      if (job->deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec))
        deadline_timer_vec.emplace_back(
            job->JobId(), absl::ToUnixSeconds(job->deadline_time));
      m_pending_job_map_.emplace(job->JobId(), std::move(job));
    }
    if (!deadline_timer_vec.empty()) {
      m_job_deadline_timer_create_queue_.enqueue_bulk(
          deadline_timer_vec.data(), deadline_timer_vec.size());
    }
  }
  if (!deadline_timer_vec.empty()) {
    m_job_deadline_timer_create_async_handle_->send();
  }
  return final_parents;
}

CraneExpected<void> JobScheduler::HandleUnsetOptionalInJobToCtld(
    JobInCtld* job) {
  if (job->JobToCtld().has_io_meta()) {
    auto* io_meta = job->MutableJobToCtld()->mutable_io_meta();
    if (!io_meta->has_open_mode_append())
      io_meta->set_open_mode_append(g_config.JobFileOpenModeAppend);
  }

  return {};
}

CraneExpectedRich<void> JobScheduler::AcquireJobAttributes(JobInCtld* job,
                                                           bool is_recovery) {
  job->node_num_max = std::max(job->node_num_min, job->node_num_max);
  job->node_num =
      job->node_num_min == job->node_num_max ? job->node_num_min : 0;
  job->MutableJobToCtld()->set_node_num_min(job->node_num_min);
  job->MutableJobToCtld()->set_node_num_max(job->node_num_max);

  auto gres_result = ValidateGresRequest_(job->req_node_res_view.GetGresMap(),
                                          job->node_num_max, is_recovery);
  if (!gres_result) return gres_result;
  if (!is_recovery && job->JobToCtld().has_gres_per_node())
    CanonicalizeGresRequest_(job->MutableJobToCtld()->mutable_gres_per_node());

  auto part_it = g_config.Partitions.find(job->partition_id);
  if (part_it == g_config.Partitions.end()) {
    CRANE_ERROR("Failed to call AcquireJobAttributes: no such partition {}",
                job->partition_id);
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_PARTITION,
        "Invalid --partition value '{}': partition does not exist",
        job->partition_id));
  }

  job->partition_priority = part_it->second.priority;

  const auto& part_meta = part_it->second;
  const auto default_mem_per_cpu = part_meta.default_mem_per_cpu;
  CRANE_TRACE(
      "Job {} node res:{}, job res:{}, part default_mem_per_cpu:{}, "
      "default_mem_per_node:{}, max_mem_per_cpu:{}, max_mem_per_node:{}",
      job->JobId(), util::ReadableResourceView(job->req_node_res_view),
      util::ReadableResourceView(job->req_task_res_view), default_mem_per_cpu,
      part_meta.default_mem_per_node, part_meta.max_mem_per_cpu,
      part_meta.max_mem_per_node);

  bool user_set_mem_per_cpu = job->JobToCtld().has_mem_per_cpu();
  bool user_set_mem_per_node = job->JobToCtld().has_mem_per_node();

  if (user_set_mem_per_cpu && user_set_mem_per_node) {
    CRANE_ERROR(
        "Job {} has both mem_per_cpu and mem_per_node set by user, which is "
        "not allowed.",
        job->JobId());
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_RESOURCE,
                      "--mem and --mem-per-cpu cannot be specified together"));
  }

  CRANE_ASSERT(job->req_node_res_view.GetCpuCount() == cpu_t{0});

  if (!user_set_mem_per_cpu && !user_set_mem_per_node) {
    if (part_meta.default_mem_per_node != 0) {
      job->req_node_res_view.SetMemoryBytes(part_meta.default_mem_per_node);
      job->req_node_res_view.SetMemorySwBytes(part_meta.default_mem_per_node);
      user_set_mem_per_node = true;
      CRANE_TRACE("default_mem_per_node for job #{} is set to {}", job->JobId(),
                  part_meta.default_mem_per_node);
    } else if (default_mem_per_cpu != 0) {
      auto job_mem_per_cpu = default_mem_per_cpu;
      job->req_task_res_view.SetMemoryBytes(
          static_cast<double>(job->req_task_res_view.GetCpuCount()) *
          job_mem_per_cpu);
      job->req_task_res_view.SetMemorySwBytes(
          static_cast<double>(job->req_task_res_view.GetCpuCount()) *
          job_mem_per_cpu);
      user_set_mem_per_cpu = true;
      CRANE_TRACE("default_mem_per_cpu for job #{} is set to {}", job->JobId(),
                  job_mem_per_cpu);
    } else {
      CRANE_ERROR(
          "Neither mem_per_cpu nor mem_per_node is set for job #{} and "
          "partition {}, and no default is provided by partition meta.",
          job->JobId(), job->partition_id);
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_RESOURCE,
          "Neither --mem nor --mem-per-cpu was specified, and partition '{}' "
          "has no default memory configured",
          job->partition_id));
    }
  }

  if (user_set_mem_per_cpu) {
    const auto& request = job->JobToCtld();
    job->SetMemoryPerCpu(request.has_mem_per_cpu()
                             ? request.mem_per_cpu()
                             : part_meta.default_mem_per_cpu,
                         part_meta.max_mem_per_cpu);
  } else if (part_meta.max_mem_per_cpu != 0) {
    // mem_per_node / (ntasks_per_node * cpus_per_task) <= max_mem_per_cpu
    // ntasks_per_node >= ceil(mem_per_node / (max_mem_per_cpu *
    // cpus_per_task))
    double cpus_per_task = job->req_task_res_view.CpuCountDouble();
    if (cpus_per_task > 0) {
      auto required_min = static_cast<uint32_t>(std::ceil(
          static_cast<double>(job->req_node_res_view.GetMemoryBytes()) /
          (part_meta.max_mem_per_cpu * cpus_per_task)));
      job->ntasks_per_node_min =
          std::max(job->ntasks_per_node_min, required_min);
    }
  }

  if (part_meta.max_mem_per_node != 0) {
    if (user_set_mem_per_node) {
      if (job->req_node_res_view.GetMemoryBytes() >
          part_meta.max_mem_per_node) {
        job->req_node_res_view.SetMemoryBytes(part_meta.max_mem_per_node);
        job->req_node_res_view.SetMemorySwBytes(part_meta.max_mem_per_node);
      }
    } else {
      // ntasks_per_node * task_memory <= max_mem_per_node
      // ntasks_per_node_max <= floor(max_mem_per_node / task_memory)
      auto job_mem = job->req_task_res_view.GetMemoryBytes();
      if (job_mem > 0) {
        auto required_max = static_cast<uint32_t>(
            static_cast<double>(part_meta.max_mem_per_node) / job_mem);
        if (job->ntasks_per_node_max == 0 ||
            job->ntasks_per_node_max > required_max) {
          job->ntasks_per_node_max = required_max;
        }
      }
    }
  }

  if (job->node_num != 0) {
    // Finalize ntasks_per_node bounds from job distribution constraint.
    // One pass suffices: the second iteration is provably idempotent
    // because N >= K*m holds for any valid job (ntasks >= node_num).
    uint32_t dist_max = job->ntasks - job->node_num + 1;
    if (job->ntasks_per_node_max == 0)
      job->ntasks_per_node_max = dist_max;
    else
      job->ntasks_per_node_max = std::min(job->ntasks_per_node_max, dist_max);

    job->ntasks_per_node_min =
        std::max(job->ntasks_per_node_min,
                 job->ntasks - (job->node_num - 1) * job->ntasks_per_node_max);

    job->ntasks_per_node_max =
        std::min(job->ntasks_per_node_max,
                 job->ntasks - (job->node_num - 1) * job->ntasks_per_node_min);
    if (job->ntasks_per_node_min > job->ntasks_per_node_max) {
      CRANE_ERROR(
          "Job #{}: ntasks_per_node_min ({}) > ntasks_per_node_max ({}), "
          "infeasible constraints.",
          job->JobId(), job->ntasks_per_node_min, job->ntasks_per_node_max);
      if (job->JobToCtld().has_mem_per_node()) {
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "--mem={} cannot be satisfied with --ntasks-per-node={} and "
            "--cpus-per-task={} under partition '{}' memory limits; reduce "
            "--mem or increase the task or CPU count",
            util::ReadableMemory(job->JobToCtld().mem_per_node()),
            job->JobToCtld().ntasks_per_node(),
            job->req_task_res_view.CpuCountDouble(), job->partition_id));
      }
      if (job->JobToCtld().has_mem_per_cpu()) {
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "--mem-per-cpu={} cannot be satisfied with --ntasks-per-node={} "
            "and "
            "--cpus-per-task={} under partition '{}' memory limits; reduce "
            "--mem-per-cpu or adjust the task or CPU count",
            util::ReadableMemory(job->JobToCtld().mem_per_cpu()),
            job->JobToCtld().ntasks_per_node(),
            job->req_task_res_view.CpuCountDouble(), job->partition_id));
      }
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "--ntasks-per-node={} and --cpus-per-task={} cannot satisfy the "
          "default memory limits of partition '{}'; adjust the task or CPU "
          "count",
          job->JobToCtld().ntasks_per_node(),
          job->req_task_res_view.CpuCountDouble(), job->partition_id));
    }

    CRANE_TRACE(
        "Job #{} after mem adjust: node res:{}, job res:{}, "
        "ntasks_per_node_min:{}, ntasks_per_node_max:{}",
        job->JobId(), util::ReadableResourceView(job->req_node_res_view),
        util::ReadableResourceView(job->req_task_res_view),
        job->ntasks_per_node_min, job->ntasks_per_node_max);

    job->UpdateReqTotalResView(is_recovery);
    CRANE_TRACE("Job #{} total res:{}", job->JobId(),
                util::ReadableResourceView(job->req_total_res_view));
  }

  auto check_qos_result =
      g_account_manager->CheckQosLimitOnJob(job->Username(), job->account, job);
  if (!check_qos_result) {
    if (check_qos_result.error() ==
        CraneErrCode::ERR_HAS_ALLOWED_QOS_IN_PARTITION)
      return std::unexpected(FormatRichErr(
          check_qos_result.error(),
          "QoS '{}' is unavailable for account '{}' in partition '{}'",
          job->qos, job->account, job->partition_id));
    CRANE_ERROR("Failed to call CheckQosLimitOnJob: {}",
                CraneErrStr(check_qos_result.error()));
    return std::unexpected(FormatRichErr(
        check_qos_result.error(), "{}", CraneErrStr(check_qos_result.error())));
  }

  if (!job->JobToCtld().nodelist().empty()) {
    std::list<std::string> nodes;
    bool ok = util::ParseHostList(job->JobToCtld().nodelist(), &nodes);
    if (!ok)
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_NODE_LIST,
                                           "Invalid --nodelist value '{}'",
                                           job->JobToCtld().nodelist()));

    job->included_nodes = nodes | std::ranges::to<std::unordered_set>();
  }

  if (!job->JobToCtld().excludes().empty()) {
    std::list<std::string> nodes;
    bool ok = util::ParseHostList(job->JobToCtld().excludes(), &nodes);
    if (!ok)
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_EX_NODE_LIST,
          "Invalid --exclude value '{}'", job->JobToCtld().excludes()));

    job->excluded_nodes = nodes | std::ranges::to<std::unordered_set>();
  }
  // Persisted IDs were canonicalized on submission. Resolving them again on
  // recovery may turn a deleted NodeName into the node now using it as its
  // NodeHostname.
  if (!is_recovery) {
    CanonicalizeCranedIdSet(&job->included_nodes);
    CanonicalizeCranedIdSet(&job->excluded_nodes);
  }
  job->MutableJobToCtld()->set_nodelist(
      util::HostNameListToStr(job->included_nodes));
  job->MutableJobToCtld()->set_excludes(
      util::HostNameListToStr(job->excluded_nodes));

  // Recovery validates the allocation instead of historical candidates.
  // Pending jobs check the remaining candidates in CheckJobValidity.
  const auto required_nodes =
      is_recovery ? job->CranedIds() | std::ranges::to<std::unordered_set>()
                  : job->included_nodes;
  auto invalid_nodes = FindUnknownNodes_(required_nodes);
  if (!invalid_nodes.empty()) {
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_NODE_LIST, "{}: unknown nodes '{}'",
        is_recovery ? "Invalid recovered job allocation"
                    : "Invalid --nodelist value",
        absl::StrJoin(invalid_nodes, ", ")));
  }

  invalid_nodes = FindNodesNotInPartition_(required_nodes, job->partition_id);
  if (!invalid_nodes.empty()) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_REQUESTED_NODES_NOT_IN_PARTITION,
                      "{} nodes '{}' are not in partition '{}'",
                      is_recovery ? "Allocated" : "Requested",
                      absl::StrJoin(invalid_nodes, ", "), job->partition_id));
  }

  // Exclusions retain their meaning if a node is deleted or leaves the
  // partition. Only new submissions need to check these names for mistakes.
  if (!is_recovery) {
    invalid_nodes = FindUnknownNodes_(job->excluded_nodes);
    if (!invalid_nodes.empty()) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_EX_NODE_LIST,
                        "Invalid --exclude value: unknown nodes '{}'",
                        absl::StrJoin(invalid_nodes, ", ")));
    }

    invalid_nodes =
        FindNodesNotInPartition_(job->excluded_nodes, job->partition_id);
    if (!invalid_nodes.empty()) {
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_EX_NODE_LIST,
          "Invalid --exclude value: nodes '{}' are not in partition '{}'",
          absl::StrJoin(invalid_nodes, ", "), job->partition_id));
    }
  }

  if (!job->JobToCtld().licenses_count().empty()) {
    auto check_licenses_result = g_license_manager->CheckLicensesLegal(
        job->JobToCtld().licenses_count(), job->JobToCtld().is_licenses_or());
    if (!check_licenses_result) {
      CRANE_ERROR("Failed to call CheckLicensesLegal: {}",
                  check_licenses_result.error());
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_LICENSE_LEGAL_FAILED,
          "Invalid --licenses value: {}", check_licenses_result.error()));
    }
  }

  if (g_config.WckeyValid) {
    if (job->MutableJobToCtld()->has_wckey() &&
        !job->MutableJobToCtld()->wckey().empty()) {
      std::string wckey = job->MutableJobToCtld()->wckey();
      auto wckey_scoped_ptr =
          g_account_manager->GetExistedWckeyInfo(wckey, job->Username());
      if (!wckey_scoped_ptr) {
        CRANE_DEBUG("Job wckey '{}' not found in the wckey database, rejected.",
                    wckey);
        return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_WCKEY,
                                             "Invalid --wckey value '{}'",
                                             wckey));
      }

      job->wckey = wckey;
      // Note: Ignore error from GetExistedDefaultWckeyName since the user's
      // wckey was already validated; the default check is only for marking
    } else {
      // No wckey provided; use the default
      auto result =
          g_account_manager->GetExistedDefaultWckeyName(job->Username());
      job->using_default_wckey = true;
      if (result) job->wckey = result.value();
    }
  } else {
    job->wckey.clear();
  }

  return {};
}

CraneExpectedRich<void> JobScheduler::CheckJobValidity(JobInCtld* job,
                                                       bool recovering) {
  if (auto valid = PreJobSubmitCheck(job, recovering); !valid) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, "{}", valid.error()));
  }

  if (!CheckIfTimeLimitIsValid(job->time_limit))
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_TIME_TIMIT_BEYOND,
        "Invalid --time value: the requested time limit exceeds the allowed "
        "range"));

  const auto& job_to_ctld = job->JobToCtld();
  if (job_to_ctld.has_cpu_binding()) {
    const auto& binding = job_to_ctld.cpu_binding();
    if (binding.mode() != crane::grpc::CpuBinding::NONE &&
        binding.mode() != crane::grpc::CpuBinding::THREADS) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                        "--cpu-bind accepts none or threads"));
    }
  }
  if (job_to_ctld.has_array_spec()) {
    if (job_to_ctld.type() != crane::grpc::JobType::Batch) {
      CRANE_DEBUG("Job #{} uses array_spec on non-batch job type {}.",
                  job->JobId(), static_cast<int>(job_to_ctld.type()));
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                        "--array is only valid for batch jobs"));
    }

    const auto& array_spec = job_to_ctld.array_spec();
    if (array_spec.end() < array_spec.start()) {
      CRANE_DEBUG("Job #{} has invalid array range [{}-{}].", job->JobId(),
                  array_spec.start(), array_spec.end());
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Invalid --array value: range end {} is smaller than start {}",
          array_spec.end(), array_spec.start()));
    }
    if (array_spec.has_stride() && array_spec.stride() == 0) {
      CRANE_DEBUG("Job #{} has invalid array stride 0.", job->JobId());
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Invalid --array value: stride must be greater than 0"));
    }
    uint64_t stride = array_spec.has_stride() ? array_spec.stride() : 1;
    uint64_t start = array_spec.start();
    uint64_t end = array_spec.end();
    uint64_t task_count = (end - start) / stride + 1;
    if (task_count == 0 || task_count > kMaxArrayTaskCount) {
      CRANE_DEBUG("Job #{} has invalid array task count {}.", job->JobId(),
                  task_count);
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Invalid --array value: task count {} exceeds the limit of {}",
          task_count, kMaxArrayTaskCount));
    }
    if (array_spec.has_max_concurrent() && array_spec.max_concurrent() == 0) {
      CRANE_DEBUG("Job #{} has invalid array max_concurrent 0.", job->JobId());
      return std::unexpected(FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "Invalid --array value: maximum concurrent task count must be "
          "greater than 0"));
    }
  }

  // Check res req valid
  if (job->node_num == 0 ? (job->req_node_res_view.GetMemoryBytes() == 0 &&
                            job->req_task_res_view.GetMemoryBytes() == 0)
                         : job->req_total_res_view.GetMemoryBytes() == 0) {
    CRANE_DEBUG("Job #{} has zero memory request.", job->JobId());
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_PARAM,
        "Invalid --mem/--mem-per-cpu value: requested memory must be greater "
        "than 0"));
  }
  if (job->req_task_res_view.CpuCountDouble() == 0) {
    CRANE_DEBUG("Job #{} has zero cpu request.", job->JobId());
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                      "Invalid --cpus-per-task value: requested CPUs must be "
                      "greater than 0"));
  }

  if (job->deadline_time <= job->SubmitTime())
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_INVALID_DEADLINE,
        "Invalid --deadline value: deadline must be later than submission "
        "time"));

  // Check whether the selected partition is able to run this job.
  {
    // Preserve lock ordering.
    auto metas_ptr = g_meta_container->GetPartitionMetasPtr(job->partition_id);

    // Since we do not access the elements in partition_metas_m
    const uint32_t requested_node_num = job->node_num;
    const auto no_feasible_node_err = job->node_num == 0
                                          ? CraneErrCode::ERR_NO_RESOURCE
                                          : CraneErrCode::ERR_NO_ENOUGH_NODE;

    auto has_partition_resources = [&] {
      if (job->req_total_res_view <=
          metas_ptr->partition_global_meta.res_total_inc_dead)
        return true;

      CRANE_TRACE(
          "Resource not enough for job #{}. "
          "Partition total: cpu {}, mem: {}, mem+sw: {}, gres: {}",
          job->JobId(),
          metas_ptr->partition_global_meta.res_total_inc_dead.GetCpuCount(),
          util::ReadableMemory(metas_ptr->partition_global_meta
                                   .res_total_inc_dead.GetMemoryBytes()),
          util::ReadableMemory(metas_ptr->partition_global_meta
                                   .res_total_inc_dead.GetMemorySwBytes()),
          util::ReadableGresMap(
              metas_ptr->partition_global_meta.res_total.GetGresMap()));
      return false;
    };

    if (requested_node_num != 0) {
      if (!has_partition_resources())
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_NO_RESOURCE, "{}",
                          CraneErrStr(CraneErrCode::ERR_NO_RESOURCE)));

      if (requested_node_num > metas_ptr->craned_ids.size()) {
        CRANE_TRACE(
            "Nodes not enough for job #{}. "
            "Partition total Nodes: {}",
            job->JobId(), metas_ptr->craned_ids.size());
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_INVALID_NODE_NUM,
            "Invalid --nodes value {}: partition '{}' contains only {} nodes",
            requested_node_num, job->partition_id,
            metas_ptr->craned_ids.size()));
      }
    }

    {
      CranedMetaContainer::ResvMetaPtr resv_meta;
      if (!job->reservation.empty()) {
        resv_meta = g_meta_container->GetResvMetaPtr(job->reservation);
        if (resv_meta && recovering &&
            resv_meta->creation_order != job->ReservationCreationOrder()) {
          auto resv_meta_to_release = std::move(resv_meta);
        }
        if (!resv_meta && !recovering) {
          CRANE_TRACE("Reservation {} not found for job #{}", job->reservation,
                      job->JobId());
          return std::unexpected(FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "Invalid --reservation value '{}': reservation does not exist",
              job->reservation));
        }
      }
      if (resv_meta) {
        if (!recovering && absl::Now() >= resv_meta->end_time)
          return std::unexpected(FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "Invalid --reservation value '{}': reservation has expired",
              job->reservation));

        if (resv_meta->part_id != "" &&
            resv_meta->part_id != job->partition_id) {
          CRANE_TRACE("Partition {} not allowed for reservation {} for job #{}",
                      job->partition_id, job->reservation, job->JobId());
          return std::unexpected(FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "--partition value '{}' does not match reservation '{}'; use "
              "partition '{}' or choose another reservation",
              job->partition_id, job->reservation, resv_meta->part_id));
        }

        // ACL updates do not revoke access for already admitted jobs.
        // if passed, either not in the black list (true, true)
        // or in the white list (false, false)
        if (!recovering && (resv_meta->accounts_black_list ^
                            !resv_meta->accounts.contains(job->account))) {
          CRANE_TRACE("Account {} not allowed for reservation {} for job #{}",
                      job->account, job->reservation, job->JobId());
          return std::unexpected(FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "--account value '{}' is not allowed by reservation '{}'; use an "
              "allowed account or choose another reservation",
              job->account, job->reservation));
        }
        if (!recovering && (resv_meta->users_black_list ^
                            !resv_meta->users.contains(job->Username()))) {
          CRANE_TRACE("User {} not allowed for reservation {} for job #{}",
                      job->Username(), job->reservation, job->JobId());
          return std::unexpected(FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "Current user is not allowed by --reservation '{}'; "
              "choose another reservation or contact the "
              "administrator",
              job->reservation));
        }

        if (!resv_meta->flex && !job->included_nodes.empty()) {
          auto reserved_craned_id_list = resv_meta->craned_ids;
          std::unordered_set<std::string> reserved_craned_id_set;
          reserved_craned_id_set.insert(reserved_craned_id_list.begin(),
                                        reserved_craned_id_list.end());
          for (const auto& craned_id : job->included_nodes) {
            if (!reserved_craned_id_set.contains(craned_id)) {
              CRANE_TRACE("Craned {} is not in the reservation {} for job #{}",
                          craned_id, job->reservation, job->JobId());
              return std::unexpected(FormatRichErr(
                  CraneErrCode::ERR_INVALID_PARAM,
                  "--nodelist value includes node '{}', which is not part of "
                  "reservation '{}'; remove the node from --nodelist or choose "
                  "another reservation",
                  craned_id, job->reservation));
            }
          }
        }
        if (!recovering)
          job->SetReservationCreationOrder(resv_meta->creation_order);
        if (resv_meta->flex) {
          // Release the reservation lock before acquiring node locks.
          auto resv_meta_to_release = std::move(resv_meta);
        }
      }

      if (job->node_num != 0) {
        job->node_num_min = job->node_num;
        job->node_num_max = job->node_num;
      }
      const uint32_t ntasks_per_node_min =
          std::max(1u, job->ntasks_per_node_min);
      const uint32_t ntasks_per_node_max =
          job->ntasks_per_node_max == 0
              ? job->ntasks
              : std::min(job->ntasks_per_node_max, job->ntasks);
      const uint32_t candidate_node_num_max = std::min(
          {job->node_num_max, job->ntasks, job->ntasks / ntasks_per_node_min});

      std::priority_queue<uint32_t, std::vector<uint32_t>, std::greater<>>
          top_capacities;
      uint64_t top_capacity_sum = 0;
      uint32_t selected_node_num = 0;
      uint32_t selected_ntasks_per_node_min = 0;

      auto add_node_capacity = [&](const ResourceInNodeV3& resource) {
        if (candidate_node_num_max < job->node_num_min ||
            ntasks_per_node_min > ntasks_per_node_max) {
          return false;
        }

        const ResourceView min_res_view =
            job->req_node_res_view +
            job->req_task_res_view * ntasks_per_node_min;
        if (min_res_view.GetMemorySwBytes() > resource.GetMemorySwBytes())
          return false;

        ResourceInNodeV3 feasible_res;
        if (!min_res_view.GetFeasibleResourceInNode(resource, &feasible_res))
          return false;

        ResourceInNodeV3 remaining_res = resource;
        remaining_res -= feasible_res;
        const uint64_t extra_capacity =
            remaining_res.ToResourceView() / job->req_task_res_view;
        const uint32_t capacity =
            ntasks_per_node_min +
            static_cast<uint32_t>(
                std::min(static_cast<uint64_t>(ntasks_per_node_max -
                                               ntasks_per_node_min),
                         extra_capacity));

        if (top_capacities.size() < candidate_node_num_max) {
          top_capacities.push(capacity);
          top_capacity_sum += capacity;
        } else if (capacity > top_capacities.top()) {
          top_capacity_sum -= top_capacities.top();
          top_capacities.pop();
          top_capacities.push(capacity);
          top_capacity_sum += capacity;
        } else {
          return false;
        }

        const uint32_t candidate_node_num = top_capacities.size();
        if (candidate_node_num < job->node_num_min) return false;

        const uint32_t required_min = std::max(
            ntasks_per_node_min,
            (candidate_node_num - 1) * ntasks_per_node_max >= job->ntasks
                ? 1u
                : job->ntasks - (candidate_node_num - 1) * ntasks_per_node_max);
        if (candidate_node_num * required_min > job->ntasks ||
            top_capacities.top() < required_min ||
            top_capacity_sum < job->ntasks)
          return false;

        selected_node_num = candidate_node_num;
        selected_ntasks_per_node_min = required_min;
        return true;
      };

      if (resv_meta && !resv_meta->flex) {
        for (const auto& [craned_id, resource] :
             resv_meta->res_total.EachNodeResMap()) {
          if (!metas_ptr->craned_ids.contains(craned_id) ||
              (!job->included_nodes.empty() &&
               !job->included_nodes.contains(craned_id)) ||
              job->excluded_nodes.contains(craned_id)) {
            continue;
          }
          if (add_node_capacity(resource)) break;
        }
      } else {
        auto craned_meta_map = g_meta_container->GetCranedMetaMapConstPtr();
        for (const auto& craned_id : metas_ptr->craned_ids) {
          if ((!job->included_nodes.empty() &&
               !job->included_nodes.contains(craned_id)) ||
              job->excluded_nodes.contains(craned_id)) {
            continue;
          }
          if (add_node_capacity(craned_meta_map->at(craned_id)
                                    .GetExclusivePtr()
                                    ->res_total)) {
            break;
          }
        }
      }

      job->node_num = selected_node_num;
      if (job->node_num == 0) {
        job->SetReqTotalResView(job->req_node_res_view * job->node_num_min +
                                    job->req_task_res_view * job->ntasks,
                                !recovering);
      } else {
        job->node_num_min = job->node_num;
        job->node_num_max = job->node_num;
        job->MutableJobToCtld()->set_node_num_min(job->node_num);
        job->MutableJobToCtld()->set_node_num_max(job->node_num);

        job->ntasks_per_node_min = selected_ntasks_per_node_min;
        job->ntasks_per_node_max = std::min(
            {ntasks_per_node_max, job->ntasks - job->node_num + 1,
             job->ntasks - (job->node_num - 1) * job->ntasks_per_node_min});

        job->UpdateReqTotalResView(recovering);
        CRANE_TRACE("Job #{} total res:{}", job->JobId(),
                    util::ReadableResourceView(job->req_total_res_view));
      }
    }

    if (requested_node_num == 0 && !has_partition_resources()) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_NO_RESOURCE, "{}",
                        CraneErrStr(CraneErrCode::ERR_NO_RESOURCE)));
    }

    if (job->node_num == 0)
      return std::unexpected(FormatRichErr(no_feasible_node_err, "{}",
                                           CraneErrStr(no_feasible_node_err)));
  }

  return {};
}

CraneExpected<void> JobScheduler::HandleUnsetOptionalInStepToCtld(
    StepInCtld* step) {
  if (step->StepToCtld().has_io_meta()) {
    auto* io_meta = step->MutableStepToCtld()->mutable_io_meta();
    if (!io_meta->has_open_mode_append())
      io_meta->set_open_mode_append(g_config.JobFileOpenModeAppend);
  }
  return {};
}

bool JobScheduler::RecoverJobSteps(
    JobInCtld& job, std::vector<crane::grpc::StepInEmbeddedDb>& records,
    std::vector<step_db_id_t>& rejected) {
  job.SetStepResAvail(job.AllocatedRes());
  // Keep the terminal evidence for replay/archival. Only peers actually
  // admitted back into the allocation can postpone its completion.
  std::erase_if(records, [&](const auto& record) {
    const auto& attr = record.runtime_attr();
    const bool terminal = IsFinishedStepStatus(attr.status());
    const bool current = attr.requeue_count() == job.RequeueCount();
    const auto type = attr.step_type();
    if (type != crane::grpc::INVALID && terminal &&
        (!current || type != crane::grpc::DAEMON))
      return false;
    if (!current || type == crane::grpc::INVALID ||
        attr.status() == crane::grpc::Pending) {
      rejected.push_back(attr.step_db_id());
      return true;
    }
    std::unique_ptr<StepInCtld> step;
    if (type == crane::grpc::DAEMON)
      step = std::make_unique<DaemonStepInCtld>();
    else
      step = std::make_unique<CommonStepInCtld>();
    step->RecoverFromDb(job, record);
    if (!terminal) {
      auto result = AcquireStepAttributes(step.get(), true);
      if (result) result = CheckStepValidity(step.get());
      if (!result) {
        CRANE_ERROR("[Step #{}.{}] Cannot recover step: {}", job.JobId(),
                    attr.step_id(), CraneErrStr(result.error()));
        rejected.push_back(attr.step_db_id());
        return true;
      }
    }
    if (type == crane::grpc::DAEMON) {
      job.SetDaemonStep(std::unique_ptr<DaemonStepInCtld>(
          static_cast<DaemonStepInCtld*>(step.release())));
    } else {
      auto peer = std::unique_ptr<CommonStepInCtld>(
          static_cast<CommonStepInCtld*>(step.release()));
      const bool orchestration_primary =
          type == crane::grpc::PRIMARY &&
          (job.IsBatch() || job.IsCalloc() ||
           (job.IsContainer() && job.JobToCtld().has_batch_meta()));
      if (!peer->external_launcher && !orchestration_primary) {
        const auto& available = job.StepResAvail().EachNodeResMap();
        for (const auto& [craned_id, res] :
             peer->AllocatedRes().EachNodeResMap()) {
          auto it = available.find(craned_id);
          const auto& cpus = res.GetCpuSet();
          if (it == available.end() || !(res <= it->second) ||
              cpus.cpu_count < cpu_t{0} ||
              (!cpus.core_ids.empty() &&
               cpus.cpu_count !=
                   cpu_t{static_cast<int64_t>(cpus.core_ids.size())}) ||
              !std::ranges::includes(it->second.GetCpuSet().core_ids,
                                     cpus.core_ids)) {
            CRANE_ERROR(
                "[Step #{}.{}] Cannot recover step: allocation on {} is "
                "invalid or conflicts with remaining job resources",
                job.JobId(), attr.step_id(), craned_id);
            rejected.push_back(attr.step_db_id());
            return true;
          }
        }
        for (const auto& [craned_id, res] :
             peer->AllocatedRes().EachNodeResMap())
          job.AllocateStepResource(craned_id, res);
      }
      if (type == crane::grpc::PRIMARY)
        job.SetPrimaryStep(std::move(peer));
      else
        job.AddStep(std::move(peer));
    }
    return false;
  });
  const bool changed = job.RecoverTerminalStepOutcomes(records);
  if (auto* daemon = job.DaemonStep();
      daemon && !IsFinishedStepStatus(daemon->Status()) &&
      IsFinishedStepStatus(job.PrimaryStepStatus()))
    daemon->SetStatus(crane::grpc::Completing);
  return changed;
}

CraneExpected<void> JobScheduler::AcquireStepAttributes(StepInCtld* step,
                                                        bool is_recovery) {
  // Container steps enter the submission queue without PreStepSubmitCheck.
  if (!CheckCpusPerTask(step->StepToCtld()))
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  // Only fresh submissions inherit omitted GRES. Recovery must preserve the
  // persisted request, including absence in legacy records.
  // An explicit override, including empty, replaces the whole parent request.
  const bool inherits_parent_gres = !is_recovery &&
                                    !step->StepToCtld().has_gres_per_node() &&
                                    step->job->JobToCtld().has_gres_per_node();
  if (inherits_parent_gres) {
    *step->MutableStepToCtld()->mutable_gres_per_node() =
        step->job->JobToCtld().gres_per_node();
    step->req_node_res_view.GetGresMap() =
        FromGrpcGresMap(step->StepToCtld().gres_per_node());
  }
  auto gres_result =
      ValidateGresRequest_(step->req_node_res_view.GetGresMap(), step->node_num,
                           is_recovery || inherits_parent_gres);
  if (!gres_result) {
    CRANE_ERROR("Invalid GRES request for step #{}.{}: {}", step->job_id,
                step->StepId(), gres_result.error().description());
    return std::unexpected(gres_result.error().code());
  }
  if (!is_recovery && step->StepToCtld().has_gres_per_node())
    CanonicalizeGresRequest_(
        step->MutableStepToCtld()->mutable_gres_per_node());

  // The parent Pod configuration first becomes available during submission
  // here. Apply the inherited identity before scheduling or node
  // reconciliation.
  if (step->type == crane::grpc::JobType::Container) {
    const auto* job = step->job;
    if (job->uid != step->uid)
      return std::unexpected(CraneErrCode::ERR_PERMISSION_DENIED);
    if (!job->IsContainer() || !job->pod_meta)
      return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
    const auto& pod = *job->pod_meta;
    if (pod.userns) {
      if (job->gids.empty())
        return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);

      // The client does not have the parent Pod metadata. Inherit the parent's
      // effective group for its user namespace.
      step->gids.assign(1, job->gids.front());
      step->MutableStepToCtld()->mutable_gids()->Assign(step->gids.begin(),
                                                        step->gids.end());
    }
    auto valid = util::os::ValidateContainerIdentity(
        step->uid, step->gids, pod.userns, pod.run_as_user, pod.run_as_group);
    if (!valid) {
      CRANE_ERROR("Invalid container identity for step #{}.{}: {}",
                  step->job_id, step->StepId(), valid.error());
      return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
    }
    step->pod_meta = job->pod_meta;
  }

  if (!step->StepToCtld().nodelist().empty()) {
    std::list<std::string> nodes;
    bool ok = util::ParseHostList(step->StepToCtld().nodelist(), &nodes);
    if (!ok) return std::unexpected(CraneErrCode::ERR_INVALID_NODE_LIST);

    step->included_nodes = nodes | std::ranges::to<std::unordered_set>();
  }

  if (!step->StepToCtld().excludes().empty()) {
    std::list<std::string> nodes;
    bool ok = util::ParseHostList(step->StepToCtld().excludes(), &nodes);
    if (!ok) return std::unexpected(CraneErrCode::ERR_INVALID_EX_NODE_LIST);

    step->excluded_nodes = nodes | std::ranges::to<std::unordered_set>();
  }
  // Persisted IDs were canonicalized on submission. Resolving them again on
  // recovery may turn a deleted NodeName into the node now using it as its
  // NodeHostname.
  if (!is_recovery) {
    CanonicalizeCranedIdSet(&step->included_nodes);
    CanonicalizeCranedIdSet(&step->excluded_nodes);
  }
  step->MutableStepToCtld()->set_nodelist(
      util::HostNameListToStr(step->included_nodes));
  step->MutableStepToCtld()->set_excludes(
      util::HostNameListToStr(step->excluded_nodes));

  auto part_it = g_config.Partitions.find(step->job->partition_id);
  if (part_it != g_config.Partitions.end()) {
    const auto& part_meta = part_it->second;
    const auto default_mem_per_cpu = part_meta.default_mem_per_cpu;

    // Recover the allocated and execution nodes, not historical candidates.
    auto required_nodes =
        is_recovery ? step->ExecutionNodes() : step->included_nodes;
    if (is_recovery)
      required_nodes.insert(step->CranedIds().begin(), step->CranedIds().end());
    auto invalid_nodes = FindUnknownNodes_(required_nodes);
    if (!invalid_nodes.empty()) {
      CRANE_ERROR("{} for step #{}.{}: unknown nodes '{}'",
                  is_recovery ? "Invalid recovered step allocation"
                              : "Invalid --nodelist value",
                  step->job_id, step->StepId(),
                  absl::StrJoin(invalid_nodes, ", "));
      return std::unexpected(CraneErrCode::ERR_INVALID_NODE_LIST);
    }

    invalid_nodes =
        FindNodesNotInPartition_(required_nodes, step->job->partition_id);
    if (!invalid_nodes.empty()) {
      CRANE_ERROR(
          "{} nodes for step #{}.{}: nodes '{}' are not in partition "
          "'{}'",
          is_recovery ? "Recovered" : "Requested", step->job_id, step->StepId(),
          absl::StrJoin(invalid_nodes, ", "), step->job->partition_id);
      return std::unexpected(
          CraneErrCode::ERR_REQUESTED_NODES_NOT_IN_PARTITION);
    }

    // Daemon and batch steps inherit the job's historical exclusions.
    if (!is_recovery) {
      invalid_nodes = FindUnknownNodes_(step->excluded_nodes);
      if (!invalid_nodes.empty()) {
        CRANE_ERROR(
            "Invalid --exclude value for step #{}.{}: unknown nodes '{}'",
            step->job_id, step->StepId(), absl::StrJoin(invalid_nodes, ", "));
        return std::unexpected(CraneErrCode::ERR_INVALID_EX_NODE_LIST);
      }

      invalid_nodes = FindNodesNotInPartition_(step->excluded_nodes,
                                               step->job->partition_id);
      if (!invalid_nodes.empty()) {
        CRANE_ERROR(
            "Invalid --exclude value for step #{}.{}: nodes '{}' are not in "
            "partition '{}'",
            step->job_id, step->StepId(), absl::StrJoin(invalid_nodes, ", "),
            step->job->partition_id);
        return std::unexpected(CraneErrCode::ERR_INVALID_EX_NODE_LIST);
      }
    }

    const bool user_set_mem_per_cpu = step->StepToCtld().has_mem_per_cpu();
    const bool user_set_mem_per_node = step->StepToCtld().has_mem_per_node();

    if (user_set_mem_per_cpu && user_set_mem_per_node) {
      CRANE_ERROR(
          "Step #{}.{} has both mem_per_cpu and mem_per_node set, "
          "which is not allowed.",
          step->job_id, step->StepId());
      return std::unexpected(CraneErrCode::ERR_INVALID_RESOURCE);
    }

    bool no_memory_set = (step->req_node_res_view.GetMemoryBytes() == 0 &&
                          step->req_task_res_view.GetMemoryBytes() == 0);

    if (no_memory_set) {
      if (part_meta.default_mem_per_node != 0) {
        step->req_node_res_view.SetMemoryBytes(part_meta.default_mem_per_node);
        step->req_node_res_view.SetMemorySwBytes(
            part_meta.default_mem_per_node);
      } else if (default_mem_per_cpu != 0) {
        auto mem_per_cpu = default_mem_per_cpu;
        step->req_task_res_view.SetMemoryBytes(
            static_cast<double>(step->req_task_res_view.GetCpuCount()) *
            mem_per_cpu);
        step->req_task_res_view.SetMemorySwBytes(
            static_cast<double>(step->req_task_res_view.GetCpuCount()) *
            mem_per_cpu);
      } else {
        CRANE_ERROR(
            "Step #{}.{}: neither mem_per_cpu nor mem_per_node is "
            "set, and partition {} has no default.",
            step->job_id, step->StepId(), step->job->partition_id);
        return std::unexpected(CraneErrCode::ERR_INVALID_RESOURCE);
      }
    }

    // Partition memory limits apply when allocating the parent job. A step
    // may use that allocation with fewer CPUs without changing its task count
    // or truncating its memory request. CheckStepValidity checks the job's
    // resource bounds; SchedulePendingSteps accounts for other steps' usage.
  }

  {
    if (step->node_num == 0 || step->ntasks == 0 ||
        step->ntasks < step->node_num) {
      CRANE_ERROR(
          "Step #{}.{} has invalid task topology: {} tasks on {} nodes.",
          step->job_id, step->StepId(), step->ntasks, step->node_num);
      return std::unexpected(CraneErrCode::ERR_INVALID_RESOURCE);
    }

    uint32_t dist_max = step->ntasks - step->node_num + 1;
    if (step->ntasks_per_node_max == 0)
      step->ntasks_per_node_max = dist_max;
    else
      step->ntasks_per_node_max = std::min(step->ntasks_per_node_max, dist_max);

    // Keep at least one task on every node and avoid unsigned wraparound.
    const uint64_t max_tasks_on_other_nodes =
        static_cast<uint64_t>(step->node_num - 1) * step->ntasks_per_node_max;
    const uint32_t required_min =
        max_tasks_on_other_nodes >= step->ntasks
            ? 1
            : static_cast<uint32_t>(step->ntasks - max_tasks_on_other_nodes);
    step->ntasks_per_node_min =
        std::max(step->ntasks_per_node_min, required_min);

    const uint64_t min_tasks_on_other_nodes =
        static_cast<uint64_t>(step->node_num - 1) * step->ntasks_per_node_min;
    const uint32_t required_max =
        min_tasks_on_other_nodes >= step->ntasks
            ? 0
            : static_cast<uint32_t>(step->ntasks - min_tasks_on_other_nodes);
    step->ntasks_per_node_max =
        std::min(step->ntasks_per_node_max, required_max);
  }

  if (step->ntasks_per_node_min > step->ntasks_per_node_max) {
    CRANE_ERROR(
        "Step #{}.{}: ntasks_per_node_min ({}) > "
        "ntasks_per_node_max ({}), infeasible constraints.",
        step->job_id, step->StepId(), step->ntasks_per_node_min,
        step->ntasks_per_node_max);
    return std::unexpected(CraneErrCode::ERR_INVALID_RESOURCE);
  }

  step->SetReqTotalResView(step->req_node_res_view * step->node_num +
                               step->req_task_res_view * step->ntasks,
                           !is_recovery);

  return {};
}

CraneExpected<void> JobScheduler::CheckStepValidity(StepInCtld* step) {
  auto* job = step->job;
  const auto& request = step->StepToCtld();
  if (request.has_cpu_binding() &&
      request.cpu_binding().mode() != crane::grpc::CpuBinding::NONE &&
      request.cpu_binding().mode() != crane::grpc::CpuBinding::THREADS) {
    CRANE_ERROR("Step #{}.{} has an invalid CPU binding mode", step->job_id,
                step->StepId());
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }
  if (!CheckIfTimeLimitIsValid(step->time_limit))
    return std::unexpected(CraneErrCode::ERR_TIME_TIMIT_BEYOND);

  if (step->req_total_res_view.GetMemoryBytes() == 0) {
    CRANE_DEBUG("Step #{}.{} has zero memory request.", step->job_id,
                step->StepId());
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }
  if (step->req_task_res_view.GetCpuCount() == cpu_t{0}) {
    CRANE_DEBUG("Step #{}.{} has zero cpu request.", step->job_id,
                step->StepId());
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }

  if (job->uid != step->uid) {
    return std::unexpected{CraneErrCode::ERR_PERMISSION_DENIED};
  }

  // Only container-execution steps (carrying container_meta) are limited to one
  // task per node; DAEMON and cbatch --pod orchestration PRIMARY steps inherit
  // the parent job's multi-task pool and must remain valid during recovery.
  if (step->type == crane::grpc::JobType::Container &&
      step->container_meta.has_value()) {
    if (ViolatesContainerStepTaskLimit_(*step)) {
      CRANE_ERROR(
          "Container step #{}.{} violates 1-task-per-node limit "
          "(ntasks={}, node_num={}, ntasks_per_node_min={}, "
          "ntasks_per_node_max={})",
          step->job_id, step->StepId(), step->ntasks, step->node_num,
          step->ntasks_per_node_min, step->ntasks_per_node_max);
      return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
    }
  }

  // Check the full parent allocation. Temporarily occupied resources are
  // handled by SchedulePendingSteps, so feasible steps may still wait.
  const auto& job_res = job->AllocatedRes();
  std::vector<uint64_t> node_task_capacities;
  node_task_capacities.reserve(job->CranedIds().size());
  for (const auto& craned_id : job->CranedIds()) {
    if ((!step->included_nodes.empty() &&
         !step->included_nodes.contains(craned_id)) ||
        step->excluded_nodes.contains(craned_id))
      continue;

    ResourceInNodeV3 node_res;
    if (!step->req_node_res_view.GetFeasibleResourceInNode(
            job_res.At(craned_id), &node_res))
      continue;

    ResourceInNodeV3 remaining_res = job_res.At(craned_id);
    remaining_res -= node_res;
    const auto remaining = remaining_res.ToResourceView();
    // Fixed-point division rounds, so compute the whole-task CPU limit from
    // the raw values before accepting a node near a capacity boundary.
    const auto cpu_capacity = static_cast<uint64_t>(
        remaining.GetCpuCount().raw_value() /
        step->req_task_res_view.GetCpuCount().raw_value());
    const uint64_t task_capacity =
        std::min(cpu_capacity, remaining / step->req_task_res_view);
    if (task_capacity < step->ntasks_per_node_min) continue;
    node_task_capacities.push_back(
        std::min<uint64_t>(task_capacity, step->ntasks_per_node_max));
  }

  if (node_task_capacities.size() < step->node_num) {
    CRANE_TRACE(
        "Resource not enough. Step #{}.{} needs {} nodes, while only {} "
        "nodes in job satisfy its requirement.",
        step->job_id, step->StepId(), step->node_num,
        node_task_capacities.size());
    return std::unexpected(CraneErrCode::ERR_NO_ENOUGH_NODE);
  }

  // Only the requested number of nodes may contribute task capacity.
  std::ranges::sort(node_task_capacities, std::greater<>());
  const auto capacity_sum = std::accumulate(
      node_task_capacities.begin(),
      node_task_capacities.begin() + step->node_num, uint64_t{0});
  if (capacity_sum < step->ntasks) {
    CRANE_TRACE(
        "Resource not enough. Step #{}.{} needs {} tasks on {} nodes, "
        "while those nodes can fit only {} tasks.",
        step->job_id, step->StepId(), step->ntasks, step->node_num,
        capacity_sum);
    return std::unexpected(CraneErrCode::ERR_NO_ENOUGH_NODE);
  }

  if (job->uid != step->uid) {
    return std::unexpected{CraneErrCode::ERR_PERMISSION_DENIED};
  }

  const auto& requested = step->req_total_res_view;
  const auto& parent = job->req_total_res_view;
  if (requested.GetCpuCount() > parent.GetCpuCount() ||
      requested.GetMemoryBytes() > parent.GetMemoryBytes() ||
      requested.GetMemorySwBytes() > parent.GetMemorySwBytes())
    return std::unexpected{CraneErrCode::ERR_STEP_RES_BEYOND};

  for (const auto& [name, count] : requested.GetGresMap()) {
    const auto it = parent.GetGresMap().find(name);
    if (it == parent.GetGresMap().end())
      return std::unexpected{CraneErrCode::ERR_STEP_RES_BEYOND};
    const auto& limit = it->second;
    // Legacy parents may have allocated all typed devices even when their
    // recorded total is smaller. Compare their effective capacity without
    // rewriting the historical request or weakening actual allocation checks.
    uint64_t typed_total = 0;
    for (const auto& [type, value] : limit.specified) {
      if (value > std::numeric_limits<uint64_t>::max() - typed_total)
        return std::unexpected{CraneErrCode::ERR_INVALID_RESOURCE};
      typed_total += value;
    }
    if (count.total > std::max(limit.total, typed_total))
      return std::unexpected{CraneErrCode::ERR_STEP_RES_BEYOND};
    for (const auto& [type, value] : count.specified) {
      const auto type_it = limit.specified.find(type);
      if (type_it == limit.specified.end() || value > type_it->second)
        return std::unexpected{CraneErrCode::ERR_STEP_RES_BEYOND};
    }
  }

  return {};
}

void JobScheduler::TerminateJobsOnCraned(const CranedId& craned_id,
                                         uint32_t exit_code) {
  CRANE_TRACE("Terminate jobs on craned {}", craned_id);

  // The order of LockGuards matters.
  LockGuard indexes_guard(&m_job_indexes_mtx_);

  auto it = m_node_to_jobs_map_.find(craned_id);
  if (it != m_node_to_jobs_map_.end()) {
    // m_node_to_jobs_map_[craned_id] will be cleaned in
    // StepStatusChangeNoLock_. Do not clean it here and make a copy of
    // it->second.
    std::vector<job_id_t> job_ids(it->second.begin(), it->second.end());

    for (job_id_t job_id : job_ids)
      StepCompletingAndStatusChangeAsync(
          job_id, kDaemonStepId, craned_id, crane::grpc::JobStatus::Failed,
          exit_code, "Terminated",
          google::protobuf::util::TimeUtil::GetCurrentTime());
  } else {
    CRANE_TRACE("No job is executed by craned {}. Ignore cleaning step...",
                craned_id);
  }
}

void MultiFactorPriority::GetOrderedJobPtrVec(
    const absl::Time& now,
    const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
    const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
    size_t limit, std::vector<PdJobInScheduler*>& job_ptr_vec) {
  CalculateFactorBound_(pending_jobs, running_jobs, now);

  job_ptr_vec.reserve(pending_jobs.size());
  for (const auto& job : pending_jobs) {
    if (job->priority == 0.0) {
      job->priority = CalculatePriority_(job.get(), now);
    }
    job_ptr_vec.emplace_back(job.get());
  }

  std::ranges::sort(job_ptr_vec, [](PdJobInScheduler* a, PdJobInScheduler* b) {
    return a->priority > b->priority;
  });

  if (job_ptr_vec.size() > limit) {
    for (int i = limit; i < job_ptr_vec.size(); i++) {
      job_ptr_vec[i]->reason = "Priority";
    }
    job_ptr_vec.resize(limit);
  }
}

void MultiFactorPriority::CalculateFactorBound_(
    const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
    const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
    const absl::Time& now) {
  FactorBound& bound = m_factor_bound_;

  // Initialize the values of each max and min
  bound.age_max = 0;
  bound.age_min = std::numeric_limits<uint64_t>::max();

  bound.qos_priority_max = 0;
  bound.qos_priority_min = std::numeric_limits<uint32_t>::max();

  bound.part_priority_max = 0;
  bound.part_priority_min = std::numeric_limits<uint32_t>::max();

  bound.node_num_max = 0;
  bound.node_num_min = std::numeric_limits<uint32_t>::max();

  bound.mem_alloc_max = 0;
  bound.mem_alloc_min = std::numeric_limits<uint64_t>::max();

  bound.cpus_alloc_max = 0;
  bound.cpus_alloc_min = std::numeric_limits<double>::max();

  bound.service_val_max = 0;
  bound.service_val_min = std::numeric_limits<uint32_t>::max();

  bound.acc_service_val_map.clear();

  for (const auto& job : pending_jobs) {
    uint64_t age = absl::ToInt64Seconds(now - job->submit_time);
    age = std::min(age, g_config.PriorityConfig.MaxAge);

    bound.acc_service_val_map[job->account] = 0.0;

    bound.age_min = std::min(age, bound.age_min);
    bound.age_max = std::max(age, bound.age_max);

    uint32_t nodes_req = job->node_num;
    bound.node_num_min = std::min(nodes_req, bound.node_num_min);
    bound.node_num_max = std::max(nodes_req, bound.node_num_max);

    uint64_t job_mem_req = job->req_total_res_view.GetMemoryBytes();
    bound.mem_alloc_min = std::min(job_mem_req, bound.mem_alloc_min);
    bound.mem_alloc_max = std::max(job_mem_req, bound.mem_alloc_max);

    double job_cpus_req = job->req_total_res_view.CpuCountDouble();
    bound.cpus_alloc_min = std::min(job_cpus_req, bound.cpus_alloc_min);
    bound.cpus_alloc_max = std::max(job_cpus_req, bound.cpus_alloc_max);

    uint32_t qos_priority = job->qos_priority;
    bound.qos_priority_min = std::min(qos_priority, bound.qos_priority_min);
    bound.qos_priority_max = std::max(qos_priority, bound.qos_priority_max);

    uint32_t part_priority = job->partition_priority;
    bound.part_priority_min = std::min(part_priority, bound.part_priority_min);
    bound.part_priority_max = std::max(part_priority, bound.part_priority_max);
  }

  for (const auto& job : running_jobs) {
    uint32_t nodes_alloc = job->node_num;
    bound.node_num_min = std::min(nodes_alloc, bound.node_num_min);
    bound.node_num_max = std::max(nodes_alloc, bound.node_num_max);

    uint64_t mem_alloc = job->allocated_res_view.GetMemoryBytes();
    bound.mem_alloc_min = std::min(mem_alloc, bound.mem_alloc_min);
    bound.mem_alloc_max = std::max(mem_alloc, bound.mem_alloc_max);

    double cpus_alloc = job->allocated_res_view.CpuCountDouble();
    bound.cpus_alloc_min = std::min(cpus_alloc, bound.cpus_alloc_min);
    bound.cpus_alloc_max = std::max(cpus_alloc, bound.cpus_alloc_max);

    uint32_t qos_priority = job->qos_priority;
    bound.qos_priority_min = std::min(qos_priority, bound.qos_priority_min);
    bound.qos_priority_max = std::max(qos_priority, bound.qos_priority_max);

    uint32_t part_priority = job->partition_priority;
    bound.part_priority_min = std::min(part_priority, bound.part_priority_min);
    bound.part_priority_max = std::max(part_priority, bound.part_priority_max);
  }

  for (const auto& job : running_jobs) {
    double service_val = 0;
    if (bound.cpus_alloc_max > bound.cpus_alloc_min)
      service_val +=
          1.0 *
          (job->allocated_res_view.CpuCountDouble() - bound.cpus_alloc_min) /
          (bound.cpus_alloc_max - bound.cpus_alloc_min);
    else
      // += 1.0 here rather than 0.0 in case that the final service_val is 0.
      // If the final service_val is 0, the running time of the job will not
      // be ruled out in calculation. We must avoid that.
      service_val += 1.0;

    if (bound.node_num_max > bound.node_num_min)
      service_val += 1.0 * (job->node_num - bound.node_num_min) /
                     (bound.node_num_max - bound.node_num_min);
    else
      service_val += 1.0;

    if (bound.mem_alloc_max > bound.mem_alloc_min)
      service_val +=
          1.0 *
          static_cast<double>(job->allocated_res_view.GetMemoryBytes() -
                              bound.mem_alloc_min) /
          static_cast<double>(bound.mem_alloc_max - bound.mem_alloc_min);
    else
      service_val += 1.0;

    uint64_t run_time = ToInt64Seconds(now - job->start_time);
    bound.acc_service_val_map[job->account] +=
        service_val * static_cast<double>(run_time);
  }

  for (const auto& [acc_name, ser_val] : bound.acc_service_val_map) {
    bound.service_val_min = std::min(ser_val, bound.service_val_min);
    bound.service_val_max = std::max(ser_val, bound.service_val_max);
  }
}

double MultiFactorPriority::CalculatePriority_(PdJobInScheduler* job,
                                               const absl::Time& now) const {
  FactorBound const& bound = m_factor_bound_;

  uint64_t job_age = ToInt64Seconds(now - job->submit_time);
  job_age = std::min(job_age, g_config.PriorityConfig.MaxAge);

  uint32_t job_qos_priority = job->qos_priority;
  uint32_t job_part_priority = job->partition_priority;
  uint32_t job_nodes_alloc = job->node_num;
  uint64_t job_mem_alloc = job->req_total_res_view.GetMemoryBytes();
  double job_cpus_alloc = job->req_total_res_view.CpuCountDouble();
  double job_service_val = bound.acc_service_val_map.at(job->account);

  double qos_factor{0};
  double age_factor{0};
  double partition_factor{0};
  double job_size_factor{0};
  double fair_share_factor{0};

  // age_factor
  if (bound.age_max > bound.age_min)
    age_factor = 1.0 * static_cast<double>(job_age - bound.age_min) /
                 static_cast<double>(bound.age_max - bound.age_min);

  // qos_factor
  if (bound.qos_priority_max > bound.qos_priority_min)
    qos_factor = 1.0 * (job_qos_priority - bound.qos_priority_min) /
                 (bound.qos_priority_max - bound.qos_priority_min);

  // partition_factor
  if (bound.part_priority_max > bound.part_priority_min)
    partition_factor = 1.0 * (job_part_priority - bound.part_priority_min) /
                       (bound.part_priority_max - bound.part_priority_min);

  // job_size_factor
  if (bound.cpus_alloc_max > bound.cpus_alloc_min)
    job_size_factor += 1.0 * (job_cpus_alloc - bound.cpus_alloc_min) /
                       (bound.cpus_alloc_max - bound.cpus_alloc_min);
  if (bound.node_num_max > bound.node_num_min)
    job_size_factor += 1.0 * (job_nodes_alloc - bound.node_num_min) /
                       (bound.node_num_max - bound.node_num_min);
  if (bound.mem_alloc_max > bound.mem_alloc_min)
    job_size_factor +=
        1.0 * static_cast<double>(job_mem_alloc - bound.mem_alloc_min) /
        static_cast<double>(bound.mem_alloc_max - bound.mem_alloc_min);
  if (g_config.PriorityConfig.FavorSmall)
    job_size_factor = 1.0 - job_size_factor / 3;
  else
    job_size_factor /= 3.0;

  // fair_share_factor
  if (bound.service_val_max > bound.service_val_min)
    fair_share_factor =
        1.0 - (job_service_val - bound.service_val_min) /
                  (bound.service_val_max - bound.service_val_min);

  double priority =
      g_config.PriorityConfig.WeightAge * age_factor +
      g_config.PriorityConfig.WeightPartition * partition_factor +
      g_config.PriorityConfig.WeightJobSize * job_size_factor +
      g_config.PriorityConfig.WeightFairShare * fair_share_factor +
      g_config.PriorityConfig.WeightQoS * qos_factor;

  return priority;
}

void JobScheduler::RestoreStepServices_(JobInCtld& job,
                                        CtldServer& controller) {
  auto restore = [this, &controller](CommonStepInCtld* step) {
    // Configuring steps may still launch after the last Starting report.
    if (step->Status() == crane::grpc::Configuring)
      RegisterMpiEndpoints_(*step);
    controller.RestoreInteractiveStep(step);
  };
  if (auto* primary = job.PrimaryStep()) restore(primary);
  for (auto& [id, step] : job.Steps()) restore(step.get());
}

void JobScheduler::RegisterMpiEndpoints_(const StepInCtld& step) {
  if (!step.IsPmi2() && !step.IsPmix()) return;
  m_mpi_endpoints_.try_emplace(std::pair{step.job_id, step.StepId()},
                               step.job_id, step.StepId(),
                               step.IsPmi2() ? crane::grpc::mpi::PROTOCOL_PMI
                                             : crane::grpc::mpi::PROTOCOL_PMIX,
                               step.CranedIds());
}

}  // namespace Ctld
