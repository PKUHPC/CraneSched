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

#include "Array.h"

#include <google/protobuf/util/time_util.h>

#include "Accounting/AccountMetaContainer.h"
#include "Database/DbClient.h"
#include "Database/EmbeddedDbClient.h"
#include "crane/PluginClient.h"

namespace Ctld {

namespace ArrayUtil {

uint32_t Stride(const crane::grpc::ArraySpec& array_spec) {
  uint32_t stride = array_spec.has_stride() ? array_spec.stride() : 1;
  return stride == 0 ? 1 : stride;
}

uint32_t TaskCount(const crane::grpc::ArraySpec& array_spec) {
  if (array_spec.end() < array_spec.start()) {
    return 0;
  }
  return (array_spec.end() - array_spec.start()) / Stride(array_spec) + 1;
}

uint32_t EffectiveRunLimit(const crane::grpc::ArraySpec& array_spec) {
  uint32_t task_count = TaskCount(array_spec);
  if (!array_spec.has_max_concurrent() || array_spec.max_concurrent() == 0) {
    return task_count;
  }
  return std::min(array_spec.max_concurrent(), task_count);
}

bool ContainsTaskId(const crane::grpc::ArraySpec& array_spec,
                    array_task_id_t task_id) {
  if (task_id < array_spec.start() || task_id > array_spec.end()) {
    return false;
  }
  return (task_id - array_spec.start()) % Stride(array_spec) == 0;
}

uint32_t TaskIdByIndex(const crane::grpc::ArraySpec& array_spec,
                       uint32_t index) {
  return array_spec.start() + index * Stride(array_spec);
}

}  // namespace ArrayUtil

// ----------------------------------------------------------------------------
// ArrayMeta
// ----------------------------------------------------------------------------

ArrayMeta::ArrayMeta(JobInCtld* parent_job)
    : parent_job_(parent_job),
      parent_start_event_triggered_(parent_job->IsArrayParentStarted()) {
  CRANE_ASSERT(parent_job_ != nullptr);
}

std::optional<job_id_t> ArrayMeta::ChildJobIdOfTask(
    array_task_id_t task_id) const {
  auto it = child_job_id_by_task_id_.find(task_id);
  if (it == child_job_id_by_task_id_.end()) {
    return std::nullopt;
  }
  return it->second;
}

std::optional<crane::grpc::ArraySpec> ArrayMeta::RemainingTaskSpec() const {
  if (parent_job_ == nullptr || !parent_job_->HasArraySpec() ||
      parent_job_->ArrayMaterializationComplete()) {
    return std::nullopt;
  }

  auto next_task_id = NextMaterializableTaskId();
  if (!next_task_id.has_value()) return std::nullopt;

  const auto& full_spec = parent_job_->JobToCtld().array_spec();
  crane::grpc::ArraySpec remaining(full_spec);
  remaining.set_start(*next_task_id);
  return remaining;
}

std::vector<std::pair<array_task_id_t, job_id_t>>
ArrayMeta::MaterializedChildren() const {
  std::vector<std::pair<array_task_id_t, job_id_t>> children;
  children.reserve(child_job_id_by_task_id_.size());
  for (const auto& [task_id, child_job_id] : child_job_id_by_task_id_) {
    children.emplace_back(task_id, child_job_id);
  }
  std::sort(
      children.begin(), children.end(),
      [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });
  return children;
}

std::optional<array_task_id_t> ArrayMeta::NextMaterializableTaskId() const {
  if (parent_job_ == nullptr || !parent_job_->HasArraySpec()) {
    return std::nullopt;
  }

  const auto& array_spec = parent_job_->JobToCtld().array_spec();
  if (!has_any_materialized_) return array_spec.start();

  // Children are materialized strictly in task-id order. Do not scan backward
  // for gaps: after recovery, an earlier child may already have completed and
  // been purged from embedded DB, so rematerializing that task would duplicate
  // work.
  uint32_t stride = ArrayUtil::Stride(array_spec);
  if (max_materialized_task_id_ > array_spec.end() ||
      array_spec.end() - max_materialized_task_id_ < stride) {
    return std::nullopt;
  }

  return static_cast<array_task_id_t>(max_materialized_task_id_ + stride);
}

bool ArrayMeta::WillCompleteMaterializationAfter(
    array_task_id_t task_id) const {
  if (parent_job_ == nullptr || !parent_job_->HasArraySpec()) return false;
  if (parent_job_->ArrayMaterializationComplete()) return false;

  const auto& array_spec = parent_job_->JobToCtld().array_spec();
  uint32_t task_count = ArrayUtil::TaskCount(array_spec);
  if (task_count == 0) return false;

  return task_id == ArrayUtil::TaskIdByIndex(array_spec, task_count - 1);
}

std::unique_ptr<JobInCtld> ArrayMeta::BuildChild(
    array_task_id_t task_id) const {
  if (parent_job_ == nullptr) return nullptr;

  const auto* array_spec = parent_job_->GetArraySpec();
  if (array_spec == nullptr ||
      !ArrayUtil::ContainsTaskId(*array_spec, task_id)) {
    return nullptr;
  }

  auto child = std::make_unique<JobInCtld>();
  auto child_job_to_ctld = parent_job_->JobToCtld();
  // Parent-only scheduling gates must be cleared before initializing both
  // the child's in-memory fields and its persisted submission. Otherwise a
  // requeued child waits for dependency events already consumed by the parent.
  child_job_to_ctld.clear_dependencies();
  child_job_to_ctld.set_hold(false);
  child_job_to_ctld.clear_array_spec();
  child->SetFieldsByJobToCtld(child_job_to_ctld);
  child->SetStatus(crane::grpc::Pending);
  child->SetArrayTaskIdentity(parent_job_->JobId(), task_id);
  child->SetArrayParentDbId(parent_job_->JobDbId());
  child->SetUsername(parent_job_->Username());
  child->SetQos(parent_job_->qos);
  child->SetTimeLimit(parent_job_->time_limit);
  child->account_chain = parent_job_->account_chain;
  child->req_node_res_view = parent_job_->req_node_res_view;
  child->req_task_res_view = parent_job_->req_task_res_view;
  child->effective_memory_per_cpu = parent_job_->effective_memory_per_cpu;
  child->SetReqTotalResView(parent_job_->req_total_res_view);

  {
    std::list<std::string> included_list;
    util::ParseHostList(parent_job_->JobToCtld().nodelist(), &included_list);
    for (auto&& node : included_list)
      child->included_nodes.emplace(std::move(node));
  }
  {
    std::list<std::string> excluded_list;
    util::ParseHostList(parent_job_->JobToCtld().excludes(), &excluded_list);
    for (auto&& node : excluded_list)
      child->excluded_nodes.emplace(std::move(node));
  }

  child->ntasks_per_node_min = parent_job_->ntasks_per_node_min;
  child->ntasks_per_node_max = parent_job_->ntasks_per_node_max;
  child->partition_priority = parent_job_->partition_priority;
  child->qos_priority = parent_job_->qos_priority;
  child->mandated_priority = parent_job_->mandated_priority;
  child->SetCachedPriority(parent_job_->CachedPriority());
  child->using_default_wckey = parent_job_->using_default_wckey;
  child->wckey = parent_job_->wckey;
  child->SetSubmitTime(parent_job_->SubmitTime());
  return child;
}

bool ArrayMeta::TrackMaterialized(JobInCtld* child) {
  CRANE_ASSERT(child != nullptr && child->IsArrayChild());
  auto task_id = child->ArrayTaskId();
  CRANE_ASSERT(task_id.has_value());
  return TrackMaterialized(*task_id, child->JobId());
}

bool ArrayMeta::TrackMaterialized(array_task_id_t task_id,
                                  job_id_t child_job_id) {
  child_job_id_by_task_id_[task_id] = child_job_id;
  if (!has_any_materialized_ || task_id > max_materialized_task_id_) {
    max_materialized_task_id_ = task_id;
    has_any_materialized_ = true;
  }

  if (!WillCompleteMaterializationAfter(task_id)) return false;
  parent_job_->SetArrayMaterializationComplete(true);
  return true;
}

void ArrayMeta::TrackUnfinishedChild(job_id_t child_job_id) {
  unfinished_child_job_ids_.insert(child_job_id);
}

void ArrayMeta::OnChildTerminal(job_id_t child_job_id) {
  unfinished_child_job_ids_.erase(child_job_id);
}

void ArrayMeta::RecordTerminalResult(crane::grpc::JobStatus status,
                                     uint32_t exit_code) {
  // Deadline and explicit cancellation may race. The first result wins.
  if (terminal_status_override_.has_value()) return;
  terminal_status_override_ = std::pair{status, exit_code};
  parent_job_->SetArrayMaterializationComplete(true);
}

void ArrayMeta::ApplyTerminalResult(absl::Time end_time) {
  CRANE_ASSERT(terminal_status_override_.has_value());
  if (IsFinishedStepStatus(parent_job_->Status())) return;
  // Deadline/cancel may finish an array parent before any child starts. Emit
  // the parent's start event first so its timeline is start -> terminal.
  MarkParentStarted(end_time);
  auto [status, exit_code] = *terminal_status_override_;
  parent_job_->SetStatus(status);
  parent_job_->SetExitCode(exit_code);
  parent_job_->SetEndTime(end_time);
}

bool ArrayMeta::MarkParentStarted(absl::Time start_time) {
  if (parent_job_ == nullptr || parent_start_event_triggered_) return false;
  parent_job_->SetStartTime(start_time);
  parent_job_->TriggerDependencyEvents(crane::grpc::DependencyType::AFTER,
                                       parent_job_->StartTime());
  parent_start_event_triggered_ = true;
  parent_job_->SetArrayParentStarted(true);
  return true;
}

std::optional<std::string> ArrayMeta::SpawnBlockReason(absl::Time now) const {
  if (parent_job_ == nullptr) {
    return "";
  }
  if (parent_job_->ArrayMaterializationComplete()) {
    return "ArrayMaterializationComplete";
  }
  if (parent_job_->CancelRequested()) {
    return "Cancelled";
  }
  if (parent_job_->deadline_time <= now) {
    return "Deadline";
  }
  if (!NextMaterializableTaskId().has_value()) {
    return "";
  }

  size_t limit =
      ArrayUtil::EffectiveRunLimit(parent_job_->JobToCtld().array_spec());
  if (UnfinishedChildCount() >= limit) {
    return "ArrayTaskLimit";
  }
  return std::nullopt;
}

// ----------------------------------------------------------------------------
// ArrayManager: anonymous-namespace helpers
// ----------------------------------------------------------------------------

namespace {

void MergeArrayTaskTerminalStatus(crane::grpc::JobStatus status,
                                  uint32_t exit_code, bool* any_cancelled,
                                  bool* any_exceed_time_limit,
                                  bool* any_out_of_memory, bool* any_failed,
                                  uint32_t* max_exit_code) {
  *max_exit_code = std::max(*max_exit_code, exit_code);
  if (status == crane::grpc::JobStatus::Completed && exit_code == 0) {
    return;
  }

  switch (status) {
  case crane::grpc::JobStatus::Cancelled:
    *any_cancelled = true;
    break;
  case crane::grpc::JobStatus::ExceedTimeLimit:
    *any_exceed_time_limit = true;
    break;
  case crane::grpc::JobStatus::OutOfMemory:
    *any_out_of_memory = true;
    break;
  default:
    *any_failed = true;
    break;
  }
}

crane::grpc::JobStatus BuildArrayAggregateStatus(bool any_cancelled,
                                                 bool any_exceed_time_limit,
                                                 bool any_out_of_memory,
                                                 bool any_failed) {
  if (any_out_of_memory) {
    return crane::grpc::JobStatus::OutOfMemory;
  }
  if (any_exceed_time_limit) {
    return crane::grpc::JobStatus::ExceedTimeLimit;
  }
  if (any_cancelled) {
    return crane::grpc::JobStatus::Cancelled;
  }
  if (any_failed) {
    return crane::grpc::JobStatus::Failed;
  }
  return crane::grpc::JobStatus::Completed;
}

}  // namespace

// ----------------------------------------------------------------------------
// ArrayManager: static helpers
// ----------------------------------------------------------------------------

bool ArrayManager::ArrayMaterializationComplete_(const JobInCtld& parent) {
  return parent.ArrayMaterializationComplete();
}

std::pair<crane::grpc::JobStatus, uint32_t> ArrayManager::BuildAggregateResult_(
    const ArrayMeta& meta, const std::unordered_set<JobInCtld*>& final_jobs) {
  if (auto override_status = meta.TerminalStatusOverride();
      override_status.has_value()) {
    return *override_status;
  }

  job_id_t array_job_id = meta.Parent().JobId();
  bool any_cancelled = false;
  bool any_exceed_time_limit = false;
  bool any_out_of_memory = false;
  bool any_failed = false;
  uint32_t max_exit_code = 0;

  for (JobInCtld* job : final_jobs) {
    if (job == nullptr || !job->ArrayJobId().has_value() ||
        job->ArrayJobId().value() != array_job_id) {
      continue;
    }
    MergeArrayTaskTerminalStatus(job->Status(), job->ExitCode(), &any_cancelled,
                                 &any_exceed_time_limit, &any_out_of_memory,
                                 &any_failed, &max_exit_code);
  }

  for (const auto& [task, outcome] : meta.terminal_results_) {
    MergeArrayTaskTerminalStatus(outcome.first, outcome.second, &any_cancelled,
                                 &any_exceed_time_limit, &any_out_of_memory,
                                 &any_failed, &max_exit_code);
  }
  return {BuildArrayAggregateStatus(any_cancelled, any_exceed_time_limit,
                                    any_out_of_memory, any_failed),
          max_exit_code};
}

// ----------------------------------------------------------------------------
// ArrayManager: lookup + per-meta projections
// ----------------------------------------------------------------------------

ArrayMeta* ArrayManager::FindMeta_(job_id_t array_job_id) {
  auto it = m_metas_.find(array_job_id);
  return it == m_metas_.end() ? nullptr : it->second.get();
}

const ArrayMeta* ArrayManager::FindMeta_(job_id_t array_job_id) const {
  auto it = m_metas_.find(array_job_id);
  return it == m_metas_.end() ? nullptr : it->second.get();
}

std::optional<crane::grpc::ArraySpec> ArrayManager::RemainingTaskSpec(
    job_id_t array_job_id) const {
  const auto* meta = FindMeta_(array_job_id);
  if (meta == nullptr) return std::nullopt;
  return meta->RemainingTaskSpec();
}

std::optional<job_id_t> ArrayManager::MaterializedChildJobId(
    job_id_t array_job_id, array_task_id_t task_id) const {
  const auto* meta = FindMeta_(array_job_id);
  if (meta == nullptr) return std::nullopt;
  return meta->ChildJobIdOfTask(task_id);
}

std::vector<std::pair<array_task_id_t, job_id_t>>
ArrayManager::MaterializedChildren(job_id_t array_job_id) const {
  const auto* meta = FindMeta_(array_job_id);
  if (meta == nullptr) return {};
  return meta->MaterializedChildren();
}

// ----------------------------------------------------------------------------
// ArrayManager: registration + recovery
// ----------------------------------------------------------------------------

void ArrayManager::RegisterParent(JobInCtld* parent) {
  CRANE_ASSERT(parent != nullptr && parent->IsArrayParent());

  if (parent->qos.empty()) {
    parent->SetQos(parent->JobToCtld().qos());
  }

  job_id_t parent_id = parent->JobId();
  auto meta = std::unique_ptr<ArrayMeta>(new ArrayMeta(parent));

  // Recovery path: applying a terminal result persists Status/ExitCode/EndTime
  // and ArrayMaterializationComplete=true, but terminal_status_override_ and
  // parent_start_event_triggered_ are transient. Rebuild them so a later
  // BuildAggregateResult_ doesn't overwrite the persisted terminal status
  // with a child-aggregate. A terminal Status is sufficient: parents stay
  // Pending while running, until a terminal result is applied.
  if (IsFinishedStepStatus(parent->Status())) {
    meta->terminal_status_override_ =
        std::pair{parent->Status(), parent->ExitCode()};
    meta->parent_start_event_triggered_ = true;
    parent->SetArrayParentStarted(true);
  }

  m_metas_[parent_id] = std::move(meta);
}

bool ArrayManager::RestoreArrayChildren(
    const std::vector<EmbeddedDbClient::ArrayChildResult>& results,
    const std::vector<JobInCtld*>& pending_children) {
  for (const auto& row : results) {
    auto* meta = FindMeta_(row.parent_id);
    if (!meta || meta->Parent().JobDbId() != row.parent_db_id) return false;
    meta->TrackMaterialized(row.task_id, row.child_id);
    meta->terminal_results_[row.task_id] = {row.status, row.exit_code};
    if (row.start_time > 0) {
      meta->parent_start_event_triggered_ = true;
      meta->MutableParent().SetArrayParentStarted(true);
    }
  }
  for (auto* child : pending_children) {
    auto* meta = FindMeta_(*child->ArrayJobId());
    if (!meta ||
        meta->Parent().JobDbId() != child->RuntimeAttr().array_parent_db_id())
      return false;
    meta->TrackMaterialized(child);
    meta->TrackUnfinishedChild(child->JobId());
  }
  return true;
}

CraneExpected<void> ArrayManager::BindRecoveredRunningChildrenForParent(
    job_id_t array_job_id, const std::vector<JobInCtld*>& children) {
  auto* meta = FindMeta_(array_job_id);
  if (meta == nullptr || meta->ParentPtr() == nullptr) {
    return std::unexpected(CraneErrCode::ERR_NON_EXISTENT);
  }

  for (JobInCtld* child : children) {
    if (child == nullptr || !child->IsArrayChild() ||
        !child->ArrayJobId().has_value() ||
        child->ArrayJobId().value() != array_job_id ||
        !child->ArrayTaskId().has_value() ||
        child->Status() == crane::grpc::JobStatus::Pending ||
        !ArrayUtil::ContainsTaskId(meta->Parent().JobToCtld().array_spec(),
                                   child->ArrayTaskId().value())) {
      return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
    }
  }

  bool materialization_complete = false;
  for (JobInCtld* child : children) {
    materialization_complete |= meta->TrackMaterialized(child);
    meta->TrackUnfinishedChild(child->JobId());
    meta->MarkParentStarted(child->StartTime());
  }

  if (materialization_complete) {
    if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
            0, meta->Parent().JobDbId(), meta->Parent().RuntimeAttr())) {
      CRANE_ERROR("Failed to persist recovered array parent #{} runtime attr.",
                  array_job_id);
    }
  }
  return {};
}

CraneExpected<void> ArrayManager::TrackRecoveredTerminalChild(
    JobInCtld* child) {
  if (child == nullptr || !child->IsArrayChild() ||
      !child->ArrayJobId().has_value()) {
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }

  auto task_id = child->ArrayTaskId();
  if (!task_id.has_value()) {
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }

  return TrackRecoveredTerminalChild(child->ArrayJobId().value(), *task_id,
                                     child->JobId());
}

CraneExpected<void> ArrayManager::TrackRecoveredTerminalChild(
    job_id_t array_job_id, array_task_id_t task_id, job_id_t child_job_id) {
  auto* meta = FindMeta_(array_job_id);
  if (meta == nullptr || meta->ParentPtr() == nullptr) {
    return std::unexpected(CraneErrCode::ERR_NON_EXISTENT);
  }
  if (!ArrayUtil::ContainsTaskId(meta->Parent().JobToCtld().array_spec(),
                                 task_id)) {
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }

  if (meta->TrackMaterialized(task_id, child_job_id)) {
    if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
            0, meta->Parent().JobDbId(), meta->Parent().RuntimeAttr())) {
      CRANE_ERROR("Failed to persist recovered array parent #{} runtime attr.",
                  array_job_id);
    }
  }
  return {};
}

void ArrayManager::RecoverAccountingForRegisteredParents() {
  for (const auto& [array_job_id, meta] : m_metas_) {
    if (meta == nullptr || meta->ParentPtr() == nullptr) continue;
    JobInCtld& parent = meta->MutableParent();
    // Array parents own submit-slot accounting for their effective concurrent
    // task limit. Array children do not allocate or release submit slots.
    uint32_t reserve_count =
        ArrayUtil::EffectiveRunLimit(parent.JobToCtld().array_spec());
    g_account_meta_container->MallocMetaSubmitResource(parent, reserve_count);
    g_account_meta_container->UserAddJob(parent.Username(), reserve_count);
  }
}

// ----------------------------------------------------------------------------
// ArrayManager: materialization
// ----------------------------------------------------------------------------

CraneExpected<void> ArrayManager::AdmitChildNoLock_(ArrayMeta& meta,
                                                    JobInCtld& child) {
  CRANE_ASSERT(meta.ParentPtr() != nullptr);
  CRANE_ASSERT(child.IsArrayChild() && child.ArrayJobId().has_value() &&
               child.ArrayJobId().value() == meta.Parent().JobId());
  auto& parent = meta.MutableParent();

  auto child_task_id = child.ArrayTaskId();
  bool mark_materialization_complete =
      child_task_id.has_value() &&
      meta.WillCompleteMaterializationAfter(child_task_id.value());

  std::vector<EmbeddedDbClient::ExtraVariableWrite> extra_writes;
  if (mark_materialization_complete) {
    parent.SetArrayMaterializationComplete(true);
    extra_writes.push_back({parent.JobDbId(), &parent.RuntimeAttr()});
  }

  std::vector<JobInCtld*> one{&child};
  // This embedded-DB API is used here only to allocate/persist
  // job_id/job_db_id for the materialized child. The child is never inserted
  // into the scheduler pending map; ScheduleThread_ immediately applies the
  // allocation and moves it into the running map.
  if (!g_embedded_db_client->AppendJobsToPendingAndAdvanceJobIds(
          one, extra_writes)) {
    CRANE_ERROR("Failed to persist array child for parent job #{}.",
                parent.JobId());
    if (mark_materialization_complete) {
      parent.SetArrayMaterializationComplete(false);
    }
    return std::unexpected(CraneErrCode::ERR_DB_INSERT_FAILED);
  }

  meta.TrackMaterialized(&child);
  return {};
}

// ----------------------------------------------------------------------------
// ArrayManager: finalize
// ----------------------------------------------------------------------------

void ArrayManager::TryFinalizeParentNoLock_(
    ArrayMeta* meta, std::vector<FinalizedArrayParent>* final_parents,
    const std::unordered_set<JobInCtld*>& final_jobs) {
  if (meta == nullptr || meta->ParentPtr() == nullptr) return;

  if (!ArrayMaterializationComplete_(meta->Parent()) ||
      meta->UnfinishedChildCount() != 0) {
    return;
  }

  auto& parent = meta->MutableParent();
  job_id_t array_job_id = parent.JobId();
  auto [final_status, final_exit_code] =
      BuildAggregateResult_(*meta, final_jobs);
  parent.SetStatus(final_status);
  parent.SetExitCode(final_exit_code);
  absl::Time end_time = absl::Now();
  if (meta->TerminalStatusOverride().has_value() ||
      final_status == crane::grpc::JobStatus::Cancelled)
    meta->MarkParentStarted(end_time);
  parent.SetEndTime(end_time);

  parent.TriggerTerminalDependencyEvents(parent.EndTime());

  // Array children do not own submit slots; release the parent's reservation
  // only when the whole array parent finalizes.
  g_account_meta_container->FreeMetaSubmitResource(
      parent, ArrayUtil::EffectiveRunLimit(parent.JobToCtld().array_spec()));

  auto meta_it = m_metas_.find(array_job_id);
  if (meta_it == m_metas_.end()) return;

  if (final_parents != nullptr) {
    final_parents->push_back(FinalizedArrayParent{
        /*parent_job=*/nullptr, /*array_job_id=*/array_job_id});
  }
  m_metas_.erase(meta_it);
}

ArrayManager::FinishedParentResult ArrayManager::ApplyParentTerminalResult(
    job_id_t parent_job_id, absl::Time end_time) {
  FinishedParentResult result;
  auto meta_it = m_metas_.find(parent_job_id);
  if (meta_it == m_metas_.end()) return result;

  ArrayMeta* meta = meta_it->second.get();
  if (meta == nullptr || meta->ParentPtr() == nullptr) {
    return result;
  }
  result.parent_found = true;
  const auto& unfinished_child_job_ids = meta->UnfinishedChildJobIds();
  result.unfinished_child_job_ids.assign(unfinished_child_job_ids.begin(),
                                         unfinished_child_job_ids.end());

  meta->ApplyTerminalResult(end_time);
  if (!g_embedded_db_client->UpdateRuntimeAttrOfJobIfExists(
          0, meta->Parent().JobDbId(), meta->Parent().RuntimeAttr())) {
    CRANE_ERROR("Failed to persist finished array parent #{} runtime attr.",
                parent_job_id);
  }

  if (meta->UnfinishedChildCount() != 0) {
    return result;
  }

  auto& parent = meta->MutableParent();
  parent.TriggerTerminalDependencyEvents(parent.EndTime());

  g_account_meta_container->FreeMetaSubmitResource(
      parent, ArrayUtil::EffectiveRunLimit(parent.JobToCtld().array_spec()));

  result.final_parents.push_back(FinalizedArrayParent{
      /*parent_job=*/nullptr, /*array_job_id=*/parent_job_id});
  m_metas_.erase(meta_it);
  return result;
}

std::vector<ArrayManager::FinalizedArrayParent>
ArrayManager::TryFinalizeParentIfComplete(job_id_t parent_job_id) {
  std::vector<FinalizedArrayParent> final_parents;
  auto* meta = FindMeta_(parent_job_id);
  if (meta == nullptr) return final_parents;
  TryFinalizeParentNoLock_(meta, &final_parents);
  return final_parents;
}

std::vector<job_id_t> ArrayManager::UnfinishedChildJobIdsForParent(
    job_id_t parent_job_id) const {
  const auto* meta = FindMeta_(parent_job_id);
  if (meta == nullptr) return {};
  const auto& unfinished_child_job_ids = meta->UnfinishedChildJobIds();
  return {unfinished_child_job_ids.begin(), unfinished_child_job_ids.end()};
}

// ----------------------------------------------------------------------------
// ArrayManager: lifecycle
// ----------------------------------------------------------------------------

std::vector<ArrayManager::FinalizedArrayParent> ArrayManager::OnChildTerminal(
    JobInCtld* child, const std::unordered_set<JobInCtld*>& final_jobs) {
  std::vector<FinalizedArrayParent> final_parents;
  CRANE_ASSERT(child != nullptr && child->IsArrayChild() &&
               child->ArrayJobId().has_value());
  auto* meta = FindMeta_(child->ArrayJobId().value());
  if (meta == nullptr) return final_parents;
  meta->terminal_results_[*child->ArrayTaskId()] = {child->Status(),
                                                    child->ExitCode()};
  meta->OnChildTerminal(child->JobId());
  TryFinalizeParentNoLock_(meta, &final_parents, final_jobs);
  return final_parents;
}

void ArrayManager::RecordParentTerminalResult(job_id_t array_job_id,
                                              crane::grpc::JobStatus status,
                                              uint32_t exit_code) {
  auto* meta = FindMeta_(array_job_id);
  if (meta == nullptr) return;
  meta->RecordTerminalResult(status, exit_code);
}

bool ArrayManager::IsRegisteredParent(job_id_t array_job_id) const {
  return FindMeta_(array_job_id) != nullptr;
}

// ----------------------------------------------------------------------------
// ArrayManager: scheduler-loop entry points
// ----------------------------------------------------------------------------

std::vector<ArrayManager::FinalizedArrayParent>
ArrayManager::FinalizeAllCompletedParents() {
  std::vector<FinalizedArrayParent> final_parents;

  // TryFinalizeParentNoLock_ erases from m_metas_, so snapshot the candidate
  // ids first to avoid mutating the map during iteration.
  std::vector<job_id_t> candidates;
  candidates.reserve(m_metas_.size());
  for (const auto& [array_job_id, meta] : m_metas_) {
    if (ArrayMaterializationComplete_(meta->Parent())) {
      candidates.push_back(array_job_id);
    }
  }
  for (job_id_t array_job_id : candidates) {
    TryFinalizeParentNoLock_(FindMeta_(array_job_id), &final_parents);
  }
  return final_parents;
}

ArrayManager::ParentMaterializationDecision
ArrayManager::PrepareParentForMaterialization(const JobInCtld& parent,
                                              absl::Time now) {
  ParentMaterializationDecision decision;
  const auto* meta = FindMeta_(parent.JobId());
  if (meta == nullptr) {
    decision.pending_reason = "";
    return decision;
  }

  auto reason = meta->SpawnBlockReason(now);
  if (!reason.has_value()) {
    decision.can_materialize = true;
  } else {
    decision.pending_reason = std::move(*reason);
  }
  return decision;
}

std::unique_ptr<JobInCtld> ArrayManager::MaterializeChildForAllocation(
    JobInCtld* parent, absl::Time now) {
  if (parent == nullptr || !parent->IsArrayParent()) return nullptr;
  auto* meta = FindMeta_(parent->JobId());
  if (meta == nullptr || meta->ParentPtr() == nullptr) return nullptr;
  if (meta->SpawnBlockReason(now).has_value()) return nullptr;

  auto next_task_id = meta->NextMaterializableTaskId();
  if (!next_task_id.has_value()) return nullptr;
  auto child = meta->BuildChild(*next_task_id);
  if (child == nullptr) return nullptr;

  auto admit = AdmitChildNoLock_(*meta, *child);
  if (!admit.has_value()) {
    CRANE_ERROR("Failed to admit array child task {} for parent job #{}: {}.",
                child->ArrayTaskId().value_or(0), parent->JobId(),
                CraneErrStr(admit.error()));
    return nullptr;
  }

  // Child skips the pending phase: materialization is only called
  // when NodeSelect has already given the parent an allocation.
  meta->TrackUnfinishedChild(child->JobId());
  return child;
}

bool ArrayManager::OnChildStarted(JobInCtld* child) {
  if (child == nullptr || !child->IsArrayChild() ||
      !child->ArrayJobId().has_value()) {
    return false;
  }
  auto* meta = FindMeta_(child->ArrayJobId().value());
  if (meta == nullptr || meta->ParentPtr() == nullptr) return false;
  return meta->MarkParentStarted(child->StartTime());
}

// ----------------------------------------------------------------------------
// ArrayManager: resolve
// ----------------------------------------------------------------------------

ArrayManager::JobIdSelectorResolution ArrayManager::ResolveJobIdSelector(
    const crane::grpc::JobIdSelector& selector) const {
  std::unordered_set<step_id_t> steps(selector.steps().begin(),
                                      selector.steps().end());
  job_id_t job_id = selector.job_id();

  if (!selector.has_array_task_id()) {
    return {JobIdSelectorResolution::Resolved{.job_id = job_id,
                                              .steps = std::move(steps)}};
  }

  array_task_id_t array_task_id = selector.array_task_id();
  JobIdSelectorResolution unresolved{UnresolvedSelector{
      .job_id = job_id,
      .array_task_id = array_task_id,
      .reason = "Job not found",
  }};

  const auto* meta = FindMeta_(job_id);
  if (meta == nullptr || meta->ParentPtr() == nullptr) return unresolved;

  const auto& array_spec = meta->Parent().JobToCtld().array_spec();
  if (!ArrayUtil::ContainsTaskId(array_spec, array_task_id)) return unresolved;

  auto child_job_id = meta->ChildJobIdOfTask(array_task_id);
  if (!child_job_id.has_value()) return unresolved;

  return {JobIdSelectorResolution::Resolved{
      .job_id = *child_job_id,
      .steps = std::move(steps),
      .array_origin = std::pair{job_id, array_task_id}}};
}

// ----------------------------------------------------------------------------
// ArrayManager: persistence / plugin static helpers
// ----------------------------------------------------------------------------

crane::grpc::JobInEmbeddedDb ArrayManager::BuildFinalParentRecord_(
    const JobInCtld& array_parent) {
  crane::grpc::JobInEmbeddedDb record;
  *record.mutable_job_to_ctld() = array_parent.JobToCtld();
  *record.mutable_runtime_attr() = array_parent.RuntimeAttr();
  record.mutable_runtime_attr()->set_job_id(array_parent.JobId());
  record.mutable_runtime_attr()->set_job_db_id(array_parent.JobDbId());
  return record;
}

void ArrayManager::CallPluginHookForFinalParents_(
    const std::vector<FinalizedArrayParent>& parents) {
  if (!g_config.Plugin.Enabled || parents.empty()) return;

  std::vector<crane::grpc::JobInfo> jobs_post_comp;
  jobs_post_comp.reserve(parents.size());
  for (const auto& parent : parents) {
    if (parent.parent_job == nullptr) continue;
    crane::grpc::JobInfo t;
    parent.parent_job->SetFieldsOfJobInfo(&t);
    jobs_post_comp.emplace_back(std::move(t));
  }
  g_plugin_client->EndHookAsync(std::move(jobs_post_comp));
}

bool ArrayManager::CommitTerminal(
    EmbeddedDbClient::TerminalBatch& batch,
    const std::unordered_set<JobInCtld*>& finished_jobs,
    const std::vector<job_id_t>& cancelled_parents,
    std::vector<FinalizedArrayParent>* finalized, bool recover) {
  struct Settlement {
    std::vector<JobInCtld*> children;
    std::optional<crane::grpc::RuntimeAttrOfJob> parent;
    bool finalize{false};
  };
  std::unordered_map<job_id_t, Settlement> changes;
  for (auto* job : finished_jobs) {
    if (auto parent = job->ArrayJobId())
      changes[*parent].children.push_back(job);
  }
  for (auto id : cancelled_parents) changes.try_emplace(id);
  if (recover) {
    for (const auto& [id, meta] : m_metas_) changes.try_emplace(id);
  }
  const auto now = absl::Now();
  for (auto& [id, change] : changes) {
    auto* meta = FindMeta_(id);
    if (!meta) {
      if (change.children.empty()) continue;
      CRANE_ERROR("Cannot settle array child for missing parent #{}", id);
      return false;
    }
    auto& parent = meta->MutableParent();
    size_t ending = 0;
    for (auto* child : change.children) {
      if (meta->UnfinishedChildJobIds().contains(child->JobId())) ++ending;
    }
    change.finalize = ArrayMaterializationComplete_(parent) &&
                      ending == meta->UnfinishedChildCount();
    if (!change.finalize && !meta->TerminalStatusOverride()) continue;
    auto record = BuildFinalParentRecord_(parent);
    auto* attr = record.mutable_runtime_attr();
    auto [status, code] = BuildAggregateResult_(*meta, finished_jobs);
    if (!IsFinishedStepStatus(parent.Status())) {
      attr->set_status(status);
      attr->set_exit_code(code);
      attr->mutable_end_time()->set_seconds(absl::ToUnixSeconds(now));
      if (!meta->ParentStartEventTriggered() &&
          (meta->TerminalStatusOverride() ||
           status == crane::grpc::Cancelled)) {
        attr->set_array_parent_started(true);
        *attr->mutable_start_time() = attr->end_time();
      }
    }
    change.parent = *attr;
    if (change.finalize)
      batch.jobs.push_back(std::move(record));
    else
      batch.active_jobs.push_back(*attr);
  }
  if (!g_embedded_db_client->CommitTerminal(batch)) return false;
  for (const auto& [id, change] : changes) {
    auto* meta = FindMeta_(id);
    if (!meta) continue;
    for (auto* child : change.children) {
      meta->terminal_results_[*child->ArrayTaskId()] = {child->Status(),
                                                        child->ExitCode()};
      meta->OnChildTerminal(child->JobId());
    }
    if (!change.parent) continue;
    auto& parent = meta->MutableParent();
    const auto& attr = *change.parent;
    if (attr.array_parent_started() && !meta->ParentStartEventTriggered())
      meta->MarkParentStarted(
          absl::FromUnixSeconds(attr.start_time().seconds()));
    parent.SetStatus(attr.status());
    parent.SetExitCode(attr.exit_code());
    parent.SetEndTimeByUnixSecond(attr.end_time().seconds());
    if (!change.finalize) continue;
    parent.TriggerTerminalDependencyEvents(parent.EndTime());
    g_account_meta_container->FreeMetaSubmitResource(
        parent, ArrayUtil::EffectiveRunLimit(parent.JobToCtld().array_spec()));
    finalized->push_back({nullptr, id});
    m_metas_.erase(id);
  }
  return true;
}

void ArrayManager::ProcessFinalParents(
    const std::vector<FinalizedArrayParent>& parents) {
  CallPluginHookForFinalParents_(parents);
}

}  // namespace Ctld
