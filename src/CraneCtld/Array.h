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

#pragma once

#include "CtldPublicDefs.h"
// Precompiled header comes first!

#include <absl/container/flat_hash_map.h>
#include <absl/container/flat_hash_set.h>
#include <absl/time/time.h>

#include <memory>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "protos/Crane.pb.h"
#include "protos/PublicDefs.pb.h"

namespace Ctld {

// Array lifecycle invariants:
//   1. The array parent is the only control entity. It stays in the scheduler
//      pending map and owns deadline/dependency/summary/final state.
//   2. A materialized array child is a normal real job with its own
//      job_id/job_db_id/status and lives in the running map, or the pending
//      map while waiting for requeue. It remains tracked until final
//      completion.
//   3. Unmaterialized tasks exist only in ArraySpec. They are not queried,
//      cancelled, modified, or persisted as virtual jobs.
//   4. ArrayManager exposes lifecycle events. Scheduler code should not drive
//      task iteration or parent finalization in multiple steps.
//   5. ArrayMeta owns the state and behavior of one array parent.
class ArrayMeta {
 public:
  ~ArrayMeta() = default;

 private:
  friend class ArrayManager;

  explicit ArrayMeta(JobInCtld* parent_job);

  const JobInCtld& Parent() const { return *parent_job_; }
  JobInCtld& MutableParent() { return *parent_job_; }
  JobInCtld* ParentPtr() const { return parent_job_; }

  // Materialization bookkeeping (task_id -> child job id).
  std::optional<job_id_t> ChildJobIdOfTask(array_task_id_t task_id) const;

  std::optional<crane::grpc::ArraySpec> RemainingTaskSpec() const;
  std::vector<std::pair<array_task_id_t, job_id_t>> MaterializedChildren()
      const;

  std::optional<array_task_id_t> NextMaterializableTaskId() const;
  uint32_t AvailableMaterializeCount() const;
  bool WillCompleteMaterializationAfter(array_task_id_t task_id) const;
  std::unique_ptr<JobInCtld> BuildChild(array_task_id_t task_id) const;

  size_t UnfinishedChildCount() const {
    return unfinished_child_job_ids_.size();
  }
  const absl::flat_hash_set<job_id_t>& UnfinishedChildJobIds() const {
    return unfinished_child_job_ids_;
  }
  bool ParentStartEventTriggered() const {
    return parent_start_event_triggered_;
  }
  std::optional<std::pair<crane::grpc::JobStatus, uint32_t>>
  TerminalStatusOverride() const {
    return terminal_status_override_;
  }

  // Returns true if this child completes materialization for the array parent.
  bool TrackMaterialized(JobInCtld* child);
  // Returns true if this task completes materialization for the array parent.
  bool TrackMaterialized(array_task_id_t task_id, job_id_t child_job_id);
  void TrackUnfinishedChild(job_id_t child_job_id);
  void OnChildTerminal(job_id_t child_job_id);
  // Returns true if the parent start event is triggered by this call.
  bool MarkParentStarted(absl::Time start_time);
  bool ParentStartPersisted() const { return parent_start_persisted_; }
  void SetParentStartPersisted(bool persisted) {
    parent_start_persisted_ = persisted;
  }
  // Returns true if parent runtime_attr changed and should be persisted.
  bool RecordRecoveredParentStart(absl::Time start_time);
  void RecordTerminalResult(crane::grpc::JobStatus status, uint32_t exit_code);
  void ApplyTerminalResult(absl::Time end_time);
  // Returns nullopt if another child can spawn; otherwise returns the pending
  // reason, which may be empty when no user-facing reason should be shown.
  std::optional<std::string> SpawnBlockReason(absl::Time now) const;

  JobInCtld* parent_job_{nullptr};
  // Greatest task id that has ever been materialized (in task-id space, not
  // index space). Zero-initialized is fine because task ids start at
  // array_spec.start() >= 0; we use std::optional semantics via
  // has_any_materialized_.
  array_task_id_t max_materialized_task_id_{0};
  bool has_any_materialized_{false};
  absl::flat_hash_map<array_task_id_t, job_id_t> child_job_id_by_task_id_;
  absl::flat_hash_set<job_id_t> unfinished_child_job_ids_;
  bool parent_start_event_triggered_{false};
  bool parent_start_persisted_{false};
  std::optional<std::pair<crane::grpc::JobStatus, uint32_t>>
      terminal_status_override_;
};

namespace ArrayUtil {
uint32_t Stride(const crane::grpc::ArraySpec& array_spec);
uint32_t TaskCount(const crane::grpc::ArraySpec& array_spec);
uint32_t EffectiveRunLimit(const crane::grpc::ArraySpec& array_spec);
bool ContainsTaskId(const crane::grpc::ArraySpec& array_spec,
                    array_task_id_t task_id);
uint32_t TaskIdByIndex(const crane::grpc::ArraySpec& array_spec,
                       uint32_t index);
}  // namespace ArrayUtil

// ArrayManager owns array parent metas and exposes event-style lifecycle
// operations to the scheduler. All instance methods require the scheduler's
// pending-job-map mutex held by the caller, unless noted otherwise.
class ArrayManager {
 public:
  struct FinalizedArrayParent {
    // Scheduler fills `parent_job` by moving the parent unique_ptr out of the
    // pending map before ProcessFinalParents runs.
    std::unique_ptr<JobInCtld> parent_job;
    job_id_t array_job_id{0};
  };

  // Only array-task selectors can fail to resolve; plain job_id selectors
  // pass through unconditionally. So an unresolved entry always carries the
  // array_task_id the user asked for.
  struct UnresolvedSelector {
    job_id_t job_id{0};
    array_task_id_t array_task_id{0};
    std::string reason;
  };

  // Per-selector resolution result. Callers compose a range of these via
  // views (transform / filter / for_each) to derive the maps they need; no
  // aggregate type is exposed by ArrayManager.
  struct JobIdSelectorResolution {
    struct Resolved {
      // Child job id for resolved array tasks, otherwise the plain job_id.
      job_id_t job_id{0};
      std::unordered_set<step_id_t> steps;
      // Set only for resolved array tasks: maps the child job back to the
      // (array_parent_id, array_task_id) the user originally asked for.
      std::optional<std::pair<job_id_t, array_task_id_t>> array_origin;
    };
    std::variant<Resolved, UnresolvedSelector> outcome;
  };

  struct ParentMaterializationDecision {
    bool can_materialize{false};
    uint32_t max_materialize_count{0};
    std::string pending_reason;
  };

  struct FinishedParentResult {
    bool parent_found{false};
    std::vector<job_id_t> unfinished_child_job_ids;
    std::vector<FinalizedArrayParent> final_parents;
  };

  ArrayManager() = default;

  void RegisterParent(JobInCtld* parent);
  CraneExpected<void> BindRecoveredRunningChildrenForParent(
      job_id_t array_job_id, const std::vector<JobInCtld*>& children);
  CraneExpected<void> TrackRecoveredTerminalChild(JobInCtld* child);
  CraneExpected<void> TrackRecoveredTerminalChild(
      job_id_t array_job_id, array_task_id_t task_id, job_id_t child_job_id,
      absl::Time start_time = absl::UnixEpoch());
  // Persists recovered parent start evidence and task materialization before a
  // recovery requeue overwrites the child's record. Unlike terminal tracking,
  // callers follow up with TrackRecoveredUnfinishedChild once requeue succeeds.
  CraneExpected<void> RecordRecoveredParentStartForChild(
      job_id_t array_job_id, array_task_id_t task_id, job_id_t child_job_id,
      absl::Time start_time = absl::UnixEpoch());
  void TrackRecoveredUnfinishedChild(job_id_t array_job_id,
                                     job_id_t child_job_id);
  void RecoverAccountingForRegisteredParents();

  bool IsRegisteredParent(job_id_t array_job_id) const;
  // Keep the first result and stop materialization, without changing the
  // parent's visible status/times or emitting dependency events.
  void RecordParentTerminalResult(job_id_t array_job_id,
                                  crane::grpc::JobStatus status,
                                  uint32_t exit_code);

  // Sweeps all registered parents and finalizes those whose materialization
  // and child execution have both completed. Used at recovery end to surface
  // parents whose children all reached terminal state in the previous run
  // (recovery uses TrackRecoveredTerminalChild, which does not fire
  // OnChildTerminal events).
  std::vector<FinalizedArrayParent> FinalizeAllCompletedParents();

  // Returns whether the parent can enter normal node selection and how many
  // children may be materialized in this tick.
  ParentMaterializationDecision PrepareParentForMaterialization(
      const JobInCtld& parent, absl::Time now);

  // Builds and persists the next real child(ren) for an already allocated
  // parent.
  std::unique_ptr<JobInCtld> MaterializeChildForAllocation(JobInCtld* parent,
                                                           absl::Time now);
  std::vector<std::unique_ptr<JobInCtld>> MaterializeChildrenForAllocation(
      JobInCtld* parent, size_t max_count, absl::Time now);

  // Called after a materialized child has successfully started.
  bool OnChildStarted(JobInCtld* child);
  // Retries persisting an already-started pending array parent before its
  // finishing child is purged from EmbeddedDB. Returns true when no retry is
  // needed or persistence succeeded; false when the caller should retain the
  // child record in EmbeddedDB for recovery replay.
  bool EnsureParentStartPersisted(job_id_t array_job_id);

  // Called when a materialized child reaches a terminal status.
  std::vector<FinalizedArrayParent> OnChildTerminal(
      JobInCtld* child, const std::unordered_set<JobInCtld*>& final_jobs);

  // Apply/persist the recorded result and finalize if no tracked child remains.
  // Otherwise the last child's completion performs finalization.
  FinishedParentResult ApplyParentTerminalResult(job_id_t parent_job_id,
                                                 absl::Time end_time);
  std::vector<FinalizedArrayParent> TryFinalizeParentIfComplete(
      job_id_t parent_job_id);

  // Materialized children awaiting terminal processing, including requeued
  // Pending children. Requeue does not remove a child from this set.
  std::vector<job_id_t> UnfinishedChildJobIdsForParent(
      job_id_t parent_job_id) const;

  std::optional<crane::grpc::ArraySpec> RemainingTaskSpec(
      job_id_t array_job_id) const;
  std::optional<job_id_t> MaterializedChildJobId(job_id_t array_job_id,
                                                 array_task_id_t task_id) const;
  std::vector<std::pair<array_task_id_t, job_id_t>> MaterializedChildren(
      job_id_t array_job_id) const;

  // Resolves a single JobIdSelector. Requires the scheduler's
  // pending-job-map mutex held by the caller (reads m_metas_).
  JobIdSelectorResolution ResolveJobIdSelector(
      const crane::grpc::JobIdSelector& selector) const;

  // Persistence / plugin hooks for final array parents.
  static void ProcessFinalParents(
      const std::vector<FinalizedArrayParent>& parents);

 private:
  ArrayMeta* FindMeta_(job_id_t array_job_id);
  const ArrayMeta* FindMeta_(job_id_t array_job_id) const;

  static bool ArrayMaterializationComplete_(const JobInCtld& parent);

  static CraneExpected<void> AdmitChildrenNoLock_(
      ArrayMeta* meta, const std::vector<std::unique_ptr<JobInCtld>>& children);

  void TryFinalizeParentNoLock_(
      ArrayMeta* meta, std::vector<FinalizedArrayParent>* final_parents,
      const std::unordered_set<JobInCtld*>& final_jobs = {});

  static std::pair<crane::grpc::JobStatus, uint32_t> BuildAggregateResult_(
      const ArrayMeta& meta, const std::unordered_set<JobInCtld*>& final_jobs);

  static crane::grpc::JobInEmbeddedDb BuildFinalParentRecord_(
      const JobInCtld& array_parent);
  static void CallPluginHookForFinalParents_(
      const std::vector<FinalizedArrayParent>& parents);
  static void PersistAndTransferParentsToMongodb_(
      const std::vector<FinalizedArrayParent>& parents);

  absl::flat_hash_map<job_id_t, std::unique_ptr<ArrayMeta>> m_metas_;
};

}  // namespace Ctld
