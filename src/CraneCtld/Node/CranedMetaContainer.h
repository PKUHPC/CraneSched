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

#include "CtldPublicDefs.h"
// Precompiled header comes first!

#include <thread>

#include "Node/NodeDefs.h"
#include "crane/AtomicHashMap.h"
#include "crane/Lock.h"
#include "crane/Pointer.h"

namespace Ctld {

class CranedMetaContainer final {
 public:
  template <typename K, typename V,
            typename Hash = absl::container_internal::hash_default_hash<K>>
  using HashMap = absl::flat_hash_map<K, V, Hash>;

  template <typename K,
            typename Hash = absl::container_internal::hash_default_hash<K>>
  using HashSet = absl::flat_hash_set<K, Hash>;

  template <typename K, typename V>
  using TreeMap = absl::btree_map<K, V>;

  template <typename K>
  using TreeSet = absl::btree_set<K>;

  using AllPartitionsMetaAtomicMap =
      util::AtomicHashMap<HashMap, PartitionId, PartitionMeta>;
  using AllPartitionsMetaRawMap = AllPartitionsMetaAtomicMap::RawMap;

  /**
   * A map from CranedId to global craned information
   */
  using CranedMetaAtomicMap =
      util::AtomicHashMap<HashMap, CranedId, CranedMeta>;
  using CranedMetaRawMap = CranedMetaAtomicMap::RawMap;

  using AllPartitionsMetaMapConstPtr =
      util::ScopeConstSharedPtr<AllPartitionsMetaRawMap, util::rw_mutex>;
  using CranedMetaMapConstPtr =
      util::ScopeConstSharedPtr<CranedMetaRawMap, util::rw_mutex>;
  using CranedMetaMapPtr = CranedMetaAtomicMap::MapSharedPtr;

  using PartitionMetaPtr =
      util::ManagedScopeExclusivePtr<PartitionMeta,
                                     AllPartitionsMetaAtomicMap::CombinedLock>;
  using CranedMetaPtr =
      util::ManagedScopeExclusivePtr<CranedMeta,
                                     CranedMetaAtomicMap::CombinedLock>;

  CranedMetaContainer() = default;
  ~CranedMetaContainer() {
    if (m_node_state_flush_thread_.joinable()) {
      {
        absl::MutexLock lock(&m_node_state_mtx_);
        m_node_state_flush_stop_ = true;
      }
      m_node_state_flush_thread_.join();
    }
  }

  void InitFromConfig(const Config& config);
  void ShutdownNodeStatePersistence();

  void AddDedicatedResource(const CranedId& node_id,
                            const DedicatedResourceInNode& resource);

  crane::grpc::QueryCranedInfoReply QueryAllCranedInfo();

  crane::grpc::QueryCranedInfoReply QueryCranedInfo(const CranedId& node_name);

  crane::grpc::QueryPartitionInfoReply QueryAllPartitionInfo();

  void UpdateNodeTelemetry(const crane::grpc::CranedPingRequest& request);

  crane::grpc::QueryPartitionInfoReply QueryPartitionInfo(
      const PartitionId& partition_name);

  crane::grpc::QueryClusterInfoReply QueryClusterInfo(
      const crane::grpc::QueryClusterInfoRequest& request,
      const AllocationCleanupMap& cleanup_jobs = {});

  crane::grpc::ModifyCranedStateReply ChangeNodeState(
      const crane::grpc::ModifyCranedStateRequest& request);

  bool UpdateNodeDrainState(const std::string& craned_id, bool is_drain,
                            const std::string& reason);

  // Isolate a node after a confirmed node-level launch fault even if craned is
  // currently disconnected so the drain persists across CranedUp reconnects.
  bool DrainNodeForFault(const std::string& craned_id,
                         const std::string& reason);

  bool UpdateNodePowerState(const CranedId& craned_id,
                            crane::grpc::CranedPowerState state);

  std::expected<CranedId, std::string> MatchFutureNode(
      const crane::grpc::FutureNodeCandidate& request,
      const std::string& craned_addr);

  crane::grpc::DynamicNodeDefinition GetNodeDefinition(
      const CranedId& craned_id);

  crane::grpc::CreateNodesReply CreateNodes(
      const crane::grpc::CreateNodesRequest& request);

  crane::grpc::DeleteNodesReply DeleteNodes(
      const crane::grpc::DeleteNodesRequest& request);

  CraneExpected<void> ModifyPartitionAcl(
      const std::string& partition_name, bool is_allowed_list,
      std::unordered_set<std::string>&& accounts);

  void ResetAllPartitionAcls(bool reload_from_config);

  CraneExpected<void> CheckIfAccountIsAllowedInPartition(
      const std::string& partition_name, const std::string& account_name);

  std::shared_ptr<const CpuNumaMap> CranedUp(
      const CranedId& craned_id,
      const crane::grpc::CranedRemoteMeta& remote_meta);

  void CranedDown(const CranedId& craned_id);

  bool CheckCranedOnline(const CranedId& craned_id);

  int GetOnlineCranedCount();

  PartitionMetaPtr GetPartitionMetasPtr(const PartitionId& partition_id);

  CranedMetaPtr GetCranedMetaPtr(const CranedId& craned_id);

  AllPartitionsMetaMapConstPtr GetAllPartitionsMetaMapConstPtr();

  CranedMetaMapConstPtr GetCranedMetaMapConstPtr();

  CranedMetaMapPtr GetCranedMetaMapPtr();

  bool CheckCranedAllowed(const std::string& hostname) {
    return craned_meta_map_.Contains(hostname);
  };

  void MallocResourceFromNode(CranedId node_id, job_id_t job_id,
                              const ResourceV3& resources);

  void FreeResourceFromNode(CranedId craned_id, uint32_t job_id);

  // TODO: Move to Reservation Mini-Scheduler. Craned only use LogicalPartition.
  using ResvMetaAtomicMap = util::AtomicHashMap<HashMap, std::string, ResvMeta>;
  using ResvMetaRawMap = ResvMetaAtomicMap::RawMap;

  using ResvMetaMapConstPtr =
      util::ScopeConstSharedPtr<ResvMetaRawMap, util::rw_mutex>;

  using ResvMetaMapPtr = ResvMetaAtomicMap::MapSharedPtr;

  using ResvMetaMapExclusivePtr = ResvMetaAtomicMap::MapExclusivePtr;

  using ResvMetaPtr =
      util::ManagedScopeExclusivePtr<ResvMeta, ResvMetaAtomicMap::CombinedLock>;

  crane::grpc::QueryReservationInfoReply QueryAllResvInfo();

  crane::grpc::QueryReservationInfoReply QueryResvInfo(const ResvId& resv_name);

  ResvMetaPtr GetResvMetaPtr(const ResvId& name);

  ResvMetaMapConstPtr GetResvMetaMapConstPtr();

  ResvMetaMapPtr GetResvMetaMapPtr();

  ResvMetaMapExclusivePtr GetResvMetaMapExclusivePtr();

  void MallocResourceFromResv(ResvId resv_id, uint64_t creation_order,
                              job_id_t job_id, const ResourceV3& res);

  void FreeResourceFromResv(ResvId resv_id, uint64_t creation_order,
                            job_id_t job_id);

  bool RestoreReservation(const crane::grpc::CreateReservationRequest& request);

  // Hold the running-job lock through this check and the end-time update.
  CraneRichError CheckReservationEndTime(const ResvId& reservation,
                                         uint64_t creation_order,
                                         const ResourceV3& allocation,
                                         absl::Time old_end,
                                         absl::Time new_end);

  // Store Resource reduction events happened during scheduling here.
  // Cases:
  // 1. Craned node down/drain: resources on nodes are reduced.
  // 2. Reservation created: resources on nodes are reduced.
  // 3. Reservation deleted: resources in reservation are reduced.
  // 4. Reservation modified: resources in old reservation and
  // on nodes of new reservation are reduced.
  struct ResReduceEvent {
    // Down/Drain invalidates every resource domain on the node for this cycle,
    // even if its reservation window changes or the node recovers before
    // commit.
    bool node_unavailable{false};
    // Events are discarded after each scheduling cycle, so the reservation
    // name is sufficient; reuse can only conservatively defer a job one cycle.
    // No reservation identifies public partition resources.
    std::optional<ResvId> reservation;
    absl::Time reduce_time{absl::InfiniteFuture()};
    std::vector<CranedId> affected_nodes;
  };

  void LockResReduceEvents() { m_res_reduce_events_mtx_.Lock(); }
  void UnlockResReduceEvents() { m_res_reduce_events_mtx_.Unlock(); }
  void AddResReduceEventsAndUnlock(std::vector<ResReduceEvent>&& events) {
    if (logging_enabled) {
      m_res_reduce_events_.insert(m_res_reduce_events_.end(),
                                  std::make_move_iterator(events.begin()),
                                  std::make_move_iterator(events.end()));
    }
    UnlockResReduceEvents();
  }
  const std::vector<ResReduceEvent>& LockAndGetResReduceEvents() {
    LockResReduceEvents();
    return m_res_reduce_events_;
  }
  void StopLoggingAndUnlock() {
    m_res_reduce_events_.clear();
    logging_enabled = false;
    UnlockResReduceEvents();
  }
  void StartLogging() {
    absl::MutexLock lk(&m_res_reduce_events_mtx_);
    logging_enabled = true;
  }

 private:
  // In this part of code, the following lock sequence MUST be held
  // to avoid deadlock:
  // 1. lock elements in partition_meta_map_
  // 2. lock elements in craned_meta_map_
  // 3. unlock elements in craned_meta_map_
  // 4. unlock elements in partition_meta_map_
  CranedMetaAtomicMap craned_meta_map_;
  AllPartitionsMetaAtomicMap partition_meta_map_;

  // TODO: Move to Reservation Logical Partition.
  ResvMetaAtomicMap resv_meta_map_;

  std::list<PartitionId> GetNodePartitions_(const CranedId& node_id);
  crane::grpc::DynamicNodeDefinition NodeDefinition_(const CranedMeta& node);
  std::string ValidateNodeDefinition_(
      const crane::grpc::DynamicNodeDefinition& definition);
  // The caller refreshes the partition node lists after inserting a batch.
  void InsertDynamicNode_(const crane::grpc::DynamicNodeDefinition& definition);
  void RefreshPartitionNodeLists_(const TreeSet<PartitionId>& part_ids);
  // The keeper lifecycle lock must be held throughout the batch operation.
  // Returns one error per id, empty on success.
  std::vector<std::string> DeleteOrResetNodes_(
      const google::protobuf::RepeatedPtrField<std::string>& ids,
      bool reset_to_future);
  bool SaveNodeState_(const crane::grpc::NodeStateSnapshot& snapshot,
                      bool* dir_synced = nullptr);
  void RestoreNodeState_();
  void StartNodeStateFlushThread_();
  void NodeStateFlushLoop_();
  void RebuildRuntimeStateIndexLocked_()
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(m_node_state_mtx_);
  void CommitPersistedNodesLocked_(
      crane::grpc::NodeStateSnapshot&& snapshot, uint64_t base_version,
      bool dir_synced, const HashSet<CranedId>* erased_runtime_ids = nullptr)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(m_node_state_mtx_);
  // Updates the in-memory persisted runtime state for a single node.
  // Acquires m_node_state_mtx_ as a strict leaf lock (no disk I/O).
  bool SyncNodeRuntimeState_(const CranedMeta& node);
  // Flushes any unpersisted node state snapshot to disk under
  // m_node_state_io_mtx_ without holding m_node_state_mtx_ during I/O.
  bool FlushNodeState_();

  // Serializes filesystem writes to .nodes; always ordered before
  // m_node_state_mtx_ and never acquired inside SyncNodeRuntimeState_.
  absl::Mutex m_node_state_io_mtx_;
  absl::Mutex m_node_state_mtx_;
  crane::grpc::NodeStateSnapshot m_node_state_
      ABSL_GUARDED_BY(m_node_state_mtx_);
  HashMap<std::string, int> m_runtime_state_index_
      ABSL_GUARDED_BY(m_node_state_mtx_);
  uint64_t m_node_state_version_ ABSL_GUARDED_BY(m_node_state_mtx_){0};
  uint64_t m_node_state_flushed_version_ ABSL_GUARDED_BY(m_node_state_mtx_){0};
  bool m_node_state_flush_stop_ ABSL_GUARDED_BY(m_node_state_mtx_){false};
  std::thread m_node_state_flush_thread_;

 private:  // Helper functions
  // Whether node_hostname is already the NodeName or NodeHostname of a node
  // other than craned_id.
  bool NodeHostnameConflicts_(const CranedId& craned_id,
                              const std::string& node_hostname);

  // Mark a FUTURE node as mapped, record the craned address, register its
  // NodeHostname alias and add the node's resource to its partitions. The
  // keeper lifecycle lock must be held.
  void ClaimFutureNode_(const CranedId& craned_id,
                        const std::string& node_hostname,
                        const std::string& node_addr);

  void LoadPartitionAclFromConfig_(const std::string& part_name,
                                   PartitionGlobalMeta& meta);

  void SetGrpcCranedInfoByCranedMeta_(const CranedMeta& craned_meta,
                                      crane::grpc::CranedInfo* craned_info);

  void SetGrpcPartitionInfoByPartitionMeta_(const PartitionMeta& meta,
                                            crane::grpc::PartitionInfo* info);

  void SetGrpcReservationInfoByResvMeta_(const ResvMeta& meta,
                                         crane::grpc::ReservationInfo* info);

  std::vector<ResReduceEvent> m_res_reduce_events_
      ABSL_GUARDED_BY(m_res_reduce_events_mtx_);
  bool logging_enabled{false};
  absl::Mutex
      m_res_reduce_events_mtx_;  // lock before get resv_meta & craned_meta
};

}  // namespace Ctld

inline std::unique_ptr<Ctld::CranedMetaContainer> g_meta_container;
