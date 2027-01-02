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

#include "Node/CranedMetaContainer.h"

#include <absl/strings/match.h>
#include <fcntl.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <map>
#include <set>

#include "JobScheduler.h"
#include "RpcService/CranedKeeper.h"
#include "crane/PluginClient.h"
#include "protos/PublicDefs.pb.h"
namespace Ctld {

namespace {

// Orders names by the value of their numeric parts: "n2" precedes "n10".
bool NaturalLess(std::string_view a, std::string_view b) {
  size_t i = 0, j = 0;
  while (i < a.size() && j < b.size()) {
    if (!absl::ascii_isdigit(a[i]) || !absl::ascii_isdigit(b[j])) {
      if (a[i] != b[j]) return a[i] < b[j];
      ++i;
      ++j;
      continue;
    }
    size_t i_end = std::min(a.find_first_not_of("0123456789", i), a.size());
    size_t j_end = std::min(b.find_first_not_of("0123456789", j), b.size());
    i = std::min(a.find_first_not_of('0', i), i_end);
    j = std::min(b.find_first_not_of('0', j), j_end);
    if (i_end - i != j_end - j) return i_end - i < j_end - j;
    if (int cmp = a.substr(i, i_end - i).compare(b.substr(j, j_end - j)))
      return cmp < 0;
    i = i_end;
    j = j_end;
  }
  if (i == a.size() && j == b.size()) return a < b;
  return i == a.size();
}

bool HasLegacyDedicatedShard(const ResourceInNodeV3& allocation) {
  return allocation.GetSharedDevices().empty() &&
         allocation.GetGres().name_type_slots_map.contains("shard");
}

ResourceInNodeV3 WithoutLegacyDedicatedShard(
    const ResourceInNodeV3& allocation) {
  ResourceInNodeV3 effective(allocation);
  effective.GetGres().name_type_slots_map.erase("shard");
  return effective;
}

void SetSharedDeviceCount(crane::grpc::SharedDeviceResource* device,
                          uint64_t count) {
  device->set_shard_count(count);
  device->set_quota_bytes(
      device->shard_total() == 0
          ? 0
          : count * (device->capacity_bytes() / device->shard_total()));
}

void HydrateSharedDevice(crane::grpc::SharedDeviceResource* target,
                         const crane::grpc::SharedDeviceResource& source,
                         uint64_t count) {
  *target = source;
  SetSharedDeviceCount(target, count);
}

void BlockSharedInventoryForLegacy(ResourceInNodeV3* available) {
  for (auto& [slot, device] : available->GetSharedDevices())
    SetSharedDeviceCount(&device, 0);
}

void RecomputeSharedAvailability(CranedMeta& node) {
  if (node.res_total.GetSharedDevices().empty()) return;

  bool legacy_owner = false;
  std::map<SlotId, uint64_t> shard_usage;
  std::set<SlotId> whole_gpu_usage;
  for (const auto& [job, allocation] : node.rn_job_res_map) {
    if (HasLegacyDedicatedShard(allocation)) {
      legacy_owner = true;
      continue;
    }
    for (const auto& [slot, device] : allocation.GetSharedDevices()) {
      if (device.shard_count() == 0) continue;
      auto [it, inserted] = shard_usage.emplace(slot, device.shard_count());
      if (!inserted) it->second += device.shard_count();
    }
    const auto gpu = allocation.GetGres().name_type_slots_map.find("gpu");
    if (gpu != allocation.GetGres().name_type_slots_map.end())
      for (const auto& [type, slots] : gpu->second.type_slots_map)
        whole_gpu_usage.insert(slots.begin(), slots.end());
  }

  auto& available = node.res_avail.GetSharedDevices();
  for (auto it = available.begin(); it != available.end();) {
    if (!node.res_total.GetSharedDevices().contains(it->first))
      it = available.erase(it);
    else
      ++it;
  }
  for (const auto& [slot, total_device] : node.res_total.GetSharedDevices()) {
    auto& device = available[slot];
    device = total_device;
    uint64_t count = total_device.shard_total();
    if (legacy_owner || whole_gpu_usage.contains(slot)) {
      count = 0;
    } else if (auto it = shard_usage.find(slot); it != shard_usage.end()) {
      count = it->second >= count ? 0 : count - it->second;
    }
    SetSharedDeviceCount(&device, count);
  }
  node.res_avail.SetSharedInventory(true);
}

bool HasNonDefaultRuntimeState(const CranedMeta& node) {
  return node.drain || !node.state_reason.empty() ||
         node.state_reason_uid.has_value() ||
         node.state_reason_time != absl::UnixEpoch() || node.has_registered ||
         node.outage.has_value() ||
         node.power_state != crane::grpc::CRANE_POWER_IDLE;
}

crane::grpc::NodeRuntimeState BuildNodeRuntimeState(const CranedMeta& node) {
  crane::grpc::NodeRuntimeState state;
  state.set_node_name(node.static_meta.hostname);
  state.set_drain(node.drain);
  state.set_state_reason(node.state_reason);
  if (node.state_reason_uid) state.set_state_reason_uid(*node.state_reason_uid);
  if (node.state_reason_time != absl::UnixEpoch())
    state.mutable_state_reason_time()->set_seconds(
        absl::ToUnixSeconds(node.state_reason_time));
  state.set_has_registered(node.has_registered);
  if (node.outage) {
    state.mutable_outage()->set_uid(node.outage->uid);
    state.mutable_outage()->mutable_time()->set_seconds(
        absl::ToUnixSeconds(node.outage->time));
  }
  state.set_power_state(node.power_state);
  return state;
}

bool NodeRuntimeStateEqual(const crane::grpc::NodeRuntimeState& lhs,
                           const crane::grpc::NodeRuntimeState& rhs) {
  if (lhs.node_name() != rhs.node_name() || lhs.drain() != rhs.drain() ||
      lhs.state_reason() != rhs.state_reason() ||
      lhs.has_state_reason_uid() != rhs.has_state_reason_uid() ||
      (lhs.has_state_reason_uid() &&
       lhs.state_reason_uid() != rhs.state_reason_uid()) ||
      lhs.has_state_reason_time() != rhs.has_state_reason_time() ||
      (lhs.has_state_reason_time() && lhs.state_reason_time().seconds() !=
                                          rhs.state_reason_time().seconds()) ||
      lhs.has_registered() != rhs.has_registered() ||
      lhs.has_outage() != rhs.has_outage() ||
      lhs.power_state() != rhs.power_state()) {
    return false;
  }
  if (lhs.has_outage()) {
    if (lhs.outage().uid() != rhs.outage().uid() ||
        lhs.outage().has_time() != rhs.outage().has_time() ||
        (lhs.outage().has_time() &&
         lhs.outage().time().seconds() != rhs.outage().time().seconds())) {
      return false;
    }
  }
  return true;
}

}  // namespace

void CranedMetaContainer::StartNodeStateFlushThread_() {
  if (g_config.CraneCtldDbPath.empty() || m_node_state_flush_thread_.joinable())
    return;
  {
    absl::MutexLock lock(&m_node_state_mtx_);
    m_node_state_flush_stop_ = false;
  }
  m_node_state_flush_thread_ = std::thread([this]() { NodeStateFlushLoop_(); });
}

void CranedMetaContainer::ShutdownNodeStatePersistence() {
  if (m_node_state_flush_thread_.joinable()) {
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      m_node_state_flush_stop_ = true;
    }
    m_node_state_flush_thread_.join();
  } else {
    FlushNodeState_();
  }
}

void CranedMetaContainer::NodeStateFlushLoop_() {
  auto retry_delay = absl::Milliseconds(100);
  constexpr auto kMaxRetryDelay = absl::Seconds(2);
  while (true) {
    bool should_flush = false;
    bool stopping = false;
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      auto has_work =
          [this]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(m_node_state_mtx_) {
            return m_node_state_flush_stop_ ||
                   m_node_state_flushed_version_ != m_node_state_version_;
          };
      m_node_state_mtx_.Await(absl::Condition(&has_work));
      should_flush = m_node_state_flushed_version_ != m_node_state_version_;
      stopping = m_node_state_flush_stop_;
    }
    if (should_flush) {
      if (FlushNodeState_()) {
        retry_delay = absl::Milliseconds(100);
      } else if (!stopping) {
        uint64_t failed_version = 0;
        {
          absl::MutexLock lock(&m_node_state_mtx_);
          failed_version = m_node_state_version_;
          auto wake = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(m_node_state_mtx_) {
            return m_node_state_flush_stop_ ||
                   m_node_state_version_ != failed_version;
          };
          m_node_state_mtx_.AwaitWithTimeout(absl::Condition(&wake),
                                             retry_delay);
        }
        retry_delay = std::min(retry_delay * 2, kMaxRetryDelay);
        continue;
      }
    }
    if (stopping) break;
  }
}

std::string CranedMetaContainer::ValidateSharedDeviceRegistration(
    const CranedId& node_id, const crane::grpc::CranedRemoteMeta& remote) {
  auto node = craned_meta_map_[node_id];
  if (!node) return "Unknown node";
  auto fail = [&](const std::string& reason) {
    node->drain = true;
    node->state_reason = reason;
    return reason;
  };
  if (remote.shard_protocol_version() != kShardProtocolVersion) {
    for (const auto& [job, allocation] : node->rn_job_res_map)
      if (!allocation.GetSharedDevices().empty())
        return fail("Node lacks shard protocol support for live allocations");
    return {};
  }
  std::set<std::string> physical_devices;
  std::set<std::string> usable_regions;
  for (const auto& [slot, reported] : remote.shared_devices()) {
    const auto configured = node->static_meta.res.GetSharedDevices().find(slot);
    if (configured == node->static_meta.res.GetSharedDevices().end() ||
        reported.slot_id() != slot ||
        configured->second.type() != reported.type() ||
        configured->second.shard_total() != reported.shard_total() ||
        configured->second.config_generation() !=
            reported.config_generation() ||
        configured->second.enforce_device_memory() !=
            reported.enforce_device_memory())
      return fail(
          "Shared GPU configuration differs between controller and node: " +
          slot);
    if (!configured->second.region().empty() &&
        configured->second.region() != reported.region())
      return fail("Explicit shared GPU region differs on node: " + slot);
    if (!reported.pci_addr().empty() &&
        !physical_devices.insert(reported.pci_addr()).second)
      return fail("Multiple shared slots advertise the same physical GPU: " +
                  slot);
    if (reported.discovery_state() == crane::grpc::SHARED_DEVICE_USABLE &&
        !reported.region().empty() &&
        !usable_regions.insert(reported.region()).second)
      return fail(
          "Multiple shared GPUs advertise the same usable memory region: " +
          slot);
    if (configured->second.discovery_state() ==
            crane::grpc::SHARED_DEVICE_EXCLUDED &&
        reported.discovery_state() != crane::grpc::SHARED_DEVICE_EXCLUDED)
      return fail("Node enabled an explicitly excluded shared GPU: " + slot);
    if (reported.shard_count() != reported.shard_total())
      return fail(
          "Node must register total shard capacity, not available capacity: " +
          slot);
    const auto expected_quota = reported.shard_total() == 0
                                    ? 0
                                    : reported.capacity_bytes() /
                                          reported.shard_total() *
                                          reported.shard_total();
    if (reported.quota_bytes() != expected_quota)
      return fail("Node shared quota differs from physical capacity: " + slot);
    if (reported.enforce_device_memory() &&
        reported.discovery_state() == crane::grpc::SHARED_DEVICE_USABLE &&
        (reported.region().empty() || reported.pci_addr().empty() ||
         reported.shard_total() == 0 ||
         reported.capacity_bytes() / reported.shard_total() == 0))
      return fail("Invalid enforced shard capacity: " + slot);
  }
  for (const auto& [job, allocation] : node->rn_job_res_map) {
    for (const auto& [slot, snapshot] : allocation.GetSharedDevices()) {
      const auto reported = remote.shared_devices().find(slot);
      if (reported == remote.shared_devices().end() ||
          !SameSharedDeviceSnapshot(snapshot, reported->second) ||
          (snapshot.enforce_device_memory() &&
           reported->second.discovery_state() !=
               crane::grpc::SHARED_DEVICE_USABLE))
        return fail(
            "Live shard allocation no longer matches device discovery: " +
            slot);
    }
  }
  return {};
}

std::shared_ptr<const CpuNumaMap> CranedMetaContainer::CranedUp(
    const CranedId& craned_id,
    const crane::grpc::CranedRemoteMeta& remote_meta) {
  if (g_config.Plugin.Enabled && g_plugin_client != nullptr) {
    std::vector<crane::NetworkInterface> interfaces;
    for (const auto& interface : remote_meta.network_interfaces()) {
      interfaces.emplace_back(interface);
    }
    g_plugin_client->RegisterCranedHookAsync(craned_id, interfaces);
  }

  std::vector<NumaNodeInfo> numa_nodes;
  numa_nodes.reserve(remote_meta.node_topo_info().numa_nodes_size());
  for (const auto& node : remote_meta.node_topo_info().numa_nodes())
    numa_nodes.emplace_back(node);
  auto cpu_numa_map = AffinityManager::BuildCpuNumaMap(numa_nodes);

  auto part_ids = GetNodePartitions_(craned_id);
  bool already_alive = false;
  std::shared_ptr<const CpuNumaMap> already_alive_map;
  {
    std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> part_meta_ptrs;
    part_meta_ptrs.reserve(part_ids.size());

    auto raw_part_metas_map_ = partition_meta_map_.GetMapSharedPtr();

    // Acquire all partition locks first.
    for (PartitionId const& part_id : part_ids)
      part_meta_ptrs.emplace_back(
          raw_part_metas_map_->at(part_id).GetExclusivePtr());

    // Then acquire craned meta lock.
    auto node_meta = craned_meta_map_[craned_id];
    if (!node_meta) return nullptr;
    if (node_meta->alive) {
      CRANE_TRACE("Craned {} is trying to up, but it's already alive, skip it.",
                  craned_id);
      already_alive = true;
      already_alive_map = node_meta->cpu_numa_map;
    } else {
      node_meta->alive = true;
      node_meta->has_registered = true;
      if (!node_meta->drain) node_meta->outage.reset();
      if (node_meta->power_state != crane::grpc::CRANE_POWER_ACTIVE &&
          node_meta->power_state != crane::grpc::CRANE_POWER_IDLE) {
        const auto reconciled = node_meta->rn_job_res_map.empty()
                                    ? crane::grpc::CRANE_POWER_IDLE
                                    : crane::grpc::CRANE_POWER_ACTIVE;
        CRANE_INFO(
            "Reconciled persisted power state {} -> {} for reconnected node "
            "{}.",
            crane::grpc::CranedPowerState_Name(node_meta->power_state),
            crane::grpc::CranedPowerState_Name(reconciled), craned_id);
        node_meta->power_state = reconciled;
      }
      SyncNodeRuntimeState_(*node_meta);

      auto total = node_meta->res_total;
      auto& shared = total.GetSharedDevices();
      shared = node_meta->static_meta.res.GetSharedDevices();
      for (auto& [slot, device] : shared) {
        const auto reported = remote_meta.shared_devices().find(slot);
        if (remote_meta.shard_protocol_version() == kShardProtocolVersion &&
            reported != remote_meta.shared_devices().end()) {
          device = reported->second;
        } else {
          device.set_discovery_state(crane::grpc::SHARED_DEVICE_EXCLUDED);
          device.set_reason(
              "Node has not advertised shard protocol/device capability");
        }
      }
      total.SetSharedInventory();
      auto available = total;
      bool has_legacy_shard = false;
      bool has_shared_allocation = false;
      for (const auto& [job, allocation] : node_meta->rn_job_res_map) {
        if (HasLegacyDedicatedShard(allocation)) {
          has_legacy_shard = true;
          const auto effective = WithoutLegacyDedicatedShard(allocation);
          if (!(effective <= available)) {
            node_meta->drain = true;
            node_meta->state_reason =
                "Discovery conflicts with live allocation";
            return nullptr;
          }
          available -= effective;
          continue;
        }
        has_shared_allocation |= !allocation.GetSharedDevices().empty();
        if (!(allocation <= available)) {
          node_meta->drain = true;
          node_meta->state_reason = "Discovery conflicts with live allocation";
          return nullptr;
        }
        available -= allocation;
      }
      if (has_legacy_shard && has_shared_allocation) {
        node_meta->drain = true;
        node_meta->state_reason =
            "Legacy dedicated-shard allocation conflicts with shared devices";
        return nullptr;
      }
      if (has_legacy_shard) BlockSharedInventoryForLegacy(&available);
      const auto old_total = node_meta->res_total.ToResourceView();
      node_meta->res_total = std::move(total);
      node_meta->res_avail = std::move(available);
      RecomputeSharedAvailability(*node_meta);
      node_meta->remote_meta = CranedRemoteMeta(remote_meta);
      if (remote_meta.has_node_topo_info() &&
          remote_meta.node_topo_info().sockets() != 0) {
        uint32_t reported = remote_meta.node_topo_info().sockets();
        if (reported != node_meta->static_meta.node_topo_info.sockets) {
          CRANE_WARN(
              "Craned {} reports sockets={} but config has sockets={}; "
              "using reported value.",
              craned_id, reported,
              node_meta->static_meta.node_topo_info.sockets);
        }
        node_meta->static_meta.node_topo_info.sockets = reported;
      }
      node_meta->static_meta.node_topo_info.numa_nodes = std::move(numa_nodes);
      node_meta->cpu_numa_map = cpu_numa_map;
      for (auto& partition_meta : part_meta_ptrs) {
        PartitionGlobalMeta& part_global_meta =
            partition_meta->partition_global_meta;
        part_global_meta.res_total -= old_total;
        part_global_meta.res_total += node_meta->res_total.ToResourceView();
        part_global_meta.res_avail += node_meta->res_avail;
        part_global_meta.alive_craned_cnt++;
      }
    }
  }

  if (already_alive) return already_alive_map;
  CRANE_INFO("Craned {} is up now.", craned_id);
  return cpu_numa_map;
}

void CranedMetaContainer::CranedDown(const CranedId& craned_id) {
  auto part_ids = GetNodePartitions_(craned_id);
  bool transitioned = false;
  {
    std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> part_meta_ptrs;
    part_meta_ptrs.reserve(part_ids.size());

    LockResReduceEvents();

    auto raw_part_metas_map = partition_meta_map_.GetMapSharedPtr();

    // Acquire all partition locks first.
    for (PartitionId const& part_id : part_ids) {
      auto& raw_part_meta = raw_part_metas_map->at(part_id);
      part_meta_ptrs.emplace_back(raw_part_meta.GetExclusivePtr());
    }

    // Then acquire craned meta lock.
    auto node_meta = craned_meta_map_[craned_id];
    if (!node_meta || !node_meta->alive) {
      UnlockResReduceEvents();
      CRANE_TRACE("Craned {} trying to down, but it's not alive, skip clean.",
                  craned_id);
    } else {
      transitioned = true;
      node_meta->alive = false;
      node_meta->craned_down_time = absl::Now();
      if (node_meta->power_state == crane::grpc::CRANE_POWER_ACTIVE ||
          node_meta->power_state == crane::grpc::CRANE_POWER_IDLE)
        node_meta->outage = NodeOutage{getuid(), node_meta->craned_down_time};
      SyncNodeRuntimeState_(*node_meta);

      AddResReduceEventsAndUnlock({std::make_pair(
          absl::InfinitePast(), std::vector<CranedId>{craned_id})});

      for (auto& partition_meta : part_meta_ptrs) {
        PartitionGlobalMeta& part_global_meta =
            partition_meta->partition_global_meta;

        part_global_meta.res_avail -= node_meta->res_avail;
        part_global_meta.alive_craned_cnt--;
      }
    }
  }

  if (transitioned) CRANE_INFO("Craned {} is down now.", craned_id);
}

bool CranedMetaContainer::CheckCranedOnline(const CranedId& craned_id) {
  auto craned_meta_ptr = craned_meta_map_.GetValueExclusivePtr(craned_id);
  return craned_meta_ptr && craned_meta_ptr->alive;
}

int CranedMetaContainer::GetOnlineCranedCount() {
  int count = 0;
  auto map_ptr = craned_meta_map_.GetMapConstSharedPtr();
  for (const auto& v : *map_ptr | std::ranges::views::values)
    if (v.GetExclusivePtr()->alive) count++;
  return count;
}

CranedMetaContainer::PartitionMetaPtr CranedMetaContainer::GetPartitionMetasPtr(
    const PartitionId& partition_id) {
  return partition_meta_map_.GetValueExclusivePtr(partition_id);
}

CranedMetaContainer::CranedMetaPtr CranedMetaContainer::GetCranedMetaPtr(
    const CranedId& craned_id) {
  return craned_meta_map_.GetValueExclusivePtr(craned_id);
}

CranedMetaContainer::ResvMetaPtr CranedMetaContainer::GetResvMetaPtr(
    const ResvId& name) {
  return resv_meta_map_.GetValueExclusivePtr(name);
}

CranedMetaContainer::AllPartitionsMetaMapConstPtr
CranedMetaContainer::GetAllPartitionsMetaMapConstPtr() {
  return partition_meta_map_.GetMapConstSharedPtr();
}

CranedMetaContainer::CranedMetaMapConstPtr
CranedMetaContainer::GetCranedMetaMapConstPtr() {
  return craned_meta_map_.GetMapConstSharedPtr();
}

CranedMetaContainer::ResvMetaMapConstPtr
CranedMetaContainer::GetResvMetaMapConstPtr() {
  return resv_meta_map_.GetMapConstSharedPtr();
}

CranedMetaContainer::ResvMetaMapPtr CranedMetaContainer::GetResvMetaMapPtr() {
  return resv_meta_map_.GetMapSharedPtr();
}

CranedMetaContainer::ResvMetaMapExclusivePtr
CranedMetaContainer::GetResvMetaMapExclusivePtr() {
  return resv_meta_map_.GetMapExclusivePtr();
}

bool CranedMetaContainer::MallocResources(job_id_t job_id,
                                          const ResourceV3& resources,
                                          bool recovering) {
  if (resources.EachNodeResMap().empty()) return false;
  std::set<PartitionId> partition_ids;
  std::set<CranedId> node_ids;
  for (const auto& [node_id, resource] : resources.EachNodeResMap()) {
    if (!craned_meta_map_.Contains(node_id)) return false;
    node_ids.insert(node_id);
    for (const auto& part : GetNodePartitions_(node_id))
      partition_ids.insert(part);
  }
  auto partitions = partition_meta_map_.GetMapSharedPtr();
  std::map<PartitionId, util::Synchronized<PartitionMeta>::ExclusivePtr>
      part_locks;
  for (const auto& id : partition_ids)
    part_locks.emplace(id, partitions->at(id).GetExclusivePtr());
  std::map<CranedId, CranedMetaPtr> nodes;
  for (const auto& id : node_ids) {
    auto node = craned_meta_map_[id];
    if (!node) return false;
    nodes.emplace(id, std::move(node));
  }

  bool any_existing = false;
  bool all_existing = true;
  std::map<CranedId, ResourceInNodeV3> staged_total;
  std::map<CranedId, ResourceInNodeV3> staged_avail;
  for (const auto& [id, node] : nodes) {
    const auto& allocation = resources.At(id);
    if (allocation.IsSharedInventory() || allocation.IsZero()) return false;
    for (const auto& [slot, device] : allocation.GetSharedDevices()) {
      if (slot != device.slot_id() || device.shard_total() == 0 ||
          device.shard_count() == 0 ||
          device.shard_count() > device.shard_total() ||
          device.quota_bytes() !=
              device.shard_count() *
                  (device.capacity_bytes() / device.shard_total()) ||
          (device.enforce_device_memory() &&
           (device.region().empty() || device.pci_addr().empty() ||
            device.capacity_bytes() / device.shard_total() == 0 ||
            device.discovery_state() != crane::grpc::SHARED_DEVICE_USABLE))) {
        if (recovering) {
          node->drain = true;
          node->state_reason = "Invalid persisted shared GPU allocation";
        }
        return false;
      }
      const auto configured =
          node->static_meta.res.GetSharedDevices().find(slot);
      if (configured == node->static_meta.res.GetSharedDevices().end() ||
          configured->second.type() != device.type() ||
          configured->second.shard_total() != device.shard_total() ||
          configured->second.config_generation() !=
              device.config_generation() ||
          configured->second.enforce_device_memory() !=
              device.enforce_device_memory() ||
          (!configured->second.region().empty() &&
           configured->second.region() != device.region())) {
        if (recovering) {
          node->drain = true;
          node->state_reason =
              "Shared GPU configuration changed with live allocation";
        }
        return false;
      }
    }
    auto existing = node->rn_job_res_map.find(job_id);
    any_existing |= existing != node->rn_job_res_map.end();
    all_existing &= existing != node->rn_job_res_map.end();
    if (existing != node->rn_job_res_map.end()) {
      if (!(allocation <= existing->second && existing->second <= allocation))
        return false;
      continue;
    }
    if (!recovering && (!node->alive || node->drain)) return false;

    const bool legacy_shard = recovering && HasLegacyDedicatedShard(allocation);
    ResourceInNodeV3 effective =
        legacy_shard ? WithoutLegacyDedicatedShard(allocation) : allocation;
    if (legacy_shard) {
      for (const auto& [job, existing_allocation] : node->rn_job_res_map)
        if (!existing_allocation.GetSharedDevices().empty()) {
          node->drain = true;
          node->state_reason =
              "Legacy dedicated-shard allocation conflicts with shared devices";
          return false;
        }
    }

    auto total_it = staged_total.try_emplace(id, node->res_total).first;
    auto avail_it = staged_avail.try_emplace(id, node->res_avail).first;
    if (recovering) {
      for (const auto& [slot, device] : allocation.GetSharedDevices()) {
        auto inventory_it =
            total_it->second.GetSharedDevices().try_emplace(slot).first;
        HydrateSharedDevice(&inventory_it->second, device,
                            device.shard_total());
        total_it->second.SetSharedInventory();
        auto [available_it, available_inserted] =
            avail_it->second.GetSharedDevices().try_emplace(slot);
        const uint64_t available_count =
            available_inserted ? device.shard_total()
                               : available_it->second.shard_count();
        HydrateSharedDevice(&available_it->second, device, available_count);
        avail_it->second.SetSharedInventory();
      }
    }
    if (!(effective <= avail_it->second)) {
      if (recovering) {
        node->drain = true;
        node->state_reason = "Recovered allocation exceeds available resources";
      }
      return false;
    }
  }
  if (any_existing && !all_existing) return false;
  if (all_existing) return true;

  for (auto& [id, node] : nodes) {
    const auto& allocation = resources.At(id);
    auto total_it = staged_total.find(id);
    auto avail_it = staged_avail.find(id);
    if (total_it == staged_total.end() || avail_it == staged_avail.end())
      continue;
    const bool legacy_shard = recovering && HasLegacyDedicatedShard(allocation);
    const ResourceInNodeV3 effective =
        legacy_shard ? WithoutLegacyDedicatedShard(allocation) : allocation;
    const auto old_available = node->res_avail.ToResourceView();
    node->res_total = std::move(total_it->second);
    node->res_avail = std::move(avail_it->second);
    node->rn_job_res_map.emplace(job_id, allocation);
    node->res_avail -= effective;
    node->res_in_use += allocation;
    RecomputeSharedAvailability(*node);
    const auto new_available = node->res_avail.ToResourceView();
    for (const auto& partition : node->static_meta.partition_ids) {
      auto lock_it = part_locks.find(partition);
      if (lock_it == part_locks.end()) continue;
      auto& global = lock_it->second->partition_global_meta;
      if (node->alive) {
        global.res_avail -= old_available;
        global.res_avail += new_available;
      }
      global.res_in_use += allocation;
    }
  }
  return true;
}

void CranedMetaContainer::MallocResourceFromNode(CranedId node_id,
                                                 job_id_t job_id,
                                                 const ResourceV3& resources) {
  if (!craned_meta_map_.Contains(node_id)) {
    CRANE_ERROR("Try to malloc resource from an unknown craned {}", node_id);
    return;
  }

  auto part_ids = GetNodePartitions_(node_id);

  std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> part_meta_ptrs;
  part_meta_ptrs.reserve(part_ids.size());

  auto raw_part_metas_map_ = partition_meta_map_.GetMapSharedPtr();

  // Acquire all partition locks first.
  for (PartitionId const& part_id : part_ids)
    part_meta_ptrs.emplace_back(
        raw_part_metas_map_->at(part_id).GetExclusivePtr());

  const ResourceInNodeV3& job_node_res = resources.At(node_id);

  // Then acquire craned meta lock.
  auto node_meta = craned_meta_map_[node_id];
  if (!node_meta) return;

  node_meta->rn_job_res_map.emplace(job_id, job_node_res);

  CRANE_TRACE(
      "[RESTRACK] MallocNode: job={} node={} "
      "before: avail_cpu={}, in_use_cpu={}, "
      "alloc_cpu={}",
      job_id, node_id,
      static_cast<double>(node_meta->res_avail.GetCpuSet().cpu_count),
      static_cast<double>(node_meta->res_in_use.GetCpuSet().cpu_count),
      static_cast<double>(job_node_res.GetCpuSet().cpu_count));

  node_meta->res_avail -= job_node_res;
  node_meta->res_in_use += job_node_res;

  for (auto& partition_meta : part_meta_ptrs) {
    PartitionGlobalMeta& part_global_meta =
        partition_meta->partition_global_meta;

    if (node_meta->alive) part_global_meta.res_avail -= job_node_res;
    part_global_meta.res_in_use += job_node_res;
  }
}

void CranedMetaContainer::FreeResourceFromNode(CranedId node_id,
                                               uint32_t job_id) {
  if (!craned_meta_map_.Contains(node_id)) {
    CRANE_ERROR("Try to free resource from an unknown craned {}", node_id);
    return;
  }

  auto part_ids = GetNodePartitions_(node_id);

  std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> part_meta_ptrs;
  part_meta_ptrs.reserve(part_ids.size());

  auto raw_part_metas_map_ = partition_meta_map_.GetMapSharedPtr();

  // Acquire all partition locks first.
  for (PartitionId const& part_id : part_ids)
    part_meta_ptrs.emplace_back(
        raw_part_metas_map_->at(part_id).GetExclusivePtr());

  // Then acquire craned meta lock.
  auto node_meta = craned_meta_map_[node_id];
  if (!node_meta) return;

  auto resource_iter = node_meta->rn_job_res_map.find(job_id);
  if (resource_iter == node_meta->rn_job_res_map.end()) {
    CRANE_ERROR("Try to free resource from an unknown job {} on craned {}",
                job_id, node_id);
    return;
  }

  ResourceInNodeV3 resources = std::move(resource_iter->second);
  const bool legacy_shard = HasLegacyDedicatedShard(resources);
  const ResourceInNodeV3 effective =
      legacy_shard ? WithoutLegacyDedicatedShard(resources) : resources;

  CRANE_TRACE(
      "[RESTRACK] FreeNode: job={} node={} "
      "before: avail_cpu={}, in_use_cpu={}, "
      "free_cpu={}",
      job_id, node_id,
      static_cast<double>(node_meta->res_avail.GetCpuSet().cpu_count),
      static_cast<double>(node_meta->res_in_use.GetCpuSet().cpu_count),
      static_cast<double>(resources.GetCpuSet().cpu_count));

  const auto old_available = node_meta->res_avail.ToResourceView();
  node_meta->rn_job_res_map.erase(resource_iter);
  node_meta->res_avail += effective;
  node_meta->res_in_use -= resources;
  RecomputeSharedAvailability(*node_meta);
  for (auto& partition_meta : part_meta_ptrs) {
    PartitionGlobalMeta& part_global_meta =
        partition_meta->partition_global_meta;
    if (node_meta->alive) {
      part_global_meta.res_avail -= old_available;
      part_global_meta.res_avail += node_meta->res_avail.ToResourceView();
    }
    part_global_meta.res_in_use -= resources;
  }
}

void CranedMetaContainer::MallocResourceFromResv(ResvId resv_id,
                                                 uint64_t creation_order,
                                                 job_id_t job_id,
                                                 const ResourceV3& res) {
  auto resv_meta = resv_meta_map_.GetValueExclusivePtr(resv_id);
  if (!resv_meta || resv_meta->creation_order != creation_order) {
    CRANE_ERROR("Try to malloc resource from an unknown reservation {}",
                resv_id);
    return;
  }

  CRANE_TRACE(
      "[RESTRACK] MallocResv: resv={} job={} "
      "resv_rn_jobs={}",
      resv_id, job_id, resv_meta->rn_job_res_map.size());

  const auto [it, inserted] = resv_meta->rn_job_res_map.emplace(job_id, res);
  CRANE_ASSERT(inserted);
  resv_meta->res_avail -= it->second;
}

bool CranedMetaContainer::RestoreReservation(
    const crane::grpc::CreateReservationRequest& request) {
  ResvMeta meta;
  meta.name = request.reservation_name();
  meta.creation_order = request.creation_order();
  meta.part_id = request.partition();
  if (!meta.part_id.empty() && !GetPartitionMetasPtr(meta.part_id)) {
    CRANE_ERROR("Cannot restore reservation {}: partition {} is missing",
                meta.name, meta.part_id);
    return false;
  }
  meta.start_time = absl::FromUnixSeconds(request.start_time_unix_seconds());
  meta.end_time = meta.start_time + absl::Seconds(request.duration_seconds());
  meta.flex = request.flex();
  meta.accounts_black_list = request.allowed_accounts().empty();
  meta.users_black_list = request.allowed_users().empty();
  const auto& accounts = meta.accounts_black_list ? request.denied_accounts()
                                                  : request.allowed_accounts();
  const auto& users =
      meta.users_black_list ? request.denied_users() : request.allowed_users();
  meta.accounts.insert(accounts.begin(), accounts.end());
  meta.users.insert(users.begin(), users.end());
  std::list<CranedId> nodes;
  if (!util::ParseHostList(request.craned_regex(), &nodes) || nodes.empty()) {
    CRANE_ERROR("Reservation {} has no persisted node allocation", meta.name);
    return false;
  }
  CanonicalizeCranedIdList(&nodes);
  for (const auto& node_id : nodes) {
    auto node = GetCranedMetaPtr(node_id);
    if (!node) {
      CRANE_WARN("Removing missing node {} from restored reservation {}",
                 node_id, meta.name);
      continue;
    }
    meta.craned_ids.insert(node_id);
    meta.res_total.AddResourceInNode(node_id, node->static_meta.res);
  }
  if (meta.craned_ids.empty()) {
    CRANE_ERROR("Cannot restore reservation {}: no configured nodes remain",
                meta.name);
    return false;
  }
  for (const auto& node_id : meta.craned_ids) {
    auto node = GetCranedMetaPtr(node_id);
    const auto [_, inserted] = node->resv_in_node_map.emplace(
        meta.name, std::make_pair(meta.start_time, meta.end_time));
    CRANE_ASSERT(inserted);
  }
  meta.res_avail = meta.res_total;
  auto reservations = GetResvMetaMapExclusivePtr();
  const auto [_, inserted] =
      reservations->emplace(request.reservation_name(), std::move(meta));
  CRANE_ASSERT(inserted);
  return true;
}

CraneRichError CranedMetaContainer::CheckReservationEndTime(
    const ResvId& reservation, uint64_t creation_order,
    const ResourceV3& allocation, absl::Time old_end, absl::Time new_end) {
  if (!reservation.empty()) {
    auto meta = GetResvMetaPtr(reservation);
    if (meta && meta->creation_order == creation_order && !meta->flex &&
        new_end > meta->end_time)
      return FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM,
          "New end time {} exceeds end time {} of non-FLEX reservation '{}'",
          absl::FormatTime(new_end), absl::FormatTime(meta->end_time),
          reservation);
  }
  if (new_end <= old_end) return FormatRichErr(CraneErrCode::SUCCESS, "");
  for (const auto& [node_id, _] : allocation.EachNodeResMap()) {
    auto node = GetCranedMetaPtr(node_id);
    CRANE_ASSERT(node);
    for (const auto& [owner, window] : node->resv_in_node_map) {
      if (window.first < new_end && window.second > old_end) {
        if (owner == reservation) {
          auto meta = GetResvMetaPtr(owner);
          if (meta && meta->creation_order == creation_order) continue;
        }
        CRANE_DEBUG("Job extension on {} conflicts with reservation {}",
                    node_id, owner);
        return FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "Extended runtime [{}, {}) overlaps reservation '{}' on node '{}' "
            "[{}, {})",
            absl::FormatTime(old_end), absl::FormatTime(new_end), owner,
            node_id, absl::FormatTime(window.first),
            absl::FormatTime(window.second));
      }
    }
  }
  return FormatRichErr(CraneErrCode::SUCCESS, "");
}

void CranedMetaContainer::FreeResourceFromResv(ResvId resv_id,
                                               uint64_t creation_order,
                                               job_id_t job_id) {
  auto resv_meta = resv_meta_map_.GetValueExclusivePtr(resv_id);
  if (!resv_meta || resv_meta->creation_order != creation_order) {
    CRANE_DEBUG("Reservation {} already removed when freeing job {}", resv_id,
                job_id);
    return;
  }

  auto iter = resv_meta->rn_job_res_map.find(job_id);
  if (iter == resv_meta->rn_job_res_map.end()) {
    CRANE_ERROR("Try to free resource from an unknown job {} on reservation {}",
                job_id, resv_id);
    return;
  }

  CRANE_TRACE(
      "[RESTRACK] FreeResv: resv={} job={} "
      "resv_rn_jobs={}",
      resv_id, job_id, resv_meta->rn_job_res_map.size());

  CRANE_DEBUG("[Job #{}] Freeing resource from reservation {}", job_id,
              resv_id);

  ResourceV3 const& resources = iter->second;

  resv_meta->res_avail += resources;

  resv_meta->rn_job_res_map.erase(iter);
}

void CranedMetaContainer::InitFromConfig(const Config& config) {
  HashMap<CranedId, CranedMeta> craned_map;
  HashMap<PartitionId, PartitionMeta> partition_map;

  for (auto&& [craned_name, node_ptr] : config.Nodes) {
    CRANE_TRACE("Parsing node {}", craned_name);

    auto& craned_meta = craned_map[craned_name];
    craned_meta.remote_meta.craned_version = "unknown";
    craned_meta.remote_meta.sys_rel_info.name = "unknown";

    auto& static_meta = craned_meta.static_meta;
    uint32_t cpu_cnt = config.Nodes.at(craned_name)->cpu;
    static_meta.res.GetCpuSet().cpu_count = cpu_t(cpu_cnt);
    for (uint32_t i = 0; i < cpu_cnt; ++i)
      static_meta.res.GetCpuSet().core_ids.insert(i);
    static_meta.res.SetMemoryBytes(config.Nodes.at(craned_name)->memory_bytes);
    static_meta.res.SetMemorySwBytes(
        config.Nodes.at(craned_name)->memory_bytes);
    static_meta.res.GetGres() =
        config.Nodes.at(craned_name)->dedicated_resource;
    static_meta.res.GetSharedDevices() =
        config.Nodes.at(craned_name)->shared_devices;
    static_meta.res.SetSharedInventory();
    static_meta.node_topo_info.sockets =
        config.Nodes.at(craned_name)->node_topo_info.sockets;
    static_meta.hostname = craned_name;
    static_meta.node_hostname = config.Nodes.at(craned_name)->node_hostname;
    static_meta.node_addr = config.Nodes.at(craned_name)->node_addr;
    static_meta.port = std::strtoul(
        g_config.CranedListenConf.CranedListenPort.c_str(), nullptr, 10);
    static_meta.flags = config.Nodes.at(craned_name)->flags;
    static_meta.features = config.Nodes.at(craned_name)->features;

    craned_meta.res_total = static_meta.res;
    craned_meta.res_avail = static_meta.res;
    craned_meta.res_in_use.SetToZero();
  }

  for (auto&& [part_name, partition] : config.Partitions) {
    CRANE_TRACE("Parsing partition {}", part_name);

    ResourceView part_res;

    auto& part_meta = partition_map[part_name];

    for (auto&& craned_name : partition.nodes) {
      auto& craned_meta = craned_map[craned_name];
      craned_meta.static_meta.partition_ids.emplace_back(part_name);

      part_meta.craned_ids.emplace(craned_name);

      part_res += craned_meta.static_meta.res;

      if (craned_meta.static_meta.flags[NodeFlags::Future]) {
        CRANE_DEBUG(
            "FUTURE node {} is not added to partition [{}]'s global resource "
            "until a craned is mapped to it.",
            craned_name, part_name);
        continue;
      }

      part_meta.partition_global_meta.res_total += craned_meta.static_meta.res;

      CRANE_DEBUG(
          "Add the resource of Craned {} (cpu: {}, mem: {}, gres: {}) to "
          "partition [{}]'s global resource.",
          craned_name, craned_meta.static_meta.res.GetCpuSet().cpu_count,
          util::ReadableMemory(craned_meta.static_meta.res.GetMemoryBytes()),
          util::ReadableDresInNode(craned_meta.static_meta.res.GetGres()),
          part_name);
    }

    part_meta.partition_global_meta.name = part_name;
    part_meta.partition_global_meta.res_total_inc_dead = part_res;
    part_meta.partition_global_meta.res_in_use.SetToZero();
    part_meta.partition_global_meta.node_cnt = part_meta.craned_ids.size();
    part_meta.partition_global_meta.nodelist_str = partition.nodelist_str;
    LoadPartitionAclFromConfig_(part_name, part_meta.partition_global_meta);

    CRANE_DEBUG(
        "partition [{}]'s Global resource now: (cpu: {}, mem: {}, "
        "gres: {}). "
        "It has {} craneds.",
        part_name,
        part_meta.partition_global_meta.res_total_inc_dead.CpuCountDouble(),
        util::ReadableMemory(part_meta.partition_global_meta.res_total_inc_dead
                                 .GetMemoryBytes()),
        util::ReadableGresMap(
            part_meta.partition_global_meta.res_total_inc_dead.GetGresMap()),
        part_meta.partition_global_meta.node_cnt);
  }

  for (auto& [id, node] : craned_map) node.static_meta.partition_ids.sort();
  craned_meta_map_.InitFromMap(std::move(craned_map));
  partition_meta_map_.InitFromMap(std::move(partition_map));
  RestoreNodeState_();
  StartNodeStateFlushThread_();
}

crane::grpc::QueryCranedInfoReply CranedMetaContainer::QueryAllCranedInfo() {
  crane::grpc::QueryCranedInfoReply reply;
  auto* list = reply.mutable_craned_info_list();

  auto craned_map = craned_meta_map_.GetMapConstSharedPtr();
  for (auto&& [craned_index, craned_meta_ptr] : *craned_map) {
    auto craned_meta = craned_meta_ptr.GetExclusivePtr();

    auto* craned_info = list->Add();
    SetGrpcCranedInfoByCranedMeta_(*craned_meta, craned_info);
  }
  return reply;
}

crane::grpc::QueryCranedInfoReply CranedMetaContainer::QueryCranedInfo(
    const CranedId& node_name) {
  crane::grpc::QueryCranedInfoReply reply;
  auto* list = reply.mutable_craned_info_list();

  const CranedId craned_id = ResolveCranedIdAlias(node_name);
  auto craned_meta = craned_meta_map_.GetValueExclusivePtr(craned_id);
  if (!craned_meta) return reply;

  auto* craned_info = list->Add();
  SetGrpcCranedInfoByCranedMeta_(*craned_meta, craned_info);

  return reply;
}

crane::grpc::QueryPartitionInfoReply
CranedMetaContainer::QueryAllPartitionInfo() {
  crane::grpc::QueryPartitionInfoReply reply;
  auto partitions = partition_meta_map_.GetMapConstSharedPtr();
  for (const auto& name : g_config.PartitionOrder) {
    auto meta = partitions->at(name).GetExclusivePtr();
    SetGrpcPartitionInfoByPartitionMeta_(*meta,
                                         reply.add_partition_info_list());
  }
  return reply;
}

crane::grpc::QueryPartitionInfoReply CranedMetaContainer::QueryPartitionInfo(
    const PartitionId& partition_name) {
  crane::grpc::QueryPartitionInfoReply reply;
  auto meta = partition_meta_map_.GetValueExclusivePtr(partition_name);
  if (meta)
    SetGrpcPartitionInfoByPartitionMeta_(*meta,
                                         reply.add_partition_info_list());
  return reply;
}

void CranedMetaContainer::SetGrpcPartitionInfoByPartitionMeta_(
    const PartitionMeta& partition, crane::grpc::PartitionInfo* part_info) {
  const auto& meta = partition.partition_global_meta;
  const auto& config = g_config.Partitions.at(meta.name);
  part_info->set_name(meta.name);
  part_info->set_total_nodes(meta.node_cnt);
  part_info->set_alive_nodes(meta.alive_craned_cnt);
  auto* allowed_accounts = part_info->mutable_allowed_accounts();
  for (const auto& account_name : meta.allowed_accounts) {
    allowed_accounts->Add()->assign(account_name);
  }
  auto* denied_accounts = part_info->mutable_denied_accounts();
  for (const auto& account_name : meta.denied_accounts) {
    denied_accounts->Add()->assign(account_name);
  }
  if (meta.alive_craned_cnt > 0)
    part_info->set_state(crane::grpc::PartitionState::PARTITION_UP);
  else
    part_info->set_state(crane::grpc::PartitionState::PARTITION_DOWN);

  part_info->set_hostlist(meta.nodelist_str);

  part_info->set_default_mem_per_cpu(config.default_mem_per_cpu);
  part_info->set_max_mem_per_cpu(config.max_mem_per_cpu);
  part_info->set_default_mem_per_node(config.default_mem_per_node);
  part_info->set_max_mem_per_node(config.max_mem_per_node);

  *part_info->mutable_res_total() =
      static_cast<crane::grpc::ResourceView>(meta.res_total);
  *part_info->mutable_res_avail() =
      static_cast<crane::grpc::ResourceView>(meta.res_avail);
  *part_info->mutable_res_alloc() =
      static_cast<crane::grpc::ResourceView>(meta.res_in_use);

  part_info->set_is_default(meta.name == g_config.DefaultPartition);
  part_info->set_priority(config.priority);
  part_info->set_preempt_mode(g_config.Preempt.PreemptMode);
}

void CranedMetaContainer::UpdateNodeTelemetry(
    const crane::grpc::CranedPingRequest& request) {
  auto meta = GetCranedMetaPtr(request.craned_id());
  if (!meta || !meta->alive) return;
  meta->remote_meta.cpu_load =
      request.has_cpu_load() ? std::optional{request.cpu_load()} : std::nullopt;
  meta->remote_meta.free_memory_mb =
      request.has_free_memory_mb() ? std::optional{request.free_memory_mb()}
                                   : std::nullopt;
}

crane::grpc::QueryReservationInfoReply CranedMetaContainer::QueryAllResvInfo() {
  crane::grpc::QueryReservationInfoReply reply;
  auto resv_map = resv_meta_map_.GetMapConstSharedPtr();
  for (const auto& [id, value] : *resv_map) {
    const auto meta = value.GetExclusivePtr();
    SetGrpcReservationInfoByResvMeta_(*meta, reply.add_reservation_info_list());
  }
  return reply;
}

crane::grpc::QueryReservationInfoReply CranedMetaContainer::QueryResvInfo(
    const ResvId& resv_id) {
  crane::grpc::QueryReservationInfoReply reply;
  auto meta = resv_meta_map_.GetValueExclusivePtr(resv_id);
  if (meta)
    SetGrpcReservationInfoByResvMeta_(*meta, reply.add_reservation_info_list());
  return reply;
}

void CranedMetaContainer::SetGrpcReservationInfoByResvMeta_(
    const ResvMeta& meta, crane::grpc::ReservationInfo* info) {
  info->set_reservation_name(meta.name);
  info->mutable_start_time()->set_seconds(absl::ToUnixSeconds(meta.start_time));
  info->mutable_duration()->set_seconds(absl::ToUnixSeconds(meta.end_time) -
                                        absl::ToUnixSeconds(meta.start_time));
  info->set_partition(meta.part_id);
  info->set_creation_order(meta.creation_order);
  info->set_flex(meta.flex);
  std::list<std::string> allocated_nodes;
  for (const auto& [id, resources] : meta.res_total.EachNodeResMap()) {
    allocated_nodes.push_back(id);
    info->add_allocated_nodes(id);
  }
  // Keep the legacy expression usable by existing clients, with actual
  // allocation membership rather than the reservation's candidate nodes.
  info->set_craned_regex(util::HostNameListToStr(allocated_nodes));

  ResourceView total, available;
  total += meta.res_total;
  available += meta.res_avail;
  *info->mutable_res_total() = static_cast<crane::grpc::ResourceView>(total);
  info->mutable_res_total()->set_cpu_count(
      ConvertCpuCountForClient(total.GetCpuCount()));
  *info->mutable_res_avail() =
      static_cast<crane::grpc::ResourceView>(available);
  info->mutable_res_avail()->set_cpu_count(
      ConvertCpuCountForClient(available.GetCpuCount()));
  total -= meta.res_avail;
  *info->mutable_res_alloc() = static_cast<crane::grpc::ResourceView>(total);
  info->mutable_res_alloc()->set_cpu_count(
      ConvertCpuCountForClient(total.GetCpuCount()));

  for (const auto& account : meta.accounts)
    (meta.accounts_black_list ? info->add_denied_accounts()
                              : info->add_allowed_accounts())
        ->assign(account);
  for (const auto& user : meta.users)
    (meta.users_black_list ? info->add_denied_users()
                           : info->add_allowed_users())
        ->assign(user);
}

crane::grpc::QueryClusterInfoReply CranedMetaContainer::QueryClusterInfo(
    const crane::grpc::QueryClusterInfoRequest& request,
    const AllocationCleanupMap& cleanup_jobs) {
  crane::grpc::QueryClusterInfoReply reply;
  reply.set_ok(true);
  reply.set_cluster_name(g_config.CraneClusterName);
  const auto now = absl::Now();
  reply.mutable_observed_at()->set_seconds(absl::ToUnixSeconds(now));
  reply.mutable_observed_at()->set_nanos(absl::ToInt64Nanoseconds(
      now - absl::FromUnixSeconds(absl::ToUnixSeconds(now))));
  // Each domain uses its own locks; this is not a cross-domain atomic snapshot.
  if (request.include_reservations()) {
    auto reservations = QueryAllResvInfo();
    reply.mutable_reservations()->Swap(
        reservations.mutable_reservation_info_list());
  }
  std::unordered_set<std::string> parts(request.filter_partitions().begin(),
                                        request.filter_partitions().end());
  if (request.include_partitions()) {
    auto partitions = partition_meta_map_.GetMapConstSharedPtr();
    for (const auto& name : g_config.PartitionOrder) {
      if (!parts.empty() && !parts.contains(name)) continue;
      auto meta = partitions->at(name).GetExclusivePtr();
      SetGrpcPartitionInfoByPartitionMeta_(*meta, reply.add_partitions());
    }
  }
  if (!request.include_nodes()) return reply;

  std::list<std::string> hosts;
  util::ParseHostList(absl::StrJoin(request.filter_nodes(), ","), &hosts);
  std::unordered_set<std::string> selected;
  for (const auto& host : hosts) selected.insert(ResolveCranedIdAlias(host));
  auto nodes = craned_meta_map_.GetMapConstSharedPtr();
  // Nodes created at runtime follow the configured ones.
  std::list<CranedId> names;
  for (const auto& [name, _] : *nodes) names.emplace_back(name);
  OrderCranedIdListByNodeOrder(&names);
  for (const auto& name : names) {
    if (!request.filter_nodes().empty() && !selected.contains(name)) continue;
    auto meta = nodes->at(name).GetExclusivePtr();
    if (!parts.empty() &&
        !ranges::any_of(meta->static_meta.partition_ids,
                        [&](const auto& part) { return parts.contains(part); }))
      continue;
    auto* node = reply.add_nodes();
    SetGrpcCranedInfoByCranedMeta_(*meta, node);
    if (request.include_allocation_cleanup()) {
      ResourceInNodeV3 cleanup_resources;
      for (const auto& [id, resources] : meta->rn_job_res_map) {
        const auto cleanup = cleanup_jobs.find(id);
        if (cleanup == cleanup_jobs.end()) continue;
        cleanup_resources += resources;
        if (cleanup->second.contains(name)) node->set_cleanup_pending(true);
      }
      *node->mutable_cleanup_resources() =
          static_cast<crane::grpc::ResourceInNodeV3>(cleanup_resources);
    }
  }
  return reply;
}

crane::grpc::ModifyCranedStateReply CranedMetaContainer::ChangeNodeState(
    const crane::grpc::ModifyCranedStateRequest& request) {
  crane::grpc::ModifyCranedStateReply reply;
  if (request.new_state() == crane::grpc::CRANE_RESET_TO_FUTURE) {
    auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
    auto errors = DeleteOrResetNodes_(request.craned_ids(), true);
    for (int i = 0; i < request.craned_ids_size(); ++i) {
      const auto& craned_id = request.craned_ids(i);
      if (errors[i].empty()) {
        reply.add_modified_nodes(craned_id);
        CRANE_INFO("User {} reset node {} to FUTURE.", request.uid(),
                   craned_id);
      } else {
        reply.add_not_modified_nodes(craned_id);
        reply.add_not_modified_reasons(errors[i]);
      }
    }
    return reply;
  }

  std::vector<crane::grpc::plugin::CranedEventInfo> event_list;
  crane::grpc::plugin::CranedEventInfo event;

  if (g_config.Plugin.Enabled) {
    // Generate timestamp
    absl::Time now = absl::Now();
    int64_t seconds = absl::ToUnixSeconds(now);
    int32_t nanos = static_cast<int32_t>(absl::ToUnixNanos(now) % 1000000000);

    auto timestamp = std::make_unique<::google::protobuf::Timestamp>();
    timestamp->set_seconds(seconds);
    timestamp->set_nanos(nanos);

    event.set_cluster_name(g_config.CraneClusterName);
    event.set_uid(request.uid());
    event.set_reason(request.reason());
    event.set_allocated_start_time(timestamp.release());
  }

  if (request.new_state() == crane::grpc::CranedControlState::CRANE_DRAIN) {
    LockResReduceEvents();
  }

  std::vector<CranedId> affected_nodes;

  for (auto craned_id : request.craned_ids()) {
    auto craned_meta = craned_meta_map_[craned_id];
    if (!craned_meta) {
      reply.add_not_modified_nodes(craned_id);
      reply.add_not_modified_reasons("Invalid node name specified.");
      continue;
    }

    if (craned_meta->static_meta.flags[NodeFlags::Future] &&
        !craned_meta->future_mapped) {
      reply.add_not_modified_nodes(craned_id);
      reply.add_not_modified_reasons(
          "Node is a FUTURE placeholder and not mapped yet.");
      continue;
    }

    if (craned_meta->alive) {
      if (request.new_state() == crane::grpc::CranedControlState::CRANE_DRAIN) {
        if (craned_meta->drain == false) {
          if (g_config.Plugin.Enabled) {
            // Set node event info
            event.set_node_name(craned_id);
            event.set_control_state(
                crane::grpc::CranedControlState::CRANE_DRAIN);
            event_list.emplace_back(event);
          }
          craned_meta->drain = true;
          affected_nodes.push_back(craned_id);
        }

        craned_meta->state_reason = request.reason();
        craned_meta->state_reason_uid = request.uid();
        craned_meta->state_reason_time = absl::Now();
        craned_meta->outage.reset();
        SyncNodeRuntimeState_(*craned_meta);
        reply.add_modified_nodes(craned_id);
      } else if (request.new_state() ==
                 crane::grpc::CranedControlState::CRANE_NONE) {
        if (craned_meta->drain == true) {
          if (g_config.Plugin.Enabled) {
            // Set node event info
            event.set_node_name(craned_id);
            event.set_control_state(
                crane::grpc::CranedControlState::CRANE_NONE);
            event_list.emplace_back(event);
          }
          craned_meta->drain = false;
          craned_meta->state_reason.clear();
          craned_meta->state_reason_uid.reset();
          craned_meta->state_reason_time = absl::UnixEpoch();
          craned_meta->outage.reset();
          SyncNodeRuntimeState_(*craned_meta);
        }

        reply.add_modified_nodes(craned_id);
      } else {
        reply.add_not_modified_nodes(craned_id);
        reply.add_not_modified_reasons("Invalid state.");
      }
    } else {
      reply.add_not_modified_nodes(craned_id);
      reply.add_not_modified_reasons("Can't change the state of a DOWN node!");
    }
  }
  if (request.new_state() == crane::grpc::CranedControlState::CRANE_DRAIN) {
    AddResReduceEventsAndUnlock(
        {std::make_pair(absl::InfinitePast(), std::move(affected_nodes))});
  }

  if (reply.modified_nodes_size() > 0 && !FlushNodeState_()) {
    for (const auto& id : reply.modified_nodes()) {
      reply.add_not_modified_nodes(id);
      reply.add_not_modified_reasons(
          "Node state updated in memory, but failed to persist node state.");
    }
    reply.clear_modified_nodes();
  }

  if (g_config.Plugin.Enabled && !event_list.empty()) {
    g_plugin_client->NodeEventHookAsync(std::move(event_list));
  }
  return reply;
}

bool CranedMetaContainer::UpdateNodeDrainState(const std::string& craned_id,
                                               bool is_drain,
                                               const std::string& reason) {
  {
    if (is_drain) LockResReduceEvents();

    CRANE_DEBUG("Updating node '{}' state to {}, reason {}.", craned_id,
                is_drain, reason);

    if (!craned_meta_map_.Contains(craned_id)) {
      CRANE_ERROR("Unknown craned_id '{}', cannot update drain state.",
                  craned_id);
      if (is_drain) UnlockResReduceEvents();
      return false;
    }

    auto craned_meta = craned_meta_map_[craned_id];

    if (!craned_meta || !craned_meta->alive) {
      CRANE_ERROR("craned '{}' is DOWN; refuse to change drain state.",
                  craned_id);
      if (is_drain) UnlockResReduceEvents();
      return false;
    }

    const bool update_quarantine_reason =
        is_drain &&
        std::string_view(reason).starts_with(kShardQuarantineReasonPrefix) &&
        craned_meta->state_reason != reason;
    if (craned_meta->drain == is_drain && !update_quarantine_reason) {
      if (is_drain) UnlockResReduceEvents();
    } else {
      const bool newly_drained = is_drain && !craned_meta->drain;
      craned_meta->drain = is_drain;
      craned_meta->state_reason = reason;
      craned_meta->state_reason_uid.reset();
      craned_meta->state_reason_time =
          reason.empty() ? absl::UnixEpoch() : absl::Now();
      craned_meta->outage.reset();
      SyncNodeRuntimeState_(*craned_meta);

      if (newly_drained) {
        AddResReduceEventsAndUnlock({std::make_pair(
            absl::InfinitePast(), std::vector<CranedId>{craned_id})});
      } else if (is_drain) {
        UnlockResReduceEvents();
      }
    }
  }

  return FlushNodeState_();
}

bool CranedMetaContainer::DrainNodeForFault(const std::string& craned_id,
                                            const std::string& reason) {
  {
    LockResReduceEvents();

    CRANE_DEBUG("Draining node '{}' for launch fault, reason: {}.", craned_id,
                reason);

    if (!craned_meta_map_.Contains(craned_id)) {
      CRANE_ERROR("Unknown craned_id '{}', cannot drain for launch fault.",
                  craned_id);
      UnlockResReduceEvents();
      return false;
    }

    auto craned_meta = craned_meta_map_[craned_id];
    if (!craned_meta) {
      UnlockResReduceEvents();
      return false;
    }
    if (craned_meta->static_meta.flags[NodeFlags::Future] &&
        !craned_meta->future_mapped) {
      CRANE_WARN("Ignoring launch-fault drain for unmapped FUTURE node '{}'.",
                 craned_id);
      UnlockResReduceEvents();
      return false;
    }

    if (craned_meta->drain) {
      UnlockResReduceEvents();
    } else {
      craned_meta->drain = true;
      craned_meta->state_reason = reason;
      craned_meta->state_reason_uid.reset();
      craned_meta->state_reason_time =
          reason.empty() ? absl::UnixEpoch() : absl::Now();

      if (craned_meta->alive) {
        craned_meta->outage.reset();
        SyncNodeRuntimeState_(*craned_meta);
        AddResReduceEventsAndUnlock({std::make_pair(
            absl::InfinitePast(), std::vector<CranedId>{craned_id})});
      } else {
        SyncNodeRuntimeState_(*craned_meta);
        UnlockResReduceEvents();
      }
    }
  }

  return FlushNodeState_();
}

bool CranedMetaContainer::UpdateNodePowerState(
    const CranedId& craned_id, crane::grpc::CranedPowerState state) {
  if (!crane::grpc::CranedPowerState_IsValid(state)) {
    CRANE_WARN("Ignoring invalid power state {} for node {}.",
               static_cast<int>(state), craned_id);
    return false;
  }
  {
    std::unique_lock<std::recursive_mutex> lifecycle_lock;
    if (g_craned_keeper) lifecycle_lock = g_craned_keeper->GetLifecycleLock();
    auto craned_meta = craned_meta_map_[craned_id];
    if (!craned_meta) return false;
    if (craned_meta->static_meta.flags[NodeFlags::Future] &&
        !craned_meta->future_mapped) {
      CRANE_WARN("Ignoring power state update for unmapped FUTURE node '{}'.",
                 craned_id);
      return false;
    }
    if (craned_meta->power_state != state) {
      craned_meta->power_state = state;
      SyncNodeRuntimeState_(*craned_meta);
    }
  }

  return FlushNodeState_();
}

std::list<PartitionId> CranedMetaContainer::GetNodePartitions_(
    const CranedId& node_id) {
  auto node = craned_meta_map_[node_id];
  return node ? node->static_meta.partition_ids : std::list<PartitionId>{};
}

crane::grpc::DynamicNodeDefinition CranedMetaContainer::NodeDefinition_(
    const CranedMeta& node) {
  crane::grpc::DynamicNodeDefinition definition;
  const auto& meta = node.static_meta;
  definition.set_name(meta.hostname);
  definition.set_cpu(static_cast<uint32_t>(meta.res.GetCpuSet().cpu_count));
  definition.set_memory_bytes(meta.res.GetMemoryBytes());
  definition.set_sockets(meta.node_topo_info.sockets);
  for (const auto& feature : meta.features) definition.add_features(feature);
  for (const auto& partition : meta.partition_ids)
    definition.add_partitions(partition);
  return definition;
}

crane::grpc::DynamicNodeDefinition CranedMetaContainer::GetNodeDefinition(
    const CranedId& craned_id) {
  auto node = craned_meta_map_[craned_id];
  return node ? NodeDefinition_(*node) : crane::grpc::DynamicNodeDefinition{};
}

std::string CranedMetaContainer::ValidateNodeDefinition_(
    const crane::grpc::DynamicNodeDefinition& definition) {
  const auto& name = definition.name();
  if (name.empty() || name.find_first_not_of(
                          "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
                          "0123456789-_.") != std::string::npos)
    return "Invalid node name.";
  if (craned_meta_map_.Contains(name) || ResolveCranedIdAlias(name) != name)
    return "Node name or alias already exists.";
  if (auto error = NodeResourceError(
          definition.cpu(), definition.memory_bytes(), definition.sockets());
      !error.empty())
    return error;
  if (definition.partitions().empty())
    return "At least one partition must be specified.";
  std::unordered_set<std::string> partitions;
  for (const auto& partition : definition.partitions()) {
    if (!partition_meta_map_.Contains(partition))
      return fmt::format("Unknown partition {}.", partition);
    if (!partitions.emplace(partition).second) return "Duplicate partition.";
  }
  std::unordered_set<std::string> features;
  for (const auto& feature : definition.features()) {
    if (feature.empty() ||
        feature.find_first_of(" ,\t\r\n") != std::string::npos)
      return "Invalid feature.";
    if (!features.emplace(absl::AsciiStrToLower(feature)).second)
      return "Duplicate feature.";
  }
  return {};
}

void CranedMetaContainer::InsertDynamicNode_(
    const crane::grpc::DynamicNodeDefinition& definition) {
  CranedMeta node;
  auto& meta = node.static_meta;
  meta.hostname = definition.name();
  meta.node_hostname = definition.name();
  meta.node_addr = definition.name();
  meta.port = std::strtoul(g_config.CranedListenConf.CranedListenPort.c_str(),
                           nullptr, 10);
  meta.flags[NodeFlags::Future] = true;
  meta.flags[NodeFlags::Dynamic] = true;
  meta.features.assign(definition.features().begin(),
                       definition.features().end());
  meta.partition_ids.assign(definition.partitions().begin(),
                            definition.partitions().end());
  meta.partition_ids.sort();
  meta.node_topo_info.sockets = definition.sockets();
  meta.res.GetCpuSet().cpu_count = cpu_t(definition.cpu());
  for (uint32_t cpu = 0; cpu < definition.cpu(); ++cpu)
    meta.res.GetCpuSet().core_ids.insert(cpu);
  meta.res.SetMemoryBytes(definition.memory_bytes());
  meta.res.SetMemorySwBytes(definition.memory_bytes());
  node.res_total = meta.res;
  node.res_avail = meta.res;
  node.remote_meta.craned_version = "unknown";
  node.remote_meta.sys_rel_info.name = "unknown";

  const auto part_ids = meta.partition_ids;
  const auto res = meta.res;
  craned_meta_map_.Emplace(definition.name(), std::move(node));

  auto partitions = partition_meta_map_.GetMapSharedPtr();
  std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> partition_locks;
  for (const auto& id : part_ids)
    partition_locks.emplace_back(partitions->at(id).GetExclusivePtr());
  for (auto& partition : partition_locks) {
    partition->craned_ids.emplace(definition.name());
    partition->partition_global_meta.res_total_inc_dead += res;
  }
}

void CranedMetaContainer::RefreshPartitionNodeLists_(
    const TreeSet<PartitionId>& part_ids) {
  auto partitions = partition_meta_map_.GetMapSharedPtr();
  for (const auto& part_id : part_ids) {
    auto partition = partitions->at(part_id).GetExclusivePtr();
    auto& global = partition->partition_global_meta;
    global.node_cnt = partition->craned_ids.size();
    global.nodelist_str = util::HostNameListToStr(partition->craned_ids);
  }
}

void CranedMetaContainer::RebuildRuntimeStateIndexLocked_() {
  m_runtime_state_index_.clear();
  const auto& runtime_states = m_node_state_.runtime_states();
  m_runtime_state_index_.reserve(runtime_states.size());
  for (int i = 0; i < runtime_states.size(); ++i) {
    m_runtime_state_index_[runtime_states.Get(i).node_name()] = i;
  }
}

void CranedMetaContainer::CommitPersistedNodesLocked_(
    crane::grpc::NodeStateSnapshot&& snapshot, uint64_t base_version,
    bool dir_synced, const HashSet<CranedId>* erased_runtime_ids) {
  *m_node_state_.mutable_nodes() = std::move(*snapshot.mutable_nodes());
  if (erased_runtime_ids != nullptr && !erased_runtime_ids->empty()) {
    auto* live_runtime = m_node_state_.mutable_runtime_states();
    live_runtime->erase(
        std::remove_if(live_runtime->begin(), live_runtime->end(),
                       [&](const auto& state) {
                         return erased_runtime_ids->contains(state.node_name());
                       }),
        live_runtime->end());
    RebuildRuntimeStateIndexLocked_();
  }
  const uint64_t new_version = ++m_node_state_version_;
  if (dir_synced && new_version == base_version + 1)
    m_node_state_flushed_version_ = new_version;
}

bool CranedMetaContainer::SyncNodeRuntimeState_(const CranedMeta& node) {
  const std::string& node_name = node.static_meta.hostname;
  const bool has_state = HasNonDefaultRuntimeState(node);
  absl::MutexLock lock(&m_node_state_mtx_);
  auto* runtime_states = m_node_state_.mutable_runtime_states();
  auto idx_it = m_runtime_state_index_.find(node_name);
  if (idx_it != m_runtime_state_index_.end()) {
    const int idx = idx_it->second;
    if (!has_state) {
      const int last = runtime_states->size() - 1;
      if (idx != last) {
        runtime_states->SwapElements(idx, last);
        m_runtime_state_index_[runtime_states->Get(idx).node_name()] = idx;
      }
      runtime_states->RemoveLast();
      m_runtime_state_index_.erase(idx_it);
      ++m_node_state_version_;
      return true;
    }
    auto updated = BuildNodeRuntimeState(node);
    if (NodeRuntimeStateEqual(runtime_states->Get(idx), updated)) return false;
    *runtime_states->Mutable(idx) = std::move(updated);
    ++m_node_state_version_;
    return true;
  }
  if (!has_state) return false;
  const int new_idx = runtime_states->size();
  *runtime_states->Add() = BuildNodeRuntimeState(node);
  m_runtime_state_index_.emplace(node_name, new_idx);
  ++m_node_state_version_;
  return true;
}

bool CranedMetaContainer::FlushNodeState_() {
  {
    absl::MutexLock lock(&m_node_state_mtx_);
    if (m_node_state_flushed_version_ == m_node_state_version_) return true;
  }
  absl::MutexLock io_lock(&m_node_state_io_mtx_);
  while (true) {
    crane::grpc::NodeStateSnapshot snapshot;
    uint64_t version = 0;
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      if (m_node_state_flushed_version_ == m_node_state_version_) return true;
      snapshot = m_node_state_;
      version = m_node_state_version_;
    }
    bool dir_synced = false;
    if (!SaveNodeState_(snapshot, &dir_synced) || !dir_synced) return false;
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      if (version > m_node_state_flushed_version_)
        m_node_state_flushed_version_ = version;
      if (m_node_state_flushed_version_ == m_node_state_version_) return true;
    }
  }
}

bool CranedMetaContainer::SaveNodeState_(
    const crane::grpc::NodeStateSnapshot& snapshot, bool* dir_synced) {
  if (dir_synced != nullptr) *dir_synced = true;
  if (g_config.CraneCtldDbPath.empty()) return true;
  const std::string path = g_config.CraneCtldDbPath.string() + ".nodes";
  // An empty state is stored as no file, so that an existing empty file can
  // only be a damaged one.
  if (snapshot.nodes().empty() && snapshot.runtime_states().empty()) {
    if (unlink(path.c_str()) != 0 && errno != ENOENT) {
      CRANE_ERROR("Cannot remove node state {}: {}", path, strerror(errno));
      if (dir_synced != nullptr) *dir_synced = false;
      return false;
    }
  } else {
    const std::string temporary = path + ".tmp";
    const std::string bytes = snapshot.SerializeAsString();
    int fd =
        open(temporary.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd == -1) {
      CRANE_ERROR("Cannot open node state {}: {}", temporary, strerror(errno));
      if (dir_synced != nullptr) *dir_synced = false;
      return false;
    }
    size_t written = 0;
    while (written < bytes.size()) {
      ssize_t n = write(fd, bytes.data() + written, bytes.size() - written);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) break;
      written += n;
    }
    bool ok = written == bytes.size() && fsync(fd) == 0;
    if (close(fd) != 0) ok = false;
    if (ok) ok = rename(temporary.c_str(), path.c_str()) == 0;
    if (!ok) {
      CRANE_ERROR("Cannot save node state {}: {}", path, strerror(errno));
      unlink(temporary.c_str());
      if (dir_synced != nullptr) *dir_synced = false;
      return false;
    }
  }
  auto directory = std::filesystem::path(path).parent_path();
  if (directory.empty()) directory = ".";
  int fd = open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  bool synced = fd != -1 && fsync(fd) == 0;
  if (!synced)
    CRANE_ERROR("Cannot sync node state directory {}: {}", directory.string(),
                strerror(errno));
  if (fd != -1) close(fd);
  if (dir_synced != nullptr) *dir_synced = synced;
  return true;
}

void CranedMetaContainer::RestoreNodeState_() {
  if (g_config.CraneCtldDbPath.empty()) return;
  const std::string path = g_config.CraneCtldDbPath.string() + ".nodes";
  std::ifstream file(path, std::ios::binary);
  if (!file) {
    if (!std::filesystem::exists(path)) return;
    CRANE_ERROR("Cannot open node state {}.", path);
    std::exit(1);
  }
  crane::grpc::NodeStateSnapshot snapshot;
  if (!snapshot.ParseFromIstream(&file)) {
    CRANE_ERROR("Cannot parse node state {}.", path);
    std::exit(1);
  }
  if (snapshot.nodes().empty() && snapshot.runtime_states().empty()) {
    CRANE_ERROR(
        "Node state {} is empty, so persisted node definitions, FUTURE "
        "mappings, and runtime states would be lost. Restore it from a backup, "
        "or remove it to start without them.",
        path);
    std::exit(1);
  }
  std::unordered_set<std::string> restored;
  TreeSet<PartitionId> changed_part_ids;
  bool adopted = false;
  for (auto& state : *snapshot.mutable_nodes()) {
    const auto& definition = state.definition();
    // A node created at runtime may be moved into YAML as a FUTURE node
    // with the same definition; it then follows the rules of YAML nodes.
    if (state.dynamic() && g_config.Nodes.contains(definition.name())) {
      state.set_dynamic(false);
      adopted = true;
    }
    std::string error;
    if (!restored.emplace(definition.name()).second)
      error = "Duplicate persisted node.";
    else if (state.dynamic())
      error = ValidateNodeDefinition_(definition);
    else {
      auto node = craned_meta_map_[definition.name()];
      if (!node || !node->static_meta.flags[NodeFlags::Future]) {
        error =
            "Persisted FUTURE node name/state is absent from configuration.";
      } else {
        const auto current = NodeDefinition_(*node);
        std::vector<std::string> conflicts;
        if (definition.cpu() != current.cpu()) conflicts.emplace_back("cpu");
        if (definition.memory_bytes() != current.memory_bytes())
          conflicts.emplace_back("memory");
        if (definition.sockets() != current.sockets())
          conflicts.emplace_back("sockets");
        auto feature_set = [](const auto& features) {
          std::set<std::string> result;
          for (const auto& feature : features)
            result.emplace(absl::AsciiStrToLower(feature));
          return result;
        };
        if (feature_set(definition.features()) !=
            feature_set(current.features()))
          conflicts.emplace_back("features");
        if (std::set<std::string>(definition.partitions().begin(),
                                  definition.partitions().end()) !=
            std::set<std::string>(current.partitions().begin(),
                                  current.partitions().end()))
          conflicts.emplace_back("partitions");
        if (!conflicts.empty())
          error = fmt::format(
              "Persisted FUTURE definition conflicts with YAML "
              "fields: {}.",
              absl::StrJoin(conflicts, ", "));
      }
      if (!error.empty())
        error +=
            " Restore the previous YAML and restart Ctld; drain jobs, "
            "remove reservations, stop the old Craned, then reset the "
            "node to FUTURE (or delete it if it was created at runtime) "
            "before editing YAML. Keep the .nodes file for job recovery.";
    }
    if (!error.empty()) {
      CRANE_ERROR("Cannot restore node {}: {}", definition.name(), error);
      std::exit(1);
    }
    if (state.dynamic()) {
      InsertDynamicNode_(definition);
      changed_part_ids.insert(definition.partitions().begin(),
                              definition.partitions().end());
    }
    if (!state.node_hostname().empty() && !state.node_addr().empty()) {
      if (NodeHostnameConflicts_(definition.name(), state.node_hostname())) {
        CRANE_ERROR("Persisted hostname {} of node {} is used by another node.",
                    state.node_hostname(), definition.name());
        std::exit(1);
      }
      ClaimFutureNode_(definition.name(), state.node_hostname(),
                       state.node_addr());
    } else if (!state.node_hostname().empty() || !state.node_addr().empty()) {
      CRANE_ERROR("Incomplete persisted mapping for node {}.",
                  definition.name());
      std::exit(1);
    }
  }
  std::unordered_set<std::string> restored_runtime;
  bool runtime_pruned = false;
  auto* runtime_states = snapshot.mutable_runtime_states();
  for (auto it = runtime_states->begin(); it != runtime_states->end();) {
    const auto& state = *it;
    if (state.node_name().empty()) {
      CRANE_ERROR("Persisted runtime state is missing node_name.");
      std::exit(1);
    }
    if (!restored_runtime.emplace(state.node_name()).second) {
      CRANE_ERROR("Duplicate persisted runtime state for node {}.",
                  state.node_name());
      std::exit(1);
    }
    auto node = craned_meta_map_[state.node_name()];
    if (!node ||
        (node->static_meta.flags[NodeFlags::Future] && !node->future_mapped)) {
      CRANE_WARN(
          "Ignoring persisted runtime state for node {} absent from active "
          "configuration.",
          state.node_name());
      it = runtime_states->erase(it);
      runtime_pruned = true;
      continue;
    }
    node->drain = state.drain();
    node->state_reason = state.state_reason();
    if (state.has_state_reason_uid())
      node->state_reason_uid = state.state_reason_uid();
    else
      node->state_reason_uid.reset();
    if (state.has_state_reason_time() &&
        state.state_reason_time().seconds() > 0) {
      node->state_reason_time =
          absl::FromUnixSeconds(state.state_reason_time().seconds());
    } else {
      node->state_reason_time = absl::UnixEpoch();
    }
    node->has_registered = state.has_registered();
    if (state.has_outage()) {
      const absl::Time outage_time =
          state.outage().has_time()
              ? absl::FromUnixSeconds(state.outage().time().seconds())
              : absl::UnixEpoch();
      node->outage = NodeOutage{state.outage().uid(), outage_time};
    } else {
      node->outage.reset();
    }
    if (crane::grpc::CranedPowerState_IsValid(state.power_state())) {
      node->power_state = state.power_state();
    } else {
      CRANE_WARN("Ignoring invalid persisted power state {} for node {}.",
                 static_cast<int>(state.power_state()), state.node_name());
      node->power_state = crane::grpc::CRANE_POWER_IDLE;
      it->set_power_state(crane::grpc::CRANE_POWER_IDLE);
      runtime_pruned = true;
    }
    ++it;
  }
  if (adopted) {
    // YAML nodes are only recorded while they are mapped.
    auto* states = snapshot.mutable_nodes();
    states->erase(std::remove_if(states->begin(), states->end(),
                                 [](const auto& state) {
                                   return !state.dynamic() &&
                                          state.node_hostname().empty();
                                 }),
                  states->end());
  }
  {
    absl::MutexLock io_lock(&m_node_state_io_mtx_);
    bool persisted_clean = true;
    if (adopted || runtime_pruned) {
      bool dir_synced = false;
      if (!SaveNodeState_(snapshot, &dir_synced)) {
        if (adopted) std::exit(1);
        CRANE_WARN(
            "Failed to persist pruned node runtime state on startup; will "
            "retry asynchronously.");
        persisted_clean = false;
      } else if (!dir_synced) {
        persisted_clean = false;
      }
    }
    absl::MutexLock lock(&m_node_state_mtx_);
    m_node_state_ = std::move(snapshot);
    RebuildRuntimeStateIndexLocked_();
    m_node_state_version_ = persisted_clean ? 0 : 1;
    m_node_state_flushed_version_ = 0;
  }
  RefreshPartitionNodeLists_(changed_part_ids);
}

crane::grpc::CreateNodesReply CranedMetaContainer::CreateNodes(
    const crane::grpc::CreateNodesRequest& request) {
  auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
  crane::grpc::CreateNodesReply reply;
  std::unordered_set<std::string> names;
  std::vector<std::string> errors;
  for (const auto& definition : request.nodes()) {
    errors.emplace_back(names.emplace(definition.name()).second
                            ? ValidateNodeDefinition_(definition)
                            : "Duplicate node name in request.");
  }
  if (std::ranges::any_of(errors,
                          [](const auto& error) { return error.empty(); })) {
    absl::MutexLock io_lock(&m_node_state_io_mtx_);
    crane::grpc::NodeStateSnapshot snapshot;
    uint64_t base_version = 0;
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      snapshot = m_node_state_;
      base_version = m_node_state_version_;
    }
    for (int i = 0; i < request.nodes_size(); ++i) {
      if (errors[i].empty()) {
        auto* state = snapshot.add_nodes();
        *state->mutable_definition() = request.nodes(i);
        state->set_dynamic(true);
      }
    }
    bool dir_synced = false;
    if (SaveNodeState_(snapshot, &dir_synced)) {
      absl::MutexLock lock(&m_node_state_mtx_);
      CommitPersistedNodesLocked_(std::move(snapshot), base_version,
                                  dir_synced);
    } else {
      for (auto& error : errors)
        if (error.empty()) error = "Failed to persist node definitions.";
    }
  }
  TreeSet<PartitionId> changed_part_ids;
  for (int i = 0; i < request.nodes_size(); ++i) {
    const auto& definition = request.nodes(i);
    if (errors[i].empty()) {
      InsertDynamicNode_(definition);
      changed_part_ids.insert(definition.partitions().begin(),
                              definition.partitions().end());
      reply.add_created_nodes(definition.name());
      CRANE_INFO("User {} created FUTURE node {}.", request.uid(),
                 definition.name());
    } else {
      reply.add_not_created_nodes(definition.name());
      reply.add_not_created_reasons(errors[i]);
    }
  }
  RefreshPartitionNodeLists_(changed_part_ids);
  return reply;
}

crane::grpc::DeleteNodesReply CranedMetaContainer::DeleteNodes(
    const crane::grpc::DeleteNodesRequest& request) {
  auto lifecycle_lock = g_craned_keeper->GetLifecycleLock();
  crane::grpc::DeleteNodesReply reply;
  auto errors = DeleteOrResetNodes_(request.node_names(), false);
  for (int i = 0; i < request.node_names_size(); ++i) {
    const auto& id = request.node_names(i);
    if (errors[i].empty()) {
      reply.add_deleted_nodes(id);
      CRANE_INFO("User {} deleted node {}.", request.uid(), id);
    } else {
      reply.add_not_deleted_nodes(id);
      reply.add_not_deleted_reasons(errors[i]);
    }
  }
  return reply;
}

std::vector<std::string> CranedMetaContainer::DeleteOrResetNodes_(
    const google::protobuf::RepeatedPtrField<std::string>& ids,
    bool reset_to_future) {
  std::vector<std::string> errors(ids.size());
  TreeSet<CranedId> node_ids;
  TreeSet<PartitionId> part_ids;
  for (int i = 0; i < ids.size(); ++i) {
    if (!node_ids.emplace(ids[i]).second) {
      errors[i] = "Duplicate node name in request.";
      continue;
    }
    for (const auto& part_id : GetNodePartitions_(ids[i]))
      part_ids.emplace(part_id);
  }

  // A pending job requiring a deleted node could never be scheduled.
  std::unordered_set<CranedId> pending_nodes;
  if (!reset_to_future)
    pending_nodes = g_job_scheduler->GetPendingJobIncludedNodes();

  LockResReduceEvents();
  HashSet<CranedId> changed_ids;
  TreeSet<PartitionId> changed_part_ids;
  {
    // Lock partitions and nodes in sorted order, then save one snapshot for
    // the whole batch.
    auto partitions = partition_meta_map_.GetMapSharedPtr();
    HashMap<PartitionId, util::Synchronized<PartitionMeta>::ExclusivePtr>
        partition_locks;
    for (const auto& part_id : part_ids)
      partition_locks.emplace(part_id,
                              partitions->at(part_id).GetExclusivePtr());
    HashMap<CranedId, CranedMetaPtr> nodes;
    for (const auto& id : node_ids) nodes.emplace(id, craned_meta_map_[id]);

    for (int i = 0; i < ids.size(); ++i) {
      if (!errors[i].empty()) continue;
      auto& node = nodes.at(ids[i]);
      if (!node)
        errors[i] = "Unknown node.";
      else if (reset_to_future && !node->static_meta.flags[NodeFlags::Future])
        errors[i] = "Only FUTURE nodes can have their machine binding reset.";
      else if (!reset_to_future && !node->static_meta.flags[NodeFlags::Dynamic])
        errors[i] = "Only manually created nodes can be deleted.";
      else if (!node->rn_job_res_map.empty())
        errors[i] = "Node has allocated or completing jobs.";
      else if (!node->resv_in_node_map.empty())
        errors[i] = "Node belongs to a reservation.";
      else if (pending_nodes.contains(ids[i]))
        errors[i] = "Node is required by the nodelist of pending jobs.";
      else if (node->alive)
        errors[i] = "Node is online. Stop its craned first.";
      else if (reset_to_future && !node->future_mapped)
        errors[i] = "Node is not mapped to a machine.";
      else
        changed_ids.emplace(ids[i]);
    }

    if (!changed_ids.empty()) {
      absl::MutexLock io_lock(&m_node_state_io_mtx_);
      crane::grpc::NodeStateSnapshot snapshot;
      uint64_t base_version = 0;
      {
        absl::MutexLock lock(&m_node_state_mtx_);
        snapshot = m_node_state_;
        base_version = m_node_state_version_;
      }
      auto* states = snapshot.mutable_nodes();
      for (auto it = states->begin(); it != states->end();) {
        if (!changed_ids.contains(it->definition().name())) {
          ++it;
        } else if (reset_to_future && it->dynamic()) {
          it->clear_node_hostname();
          it->clear_node_addr();
          ++it;
        } else {
          it = states->erase(it);
        }
      }
      auto* runtime_states = snapshot.mutable_runtime_states();
      runtime_states->erase(
          std::remove_if(runtime_states->begin(), runtime_states->end(),
                         [&](const auto& state) {
                           return changed_ids.contains(state.node_name());
                         }),
          runtime_states->end());
      bool dir_synced = false;
      if (!SaveNodeState_(snapshot, &dir_synced)) {
        for (int i = 0; i < ids.size(); ++i) {
          if (errors[i].empty() && changed_ids.contains(ids[i]))
            errors[i] = reset_to_future ? "Failed to persist FUTURE node reset."
                                        : "Failed to persist node deletion.";
        }
        changed_ids.clear();
      } else {
        absl::MutexLock lock(&m_node_state_mtx_);
        CommitPersistedNodesLocked_(std::move(snapshot), base_version,
                                    dir_synced, &changed_ids);
      }
    }

    for (const auto& id : changed_ids) {
      auto& node = *nodes.at(id);
      g_craned_keeper->RetireCraned(id);
      if (node.static_meta.node_hostname != id) {
        util::write_lock_guard lock(g_craned_id_by_alias_mtx);
        g_config.CranedIdByAlias.erase(node.static_meta.node_hostname);
      }
      for (const auto& part_id : node.static_meta.partition_ids) {
        auto& partition = partition_locks.at(part_id);
        auto& global = partition->partition_global_meta;
        if (node.future_mapped) global.res_total -= node.res_total;
        if (!reset_to_future) {
          global.res_total_inc_dead -= node.static_meta.res;
          partition->craned_ids.erase(id);
          changed_part_ids.emplace(part_id);
        }
      }
      if (reset_to_future) {
        CranedMeta future_node;
        future_node.static_meta = std::move(node.static_meta);
        future_node.static_meta.node_hostname = id;
        future_node.static_meta.node_addr = id;
        future_node.res_total = future_node.static_meta.res;
        future_node.res_avail = future_node.static_meta.res;
        future_node.remote_meta.craned_version = "unknown";
        future_node.remote_meta.sys_rel_info.name = "unknown";
        node = std::move(future_node);
      }
    }
  }
  if (changed_ids.empty()) {
    UnlockResReduceEvents();
    return errors;
  }
  // Erasing takes the node map write lock; release metadata locks first.
  if (!reset_to_future)
    for (const auto& id : changed_ids) craned_meta_map_.Erase(id);
  RefreshPartitionNodeLists_(changed_part_ids);
  AddResReduceEventsAndUnlock({std::make_pair(
      absl::InfinitePast(),
      std::vector<CranedId>(changed_ids.begin(), changed_ids.end()))});
  return errors;
}

std::expected<CranedId, std::string> CranedMetaContainer::MatchFutureNode(
    const crane::grpc::FutureNodeCandidate& request,
    const std::string& craned_addr) {
  auto keeper_lock = g_craned_keeper->GetLifecycleLock();
  if (request.hostname().empty() || craned_addr.empty())
    return std::unexpected("Hostname and address are required.");

  constexpr double kBytesPerGB = 1024 * 1024 * 1024;
  double real_mem_gb =
      static_cast<double>(request.memory_bytes()) / kBytesPerGB;

  auto persist_mapping = [&](const CranedId& id) {
    crane::grpc::DynamicNodeDefinition definition;
    bool is_dynamic = false;
    {
      auto node = craned_meta_map_[id];
      if (!node) return false;
      definition = NodeDefinition_(*node);
      is_dynamic = node->static_meta.flags[NodeFlags::Dynamic];
    }
    absl::MutexLock io_lock(&m_node_state_io_mtx_);
    crane::grpc::NodeStateSnapshot snapshot;
    uint64_t base_version = 0;
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      if (m_node_state_flushed_version_ == m_node_state_version_) {
        for (const auto& state : m_node_state_.nodes()) {
          if (state.definition().name() == id &&
              state.node_hostname() == request.hostname() &&
              state.node_addr() == craned_addr)
            return true;
        }
      }
      snapshot = m_node_state_;
      base_version = m_node_state_version_;
    }
    bool found = false;
    for (auto& state : *snapshot.mutable_nodes()) {
      if (state.definition().name() == id) {
        state.set_node_hostname(request.hostname());
        state.set_node_addr(craned_addr);
        found = true;
        break;
      }
    }
    if (!found) {
      auto* state = snapshot.add_nodes();
      *state->mutable_definition() = std::move(definition);
      state->set_dynamic(is_dynamic);
      state->set_node_hostname(request.hostname());
      state->set_node_addr(craned_addr);
    }
    bool dir_synced = false;
    if (!SaveNodeState_(snapshot, &dir_synced)) return false;
    {
      absl::MutexLock lock(&m_node_state_mtx_);
      CommitPersistedNodesLocked_(std::move(snapshot), base_version,
                                  dir_synced);
    }
    return true;
  };

  auto lacks_feature = [&](const CranedStaticMeta& meta) {
    return !request.feature().empty() &&
           std::ranges::none_of(meta.features, [&](const auto& feature) {
             return absl::EqualsIgnoreCase(feature, request.feature());
           });
  };

  // A restarted craned on an already mapped machine reuses its previous
  // mapping instead of claiming (and thus leaking) another node. A machine
  // whose hostname has changed is recognized by its address.
  CranedId selected_id;
  {
    auto craned_map = craned_meta_map_.GetMapConstSharedPtr();
    for (const auto& [craned_id, craned_meta_ptr] : *craned_map) {
      auto craned_meta = craned_meta_ptr.GetExclusivePtr();
      const auto& static_meta = craned_meta->static_meta;
      if (!static_meta.flags[NodeFlags::Future] || !craned_meta->future_mapped)
        continue;
      if (static_meta.node_hostname == request.hostname()) {
        selected_id = craned_id;
        break;
      }
      if (static_meta.node_addr == craned_addr) selected_id = craned_id;
    }
  }
  if (!selected_id.empty()) {
    {
      auto node = craned_meta_map_[selected_id];
      const auto& meta = node->static_meta;
      if (request.cpu() <
              static_cast<uint32_t>(meta.res.GetCpuSet().cpu_count) ||
          real_mem_gb + kMemoryToleranceGB <
              static_cast<double>(meta.res.GetMemoryBytes()) / kBytesPerGB) {
        return std::unexpected(fmt::format(
            "Hardware no longer matches the mapped FUTURE node {}. Reset the "
            "node to FUTURE to map this machine to another node.",
            selected_id));
      }
      if (node->alive && meta.node_addr != craned_addr) {
        return std::unexpected(
            "FUTURE node is already online at another address.");
      }
      // The feature only selects a node for the first mapping.
      if (lacks_feature(meta))
        CRANE_WARN(
            "Craned {} keeps its mapping to FUTURE node {}, which "
            "lacks the requested feature '{}'.",
            request.hostname(), selected_id, request.feature());
    }
    if (NodeHostnameConflicts_(selected_id, request.hostname()))
      return std::unexpected(fmt::format("Hostname {} is used by another node.",
                                         request.hostname()));
    if (!persist_mapping(selected_id))
      return std::unexpected("Failed to persist FUTURE mapping.");
    {
      auto node = craned_meta_map_[selected_id];
      auto& meta = node->static_meta;
      if (meta.node_hostname != request.hostname()) {
        util::write_lock_guard lock(g_craned_id_by_alias_mtx);
        if (meta.node_hostname != selected_id)
          g_config.CranedIdByAlias.erase(meta.node_hostname);
        if (request.hostname() != selected_id)
          g_config.CranedIdByAlias[request.hostname()] = selected_id;
        meta.node_hostname = request.hostname();
      }
      meta.node_addr = craned_addr;
    }
    CRANE_INFO("Craned {} at {} reuses its mapping to FUTURE node {}.",
               request.hostname(), craned_addr, selected_id);
    return selected_id;
  }

  struct Candidate {
    CranedId id;
    bool reserved_by_feature;
    uint32_t cpu;
    uint64_t memory_bytes;
  };
  std::vector<Candidate> candidates;
  {
    auto craned_map = craned_meta_map_.GetMapConstSharedPtr();
    for (const auto& [craned_id, craned_meta_ptr] : *craned_map) {
      auto craned_meta = craned_meta_ptr.GetExclusivePtr();
      const auto& static_meta = craned_meta->static_meta;
      if (!static_meta.flags[NodeFlags::Future] || craned_meta->future_mapped)
        continue;

      if (lacks_feature(static_meta)) continue;

      auto config_cpu =
          static_cast<uint32_t>(static_meta.res.GetCpuSet().cpu_count);
      if (request.cpu() < config_cpu) continue;

      double config_mem_gb =
          static_cast<double>(static_meta.res.GetMemoryBytes()) / kBytesPerGB;
      if (real_mem_gb + kMemoryToleranceGB < config_mem_gb) continue;

      candidates.emplace_back(
          craned_id, request.feature().empty() && !static_meta.features.empty(),
          config_cpu, static_meta.res.GetMemoryBytes());
    }
  }

  if (candidates.empty()) {
    return std::unexpected(
        fmt::format("No matching unmapped FUTURE node (cpu: {}, mem: {:.3f}GB, "
                    "feature: '{}').",
                    request.cpu(), real_mem_gb, request.feature()));
  }

  // A machine that requests no feature leaves the nodes that carry features
  // to the machines asking for them whenever it can. Among the rest, pick the
  // node that wastes the least of the machine, then the smallest name for
  // deterministic mapping. Nodes whose NodeHostname would conflict with
  // another node are skipped: if the hostname is a NodeName, only that node
  // itself can be chosen.
  std::ranges::sort(candidates, [](const Candidate& a, const Candidate& b) {
    if (a.reserved_by_feature != b.reserved_by_feature)
      return b.reserved_by_feature;
    if (a.cpu != b.cpu) return a.cpu > b.cpu;
    if (a.memory_bytes != b.memory_bytes)
      return a.memory_bytes > b.memory_bytes;
    return NaturalLess(a.id, b.id);
  });
  auto candidate_it =
      std::ranges::find_if(candidates, [&](const Candidate& candidate) {
        return !NodeHostnameConflicts_(candidate.id, request.hostname());
      });
  if (candidate_it == candidates.end())
    return std::unexpected(fmt::format("Hostname {} is used by another node.",
                                       request.hostname()));
  selected_id = candidate_it->id;

  if (!persist_mapping(selected_id))
    return std::unexpected("Failed to persist FUTURE mapping.");
  ClaimFutureNode_(selected_id, request.hostname(), craned_addr);

  CRANE_INFO("Craned {} at {} is mapped to FUTURE node {}.", request.hostname(),
             craned_addr, selected_id);

  return selected_id;
}

bool CranedMetaContainer::NodeHostnameConflicts_(
    const CranedId& craned_id, const std::string& node_hostname) {
  if (node_hostname == craned_id) return false;
  if (craned_meta_map_.Contains(node_hostname)) return true;
  const CranedId owner = ResolveCranedIdAlias(node_hostname);
  return owner != node_hostname && owner != craned_id;
}

void CranedMetaContainer::ClaimFutureNode_(const CranedId& craned_id,
                                           const std::string& node_hostname,
                                           const std::string& node_addr) {
  auto part_ids = GetNodePartitions_(craned_id);

  std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> part_meta_ptrs;
  part_meta_ptrs.reserve(part_ids.size());

  auto raw_part_metas_map = partition_meta_map_.GetMapSharedPtr();

  // Acquire all partition locks first.
  for (PartitionId const& part_id : part_ids)
    part_meta_ptrs.emplace_back(
        raw_part_metas_map->at(part_id).GetExclusivePtr());

  // Then acquire craned meta lock.
  auto node_meta = craned_meta_map_[craned_id];
  node_meta->future_mapped = true;
  if (!node_hostname.empty()) {
    node_meta->static_meta.node_hostname = node_hostname;
    if (node_hostname != craned_id) {
      util::write_lock_guard lock(g_craned_id_by_alias_mtx);
      g_config.CranedIdByAlias[node_hostname] = craned_id;
    }
  }
  node_meta->static_meta.node_addr = node_addr;

  for (auto& partition_meta : part_meta_ptrs) {
    PartitionGlobalMeta& part_global_meta =
        partition_meta->partition_global_meta;
    part_global_meta.res_total += node_meta->static_meta.res;
  }
}

CraneExpected<void> CranedMetaContainer::ModifyPartitionAcl(
    const std::string& partition_name, bool is_allowed_list,
    std::unordered_set<std::string>&& accounts) {
  CraneExpected<void> result{};

  auto part_metas_map = partition_meta_map_.GetMapSharedPtr();

  const auto part_meta_iter = part_metas_map->find(partition_name);

  if (part_meta_iter == part_metas_map->end())
    return std::unexpected(CraneErrCode::ERR_INVALID_PARTITION);

  auto part_meta = part_meta_iter->second.GetExclusivePtr();
  auto& allowed_accounts = part_meta->partition_global_meta.allowed_accounts;
  auto& denied_accounts = part_meta->partition_global_meta.denied_accounts;

  if (is_allowed_list) {
    allowed_accounts = std::move(accounts);
  } else {
    denied_accounts = std::move(accounts);
  }

  return result;
}

void CranedMetaContainer::LoadPartitionAclFromConfig_(
    const std::string& part_name, PartitionGlobalMeta& meta) {
  auto it = g_config.Partitions.find(part_name);
  if (it != g_config.Partitions.end()) {
    meta.allowed_accounts = it->second.allowed_accounts;
    meta.denied_accounts = it->second.denied_accounts;
  } else {
    meta.allowed_accounts.clear();
    meta.denied_accounts.clear();
  }
}

void CranedMetaContainer::ResetAllPartitionAcls(bool reload_from_config) {
  auto part_metas_map = partition_meta_map_.GetMapSharedPtr();
  for (auto& [part_name, part_meta_ptr] : *part_metas_map) {
    auto part_meta = part_meta_ptr.GetExclusivePtr();
    if (reload_from_config) {
      LoadPartitionAclFromConfig_(part_name, part_meta->partition_global_meta);
    } else {
      part_meta->partition_global_meta.allowed_accounts.clear();
      part_meta->partition_global_meta.denied_accounts.clear();
    }
  }
}

CraneExpected<void> CranedMetaContainer::CheckIfAccountIsAllowedInPartition(
    const std::string& partition_name, const std::string& account_name) {
  auto part_metas_map = partition_meta_map_.GetMapSharedPtr();

  const auto part_meta_iter = part_metas_map->find(partition_name);

  if (part_meta_iter == part_metas_map->end()) {
    CRANE_DEBUG(
        "the partition {} does not exist, submission of the job is "
        "prohibited.",
        partition_name);
    return std::unexpected(CraneErrCode::ERR_INVALID_PARTITION);
  }

  auto part_meta = part_meta_iter->second.GetExclusivePtr();
  const auto& allowed_accounts =
      part_meta->partition_global_meta.allowed_accounts;

  const auto& denied_accounts =
      part_meta->partition_global_meta.denied_accounts;

  if (!allowed_accounts.empty()) {
    if (!allowed_accounts.contains(account_name)) {
      CRANE_DEBUG(
          "The account {} is not in the AllowedAccounts of the partition {}"
          "specified for the job, submission of the job is prohibited.",
          account_name, partition_name);
      return std::unexpected(CraneErrCode::ERR_NOT_IN_ALLOWED_LIST);
    }
  } else if (!denied_accounts.empty()) {
    if (denied_accounts.contains(account_name)) {
      CRANE_DEBUG(
          "The account {} is in the DeniedAccounts of the partition {}"
          "specified for the job, submission of the job is prohibited.",
          account_name, partition_name);
      return std::unexpected(CraneErrCode::ERR_IN_DENIED_LIST);
    }
  }

  return {};
}

void CranedMetaContainer::AddDedicatedResource(
    const CranedId& node_id, const DedicatedResourceInNode& resource) {
  if (!craned_meta_map_.Contains(node_id)) {
    CRANE_ERROR("Try to free resource from an unknown craned {}", node_id);
    return;
  }

  auto part_ids = GetNodePartitions_(node_id);

  std::vector<util::Synchronized<PartitionMeta>::ExclusivePtr> part_meta_ptrs;
  part_meta_ptrs.reserve(part_ids.size());

  auto raw_part_metas_map_ = partition_meta_map_.GetMapSharedPtr();

  // Acquire all partition locks first.
  for (PartitionId const& part_id : part_ids)
    part_meta_ptrs.emplace_back(
        raw_part_metas_map_->at(part_id).GetExclusivePtr());

  // Then acquire craned meta lock.
  auto node_meta = craned_meta_map_[node_id];
  if (!node_meta || !node_meta->alive) return;

  // Find how many resource should add,
  // under the constraint of configured count
  const auto& constraint = node_meta->static_meta.res.GetGres();

  DedicatedResourceInNode intersection = Intersection(constraint, resource);

  node_meta->res_total.GetGres() += intersection;
  node_meta->res_avail.GetGres() += intersection;

  for (auto& partition_meta : part_meta_ptrs) {
    PartitionGlobalMeta& part_global_meta =
        partition_meta->partition_global_meta;
    part_global_meta.res_avail += intersection;
    part_global_meta.res_total += intersection;
  }
}

void CranedMetaContainer::SetGrpcCranedInfoByCranedMeta_(
    const CranedMeta& craned_meta, crane::grpc::CranedInfo* craned_info) {
  const std::string& craned_index = craned_meta.static_meta.hostname;

  *craned_info->mutable_res_total() =
      static_cast<crane::grpc::ResourceInNodeV3>(craned_meta.res_total);
  *craned_info->mutable_res_avail() =
      static_cast<crane::grpc::ResourceInNodeV3>(craned_meta.res_avail);
  *craned_info->mutable_res_alloc() =
      static_cast<crane::grpc::ResourceInNodeV3>(craned_meta.res_in_use);

  craned_info->set_state_reason(craned_meta.state_reason);
  if (craned_meta.state_reason_uid)
    craned_info->set_state_reason_uid(*craned_meta.state_reason_uid);
  if (craned_meta.state_reason_time != absl::UnixEpoch())
    craned_info->mutable_state_reason_time()->set_seconds(
        absl::ToUnixSeconds(craned_meta.state_reason_time));
  if (craned_meta.outage) {
    craned_info->mutable_outage()->set_uid(craned_meta.outage->uid);
    craned_info->mutable_outage()->mutable_time()->set_seconds(
        absl::ToUnixSeconds(craned_meta.outage->time));
  }
  craned_info->set_responding(craned_meta.alive);
  craned_info->set_has_registered(craned_meta.has_registered);
  craned_info->set_port(craned_meta.static_meta.port);
  if (craned_meta.remote_meta.cpu_load)
    craned_info->set_cpu_load(*craned_meta.remote_meta.cpu_load);
  if (craned_meta.remote_meta.free_memory_mb)
    craned_info->set_free_memory_mb(*craned_meta.remote_meta.free_memory_mb);
  // Nodes created at runtime are absent from g_config.Nodes and have no GRES.
  if (auto config_it = g_config.Nodes.find(craned_index);
      config_it == g_config.Nodes.end()) {
    craned_info->set_configured_sockets(
        craned_meta.static_meta.node_topo_info.sockets);
  } else {
    craned_info->set_configured_sockets(
        config_it->second->node_topo_info.sockets);

    for (const auto& resource_name : g_config.GresOrder)
      for (const auto& resource : config_it->second->gres_order) {
        if (resource.name != resource_name) continue;
        auto* ordered = craned_info->add_gres_order();
        ordered->set_name(resource.name);
        ordered->set_type(resource.type);
        for (const auto& device : resource.devices)
          ordered->add_devices(device);
      }
  }

  craned_info->set_dynamic(craned_meta.static_meta.flags[NodeFlags::Dynamic]);
  craned_info->set_hostname(craned_meta.static_meta.hostname);
  craned_info->set_node_hostname(craned_meta.static_meta.node_hostname);
  craned_info->set_node_addr(craned_meta.static_meta.node_addr);
  craned_info->set_craned_version(craned_meta.remote_meta.craned_version);
  craned_info->mutable_craned_start_time()->set_seconds(
      ToUnixSeconds(craned_meta.remote_meta.craned_start_time));
  craned_info->mutable_system_boot_time()->set_seconds(
      ToUnixSeconds(craned_meta.remote_meta.system_boot_time));
  craned_info->mutable_last_busy_time()->set_seconds(
      ToUnixSeconds(craned_meta.last_busy_time));

  std::string system_desc =
      fmt::format("{} {} {}", craned_meta.remote_meta.sys_rel_info.name,
                  craned_meta.remote_meta.sys_rel_info.release,
                  craned_meta.remote_meta.sys_rel_info.version);
  craned_info->set_system_desc(system_desc);

  craned_info->set_running_job_num(craned_meta.rn_job_res_map.size());

  if (craned_meta.drain) {
    craned_info->set_control_state(
        crane::grpc::CranedControlState::CRANE_DRAIN);
  } else {
    craned_info->set_control_state(crane::grpc::CranedControlState::CRANE_NONE);
  }

  // Set power state
  craned_info->set_power_state(craned_meta.power_state);

  if (craned_meta.static_meta.flags[NodeFlags::Future] &&
      !craned_meta.future_mapped) {
    craned_info->set_resource_state(
        crane::grpc::CranedResourceState::CRANE_FUTURE);
  } else if (craned_meta.alive) {
    if (craned_meta.res_in_use.IsZero())
      craned_info->set_resource_state(
          crane::grpc::CranedResourceState::CRANE_IDLE);
    else if (craned_meta.res_avail.IsExhausted())
      craned_info->set_resource_state(
          crane::grpc::CranedResourceState::CRANE_ALLOC);
    else
      craned_info->set_resource_state(
          crane::grpc::CranedResourceState::CRANE_MIX);
  } else {
    craned_info->set_resource_state(
        crane::grpc::CranedResourceState::CRANE_DOWN);
  }

  craned_info->set_dynamic_mapped(
      craned_meta.static_meta.flags[NodeFlags::Future] &&
      craned_meta.future_mapped);
  craned_info->mutable_features()->Assign(
      craned_meta.static_meta.features.begin(),
      craned_meta.static_meta.features.end());

  craned_info->mutable_partition_names()->Assign(
      craned_meta.static_meta.partition_ids.begin(),
      craned_meta.static_meta.partition_ids.end());

  // Set physical CPU socket count from static configuration.
  craned_info->mutable_node_topo_info()->set_sockets(
      craned_meta.static_meta.node_topo_info.sockets);
}

}  // namespace Ctld
