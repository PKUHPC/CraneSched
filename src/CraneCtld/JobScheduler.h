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

#include <array>
#include <atomic>
#include <deque>
#include <functional>
#include <mutex>

#include "Account/AccountDefs.h"
#include "Array.h"
#include "Database/EmbeddedDbClient.h"
#include "EndpointRendezvous.h"
#include "Node/CranedMetaContainer.h"
#include "absl/functional/function_ref.h"
#include "crane/AffinityManager.h"
#include "protos/Crane.pb.h"

namespace util::os {

class PrologEpilogExecutor;

}  // namespace util::os

namespace Ctld {

using TimeAvailResMap = std::map<absl::Time, ResourceView>;

class TimeAvailResView {
 public:
  class Iterator {
   public:
    using iterator_category = std::forward_iterator_tag;
    using value_type = std::pair<absl::Time, ResourceView>;
    using difference_type = std::ptrdiff_t;
    using pointer = const value_type*;
    using reference = const value_type&;

    Iterator() = default;
    reference operator*() const { return m_value_; }
    pointer operator->() const { return &m_value_; }
    Iterator& operator++() {
      Advance_();
      return *this;
    }
    Iterator operator++(int) {
      auto previous = *this;
      ++*this;
      return previous;
    }
    bool operator==(const Iterator& other) const {
      if (m_done_ || other.m_done_) return m_done_ == other.m_done_;
      return m_maps_ == other.m_maps_ && m_value_.first == other.m_value_.first;
    }

   private:
    friend class TimeAvailResView;
    explicit Iterator(std::array<const TimeAvailResMap*, 2> maps)
        : m_maps_(maps) {
      for (size_t i = 0; i < m_maps_.size(); ++i)
        if (m_maps_[i]) m_next_[i] = m_maps_[i]->begin();
      Advance_();
    }
    void Advance_() {
      std::optional<absl::Time> next_time;
      for (size_t i = 0; i < m_maps_.size(); ++i) {
        if (!m_maps_[i] || m_next_[i] == m_maps_[i]->end()) continue;
        if (!next_time || m_next_[i]->first < *next_time)
          next_time = m_next_[i]->first;
      }
      m_done_ = !next_time.has_value();
      if (m_done_) return;
      for (size_t i = 0; i < m_maps_.size(); ++i) {
        if (!m_maps_[i] || m_next_[i] == m_maps_[i]->end() ||
            m_next_[i]->first != *next_time)
          continue;
        m_resources_[i] = m_next_[i]->second;
        ++m_next_[i];
      }
      m_value_ = {*next_time, m_resources_[0] + m_resources_[1]};
    }

    std::array<const TimeAvailResMap*, 2> m_maps_{};
    std::array<TimeAvailResMap::const_iterator, 2> m_next_{};
    std::array<ResourceView, 2> m_resources_{};
    value_type m_value_{};
    bool m_done_{true};
  };

  explicit TimeAvailResView(const TimeAvailResMap& primary,
                            const TimeAvailResMap* extra = nullptr)
      : m_maps_{&primary, extra} {}

  Iterator begin() const { return Iterator(m_maps_); }
  Iterator end() const { return {}; }
  size_t EstimatedSize() const {
    return m_maps_[0]->size() + (m_maps_[1] ? m_maps_[1]->size() : 0);
  }

  absl::Time EndTime() const {
    absl::Time end_time = absl::InfinitePast();
    for (const auto* map : m_maps_) {
      if (!map || map->empty()) continue;
      const auto& [last_time, last_res] = *map->rbegin();
      if (!last_res.IsZero()) return absl::InfiniteFuture();
      end_time = std::max(end_time, last_time);
    }
    return end_time;
  }

 private:
  std::array<const TimeAvailResMap*, 2> m_maps_;
};

class IUpdateNodeCostPolicy {
 public:
  virtual ~IUpdateNodeCostPolicy() = default;
  virtual void UpdateCost(double& cost, const absl::Time& start_time,
                          const absl::Time& end_time,
                          const ResourceView& resources,
                          const ResourceView& total_res,
                          bool is_release = false) const = 0;
};

class MinCpuTimeRatioFirst : public IUpdateNodeCostPolicy {
 public:
  void UpdateCost(double& cost, const absl::Time& start_time,
                  const absl::Time& end_time, const ResourceView& resources,
                  const ResourceView& total_res,
                  bool is_release = false) const override {
    double delta = absl::ToInt64Seconds(end_time - start_time) *
                   (static_cast<double>(resources.GetCpuCount()) /
                    static_cast<double>(total_res.GetCpuCount()));
    if (is_release)
      cost -= delta;
    else
      cost += delta;
  }
};

struct RnJobInScheduler {
  job_id_t job_id;
  absl::Duration time_limit;

  PartitionId partition_id;
  std::string reservation;

  absl::Time submit_time;
  uint32_t partition_priority;
  uint32_t qos_priority;
  std::string account;
  std::string qos;

  uint32_t node_num;
  absl::Time start_time;
  absl::Time end_time;
  ResourceV3 allocated_res;
  ResourceView allocated_res_view;

  RnJobInScheduler(JobInCtld* job)
      : job_id(job->JobId()),
        time_limit(job->time_limit),
        partition_id(job->partition_id),
        reservation(job->reservation),
        submit_time(job->SubmitTime()),
        partition_priority(job->partition_priority),
        qos_priority(job->qos_priority),
        account(job->account),
        qos(job->qos),
        start_time(job->StartTime()),
        end_time(job->EndTime()),
        allocated_res(job->AllocatedRes()),
        allocated_res_view(job->allocated_res_view) {}
};

using NodeResourceViewMap = absl::flat_hash_map<CranedId, ResourceView>;

struct PdJobInScheduler {
  job_id_t job_id;
  absl::Duration time_limit;

  PartitionId partition_id;
  std::string reservation;
  uint64_t reservation_creation_order;

  ResourceView req_node_res_view;
  ResourceView req_task_res_view;
  ResourceView req_total_res_view;

  uint32_t node_num;
  uint32_t ntasks_per_node_min;
  uint32_t ntasks_per_node_max;
  uint32_t ntasks;
  bool exclusive;

  std::unordered_set<std::string> included_nodes;
  std::unordered_set<std::string> excluded_nodes;

  absl::Time submit_time;
  uint32_t partition_priority;
  uint32_t qos_priority;
  std::string account;

  double priority;

  std::unordered_map<CranedId, uint32_t> craned_id_to_task_num;

  absl::Time start_time;
  absl::Time end_time;
  NodeResourceViewMap planned_res;
  ResourceV3 allocated_res;
  ResourceV3 resv_allocated_res;
  JobInCtld::NodeAffinityMap node_affinities;
  std::vector<CranedId> craned_ids;
  std::vector<std::variant<PdJobInScheduler*, RnJobInScheduler*>>
      preempted_jobs;

  google::protobuf::RepeatedPtrField<crane::grpc::JobToCtld::License>
      req_licenses;
  bool is_license_or;
  std::unordered_map<LicenseId, uint32_t> actual_licenses;

  std::string reason;
  std::string qos;
  std::string username;
  std::list<std::string> account_chain;

  // True iff this candidate represents an array parent template. On successful
  // allocation the scheduler asks ArrayManager to materialize a child
  // inheriting this allocation, rather than running the parent itself.
  bool materializes_array_child{false};

  PdJobInScheduler(JobInCtld* job)
      : job_id(job->JobId()),
        time_limit(job->time_limit),
        partition_id(job->partition_id),
        reservation(job->reservation),
        reservation_creation_order(job->ReservationCreationOrder()),
        req_node_res_view(job->req_node_res_view),
        req_task_res_view(job->req_task_res_view),
        req_total_res_view(job->req_total_res_view),
        node_num(job->node_num),
        ntasks_per_node_min(job->ntasks_per_node_min),
        ntasks_per_node_max(job->ntasks_per_node_max),
        ntasks(job->ntasks),
        exclusive(job->exclusive),
        included_nodes(job->included_nodes),
        excluded_nodes(job->excluded_nodes),
        submit_time(job->SubmitTime()),
        partition_priority(job->partition_priority),
        qos_priority(job->qos_priority),
        account(job->account),
        priority(job->mandated_priority),
        req_licenses(job->JobToCtld().licenses_count()),
        is_license_or(job->JobToCtld().is_licenses_or()),
        qos(job->qos),
        username(job->Username()),
        account_chain(job->account_chain) {}
};

class IPrioritySorter {
 public:
  virtual void GetOrderedJobPtrVec(
      const absl::Time& now,
      const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
      const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
      size_t limit, std::vector<PdJobInScheduler*>& job_ptr_vec) = 0;

  virtual ~IPrioritySorter() = default;
};

class BasicPriority : public IPrioritySorter {
 public:
  void GetOrderedJobPtrVec(
      const absl::Time& now,
      const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
      const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
      size_t limit, std::vector<PdJobInScheduler*>& job_ptr_vec) override {
    size_t len = std::min(pending_jobs.size(), limit);

    job_ptr_vec.reserve(len);

    for (int i = 0; i < len; i++) {
      job_ptr_vec.emplace_back(pending_jobs[i].get());
    }
    for (int i = len; i < pending_jobs.size(); i++) {
      pending_jobs[i]->reason = "Priority";
    }
  }
};

class MultiFactorPriority : public IPrioritySorter {
 public:
  void GetOrderedJobPtrVec(
      const absl::Time& now,
      const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
      const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
      size_t limit, std::vector<PdJobInScheduler*>& job_ptr_vec) override;

 private:
  struct FactorBound {
    uint64_t age_max, age_min;
    uint32_t qos_priority_max, qos_priority_min;
    uint32_t part_priority_max, part_priority_min;
    uint32_t node_num_max, node_num_min;
    uint64_t mem_alloc_max, mem_alloc_min;
    double cpus_alloc_max, cpus_alloc_min;
    double service_val_max, service_val_min;

    absl::flat_hash_map<std::string, double> acc_service_val_map;
  };

  void CalculateFactorBound_(
      const std::vector<std::unique_ptr<PdJobInScheduler>>& pending_jobs,
      const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
      const absl::Time& now);
  double CalculatePriority_(PdJobInScheduler* job, const absl::Time& now) const;

  FactorBound m_factor_bound_;
};

class SchedulerAlgo {
 public:
  /**
   * This map stores how much resource is available
   * over time on each Craned node.
   *
   * In this map, the time is discretized by 1s and starts from absl::Now().
   * {x: a, y: b, z: c, ...} means that
   * In time interval [x, y-1], the amount of available resources is a.
   * In time interval [y, z-1], the amount of available resources is b.
   * In time interval [z, ...], the amount of available resources is c.
   */
  using TimeAvailResMap = std::map<absl::Time, ResourceView>;

  using QosPreemptMap =
      absl::flat_hash_map<std::string, std::vector<std::string>>;

  SchedulerAlgo(IPrioritySorter* priority_sorter)
      : m_priority_sorter_(priority_sorter) {}

  // Non-owning view of a single scheduling cycle. The job list must stay
  // intact until node selection finishes.
  struct PendingJobGroups {
    PendingJobGroups(const std::vector<std::unique_ptr<PdJobInScheduler>>& jobs,
                     bool collect_qos);

    const std::vector<std::unique_ptr<PdJobInScheduler>>& jobs;
    absl::flat_hash_set<PartitionId> partitions;
    absl::flat_hash_map<ResvId, std::vector<PdJobInScheduler*>> reservations;
    QosPreemptMap qos_preempt_map;
  };

  void NodeSelect(
      const absl::Time& now,
      const std::vector<std::unique_ptr<RnJobInScheduler>>& running_jobs,
      const PendingJobGroups& pending,
      absl::FunctionRef<
          std::expected<void, std::string>(const PdJobInScheduler&)>
          check_resources,
      absl::FunctionRef<void(std::vector<job_id_t>)> cancel_preempted);

 private:
  static constexpr bool kAlgoTraceOutput =
#ifdef CRANE_ENABLE_SCHED_ALGO_TRACE_LOG
      true;
#else
      false;
#endif
  // TODO: move to config
  static constexpr bool kAlgoRedundantNode = false;
  static constexpr uint32_t kAlgoMaxJobNumPerNode = 1000;
  static constexpr absl::Duration kAlgoMaxTimeWindow = absl::Hours(24 * 7);

  class INodeSelector;

  struct NodeState {
    // Running jobs and active reservations
    struct AllocatedRes {
      absl::Time end_time;
      ResourceView res;
    };
    // Pending reservations
    struct ReservedRes {
      absl::Time start_time;
      absl::Time end_time;
      ResourceView res;
    };

    const CranedId craned_id;
    const ResourceView res_total;
    const bool available;
    // An unmapped FUTURE node becomes available once a machine joins it.
    const bool unmapped_future;
    ResourceView res_avail;
    ResourceInNodeV3 res_avail_v3;
    const ResourceInNodeV3 res_total_v3;
    GresCount shared_shards_;
    absl::flat_hash_map<std::string, uint64_t> mapped_gpu_slots_by_type_;
    std::map<std::string, std::vector<uint64_t>> mapped_shard_totals_by_type_;
    std::map<std::string, uint64_t> unmapped_gpu_slots_by_type_;
    bool has_legacy_owner_{false};
    absl::Time legacy_owner_end_time_{absl::UnixEpoch()};
    AffinityManager affinity_manager;
    std::vector<AllocatedRes> allocated_res;
    std::vector<ReservedRes> reserved_res;
    std::vector<INodeSelector*> selectors;
    absl::Time earliest_reservation_start{absl::InfiniteFuture()};

    TimeAvailResMap time_avail_res_map;
    NodeState* part_node_state{nullptr};
    std::vector<NodeState*> resv_node_states;
    absl::Time resv_start_time;
    absl::Time resv_end_time;
    bool flex{false};

    NodeState* PhysicalNode() {
      return part_node_state ? part_node_state : this;
    }
    const NodeState* PhysicalNode() const {
      return part_node_state ? part_node_state : this;
    }
    TimeAvailResView GetTimeAvailResView() const {
      return TimeAvailResView(
          time_avail_res_map,
          flex ? &part_node_state->time_avail_res_map : nullptr);
    }
    void UpdateEffectiveResource(absl::Time start_time, absl::Time end_time,
                                 const ResourceView& res,
                                 bool is_release = false);

    absl::flat_hash_map<
        std::string,
        absl::flat_hash_set<std::variant<PdJobInScheduler*, RnJobInScheduler*>>>
        qos_job_map;

    NodeState(const CranedId& craned_id, const ResourceInNodeV3& res_total,
              bool available, bool unmapped_future = false)
        : craned_id(craned_id),
          res_total(res_total.ToResourceView()),
          available(available),
          unmapped_future(unmapped_future),
          res_avail(res_total.ToResourceView()),
          res_avail_v3(res_total),
          res_total_v3(res_total) {
      for (const auto& [slot, device] : res_total.GetSharedDevices()) {
        if (device.shard_total() == 0) continue;
        shared_shards_.total += device.shard_total();
        shared_shards_.specified[device.type()] += device.shard_total();
        ++mapped_gpu_slots_by_type_[device.type()];
        mapped_shard_totals_by_type_[device.type()].push_back(
            device.shard_total());
      }
      if (auto gpu = res_total.GetGres().name_type_slots_map.find("gpu");
          gpu != res_total.GetGres().name_type_slots_map.end()) {
        for (const auto& [type, slots] : gpu->second.type_slots_map) {
          uint64_t unmapped = 0;
          for (const auto& slot : slots) {
            auto shared = res_total.GetSharedDevices().find(slot);
            if (shared == res_total.GetSharedDevices().end() ||
                shared->second.shard_total() == 0)
              ++unmapped;
          }
          if (unmapped != 0) unmapped_gpu_slots_by_type_[type] = unmapped;
        }
      }
    }

    ResourceInNodeV3 EffectiveConcreteAllocation(
        const ResourceInNodeV3& allocation) const {
      ResourceInNodeV3 effective(allocation);
      if (effective.GetSharedDevices().empty() &&
          effective.GetGres().name_type_slots_map.contains("shard"))
        effective.GetGres().name_type_slots_map.erase("shard");
      return effective;
    }

    static void RemoveGpuSlotCount(ResourceView* view, const std::string& type,
                                   uint64_t count) {
      auto it = view->GetGresMap().find("gpu");
      if (it == view->GetGresMap().end() || count == 0) return;
      GresCount& gpu = it->second;
      uint64_t type_count = 0;
      auto type_it = gpu.specified.find(type);
      if (type_it != gpu.specified.end()) type_count = type_it->second;
      const uint64_t remove = std::min({count, gpu.total, type_count});
      if (remove == 0) return;
      gpu.total -= remove;
      if (type_it != gpu.specified.end()) {
        type_it->second -= remove;
        if (type_it->second == 0) gpu.specified.erase(type_it);
      }
      if (gpu.IsZero()) view->GetGresMap().erase(it);
    }

    static void AddGpuSlotCount(ResourceView* view, const std::string& type,
                                uint64_t count) {
      if (count == 0) return;
      GresCount& gpu = view->GetGresMap()["gpu"];
      gpu.total += count;
      gpu.specified[type] += count;
    }

    static void AddShardCount(ResourceView* view, const std::string& type,
                              uint64_t count) {
      if (count == 0) return;
      GresCount& shard = view->GetGresMap()["shard"];
      shard.total += count;
      shard.specified[type] += count;
    }

    ResourceView EffectiveConcreteAllocationView(
        const ResourceInNodeV3& allocation) const {
      const bool legacy =
          allocation.GetSharedDevices().empty() &&
          allocation.GetGres().name_type_slots_map.contains("shard");
      ResourceInNodeV3 effective = EffectiveConcreteAllocation(allocation);
      ResourceView view = effective.ToResourceView();
      if (legacy || !effective.GetSharedDevices().empty()) return view;
      auto gpu = effective.GetGres().name_type_slots_map.find("gpu");
      if (gpu == effective.GetGres().name_type_slots_map.end()) return view;
      const auto& shared = res_total_v3.GetSharedDevices();
      for (const auto& [type, slots] : gpu->second.type_slots_map) {
        uint64_t mapped = 0;
        for (const auto& slot : slots) {
          auto shared_it = shared.find(slot);
          if (shared_it == shared.end() || shared_it->second.shard_total() == 0)
            continue;
          ++mapped;
          AddShardCount(&view, shared_it->second.type(),
                        shared_it->second.shard_total());
        }
        if (mapped != 0) RemoveGpuSlotCount(&view, type, mapped);
      }
      return view;
    }

    ResourceView EffectiveReleaseAllocationView(
        const ResourceInNodeV3& allocation) const {
      ResourceView view = EffectiveConcreteAllocationView(allocation);
      if (!has_legacy_owner_) return view;
      const bool legacy =
          allocation.GetSharedDevices().empty() &&
          allocation.GetGres().name_type_slots_map.contains("shard");
      if (!legacy && allocation.GetSharedDevices().empty()) {
        auto shard_it = view.GetGresMap().find("shard");
        if (shard_it != view.GetGresMap().end())
          view.GetGresMap().erase(shard_it);
      }
      return view;
    }

    ResourceView EffectiveAllocationView(const ResourceView& res) const {
      ResourceView view = res;
      auto gpu_it = view.GetGresMap().find("gpu");
      if (gpu_it == view.GetGresMap().end() || gpu_it->second.IsZero())
        return view;
      auto shard_it = view.GetGresMap().find("shard");
      if (shard_it != view.GetGresMap().end() && !shard_it->second.IsZero())
        return view;

      const GresCount gpu_req = gpu_it->second;
      uint64_t specified_sum = 0;
      for (const auto& [_, count] : gpu_req.specified) {
        if (count > std::numeric_limits<uint64_t>::max() - specified_sum)
          return view;
        specified_sum += count;
      }
      uint64_t untyped =
          gpu_req.total > specified_sum ? gpu_req.total - specified_sum : 0;
      std::map<std::string, uint64_t> unmapped_remaining =
          unmapped_gpu_slots_by_type_;
      std::map<std::string, uint64_t> unmapped_used;

      auto take_mapped_shards = [&](const std::string& type,
                                    uint64_t slots_needed) {
        auto it = mapped_shard_totals_by_type_.find(type);
        if (it == mapped_shard_totals_by_type_.end()) return;
        for (uint64_t total : it->second) {
          if (slots_needed == 0) break;
          AddShardCount(&view, type, total);
          --slots_needed;
        }
      };

      for (const auto& [type, count] : gpu_req.specified) {
        if (count == 0) continue;
        uint64_t unmapped_avail = 0;
        if (auto it = unmapped_remaining.find(type);
            it != unmapped_remaining.end())
          unmapped_avail = it->second;
        const uint64_t take_unmapped = std::min(count, unmapped_avail);
        if (take_unmapped != 0) {
          unmapped_remaining[type] -= take_unmapped;
          unmapped_used[type] += take_unmapped;
        }
        if (count > take_unmapped)
          take_mapped_shards(type, count - take_unmapped);
      }

      for (auto& [type, remaining] : unmapped_remaining) {
        if (untyped == 0) break;
        const uint64_t take = std::min(untyped, remaining);
        if (take == 0) continue;
        remaining -= take;
        untyped -= take;
        unmapped_used[type] += take;
      }
      for (const auto& [type, totals] : mapped_shard_totals_by_type_) {
        for (uint64_t total : totals) {
          if (untyped == 0) break;
          AddShardCount(&view, type, total);
          --untyped;
        }
        if (untyped == 0) break;
      }

      GresCount consumed_gpu;
      for (const auto& [type, count] : unmapped_used) {
        consumed_gpu.total += count;
        consumed_gpu.specified[type] += count;
      }
      if (consumed_gpu.IsZero())
        view.GetGresMap().erase("gpu");
      else
        view.GetGresMap()["gpu"] = std::move(consumed_gpu);
      return view;
    }

    ResourceView AdjustedAvailableResourceView(
        const ResourceView& available) const {
      ResourceView adjusted = available;
      const auto* physical = PhysicalNode();
      if (physical->shared_shards_.total == 0) return adjusted;
      auto gpu_it = adjusted.GetGresMap().find("gpu");
      if (gpu_it == adjusted.GetGresMap().end() || gpu_it->second.IsZero())
        return adjusted;
      GresCount available_shards;
      if (auto shard_it = adjusted.GetGresMap().find("shard");
          shard_it != adjusted.GetGresMap().end())
        available_shards = shard_it->second;
      for (const auto& [type, total_shards] :
           physical->shared_shards_.specified) {
        if (total_shards == 0) continue;
        uint64_t shards = 0;
        if (auto it = available_shards.specified.find(type);
            it != available_shards.specified.end())
          shards = it->second;
        if (shards >= total_shards) continue;
        uint64_t mapped_slots = 0;
        if (auto it = physical->mapped_gpu_slots_by_type_.find(type);
            it != physical->mapped_gpu_slots_by_type_.end())
          mapped_slots = it->second;
        if (mapped_slots != 0)
          RemoveGpuSlotCount(&adjusted, type, mapped_slots);
      }
      return adjusted;
    }

    void AddAllocatedRes(const absl::Time& end_time,
                         const ResourceInNodeV3& res) {
      const bool legacy = res.GetSharedDevices().empty() &&
                          res.GetGres().name_type_slots_map.contains("shard");
      ResourceInNodeV3 effective = EffectiveConcreteAllocation(res);
      res_avail_v3 -= effective;
      allocated_res.emplace_back(end_time,
                                 EffectiveConcreteAllocationView(res));
      if (legacy) {
        has_legacy_owner_ = true;
        legacy_owner_end_time_ = std::max(legacy_owner_end_time_, end_time);
      }
    }

    void AddReservedRes(const absl::Time& start_time,
                        const absl::Time& end_time,
                        const ResourceInNodeV3& res) {
      reserved_res.emplace_back(start_time, end_time,
                                EffectiveConcreteAllocationView(res));
    }

    void FinalizeSharedReplay() {
      const auto* physical = PhysicalNode();
      if (physical->shared_shards_.total == 0 || !has_legacy_owner_) return;

      absl::Time block_end = legacy_owner_end_time_;
      for (auto& entry : allocated_res) {
        auto shard_it = entry.res.GetGresMap().find("shard");
        if (shard_it == entry.res.GetGresMap().end() ||
            shard_it->second.IsZero())
          continue;
        block_end = std::max(block_end, entry.end_time);
        entry.res.GetGresMap().erase(shard_it);
      }
      ResourceView block;
      block.GetGresMap()["shard"] = physical->shared_shards_;
      if (block_end > absl::UnixEpoch())
        allocated_res.emplace_back(block_end, std::move(block));
      for (auto& [slot, device] : res_avail_v3.GetSharedDevices()) {
        device.set_shard_count(0);
        device.set_quota_bytes(0);
      }
    }

    void InitTimeAvailResMap(const absl::Time& now,
                             const absl::Time& end = absl::InfiniteFuture()) {
      std::vector<std::pair<absl::Time, std::pair<bool, const ResourceView*>>>
          resource_changes;
      for (const auto& [start_time, end_time, res] : reserved_res) {
        resource_changes.emplace_back(start_time, std::make_pair(true, &res));
        resource_changes.emplace_back(end_time, std::make_pair(false, &res));
      }

      for (const auto& [end_time, res] : allocated_res) {
        resource_changes.emplace_back(end_time, std::make_pair(false, &res));
        res_avail -= res;
      }

      std::ranges::sort(resource_changes, [](const auto& lhs, const auto& rhs) {
        return lhs.first < rhs.first ||
               (lhs.first == rhs.first &&
                lhs.second.first <
                    rhs.second.first);  // release before allocate
      });

      auto [cur_iter, ok] = time_avail_res_map.emplace(now, res_avail);

      for (const auto& change : resource_changes) {
        if (change.first != cur_iter->first) {
          std::tie(cur_iter, ok) =
              time_avail_res_map.emplace(change.first, cur_iter->second);
        }
        if (change.second.first) {
          cur_iter->second -= *(change.second.second);
        } else {
          cur_iter->second += *(change.second.second);
        }
      }

      time_avail_res_map[end].SetToZero();
    }

    void UpdateResourceInNode(const absl::Time& start_time,
                              const absl::Time& end_time,
                              const ResourceView& res,
                              bool is_release = false) {
      bool ok;
      auto job_duration_begin_it = time_avail_res_map.upper_bound(start_time);
      if (job_duration_begin_it == time_avail_res_map.end()) {
        --job_duration_begin_it;  // job_duration_begin_it->first <=
                                  // start_time < end_time
        // Case #1
        //                     job duration
        //                   |<-------------->|
        // *-----------------*----------------------> inf
        //                   ^
        //        job_duration_begin_it
        //
        // *-----------------*----------------|-----> inf
        //                           ^        ^
        //                           |      insert here
        //                      subtract resource here
        //
        // OR Case #2
        //                        job duration
        //                      |<-------------->|
        // *-----------------*----------------------> inf
        //                   ^
        //        job_duration_begin_it
        //
        // *-----------------*--|----------------|--> inf
        //                      ^      ^         ^
        //                insert here  |     insert here
        //                      subtract resource here

        TimeAvailResMap::iterator inserted_it;
        std::tie(inserted_it, ok) =
            time_avail_res_map.emplace(end_time, job_duration_begin_it->second);
        CRANE_ASSERT_MSG(ok == true, "Insertion must be successful.");

        if (job_duration_begin_it->first == start_time) {
          // Case #1, update resource at start_time
          if (is_release) {
            job_duration_begin_it->second += res;
          } else {
            CRANE_ASSERT(res <= job_duration_begin_it->second);
            job_duration_begin_it->second -= res;
          }
        } else {
          // Case #2, insert updated resource at start_time
          std::tie(inserted_it, ok) = time_avail_res_map.emplace(
              start_time, job_duration_begin_it->second);
          CRANE_ASSERT_MSG(ok == true, "Insertion must be successful.");

          if (is_release) {
            inserted_it->second += res;
          } else {
            CRANE_ASSERT(res <= inserted_it->second);
            inserted_it->second -= res;
          }
        }
      } else {
        --job_duration_begin_it;  // job_duration_begin_it->first <=
                                  // start_time < end_time
        // Case #3
        //                    job duration
        //                |<-------------->|
        // *-------*----------*---------*------------
        //         ^                    ^
        //  job_duration_begin_it     job_duration_end_it
        // *-------*------|---*---------*--|---------
        //                ^  ^     ^     ^ ^
        //       insert here |     |     | insert here
        //                 update at these points
        //
        // Or Case #4
        //               job duration
        //         |<----------------->|
        // *-------*----------*--------*------------
        //         ^                   ^
        //  job_duration_begin_it   job_duration_end_it

        // std::prev can be used without any check here.
        // There will always be one time point (now) before end_time.

        if (job_duration_begin_it->first != start_time) {
          // Case #3, copy resource before start_time to start_time
          TimeAvailResMap::iterator inserted_it;
          std::tie(inserted_it, ok) = time_avail_res_map.emplace(
              start_time, job_duration_begin_it->second);
          CRANE_ASSERT_MSG(ok == true, "Insertion must be successful.");

          job_duration_begin_it = inserted_it;
        }
        auto job_duration_end_it = std::prev(time_avail_res_map.upper_bound(
            end_time));  // job_duration_end_it->first <= end_time

        for (auto in_duration_it = job_duration_begin_it;
             in_duration_it != job_duration_end_it; in_duration_it++) {
          if (is_release) {
            in_duration_it->second += res;
          } else {
            CRANE_ASSERT(res <= in_duration_it->second);
            in_duration_it->second -= res;
          }
        }

        if (job_duration_end_it->first != end_time) {
          TimeAvailResMap::iterator inserted_it;
          std::tie(inserted_it, ok) =
              time_avail_res_map.emplace(end_time, job_duration_end_it->second);
          CRANE_ASSERT_MSG(ok == true, "Insertion must be successful.");

          if (is_release) {
            job_duration_end_it->second += res;
          } else {
            CRANE_ASSERT(res <= job_duration_end_it->second);
            job_duration_end_it->second -= res;
          }
        }
      }
    }
  };

  class INodeSelector {
   public:
    virtual ~INodeSelector() = default;

    virtual TimeAvailResMap& GetTimeAvailResMap(const CranedId& craned_id) = 0;
    virtual const TimeAvailResMap& GetTimeAvailResMap(
        const CranedId& craned_id) const = 0;

    virtual void AddNode(const absl::Time& now, NodeState* node_state,
                         double cost = 0.0) = 0;

    virtual void UpdateCost(const CranedId& craned_id,
                            const absl::Time& start_time,
                            const absl::Time& end_time,
                            const ResourceView& resources,
                            bool is_release = false) = 0;

    virtual NodeState* GetNodeState(const CranedId& craned_id) const = 0;
    virtual NodeState* GetPhysicalNodeStateOrNull(
        const CranedId& craned_id) const = 0;
    virtual const std::set<std::pair<double, NodeState*>>& GetOrderedNodesSet()
        const = 0;

    virtual void AllocateResource(const absl::Time& start_time,
                                  const absl::Time& end_time,
                                  const NodeResourceViewMap& res,
                                  const ResourceV3* concrete_res) = 0;
    virtual void ReleaseResourceIfPresent(const absl::Time& start_time,
                                          const absl::Time& end_time,
                                          const NodeResourceViewMap& res,
                                          const ResourceV3* concrete_res) = 0;
  };

  class NodeSelector : public INodeSelector {
   public:
    explicit NodeSelector(
        std::unique_ptr<const IUpdateNodeCostPolicy> update_cost_policy,
        absl::flat_hash_map<CranedId, NodeState>& node_state_map)
        : m_update_cost_policy_(std::move(update_cost_policy)),
          m_node_state_map_(node_state_map) {}

    struct NodeRater {
      NodeRater(const IUpdateNodeCostPolicy* policy, const absl::Time& now,
                NodeState* node_state, double initial_cost = 0.0)
          : node_state(node_state), cost(initial_cost) {
        auto view = node_state->GetTimeAvailResView();
        for (auto it = view.begin(); it != view.end(); ++it) {
          auto next = std::next(it);
          if (next == view.end() || next->first == absl::InfiniteFuture())
            break;
          policy->UpdateCost(cost, it->first, next->first,
                             node_state->res_total - it->second,
                             node_state->res_total);
        }
      }

      NodeState* node_state;
      double cost;
      std::set<std::pair<double, NodeState*>>::iterator cost_node_info_set_it;
    };

    TimeAvailResMap& GetTimeAvailResMap(const CranedId& craned_id) override {
      return m_node_info_map_.at(craned_id).node_state->time_avail_res_map;
    }
    const TimeAvailResMap& GetTimeAvailResMap(
        const CranedId& craned_id) const override {
      return m_node_info_map_.at(craned_id).node_state->time_avail_res_map;
    }

    void UpdateCost(const CranedId& craned_id, const absl::Time& start_time,
                    const absl::Time& end_time, const ResourceView& resources,
                    bool is_release = false) override {
      NodeRater& node_info = m_node_info_map_.at(craned_id);
      m_cost_node_info_set_.erase(node_info.cost_node_info_set_it);
      m_update_cost_policy_->UpdateCost(
          node_info.cost, start_time, end_time, resources,
          node_info.node_state->res_total, is_release);
      node_info.cost_node_info_set_it =
          m_cost_node_info_set_.emplace(node_info.cost, node_info.node_state)
              .first;
    }

    void AddNode(const absl::Time& now, NodeState* node_state,
                 double cost = 0.0) override {
      NodeRater& node_info = m_node_info_map_
                                 .emplace(node_state->craned_id,
                                          NodeRater(m_update_cost_policy_.get(),
                                                    now, node_state, cost))
                                 .first->second;
      node_info.cost_node_info_set_it =
          m_cost_node_info_set_.emplace(node_info.cost, node_info.node_state)
              .first;
      node_state->selectors.emplace_back(this);
    }

    NodeState* GetNodeState(const CranedId& craned_id) const override {
      return m_node_info_map_.at(craned_id).node_state;
    }

    NodeState* GetPhysicalNodeStateOrNull(
        const CranedId& craned_id) const override {
      auto it = m_node_state_map_.find(craned_id);
      return it == m_node_state_map_.end() ? nullptr : &it->second;
    }

    const std::set<std::pair<double, NodeState*>>& GetOrderedNodesSet()
        const override {
      return m_cost_node_info_set_;
    }

    void AllocateResource(const absl::Time& start_time,
                          const absl::Time& end_time,
                          const NodeResourceViewMap& res,
                          const ResourceV3* concrete_res) override {
      for (const auto& [craned_id, res_in_node] : res) {
        NodeState* physical =
            m_node_info_map_.at(craned_id).node_state->PhysicalNode();
        ResourceView effective = physical->EffectiveAllocationView(res_in_node);
        if (concrete_res != nullptr) {
          auto concrete_it = concrete_res->EachNodeResMap().find(craned_id);
          if (concrete_it != concrete_res->EachNodeResMap().end())
            effective =
                physical->EffectiveConcreteAllocationView(concrete_it->second);
        }
        physical->UpdateEffectiveResource(start_time, end_time, effective);
      }
      if (concrete_res != nullptr) {
        for (const auto& [craned_id, res_in_node] :
             concrete_res->EachNodeResMap()) {
          auto& node_state = m_node_state_map_.at(craned_id);
          node_state.res_avail_v3 -= res_in_node;
          node_state.affinity_manager.AllocateCpus(
              res_in_node.GetCpuSet().core_ids);
        }
      }
    }

    void ReleaseResourceIfPresent(const absl::Time& start_time,
                                  const absl::Time& end_time,
                                  const NodeResourceViewMap& res,
                                  const ResourceV3* concrete_res) override {
      for (const auto& [craned_id, res_in_node] : res) {
        auto* node_state = GetPhysicalNodeStateOrNull(craned_id);
        if (!node_state) continue;
        ResourceView effective =
            node_state->EffectiveAllocationView(res_in_node);
        if (concrete_res != nullptr) {
          auto concrete_it = concrete_res->EachNodeResMap().find(craned_id);
          if (concrete_it != concrete_res->EachNodeResMap().end())
            effective =
                node_state->EffectiveReleaseAllocationView(concrete_it->second);
        }
        node_state->UpdateEffectiveResource(start_time, end_time, effective,
                                            /*is_release=*/true);
      }
      if (concrete_res != nullptr) {
        for (const auto& [craned_id, res_in_node] :
             concrete_res->EachNodeResMap()) {
          auto* node_state = GetPhysicalNodeStateOrNull(craned_id);
          if (!node_state) continue;
          node_state->res_avail_v3 += res_in_node;
          if (node_state->has_legacy_owner_) {
            for (auto& [slot, device] :
                 node_state->res_avail_v3.GetSharedDevices()) {
              device.set_shard_count(0);
              device.set_quota_bytes(0);
            }
          }
          node_state->affinity_manager.ReleaseCpus(
              res_in_node.GetCpuSet().core_ids);
        }
      }
    }

   private:
    std::unique_ptr<const IUpdateNodeCostPolicy> m_update_cost_policy_;
    absl::flat_hash_map<CranedId, NodeState>& m_node_state_map_;
    absl::flat_hash_map<CranedId, NodeRater> m_node_info_map_;
    // Nodes are sorted by cost, store NodeState* rather than CranedId to reduce
    // memory usage and improve performance.
    std::set<std::pair<double, NodeState*>> m_cost_node_info_set_;
  };

  class LocalScheduler {
   public:
    using Mutex = absl::Mutex;
    using LockGuard = absl::MutexLock;
    using TimeAvailResMap = std::map<absl::Time, ResourceView>;

    bool has_blocked_job{false};

    template <typename Policy, typename... Args>
    void InitializeNodeSelector(const absl::Time& now,
                                const std::vector<NodeState*>& node_info_vec,
                                absl::flat_hash_map<CranedId, NodeState>& nodes,
                                Args&&... args) {
      m_node_selector_ = std::make_unique<NodeSelector>(
          std::make_unique<const Policy>(std::forward<Args>(args)...), nodes);
      for (const auto& node_state : node_info_vec) {
        m_node_selector_->AddNode(now, node_state);
      }
    }

    bool CalculateRunningNodesAndStartTime_(
        const absl::Time& now, PdJobInScheduler* job,
        const QosPreemptMap& qos_preempt_map,
        const absl::flat_hash_set<job_id_t>& preempting_set);

    bool GetNodesAndTrySchedule_(const absl::Time& now, PdJobInScheduler* job,
                                 std::vector<NodeState*>* nodes_to_sched);

    bool TryPreempt_(const absl::Time& now, PdJobInScheduler* job,
                     const std::vector<NodeState*>& nodes_to_sched,
                     const QosPreemptMap& qos_preempt_map,
                     const absl::flat_hash_set<job_id_t>& preempting_set);

    bool Backfill_(const absl::Time& now, PdJobInScheduler* job,
                   const std::vector<NodeState*>& nodes_to_sched);

    bool MaterializeResource_(
        PdJobInScheduler* job,
        const std::vector<std::variant<PdJobInScheduler*, RnJobInScheduler*>>*
            resources_to_release = nullptr) const;

    void UpdateNodeSelectorWithScheduledJob(const absl::Time& now,
                                            PdJobInScheduler* job) {
      m_node_selector_->AllocateResource(
          job->start_time, job->end_time, job->planned_res,
          job->start_time == now ? &job->allocated_res : nullptr);
      for (const CranedId& craned_id : job->craned_ids) {
        m_node_selector_->GetNodeState(craned_id)
            ->PhysicalNode()
            ->qos_job_map[job->qos]
            .emplace(job);
      }
    }

    void UpdateNodeSelectorWithPreemptedJob(
        const absl::Time& now,
        std::variant<PdJobInScheduler*, RnJobInScheduler*> preempted_job) {
      if (std::holds_alternative<RnJobInScheduler*>(preempted_job)) {
        auto* rn = std::get<RnJobInScheduler*>(preempted_job);
        NodeResourceViewMap allocated_res_view;
        allocated_res_view.reserve(rn->allocated_res.EachNodeResMap().size());
        ResourceV3 effective_res;
        for (const auto& [craned_id, res] :
             rn->allocated_res.EachNodeResMap()) {
          auto* node_state =
              m_node_selector_->GetPhysicalNodeStateOrNull(craned_id);
          if (!node_state) continue;
          const ResourceInNodeV3 effective =
              node_state->EffectiveConcreteAllocation(res);
          effective_res.AddResourceInNode(craned_id, effective);
          allocated_res_view.emplace(craned_id, effective.ToResourceView());
        }
        m_node_selector_->ReleaseResourceIfPresent(
            now, rn->end_time, allocated_res_view, &effective_res);
        for (const auto& [craned_id, _] : rn->allocated_res.EachNodeResMap()) {
          auto* node_state =
              m_node_selector_->GetPhysicalNodeStateOrNull(craned_id);
          if (!node_state) continue;
          node_state->qos_job_map[rn->qos].erase(rn);
        }
      } else {
        auto* pd = std::get<PdJobInScheduler*>(preempted_job);
        m_node_selector_->ReleaseResourceIfPresent(
            pd->start_time, pd->end_time, pd->planned_res,
            pd->start_time == now ? &pd->allocated_res : nullptr);
        for (const CranedId& craned_id : pd->craned_ids) {
          auto* node_state =
              m_node_selector_->GetPhysicalNodeStateOrNull(craned_id);
          if (!node_state) continue;
          node_state->qos_job_map[pd->qos].erase(pd);
        }
      }
    }

   private:
    std::unique_ptr<INodeSelector> m_node_selector_;
  };

  class TimeAvailResMapIter;

  class ResMapIterList {
   public:
    friend TimeAvailResMapIter;

    struct Node {
      TimeAvailResMapIter* res_map_it;
      absl::Time time;
      bool first_k;

      Node(TimeAvailResMapIter* it, absl::Time time, bool first_k)
          : res_map_it(it), time(time), first_k(first_k) {}
    };

    using ListContainer = std::list<Node>;
    using iterator = ListContainer::iterator;

    explicit ResMapIterList(size_t k_value)
        : m_k_value_(k_value), m_kth_it_(m_tracker_list_.end()) {}

    void emplace_back(TimeAvailResMapIter* it, absl::Time time) {
      if (it->m_tracker_list_it_ != m_tracker_list_.end()) return;

      m_tracker_list_.emplace_back(it, time,
                                   m_tracker_list_.size() < m_k_value_);
      if (m_tracker_list_.size() == m_k_value_) {
        CRANE_ASSERT(m_kth_it_ == m_tracker_list_.end());
        m_kth_it_ = std::prev(m_tracker_list_.end());
      }
      it->m_tracker_list_it_ = std::prev(m_tracker_list_.end());
    }

    void erase(TimeAvailResMapIter* it) {
      if (it->m_tracker_list_it_ == m_tracker_list_.end()) return;

      const Node& node = *it->m_tracker_list_it_;

      if (m_kth_it_ != m_tracker_list_.end() && node.first_k) {
        m_kth_it_ = std::next(m_kth_it_);
        if (m_kth_it_ != m_tracker_list_.end()) m_kth_it_->first_k = true;
      }
      m_tracker_list_.erase(it->m_tracker_list_it_);
      it->m_tracker_list_it_ = m_tracker_list_.end();
    }

    [[nodiscard]] absl::Time KthTime() const {
      if (m_kth_it_ == m_tracker_list_.end()) return absl::InfiniteFuture();
      return m_kth_it_->time;
    }

    iterator Begin() { return m_tracker_list_.begin(); }
    iterator KthIterator() const { return m_kth_it_; }
    iterator End() { return m_tracker_list_.end(); }

   private:
    ListContainer m_tracker_list_;
    const size_t m_k_value_;
    ListContainer::iterator m_kth_it_;
  };

  class TimeAvailResMapIter {
   public:
    TimeAvailResMapIter(const CranedId& craned_id,
                        const TimeAvailResView::Iterator& it,
                        const TimeAvailResView::Iterator& end,
                        ResMapIterList* tracker_list,
                        const PdJobInScheduler* job,
                        const NodeState* node_state)
        : m_craned_id_(craned_id),
          m_entering_it_(it),
          m_end_(end),
          m_time_limit_(job->time_limit),
          m_req_task_res_(job->req_task_res_view),
          m_min_req_res_(job->req_node_res_view +
                         job->req_task_res_view * job->ntasks_per_node_min),
          m_node_state_(node_state),
          m_min_capacity_(job->ntasks_per_node_min),
          m_max_capacity_(job->ntasks_per_node_max),
          m_constant_capacity_(job->ntasks_per_node_min ==
                                   job->ntasks_per_node_max ||
                               job->req_task_res_view.IsZero()),
          m_exclusive_(job->exclusive),
          m_node_total_res_(&node_state->res_total),
          m_tracker_list_it_(tracker_list->m_tracker_list_.end()) {
      CRANE_ASSERT(m_entering_it_ != m_end_);
      m_pending_update_time_ = m_entering_it_->first;
      UpdateWindow_(m_pending_update_time_);
      CRANE_ASSERT(!m_capacity_queue_.empty());
    }

    bool CurSatisfied() const { return m_cur_capacity_ >= m_min_capacity_; }
    bool ReachEnd() const {
      return m_pending_update_time_ == absl::InfiniteFuture();
    }

    const std::string& GetCranedId() const { return m_craned_id_; }
    absl::Time UpdateTime() const { return m_pending_update_time_; }
    uint32_t CurCapacity() const { return m_cur_capacity_; }
    const ResourceView& NodeTotalRes() const { return *m_node_total_res_; }

    void ApplyUpdate() {
      m_cur_capacity_ = PendingCapacity_();
      NextCapacityUpdate_();
    }

   private:
    friend ResMapIterList;

    struct CapacityEntry {
      uint32_t capacity;
      absl::Time expire_time;
    };

    uint32_t PendingCapacity_() const {
      CRANE_ASSERT(!m_capacity_queue_.empty());
      return m_capacity_queue_.front().capacity;
    }

    uint32_t CalculateCapacity_(const ResourceView& available_res) const {
      const ResourceView adjusted =
          m_node_state_->AdjustedAvailableResourceView(available_res);
      if (m_exclusive_ && !(*m_node_total_res_ <= adjusted)) return 0;

      if (!(m_min_req_res_ <= adjusted)) return 0;
      if (m_constant_capacity_) return m_max_capacity_;

      uint64_t capacity =
          m_min_capacity_ + (adjusted - m_min_req_res_) / m_req_task_res_;
      return static_cast<uint32_t>(
          std::min<uint64_t>(capacity, m_max_capacity_));
    }

    void UpdateWindow_(absl::Time start_time) {
      while (!m_capacity_queue_.empty() &&
             m_capacity_queue_.front().expire_time <= start_time) {
        m_capacity_queue_.pop_front();
      }

      absl::Time end_time = start_time + m_time_limit_;
      while (m_entering_it_ != m_end_ && m_entering_it_->first < end_time) {
        auto next_it = std::next(m_entering_it_);
        absl::Time expire_time =
            next_it == m_end_ ? absl::InfiniteFuture() : next_it->first;
        uint32_t capacity = CalculateCapacity_(m_entering_it_->second);
        while (!m_capacity_queue_.empty() &&
               m_capacity_queue_.back().capacity > capacity) {
          m_capacity_queue_.pop_back();
        }
        m_capacity_queue_.push_back({capacity, expire_time});
        ++m_entering_it_;
      }
    }

    absl::Time NextWindowTime_() const {
      CRANE_ASSERT(!m_capacity_queue_.empty());
      absl::Time left_update_time = m_capacity_queue_.front().expire_time;
      absl::Time right_update_time = absl::InfiniteFuture();
      if (m_entering_it_ != m_end_ &&
          m_entering_it_->first != absl::InfiniteFuture()) {
        right_update_time =
            m_entering_it_->first - m_time_limit_ + absl::Seconds(1);
      }
      return std::min(left_update_time, right_update_time);
    }

    bool AdvanceWindow_() {
      absl::Time update_time = NextWindowTime_();
      if (update_time == absl::InfiniteFuture()) return false;
      CRANE_ASSERT(update_time > m_pending_update_time_);
      m_pending_update_time_ = update_time;

      UpdateWindow_(m_pending_update_time_);
      CRANE_ASSERT(!m_capacity_queue_.empty());
      return true;
    }

    void NextCapacityUpdate_() {
      const uint32_t old_capacity = m_cur_capacity_;
      const bool old_satisfied = old_capacity >= m_min_capacity_;

      while (AdvanceWindow_()) {
        uint32_t new_capacity = PendingCapacity_();
        if ((!old_satisfied && new_capacity >= m_min_capacity_) ||
            (old_satisfied && new_capacity != old_capacity)) {
          return;
        }
      }

      m_pending_update_time_ = absl::InfiniteFuture();
    }

    std::deque<CapacityEntry> m_capacity_queue_;

    ResMapIterList::ListContainer::iterator m_tracker_list_it_;

    TimeAvailResView::Iterator m_entering_it_;
    const TimeAvailResView::Iterator m_end_;

    const CranedId m_craned_id_;
    const absl::Duration m_time_limit_;
    const ResourceView m_req_task_res_;
    const ResourceView m_min_req_res_;
    const NodeState* m_node_state_;
    const uint32_t m_min_capacity_;
    const uint32_t m_max_capacity_;
    const bool m_constant_capacity_;
    const bool m_exclusive_;
    const ResourceView* m_node_total_res_;

    // Next externally visible capacity update after skipped raw window updates.
    absl::Time m_pending_update_time_;
    uint32_t m_cur_capacity_{0};
  };

  class EarliestStartSubsetSelector {
   public:
    EarliestStartSubsetSelector(PdJobInScheduler* job,
                                const std::vector<NodeState*> nodes)
        : m_satisfied_iters_(job->node_num),
          m_time_priority_queue_([](const TimeAvailResMapIter* lhs,
                                    const TimeAvailResMapIter* rhs) {
            return lhs->UpdateTime() > rhs->UpdateTime();
          }) {
      CRANE_ASSERT(nodes.size() == job->node_num);
      m_res_map_iters_.reserve(nodes.size());
      for (const NodeState* node : nodes) {
        const auto time_avail_res_map = node->GetTimeAvailResView();
        m_res_map_iters_.emplace_back(
            node->craned_id, time_avail_res_map.begin(),
            time_avail_res_map.end(), &m_satisfied_iters_, job, node);
        m_time_priority_queue_.emplace(&m_res_map_iters_.back());
      }
    }

    bool CalcEarliestStartTime(absl::Time now, PdJobInScheduler* job) {
      while (!m_time_priority_queue_.empty()) {
        absl::Time current_time = m_time_priority_queue_.top()->UpdateTime();
        if (current_time - now > kAlgoMaxTimeWindow) return false;

        // Iterate over all iterators that have the same time.
        while (true) {
          if (m_time_priority_queue_.empty()) break;

          TimeAvailResMapIter* it = m_time_priority_queue_.top();
          if (it->UpdateTime() != current_time) break;

          m_time_priority_queue_.pop();
          bool was_satisfied = it->CurSatisfied();
          if (was_satisfied) {
            m_total_capacity_ -= it->CurCapacity();
          }

          it->ApplyUpdate();
          bool is_satisfied = it->CurSatisfied();
          if (!was_satisfied && is_satisfied) {
            m_satisfied_iters_.emplace_back(it, current_time);
          } else if (was_satisfied && !is_satisfied) {
            m_satisfied_iters_.erase(it);
          }

          if (is_satisfied) m_total_capacity_ += it->CurCapacity();

          if (!it->ReachEnd()) m_time_priority_queue_.emplace(it);
        }

        if (m_satisfied_iters_.KthTime() == absl::InfiniteFuture() ||
            m_total_capacity_ < job->ntasks) {
          continue;
        }

        job->start_time = current_time;
        job->planned_res.clear();
        job->craned_id_to_task_num.clear();
        job->craned_ids.clear();
        job->craned_ids.reserve(m_res_map_iters_.size());

        uint32_t remaining_tasks =
            job->ntasks - job->node_num * job->ntasks_per_node_min;
        for (const auto& it : m_res_map_iters_) {
          CRANE_ASSERT(it.CurSatisfied());
          uint32_t task_num =
              job->ntasks_per_node_min +
              std::min<uint32_t>(remaining_tasks,
                                 it.CurCapacity() - job->ntasks_per_node_min);
          ResourceView planned_res =
              job->exclusive
                  ? it.NodeTotalRes()
                  : job->req_node_res_view + job->req_task_res_view * task_num;
          job->planned_res.emplace(it.GetCranedId(), std::move(planned_res));
          job->craned_id_to_task_num[it.GetCranedId()] = task_num;
          job->craned_ids.emplace_back(it.GetCranedId());
          remaining_tasks -= task_num - job->ntasks_per_node_min;
        }
        CRANE_ASSERT(remaining_tasks == 0);
        CRANE_ASSERT(job->craned_ids.size() == job->node_num);
        return true;
      }
      return false;
    }

   private:
    ResMapIterList m_satisfied_iters_;
    uint64_t m_total_capacity_{0};

    std::vector<TimeAvailResMapIter> m_res_map_iters_;
    std::priority_queue<TimeAvailResMapIter*, std::vector<TimeAvailResMapIter*>,
                        std::function<bool(const TimeAvailResMapIter*,
                                           const TimeAvailResMapIter*)>>
        m_time_priority_queue_;
  };

  class PreemptSegTree {
   private:
    // Resource aggregation for one fixed [start, end) preemption window.
    // Task-specific capacity is calculated from MinResource() by the caller.
    struct Node {
      absl::Time st, ed;
      Node* ls;
      Node* rs;
      ResourceView min_res;
      ResourceView add_tag;
      ResourceView sub_tag;
    };

    void add_res_(Node* node, const ResourceView& res) {
      node->min_res += res;
      if (node->ls) node->add_tag += res;
    }

    void sub_res_(Node* node, const ResourceView& res) {
      node->min_res -= res;
      if (node->ls) node->sub_tag += res;
    }

    void push_down_(Node* node) {
      if (node->ls == nullptr) {
        absl::Time mid = node->st + (node->ed - node->st) / 2;
        node->ls = new Node{node->st, mid, nullptr, nullptr, node->min_res};
        node->rs = new Node{mid, node->ed, nullptr, nullptr, node->min_res};
        return;
      }
      if (!node->add_tag.IsZero()) {
        add_res_(node->ls, node->add_tag);
        add_res_(node->rs, node->add_tag);
        node->add_tag.SetToZero();
      }
      if (!node->sub_tag.IsZero()) {
        sub_res_(node->ls, node->sub_tag);
        sub_res_(node->rs, node->sub_tag);
        node->sub_tag.SetToZero();
      }
    }

    void push_up_(Node* node) {
      node->min_res = ResourceView::Min(node->ls->min_res, node->rs->min_res);
    }

    void add_(Node* node, const absl::Time& st, const absl::Time& ed,
              const ResourceView& res) {
      if (node->ed <= st || ed <= node->st) return;
      if (st <= node->st && node->ed <= ed) {
        add_res_(node, res);
        return;
      }
      push_down_(node);
      add_(node->ls, st, ed, res);
      add_(node->rs, st, ed, res);
      push_up_(node);
    }

    void sub_(Node* node, const absl::Time& st, const absl::Time& ed,
              const ResourceView& res) {
      if (node->ed <= st || ed <= node->st) return;
      if (st <= node->st && node->ed <= ed) {
        sub_res_(node, res);
        return;
      }
      push_down_(node);
      sub_(node->ls, st, ed, res);
      sub_(node->rs, st, ed, res);
      push_up_(node);
    }

    void destroy_(Node* node) {
      if (node == nullptr) return;
      destroy_(node->ls);
      destroy_(node->rs);
      delete node;
    }

    Node* m_root_;

   public:
    PreemptSegTree(const absl::Time& st, const absl::Time& ed)
        : m_root_(new Node{st, ed, nullptr, nullptr, ResourceView{}}) {}
    ~PreemptSegTree() { destroy_(m_root_); }

    PreemptSegTree(const PreemptSegTree&) = delete;
    PreemptSegTree& operator=(const PreemptSegTree&) = delete;
    PreemptSegTree(PreemptSegTree&& other) noexcept : m_root_(other.m_root_) {
      other.m_root_ = nullptr;
    }

    void Add(const absl::Time& st, const absl::Time& ed,
             const ResourceView& res) {
      add_(m_root_, st, ed, res);
    }

    void Sub(const absl::Time& st, const absl::Time& ed,
             const ResourceView& res) {
      sub_(m_root_, st, ed, res);
    }

    const ResourceView& MinResource() const { return m_root_->min_res; }
  };

  IPrioritySorter* m_priority_sorter_;

  absl::flat_hash_set<job_id_t> m_preempting_set_;
};

class CtldServer;
class JobScheduler {
  using JobInEmbeddedDb = crane::grpc::JobInEmbeddedDb;

  using Mutex = absl::Mutex;
  using LockGuard = absl::MutexLock;

  template <typename K, typename V,
            typename Hash = absl::container_internal::hash_default_hash<K>>
  using HashMap = absl::flat_hash_map<K, V, Hash>;

  template <typename K, typename V>
  using TreeMap = absl::btree_map<K, V>;

  template <typename K>
  using HashSet = absl::flat_hash_set<K>;

  using MpiEndpointsKey = std::pair<job_id_t, step_id_t>;
  using MpiEndpointsMap = phmap::parallel_flat_hash_map<
      MpiEndpointsKey, mpi::EndpointRendezvous,
      phmap::priv::hash_default_hash<MpiEndpointsKey>,
      phmap::priv::hash_default_eq<MpiEndpointsKey>,
      std::allocator<std::pair<const MpiEndpointsKey, mpi::EndpointRendezvous>>,
      4, std::shared_mutex>;

 public:
  JobScheduler();

  ~JobScheduler();

  bool Init();

  void Shutdown();

  /// \return The future is set to an error code if job submission failed.
  /// Otherwise, it is set to newly allocated job id.
  std::future<CraneExpected<job_id_t>> SubmitJobAsync(
      std::unique_ptr<JobInCtld> job);

  std::future<CraneExpected<step_id_t>> SubmitStepAsync(
      std::unique_ptr<CommonStepInCtld> step);

  std::future<CraneErrCode> HoldReleaseJobAsync(job_id_t job_id, int64_t secs,
                                                bool by_admin);

  CraneRichError ChangeJobTimeConstraint(
      job_id_t job_id, std::optional<int64_t> time_limit_seconds,
      std::optional<int64_t> deadline_time);

  std::vector<CraneErrCode> SuspendRunningJobs(
      const std::vector<task_id_t>& job_ids);
  std::vector<CraneRichError> ResumeSuspendedJobs(
      const std::vector<task_id_t>& job_ids);

  CraneErrCode ChangeJobPriority(job_id_t job_id, double priority);

  CraneErrCode ChangeJobDependency(job_id_t job_id,
                                   const crane::grpc::Dependencies& new_deps);

  CraneErrCode ChangeJobExtraAttrs(job_id_t job_id,
                                   const std::string& new_extra_attr);

  std::optional<std::future<CraneRichError>> JobSubmitLuaCheck(JobInCtld* job);

  void JobModifyLuaCheck(const crane::grpc::ModifyJobRequest& request,
                         crane::grpc::ModifyJobReply* response,
                         std::vector<job_id_t>* job_ids);

  void CollectJobIdsForModify(const crane::grpc::ModifyJobRequest& request,
                              crane::grpc::ModifyJobReply* response,
                              std::vector<job_id_t>* job_ids,
                              std::optional<uid_t> required_owner_uid);

  CraneExpectedRich<std::future<CraneExpected<job_id_t>>> SubmitJobToScheduler(
      std::unique_ptr<JobInCtld> job);

  size_t PendingQueueSize() const {
    return m_pending_map_cached_size_.load(std::memory_order_relaxed);
  }

  void StartCraneCtldPrologThread(JobInCtld* job);

  void StepStatusChangeAsync(
      job_id_t job_id, step_id_t step_id, const CranedId& craned_index,
      crane::grpc::JobStatus new_status, uint32_t exit_code, std::string reason,
      google::protobuf::Timestamp timestamp,
      std::optional<crane::grpc::JobStatus> final_status = std::nullopt,
      bool mpi_failure = false, bool clamp_to_expected_end = false,
      bool node_launch_fault = false, std::string node_drain_reason = {});

  void StepCompletingAndStatusChangeAsync(
      job_id_t job_id, step_id_t step_id, const CranedId& craned_index,
      crane::grpc::JobStatus terminal_status, uint32_t exit_code,
      std::string reason, google::protobuf::Timestamp timestamp,
      bool node_launch_fault = false, std::string node_drain_reason = {});

  void TerminateJobsOnCraned(const CranedId& craned_id, uint32_t exit_code);

  void QueryJobsInRam(
      const crane::grpc::QueryJobsInfoRequest* request,
      std::unordered_map<job_id_t, crane::grpc::JobInfo>* job_info_map,
      size_t num_limit);

  crane::grpc::QueryClusterInfoReply QueryClusterInfo(
      const crane::grpc::QueryClusterInfoRequest& request);

  void QueryJobStates(const crane::grpc::QueryJobStatesRequest* request,
                      crane::grpc::QueryJobStatesReply* response);

  /*
   * Query step metadata and the node-regex of its allocated nodes
   * IN:  job_id  - unique identifier of the job owning the step
   * IN:  step_id - unique identifier of the step to query;
   *               use kPrimaryStepId for the primary (interactive) step
   * OUT: step    - filled with StepToCtld proto including nodelist regex
   *               on success; undefined on failure
   * RET: true if the job and step were found, false otherwise
   *
   * NOTE: caller must hold no locks; this function acquires
   *       m_running_job_map_mtx_ internally (read lock).
   */
  bool QueryStepAndNodeRegex(job_id_t job_id, step_id_t step_id,
                             crane::grpc::StepToCtld* step,
                             std::unordered_map<CranedId, std::set<task_id_t>>*
                                 craned_task_map = nullptr);

  void QueryRnJobOnCtldForNodeConfig(const CranedId& craned_id,
                                     crane::grpc::ConfigureCranedRequest* req);

  void InitMissingJobAffinitiesAsync(
      const CranedId& craned_id,
      std::shared_ptr<const CpuNumaMap> cpu_numa_map);

  // Nodes required by the nodelist of pending jobs.
  std::unordered_set<CranedId> GetPendingJobIncludedNodes();

  void TerminateStepsOnOtherNodes(
      const std::unordered_map<job_id_t, std::set<step_id_t>>& steps,
      const CranedId& excluded_node);

  crane::grpc::CancelJobReply CancelPendingOrRunningJob(
      const crane::grpc::CancelJobRequest& request);

  crane::grpc::RequeueJobReply RequeueJob(
      const crane::grpc::RequeueJobRequest& request);

  void EnqueuePreemptCancel(std::vector<job_id_t> job_ids) {
    if (job_ids.empty()) return;
    m_cancel_job_queue_.enqueue(CancelRunningJobByIdElem{
        .job_ids = std::move(job_ids),
        .terminate_source = crane::grpc::TERMINATE_SOURCE_PREEMPT});
    m_clean_cancel_job_queue_handle_->send();
  }

  crane::grpc::AttachContainerStepReply AttachContainerStep(
      const crane::grpc::AttachContainerStepRequest& request);

  crane::grpc::ExecInContainerStepReply ExecInContainerStep(
      const crane::grpc::ExecInContainerStepRequest& request);

  CraneErrCode TerminatePendingOrRunningIaStep(job_id_t job_id,
                                               step_id_t step_id) {
    std::lock_guard persistence_guard(m_step_runtime_mtx_);
    LockGuard pending_guard(&m_pending_job_map_mtx_);
    LockGuard running_guard(&m_running_job_map_mtx_);

    auto pd_it = m_pending_job_map_.find(job_id);
    if (pd_it != m_pending_job_map_.end()) {
      auto& job = pd_it->second;
      if (job->type != crane::grpc::Interactive) {
        return CraneErrCode::ERR_INVALID_PARAM;
      }
      auto& meta = std::get<InteractiveMeta>(job->meta);
      meta.has_been_cancelled_on_front_end = true;

      m_cancel_job_queue_.enqueue(
          CancelPendingJobQueueElem{.job = std::move(job)});
      m_cancel_job_async_handle_->send();
      m_pending_job_map_.erase(pd_it);
      return CraneErrCode::SUCCESS;
    }

    auto rn_it = m_running_job_map_.find(job_id);
    if (rn_it == m_running_job_map_.end())
      return CraneErrCode::ERR_NON_EXISTENT;

    CommonStepInCtld* step;
    auto& job = rn_it->second;
    step = job->GetStep(step_id);
    auto terminate_source = crane::grpc::TERMINATE_SOURCE_USER_CANCEL;
    if (step) {
      if (step->type == crane::grpc::Interactive) {
        auto& meta = step->ia_meta.value();
        bool cancelled_on_front_end =
            meta.has_been_cancelled_on_front_end.load();
        meta.has_been_cancelled_on_front_end = true;
        if (step->Status() == crane::grpc::JobStatus::Pending) {
          m_cancel_job_queue_.enqueue(
              CancelPendingStepQueueElem{.step = job->EraseStep(step_id)});
          m_cancel_job_async_handle_->send();
          return CraneErrCode::SUCCESS;
        }
        terminate_source =
            cancelled_on_front_end
                ? crane::grpc::TERMINATE_SOURCE_USER_CANCEL
                : crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;

        if (step->Status() == crane::grpc::JobStatus::Configuring) {
          // Resource allocation is reported before supervisors are ready.
          // Preserve completion intent until their readiness reports arrive;
          // the existing configuring cleanup path will skip execution.
          const bool completed =
              terminate_source ==
              crane::grpc::TERMINATE_SOURCE_NORMAL_COMPLETION;
          step->SetPendingFinalResultIfUnset(
              completed ? crane::grpc::Completed : crane::grpc::Cancelled,
              completed ? 0U : ExitCode::EC_TERMINATED);
        }
        if (step->Status() == crane::grpc::Configuring ||
            step->Status() == crane::grpc::Completing ||
            step->completion_persistence_pending) {
          step->completion_persistence_pending = true;
          if (!g_embedded_db_client->UpdateRuntimeAttrOfStepIfExists(
                  0, step->StepDbId(), step->RuntimeAttr())) {
            CRANE_ERROR("[Step #{}.{}] Failed to persist completion intent.",
                        job_id, step_id);
            return CraneErrCode::ERR_SYSTEM_ERR;
          }
          step->completion_persistence_pending = false;
          if (step->Status() == crane::grpc::Configuring)
            return CraneErrCode::SUCCESS;
        }
        if (step->Status() == crane::grpc::JobStatus::Running)
          return TerminateRunningStepNoLock_(step, terminate_source);
        else
          return CraneErrCode::ERR_INVALID_PARAM;
      } else {
        return CraneErrCode::ERR_INVALID_PARAM;
      }
    } else {
      return CraneErrCode::ERR_NON_EXISTENT;
    }
  }

  CraneErrCode TerminateRunningStep(
      std::unordered_map<job_id_t, std::unordered_set<step_id_t>> job_steps,
      crane::grpc::TerminateSource terminate_source =
          crane::grpc::TERMINATE_SOURCE_USER_CANCEL) {
    LockGuard running_guard(&m_running_job_map_mtx_);

    std::vector<CommonStepInCtld*> steps;
    for (auto& [job_id, step_ids] : job_steps) {
      auto iter = m_running_job_map_.find(job_id);
      if (iter == m_running_job_map_.end()) {
        if (terminate_source ==
            crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT)
          continue;
        return CraneErrCode::ERR_NON_EXISTENT;
      }
      auto* job = iter->second.get();
      for (auto step_id : step_ids) {
        auto* step = job->GetStep(step_id);
        if (!step) {
          if (terminate_source ==
              crane::grpc::TERMINATE_SOURCE_FRONTEND_DISCONNECT)
            continue;
          return CraneErrCode::ERR_NON_EXISTENT;
        }
        steps.push_back(step);
      }
    }

    for (auto* step : steps) {
      auto err = TerminateRunningStepNoLock_(step, terminate_source);
      if (err != CraneErrCode::SUCCESS) return err;
    }
    return CraneErrCode::SUCCESS;
  }

  static CraneExpected<void> HandleUnsetOptionalInJobToCtld(JobInCtld* job);
  static CraneExpectedRich<void> AcquireJobAttributes(JobInCtld* job,
                                                      bool is_recovery = false);
  static CraneExpectedRich<void> CheckJobValidity(JobInCtld* job,
                                                  bool recovering = false);

  static CraneExpected<void> HandleUnsetOptionalInStepToCtld(StepInCtld* step);
  static bool RecoverJobSteps(
      JobInCtld& job, std::vector<crane::grpc::StepInEmbeddedDb>& records,
      std::vector<step_db_id_t>& rejected);
  static CraneExpected<void> AcquireStepAttributes(StepInCtld* step,
                                                   bool is_recovery = false);
  static CraneExpected<void> CheckStepValidity(StepInCtld* step);

  // Pre-submit checks (compile-time capability, feature flags, etc.).
  // Return ok when allowed; otherwise return human-readable reason.
  static std::expected<void, std::string> PreJobSubmitCheck(
      const JobInCtld* job, bool recovering = false);
  static std::expected<void, std::string> PreStepSubmitCheck(
      const CommonStepInCtld* step);

  // TODO: Move to Reservation Mini-Scheduler.
  crane::grpc::CreateReservationReply CreateResv(
      const crane::grpc::CreateReservationRequest& request);

  crane::grpc::DeleteReservationReply DeleteResv(
      const crane::grpc::DeleteReservationRequest& request);

  crane::grpc::DeleteReservationReply PurgeAllReservations();

  // For failed dependency, timestamp should be absl::InfiniteFuture()
  void AddDependencyEvent(job_id_t dependent, job_id_t dependee,
                          absl::Time timestamp, uint64_t generation = 0) {
    m_dependency_event_queue_.enqueue(
        DependencyEvent{.dependent_job_id = dependent,
                        .dependee_job_id = dependee,
                        .event_time = timestamp,
                        .generation = generation});
  }

  MpiEndpointsMap& GetMpiEndpointsMap() { return m_mpi_endpoints_; }

 private:
  JobInCtld* FindLiveJobNoLock_(job_id_t id);
  void RestoreStepServices_(JobInCtld& job, CtldServer& controller);
  void RegisterMpiEndpoints_(const StepInCtld& step);
  using QueryJobSteps =
      std::unordered_map<job_id_t, std::unordered_set<step_id_t>>;
  QueryJobSteps ResolveQuerySelectorsNoLock_(
      const google::protobuf::RepeatedPtrField<crane::grpc::JobIdSelector>&
          selectors,
      bool include_children, bool include_parent);

  void RequeueRecoveredJobIntoPendingQueueLock_(std::unique_ptr<JobInCtld> job);

  friend class InteractiveStepCompletionTest;
  friend class CforedStreamTest;
  friend class ArrayRequeueCancellationTest;
  friend class AccountMetaWallTimeTest;
  friend class RunningDeadlineUpdateTest;

  struct ContainerStepTargetQuery {
    job_id_t job_id{0};
    step_id_t step_id{0};
    uint32_t uid{0};
    std::string_view node_name;
    bool is_exec{false};
    bool has_command{false};
    bool req_tty{false};
    bool req_stdin{false};
  };

  CraneExpectedRich<CranedId> ResolveContainerStepTarget_(
      const ContainerStepTargetQuery& query,
      std::optional<crane::grpc::JobStatus>* current_status = nullptr);

  void PutRecoveredJobIntoRunningQueueLock_(std::unique_ptr<JobInCtld> job);
  void HandleFailToRecoverRngJob_(job_id_t job_id);

  struct FinalTransferResult {
    bool ok{true};
    std::string failed_stage;
    int64_t persist_ms{0};
    int64_t mongo_insert_ms{0};
    int64_t purge_ms{0};
    int64_t plugin_hook_enqueue_ms{0};
    bool mongo_inserted{false};
  };

  static FinalTransferResult ArchiveFinalSteps_(
      std::unordered_set<StepInCtld*> const& steps);
  static void PurgeFinalSteps_(const std::vector<step_db_id_t>& db_ids,
                               FinalTransferResult* result);

  static FinalTransferResult ProcessFinalJobs_(
      const std::unordered_set<JobInCtld*>& jobs,
      const std::unordered_set<job_id_t>& retain_in_embedded_db_job_ids = {});

  // Move the parent unique_ptr out of m_pending_job_map_ into each
  // bundle.parent_job. Must be called with m_pending_job_map_mtx_ held.
  // Caller guarantees every bundle.array_job_id is present in the pending map.
  void SpliceFinalArrayParentsFromPendingMapNoLock_(
      std::vector<ArrayManager::FinalizedArrayParent>& parents)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(m_pending_job_map_mtx_);

  static void CallPluginHookForStartedJobs_(
      std::vector<crane::grpc::JobInfo> jobs);
  static int64_t CallPluginHookForFinalJobs_(
      std::unordered_set<JobInCtld*> const& jobs);

  static FinalTransferResult PersistAndTransferJobsToMongodb_(
      std::unordered_set<JobInCtld*> const& jobs,
      const std::unordered_set<job_id_t>& retain_in_embedded_db_job_ids = {});

  // Called after archiving the terminal attempts, outside scheduler map locks.
  std::vector<ArrayManager::FinalizedArrayParent> ResetAndRequeueJobs_(
      std::vector<std::unique_ptr<JobInCtld>>& jobs);
  static uint32_t QosSubmitReserveCount_(const JobInCtld& job);
  // Record the parent result and queue cancellation. For explicit parent
  // cancellation, also queue Pending children and return all tracked child IDs
  // so the caller can deduplicate selectors for Pending and running children.
  std::vector<job_id_t> CancelArrayParentNoLock_(job_id_t parent_job_id,
                                                 crane::grpc::JobStatus status,
                                                 uint32_t exit_code,
                                                 bool terminate_children)
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(m_pending_job_map_mtx_);

  CraneErrCode TerminateRunningStepNoLock_(
      CommonStepInCtld* step, crane::grpc::TerminateSource terminate_source =
                                  crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  void CancelRunningJobNoLock_(JobInCtld* job,
                               crane::grpc::TerminateSource terminate_source =
                                   crane::grpc::TERMINATE_SOURCE_USER_CANCEL);

  bool SynthesizeStepStatusIfCranedDown_(
      const CranedId& craned_id,
      const std::unordered_map<job_id_t, std::set<step_id_t>>& steps,
      crane::grpc::JobStatus new_status, uint32_t exit_code,
      const char* reason);
  void DispatchFreeSteps_(
      CranedId craned_id,
      std::unordered_map<job_id_t, std::set<step_id_t>> steps);
  void DispatchTerminateSteps_(
      CranedId craned_id,
      std::unordered_map<job_id_t, std::set<step_id_t>> steps,
      crane::grpc::TerminateSource terminate_source =
          crane::grpc::TERMINATE_SOURCE_USER_CANCEL);
  void HandleExecuteStepsFailure_(
      const CranedId& failed_craned_id,
      const std::unordered_map<job_id_t, std::set<step_id_t>>& steps);
  void ReportAllocStepsRejected_(const CranedId& craned_id,
                                 const crane::grpc::AllocStepsReply& reply,
                                 uint32_t default_exit_code,
                                 const char* default_reason,
                                 const google::protobuf::Timestamp& timestamp);
  void RetryCompletingSteps_();

  CraneErrCode SetHoldForJobInRamAndDb_(job_id_t job_id, bool hold,
                                        bool by_admin, bool from_timer = false);

  CraneExpectedRich<void> CreateResv_(
      const crane::grpc::CreateReservationRequest& request);

  CraneExpectedRich<void> DeleteResvMeta_(
      const ResvId& resv_id,
      std::optional<uint64_t> expected_creation_order = std::nullopt);

  std::unique_ptr<SchedulerAlgo> m_node_selection_algo_;

  // Acquire before job-map locks. Order status snapshots/commits with frontend
  // completion writes so an older snapshot cannot overwrite durable intent.
  std::mutex m_step_runtime_mtx_;

  struct RequeuingJobMeta {
    job_db_id_t job_db_id{0};
    crane::grpc::JobToCtld job_to_ctld;
    std::optional<std::string> committed_extra_attr;
  };

  // Ordered by job id. Those who comes earlier are in the head,
  // Because they have smaller job id.
  TreeMap<job_id_t, std::unique_ptr<JobInCtld>> m_pending_job_map_
      ABSL_GUARDED_BY(m_pending_job_map_mtx_);
  std::unordered_map<job_id_t, RequeuingJobMeta> m_requeuing_jobs_
      ABSL_GUARDED_BY(m_pending_job_map_mtx_);
  Mutex m_pending_job_map_mtx_;

  std::atomic_uint32_t m_pending_map_cached_size_;

  HashMap<job_id_t, std::unique_ptr<JobInCtld>> m_running_job_map_
      ABSL_GUARDED_BY(m_running_job_map_mtx_);
  Mutex m_running_job_map_mtx_ ABSL_ACQUIRED_AFTER(m_pending_job_map_mtx_);
  std::unordered_map<job_id_t, std::unordered_set<step_id_t>>
      m_completing_step_ids_ ABSL_GUARDED_BY(m_running_job_map_mtx_);

  // Owns all array metas and drives child materialization/lifecycle.
  // Uses references to the above pending/running maps and must be
  // constructed after them. Accesses require m_pending_job_map_mtx_
  // (and for some entry points m_running_job_map_mtx_).
  std::unique_ptr<ArrayManager> m_array_manager_;

  // Job Indexes
  HashMap<CranedId, HashSet<uint32_t /* Job ID*/>> m_node_to_jobs_map_
      ABSL_GUARDED_BY(m_job_indexes_mtx_);
  Mutex m_job_indexes_mtx_ ABSL_ACQUIRED_AFTER(m_running_job_map_mtx_);

  HashMap<job_id_t, std::uint32_t> m_job_pending_step_num_map_
      ABSL_GUARDED_BY(m_step_num_mutex_);
  Mutex m_step_num_mutex_ ABSL_ACQUIRED_BEFORE(m_job_indexes_mtx_);

  std::unique_ptr<IPrioritySorter> m_priority_sorter_;

  // If this variable is set to true, all threads must stop in a certain time.
  std::atomic_bool m_thread_stop_{};

  // RPC worker pool for RPC calls with mutex `m_pending_job_map_mtx_` or
  // `m_running_job_map_mtx_` or `m_job_indexes_mtx_` held. Put there RPCs in
  // global thread pool can be dangerous is some cases, e.g., deadlock may
  // happen. So we create a separate thread pool for those RPCs. Consider a
  // scenario:
  // There is job `A` (Like CraneStub::ConfigureCraned) in thread pool: Try to
  // acquire `mutex` and send something via RPC.
  //
  // And another thread (like StepStatusChangeThread): Acquired `mutex` and
  // create job `B` to send something to craned, and a latch is used to wait
  // for RPCs completion in the thread.
  //
  // If too many jobs like `A` are in the thread pool, all threads
  // may be occupied, then job `B` can never be scheduled, and therefore
  // the latch will cause a deadlock.
  std::unique_ptr<BS::thread_pool> m_rpc_worker_pool_;
  std::unique_ptr<util::os::PrologEpilogExecutor> m_ctld_hook_executor_;

  std::thread m_schedule_thread_;
  void ScheduleThread_();

  std::thread m_step_schedule_thread_;
  void StepScheduleThread_();
  using JobAffinityInitQueueElem =
      std::pair<CranedId, std::shared_ptr<const CpuNumaMap>>;
  ConcurrentQueue<JobAffinityInitQueueElem> m_job_affinity_init_queue_;

  std::thread m_job_release_thread_;
  void ReleaseJobThread_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::thread m_job_cancel_thread_;
  void CancelJobThread_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::thread m_job_submit_thread_;
  void SubmitJobThread_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::thread m_step_submit_thread_;
  void StepSubmitThread_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::thread m_job_status_change_thread_;
  void JobStatusChangeThread_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::shared_ptr<uvw::loop> uvw_deadline_loop;
  std::thread m_job_deadline_timer_thread_;
  void DeadlineTimerThread_();

  // Working as channels in golang.
  std::shared_ptr<uvw::timer_handle> m_job_timer_handle_;
  void CleanJobTimerCb_();

  std::unordered_map<job_id_t, std::shared_ptr<uvw::timer_handle>>
      m_job_timer_handles_;

  std::shared_ptr<uvw::async_handle> m_job_timeout_async_handle_;

  using JobTimerQueueElem = std::pair<std::tuple<job_id_t, int64_t, bool>,
                                      std::promise<CraneErrCode>>;
  ConcurrentQueue<JobTimerQueueElem> m_job_timer_queue_;

  void JobTimerAsyncCb_();

  std::shared_ptr<uvw::async_handle> m_clean_job_timer_queue_handle_;
  void CleanJobTimerQueueCb_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::shared_ptr<uvw::timer_handle> m_cancel_job_timer_handle_;
  void CancelJobTimerCb_();

  struct CancelPendingJobQueueElem {
    std::unique_ptr<JobInCtld> job;
    std::string reason;
    crane::grpc::JobStatus finish_status{crane::grpc::JobStatus::Cancelled};
  };

  struct CancelPendingStepQueueElem {
    std::unique_ptr<CommonStepInCtld> step;
  };

  struct CancelRunningJobQueueElem {
    job_id_t job_id;
    step_id_t step_id;
    CranedId craned_id;
    crane::grpc::TerminateSource terminate_source{
        crane::grpc::TERMINATE_SOURCE_USER_CANCEL};
  };

  struct CancelRunningJobByIdElem {
    std::vector<job_id_t> job_ids;
    crane::grpc::TerminateSource terminate_source{
        crane::grpc::TERMINATE_SOURCE_USER_CANCEL};
  };

  struct CancelArrayParentQueueElem {
    job_id_t parent_job_id;
    bool terminate_running_children;
  };

  using CancelJobQueueElem =
      std::variant<CancelPendingJobQueueElem, CancelPendingStepQueueElem,
                   CancelRunningJobQueueElem, CancelRunningJobByIdElem,
                   CancelArrayParentQueueElem>;

  std::shared_ptr<uvw::async_handle> m_cancel_job_async_handle_;
  ConcurrentQueue<CancelJobQueueElem> m_cancel_job_queue_;
  void CancelJobAsyncCb_();

  std::shared_ptr<uvw::async_handle> m_clean_cancel_job_queue_handle_;
  void CleanCancelJobQueueCb_();

  std::shared_ptr<uvw::timer_handle> m_submit_job_timer_handle_;
  void SubmitJobTimerCb_();

  std::shared_ptr<uvw::async_handle> m_submit_job_async_handle_;
  ConcurrentQueue<std::pair<std::unique_ptr<JobInCtld>,
                            std::promise<CraneExpected<job_id_t>>>>
      m_submit_job_queue_;
  void SubmitJobAsyncCb_();

  std::shared_ptr<uvw::async_handle> m_clean_submit_job_queue_handle_;
  void CleanSubmitJobQueueCb_();

  std::shared_ptr<uvw::timer_handle> m_submit_step_timer_handle_;
  void SubmitStepTimerCb_();

  std::shared_ptr<uvw::async_handle> m_submit_step_async_handle_;
  ConcurrentQueue<std::pair<std::unique_ptr<CommonStepInCtld>,
                            std::promise<CraneExpected<step_id_t>>>>
      m_submit_step_queue_;
  void SubmitStepAsyncCb_();

  std::shared_ptr<uvw::async_handle> m_clean_step_submit_queue_handle_;
  void CleanStepSubmitQueueCb_();

  std::shared_ptr<uvw::timer_handle> m_job_status_change_timer_handle_;
  void JobStatusChangeTimerCb_();

  std::shared_ptr<uvw::timer_handle> m_completing_step_retry_timer_handle_;

  std::shared_ptr<uvw::async_handle> m_job_status_change_async_handle_;

  struct JobStatusChangeArg {
    job_id_t job_id;
    step_id_t step_id;
    uint32_t exit_code;
    crane::grpc::JobStatus new_status;
    CranedId craned_index;
    std::string reason;
    google::protobuf::Timestamp timestamp;
    std::optional<crane::grpc::JobStatus> final_status{std::nullopt};
    bool mpi_cancel{false};
    bool mpi_failure{false};
    bool clamp_to_expected_end{false};
    bool node_launch_fault{false};
    std::string node_drain_reason;
    std::optional<std::pair<crane::grpc::JobStatus, uint32_t>> ApplyTo(
        CommonStepInCtld& step, StepStatusChangeContext& context) const;
  };

  void QueueMpiCancellation_(const CommonStepInCtld& step);
  void EnqueueStepStatus_(JobStatusChangeArg arg);

  absl::Mutex m_job_status_change_queue_mtx_;
  std::deque<JobStatusChangeArg> m_job_status_change_incoming_
      ABSL_GUARDED_BY(m_job_status_change_queue_mtx_);
  std::atomic_size_t m_job_status_change_queue_size_{0};
  // Accessed only by the job-status-change event loop. Older pending events
  // are drained before the next incoming batch to preserve strict FIFO order.
  std::deque<JobStatusChangeArg> m_job_status_change_pending_;
  void JobStatusChangeAsyncCb_();

  std::shared_ptr<uvw::async_handle> m_clean_job_status_change_handle_;
  void CleanJobStatusChangeQueueCb_();

  // TODO: Move to Reservation Mini-Scheduler.
  std::thread m_resv_clean_thread_;
  void CleanResvThread_(const std::shared_ptr<uvw::loop>& uvw_loop);

  std::unordered_map<ResvId, std::shared_ptr<uvw::timer_handle>>
      m_resv_timer_handles_;

  struct ResvTimerQueueElem {
    ResvId reservation_id;
    absl::Time end_time;
    uint64_t creation_order;
  };
  ConcurrentQueue<ResvTimerQueueElem> m_resv_timer_queue_;
  std::atomic<uint64_t> m_reservation_creation_order_{0};

  std::shared_ptr<uvw::async_handle> m_clean_resv_timer_queue_handle_;
  void CleanResvTimerQueueCb_(const std::shared_ptr<uvw::loop>& uvw_loop);

  struct DependencyEvent {
    job_id_t dependent_job_id;
    job_id_t dependee_job_id;
    absl::Time event_time;
    uint64_t generation{0};
  };

  void DrainDependencyEventsNoLock_();

  ConcurrentQueue<DependencyEvent> m_dependency_event_queue_;

  std::shared_ptr<uvw::async_handle> m_job_deadline_timer_async_handle_;
  ConcurrentQueue<job_id_t> m_job_deadline_timer_queue_;

  using DeadlineTimerQueueElem = std::pair<job_id_t, int64_t>;
  std::shared_ptr<uvw::async_handle> m_job_deadline_timer_create_async_handle_;
  ConcurrentQueue<DeadlineTimerQueueElem> m_job_deadline_timer_create_queue_;

  std::shared_ptr<uvw::async_handle> m_job_deadline_timer_del_async_handle_;
  ConcurrentQueue<job_id_t> m_job_deadline_timer_del_queue_;

  TreeMap<job_id_t, std::shared_ptr<uvw::timer_handle>> m_deadline_timer_map_;

  void CancelDeadlineJobCb_();

  void CreateDeadlineTimerCb_();

  void DelDeadlineTimerCb_();

  // Must only be invoked on the uvw_deadline_loop thread. Other threads should
  // enqueue into m_job_deadline_timer_del_queue_ and send the async handle.
  void DelDeadlineTimer_(job_id_t job_id);

  MpiEndpointsMap m_mpi_endpoints_;
};

}  // namespace Ctld

inline std::unique_ptr<Ctld::JobScheduler> g_job_scheduler;
