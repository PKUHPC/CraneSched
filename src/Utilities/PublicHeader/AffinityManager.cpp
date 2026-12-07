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

#include "crane/AffinityManager.h"

#include <absl/base/macros.h>
#include <absl/container/flat_hash_set.h>

#include <algorithm>
#include <iterator>

std::shared_ptr<const CpuNumaMap> AffinityManager::BuildCpuNumaMap(
    const std::vector<NumaNodeInfo>& numa_nodes) {
  size_t cpu_count = 0;
  for (const auto& node : numa_nodes) cpu_count += node.cpu_ids.size();
  if (cpu_count == 0) return nullptr;

  auto cpu_numa_map = std::make_shared<CpuNumaMap>();
  cpu_numa_map->reserve(cpu_count);
  for (const auto& node : numa_nodes) {
    for (uint32_t cpu_id : node.cpu_ids)
      cpu_numa_map->emplace(cpu_id, node.numa_id);
  }
  return cpu_numa_map;
}

AffinityManager::AffinityManager(std::shared_ptr<const CpuNumaMap> cpu_numa_map,
                                 const std::set<uint32_t>& available_ids)
    : m_cpu_numa_ids_(std::move(cpu_numa_map)) {
  ReleaseCpus(available_ids);
}

std::set<uint32_t> AffinityManager::SelectCpus(size_t count) const {
  std::set<uint32_t> selected_ids;
  auto group_end = m_numa_order_.end();
  while (selected_ids.size() < count && group_end != m_numa_order_.begin()) {
    auto group_begin =
        m_numa_order_.lower_bound({std::prev(group_end)->first, 0});
    for (auto largest = group_begin;
         largest != group_end && selected_ids.size() < count; ++largest) {
      const size_t remaining = count - selected_ids.size();
      auto best = m_numa_order_.lower_bound({remaining, 0});
      if (best == m_numa_order_.end() || best->first >= largest->first)
        best = largest;
      const auto& cpu_ids = m_numa_available_cpus_.at(best->second);
      const size_t take = std::min(remaining, cpu_ids.size());
      selected_ids.insert(cpu_ids.begin(), std::next(cpu_ids.begin(), take));
    }
    group_end = group_begin;
  }

  for (uint32_t cpu_id : m_unmapped_cpus_) {
    if (selected_ids.size() == count) break;
    selected_ids.insert(cpu_id);
  }
  ABSL_ASSERT(selected_ids.size() == count);
  return selected_ids;
}

void AffinityManager::UpdateCpus_(const std::set<uint32_t>& cpu_ids,
                                  bool is_release) {
  absl::flat_hash_set<uint32_t> changed_numa_ids;
  for (uint32_t cpu_id : cpu_ids) {
    auto* available_ids = &m_unmapped_cpus_;
    if (m_cpu_numa_ids_) {
      auto it = m_cpu_numa_ids_->find(cpu_id);
      if (it != m_cpu_numa_ids_->end()) {
        const uint32_t numa_id = it->second;
        available_ids = &m_numa_available_cpus_[numa_id];
        if (changed_numa_ids.insert(numa_id).second)
          m_numa_order_.erase({available_ids->size(), numa_id});
      }
    }
    if (is_release)
      available_ids->insert(cpu_id);
    else
      available_ids->erase(cpu_id);
  }
  for (uint32_t numa_id : changed_numa_ids) {
    const auto& available_ids = m_numa_available_cpus_.at(numa_id);
    if (!available_ids.empty())
      m_numa_order_.emplace(available_ids.size(), numa_id);
  }
}
