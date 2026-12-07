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

#include <absl/container/flat_hash_map.h>

#include <cstdint>
#include <memory>
#include <set>
#include <vector>

#include "crane/PublicHeader.h"

using CpuNumaMap = absl::flat_hash_map<uint32_t, uint32_t>;

class AffinityManager {
 public:
  AffinityManager() = default;
  AffinityManager(std::shared_ptr<const CpuNumaMap> cpu_numa_map,
                  const std::set<uint32_t>& available_ids);

  static std::shared_ptr<const CpuNumaMap> BuildCpuNumaMap(
      const std::vector<NumaNodeInfo>& numa_nodes);
  const std::shared_ptr<const CpuNumaMap>& GetCpuNumaMap() const {
    return m_cpu_numa_ids_;
  }

  std::set<uint32_t> SelectCpus(size_t count) const;

  void AllocateCpus(const std::set<uint32_t>& cpu_ids) {
    UpdateCpus_(cpu_ids, false);
  }
  void ReleaseCpus(const std::set<uint32_t>& cpu_ids) {
    UpdateCpus_(cpu_ids, true);
  }

 private:
  void UpdateCpus_(const std::set<uint32_t>& cpu_ids, bool is_release);

  std::shared_ptr<const CpuNumaMap> m_cpu_numa_ids_;
  absl::flat_hash_map<uint32_t, std::set<uint32_t>> m_numa_available_cpus_;
  std::set<std::pair<size_t, uint32_t>> m_numa_order_;
  std::set<uint32_t> m_unmapped_cpus_;
};
