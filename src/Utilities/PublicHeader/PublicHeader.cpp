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

#include "crane/PublicHeader.h"

#include <stdexcept>

#include "crane/AffinityManager.h"

namespace {
uint64_t SharedQuota(const crane::grpc::SharedDeviceResource& device,
                     uint64_t count) {
  if (device.shard_total() == 0) {
    if (count != 0) throw std::invalid_argument("Zero shard capacity");
    return 0;
  }
  if (count > device.shard_total())
    throw std::invalid_argument("Shard count exceeds physical capacity");
  // count <= total makes the product <= capacity, without intermediate
  // overflow.
  return count * (device.capacity_bytes() / device.shard_total());
}

void SetSharedCount(crane::grpc::SharedDeviceResource* device, uint64_t count) {
  const auto quota = SharedQuota(*device, count);
  device->set_shard_count(count);
  device->set_quota_bytes(quota);
}

bool SharedUsable(const crane::grpc::SharedDeviceResource& device) {
  if (device.shard_count() == 0 || device.shard_total() == 0 ||
      device.shard_count() > device.shard_total() ||
      device.discovery_state() == crane::grpc::SHARED_DEVICE_EXCLUDED)
    return false;
  if (!device.enforce_device_memory()) return true;
  return device.discovery_state() == crane::grpc::SHARED_DEVICE_USABLE &&
         !device.region().empty() && !device.pci_addr().empty() &&
         device.capacity_bytes() / device.shard_total() > 0;
}

bool ExclusiveSlotAvailable(const ResourceInNodeV3& resource,
                            const std::string& name, const SlotId& slot) {
  if (name != "gpu") return true;
  const auto it = resource.GetSharedDevices().find(slot);
  return it == resource.GetSharedDevices().end() ||
         it->second.shard_count() == it->second.shard_total();
}

bool SelectShared(const GresCount& request, const SharedDeviceMap& available,
                  SharedDeviceMap* selected) {
  uint64_t specified = 0;
  for (const auto& [type, count] : request.specified) {
    if (count > std::numeric_limits<uint64_t>::max() - specified) return false;
    specified += count;
  }
  const uint64_t total = std::max(request.total, specified);
  if (total == 0) return true;

  // PR2 supports one physical GPU per allocation. Multi-device policies belong
  // to PR3.
  for (const auto& [slot, device] : available) {
    if (!SharedUsable(device) || device.shard_count() < total) continue;
    bool matches = true;
    for (const auto& [type, count] : request.specified)
      if (count != 0 && type != device.type()) matches = false;
    if (!matches) continue;
    auto allocation = device;
    SetSharedCount(&allocation, total);
    selected->emplace(slot, std::move(allocation));
    return true;
  }
  return false;
}
}  // namespace

bool SameSharedDeviceSnapshot(const crane::grpc::SharedDeviceResource& lhs,
                              const crane::grpc::SharedDeviceResource& rhs) {
  return lhs.slot_id() == rhs.slot_id() && lhs.type() == rhs.type() &&
         lhs.pci_addr() == rhs.pci_addr() && lhs.region() == rhs.region() &&
         lhs.shard_total() == rhs.shard_total() &&
         lhs.capacity_bytes() == rhs.capacity_bytes() &&
         lhs.config_generation() == rhs.config_generation() &&
         lhs.enforce_device_memory() == rhs.enforce_device_memory();
}

SharedDeviceMap NormalizeSharedDevices(
    const std::vector<SharedGpuConfig>& gpus,
    const std::vector<SharedShardConfig>& shards, bool enforce_device_memory) {
  SharedDeviceMap result;
  if (shards.empty()) return result;
  std::map<SlotId, const SharedGpuConfig*> physical;
  std::set<std::string> regions;
  for (const auto& gpu : gpus) {
    if (gpu.slot_id.empty() || !physical.emplace(gpu.slot_id, &gpu).second)
      throw std::invalid_argument("Duplicate or empty GPU device file");
    if (gpu.region.empty())
      throw std::invalid_argument(
          "Explicit DmemRegion required; automatic discovery is unsupported");
    if (gpu.region != "off" && !regions.insert(gpu.region).second)
      throw std::invalid_argument("Duplicate explicit dmem region");
  }
  if (shards.size() != 1)
    throw std::invalid_argument(
        "PR2 supports exactly one explicit shard mapping per node");
  const auto& shard = shards.front();
  if (shard.device_files.size() != 1)
    throw std::invalid_argument(
        "PR2 requires one explicit single-GPU shard binding");
  if (shard.count == 0)
    throw std::invalid_argument("Shard capacity must be positive");
  const auto& slot = shard.device_files.front();
  auto physical_it = physical.find(slot);
  if (physical_it == physical.end())
    throw std::invalid_argument("Shard references missing physical GPU");
  const auto& gpu = *physical_it->second;
  if (gpu.device_file_count != 1)
    throw std::invalid_argument(
        "Shard binding requires a single-device-file GPU");

  auto& device = result[slot];
  device.set_slot_id(slot);
  device.set_type(gpu.type);
  device.set_region(gpu.region == "off" ? "" : gpu.region);
  device.set_shard_total(shard.count);
  device.set_shard_count(shard.count);
  device.set_enforce_device_memory(enforce_device_memory);
  device.set_discovery_state(gpu.region == "off"
                                 ? crane::grpc::SHARED_DEVICE_EXCLUDED
                                 : crane::grpc::SHARED_DEVICE_UNKNOWN);
  if (gpu.region == "off") device.set_reason("DmemRegion=off");
  // Stable per-device FNV-1a fingerprint; no process-dependent std::hash.
  uint64_t generation = 14695981039346656037ULL;
  auto hash = [&](std::string_view text) {
    for (unsigned char ch : text) {
      generation ^= ch;
      generation *= 1099511628211ULL;
    }
    generation ^= 0;
    generation *= 1099511628211ULL;
  };
  hash(slot);
  hash(gpu.type);
  hash(gpu.region);
  hash(std::to_string(device.shard_total()));
  hash(enforce_device_memory ? "1" : "0");
  device.set_config_generation(generation);
  SetSharedCount(&device, shard.count);
  return result;
}

// ==================== GresCount ====================

GresCount& GresCount::operator+=(const GresCount& rhs) {
  if (rhs.total > std::numeric_limits<uint64_t>::max() - total)
    throw std::overflow_error("GRES total overflow");
  for (const auto& [type, count] : rhs.specified) {
    auto it = specified.find(type);
    if (it != specified.end() &&
        count > std::numeric_limits<uint64_t>::max() - it->second)
      throw std::overflow_error("Typed GRES count overflow");
  }
  total += rhs.total;
  for (const auto& [type, cnt] : rhs.specified) {
    specified[type] += cnt;
  }
  return *this;
}

GresCount& GresCount::operator-=(const GresCount& rhs) {
  ABSL_ASSERT(rhs.total <= total);
  total -= rhs.total;
  for (const auto& [type, cnt] : rhs.specified) {
    auto it = specified.find(type);
    ABSL_ASSERT(it != specified.end() && cnt <= it->second);
    it->second -= cnt;
    if (it->second == 0) {
      specified.erase(it);
    }
  }
  return *this;
}

GresCount& GresCount::operator*=(uint32_t rhs) {
  if (rhs != 0) {
    const auto limit = std::numeric_limits<uint64_t>::max() / rhs;
    if (total > limit) throw std::overflow_error("GRES total overflow");
    for (const auto& [type, count] : specified)
      if (count > limit) throw std::overflow_error("Typed GRES count overflow");
  }
  total *= rhs;
  for (auto& [_, cnt] : specified) {
    cnt *= rhs;
  }
  return *this;
}

bool operator==(const GresCount& lhs, const GresCount& rhs) {
  return lhs.total == rhs.total && lhs.specified == rhs.specified;
}

bool operator<=(const GresCount& lhs, const GresCount& rhs) {
  // Check total
  if (lhs.total > rhs.total) return false;

  // Check each specified type
  for (const auto& [type, lhs_cnt] : lhs.specified) {
    if (lhs_cnt == 0) continue;
    auto rhs_it = rhs.specified.find(type);
    if (rhs_it == rhs.specified.end()) return false;
    if (lhs_cnt > rhs_it->second) return false;
  }

  return true;
}

uint64_t operator/(const GresCount& lhs, const GresCount& rhs) {
  uint64_t min_quotient = std::numeric_limits<uint64_t>::max();

  // Division for total
  if (rhs.total > 0) {
    min_quotient = std::min(min_quotient, lhs.total / rhs.total);
  }

  // Division for each specified type in rhs
  for (const auto& [type, rhs_cnt] : rhs.specified) {
    if (rhs_cnt == 0) continue;

    auto lhs_it = lhs.specified.find(type);
    if (lhs_it == lhs.specified.end()) {
      return 0;  // lhs doesn't have this type
    }
    min_quotient = std::min(min_quotient, lhs_it->second / rhs_cnt);
  }

  return min_quotient;
}

GresCount GresCountMax(const GresCount& lhs, const GresCount& rhs) {
  GresCount result;
  result.total = std::max(lhs.total, rhs.total);

  // Collect all types
  std::set<std::string> all_types;
  for (const auto& [type, _] : lhs.specified) all_types.insert(type);
  for (const auto& [type, _] : rhs.specified) all_types.insert(type);

  for (const auto& type : all_types) {
    uint64_t l = lhs.specified.count(type) ? lhs.specified.at(type) : 0;
    uint64_t r = rhs.specified.count(type) ? rhs.specified.at(type) : 0;
    result.specified[type] = std::max(l, r);
  }

  return result;
}

GresCount GresCountMin(const GresCount& lhs, const GresCount& rhs) {
  GresCount result;
  result.total = std::min(lhs.total, rhs.total);

  // Only include types present in both
  for (const auto& [type, lhs_cnt] : lhs.specified) {
    auto rhs_it = rhs.specified.find(type);
    if (rhs_it != rhs.specified.end()) {
      result.specified[type] = std::min(lhs_cnt, rhs_it->second);
    }
  }

  return result;
}

GresCount::GresCount(const crane::grpc::GresCount& rhs) {
  total = rhs.total();
  for (const auto& [type, cnt] : rhs.specified()) {
    specified[type] = cnt;
  }
}

GresCount::operator crane::grpc::GresCount() const {
  crane::grpc::GresCount val;
  val.set_total(total);
  for (const auto& [type, cnt] : specified) {
    (*val.mutable_specified())[type] = cnt;
  }
  return val;
}

crane::grpc::GresMap ToGrpcGresMap(const GresMap& gres_map) {
  crane::grpc::GresMap grpc_gres_map;
  for (const auto& [name, gc] : gres_map) {
    (*grpc_gres_map.mutable_name_gres_map())[name] =
        static_cast<crane::grpc::GresCount>(gc);
  }
  return grpc_gres_map;
}

GresMap FromGrpcGresMap(const crane::grpc::GresMap& grpc_gres_map) {
  GresMap gres_map;
  for (const auto& [name, grpc_gc] : grpc_gres_map.name_gres_map()) {
    gres_map.emplace(name, GresCount(grpc_gc));
  }
  return gres_map;
}

bool operator<=(const DedicatedResourceInNode& lhs,
                const DedicatedResourceInNode& rhs) {
  for (const auto& [lhs_name, lhs_type_slots_map] : lhs.name_type_slots_map) {
    auto rhs_it = rhs.name_type_slots_map.find(lhs_name);
    if (rhs_it == rhs.name_type_slots_map.end()) return false;

    if (!(lhs_type_slots_map <= rhs_it->second)) return false;
  }

  return true;
}

bool operator==(const DedicatedResourceInNode& lhs,
                const DedicatedResourceInNode& rhs) {
  return lhs.name_type_slots_map == rhs.name_type_slots_map;
}

DedicatedResourceInNode Intersection(const DedicatedResourceInNode& lhs,
                                     const DedicatedResourceInNode& rhs) {
  DedicatedResourceInNode result;
  for (const auto& [lhs_name, lhs_type_slots_map] : lhs.name_type_slots_map) {
    auto rhs_it = rhs.name_type_slots_map.find(lhs_name);
    if (rhs_it == rhs.name_type_slots_map.end()) continue;

    TypeSlotsMap intersection =
        Intersection(lhs_type_slots_map, rhs_it->second);
    if (!intersection.IsZero())
      result.name_type_slots_map[lhs_name] = std::move(intersection);
  }

  return result;
}

bool DedicatedResourceInNode::IsZero() const {
  return name_type_slots_map.empty();
}

DedicatedResourceInNode& DedicatedResourceInNode::operator+=(
    const DedicatedResourceInNode& rhs) {
  for (const auto& [rhs_name, rhs_type_slots_map] : rhs.name_type_slots_map)
    this->name_type_slots_map[rhs_name] += rhs_type_slots_map;

  return *this;
}

DedicatedResourceInNode& DedicatedResourceInNode::operator-=(
    const DedicatedResourceInNode& rhs) {
  for (const auto& [rhs_name, rhs_type_slots_map] : rhs.name_type_slots_map) {
    auto lhs_type_slots_map_it = this->name_type_slots_map.find(rhs_name);
    ABSL_ASSERT(lhs_type_slots_map_it != this->name_type_slots_map.end());

    lhs_type_slots_map_it->second -= rhs_type_slots_map;

    if (lhs_type_slots_map_it->second.IsZero())
      this->name_type_slots_map.erase(lhs_type_slots_map_it);
  }

  return *this;
}

TypeSlotsMap& DedicatedResourceInNode::operator[](
    const std::string& device_name) {
  return this->name_type_slots_map[device_name];
}

TypeSlotsMap& DedicatedResourceInNode::At(const std::string& device_name) {
  return this->name_type_slots_map.at(device_name);
}

const TypeSlotsMap& DedicatedResourceInNode::At(
    const std::string& device_name) const {
  return this->name_type_slots_map.at(device_name);
}

DedicatedResourceInNode::DedicatedResourceInNode(
    const crane::grpc::DedicatedResourceInNode& rhs) {
  for (const auto& [name, type_slots_map] : rhs.name_type_map())
    // Implicitly call grpc::DeviceTypeSlotsMap -> TypeSlotsMap conversion
    this->name_type_slots_map.emplace(name, type_slots_map);
}

DedicatedResourceInNode& DedicatedResourceInNode::operator=(
    const crane::grpc::DedicatedResourceInNode& rhs) {
  this->name_type_slots_map.clear();

  for (const auto& [name, type_slots_map] : rhs.name_type_map())
    // Implicitly call grpc::DeviceTypeSlotsMap -> TypeSlotsMap conversion
    this->name_type_slots_map[name] = type_slots_map;

  return *this;
}

bool DedicatedResourceInNode::Contains(const std::string& device_name) const {
  return this->name_type_slots_map.contains(device_name);
}

DedicatedResourceInNode::operator crane::grpc::DedicatedResourceInNode() const {
  crane::grpc::DedicatedResourceInNode val{};
  auto* grpc_name_type_map = val.mutable_name_type_map();

  for (const auto& [device_name, type_slots_map] : this->name_type_slots_map) {
    auto& grpc_type_slots_map = (*grpc_name_type_map)[device_name];
    grpc_type_slots_map =
        static_cast<crane::grpc::DeviceTypeSlotsMap>(type_slots_map);
  }

  return val;
}

void DedicatedResourceInNode::SetToZero() { name_type_slots_map.clear(); }

TypeSlotsMap::TypeSlotsMap(const crane::grpc::DeviceTypeSlotsMap& rhs) {
  for (const auto& [type, slots] : rhs.type_slots_map())
    this->type_slots_map[type].insert(slots.slots().begin(),
                                      slots.slots().end());
}

TypeSlotsMap& TypeSlotsMap::operator=(
    const crane::grpc::DeviceTypeSlotsMap& rhs) {
  this->type_slots_map.clear();
  for (const auto& [type, slots] : rhs.type_slots_map())
    this->type_slots_map[type].insert(slots.slots().begin(),
                                      slots.slots().end());
  return *this;
}

TypeSlotsMap::operator crane::grpc::DeviceTypeSlotsMap() const {
  crane::grpc::DeviceTypeSlotsMap val{};
  for (const auto& [type, slots] : type_slots_map) {
    auto* grpc_type_slots_map = val.mutable_type_slots_map();
    auto* grpc_slots = (*grpc_type_slots_map)[type].mutable_slots();
    grpc_slots->Assign(slots.begin(), slots.end());
  }
  return val;
}

bool TypeSlotsMap::IsZero() const { return type_slots_map.empty(); }

std::set<SlotId>& TypeSlotsMap::operator[](const std::string& type) {
  return type_slots_map[type];
}

const std::set<SlotId>& TypeSlotsMap::At(const std::string& type) const {
  return type_slots_map.at(type);
}

bool TypeSlotsMap::Contains(const std::string& type) const {
  return type_slots_map.contains(type);
}

TypeSlotsMap& TypeSlotsMap::operator+=(const TypeSlotsMap& rhs) {
  for (const auto& [rhs_type, rhs_slots] : rhs.type_slots_map)
    this->type_slots_map[rhs_type].insert(rhs_slots.begin(), rhs_slots.end());

  return *this;
}

TypeSlotsMap& TypeSlotsMap::operator-=(const TypeSlotsMap& rhs) {
  for (const auto& [rhs_type, rhs_slots] : rhs.type_slots_map) {
    std::set<SlotId> temp;
    std::ranges::set_difference(this->type_slots_map.at(rhs_type), rhs_slots,
                                std::inserter(temp, temp.begin()));
    if (temp.empty())
      this->type_slots_map.erase(rhs_type);
    else
      this->type_slots_map[rhs_type] = std::move(temp);
  }

  return *this;
}

bool operator==(const TypeSlotsMap& lhs, const TypeSlotsMap& rhs) {
  return lhs.type_slots_map == rhs.type_slots_map;
}

bool operator<=(const TypeSlotsMap& lhs, const TypeSlotsMap& rhs) {
  for (const auto& [lhs_type, lhs_slots] : lhs.type_slots_map) {
    auto rhs_it = rhs.type_slots_map.find(lhs_type);
    if (rhs_it == rhs.type_slots_map.end()) return false;

    if (!std::ranges::includes(rhs_it->second, lhs_slots)) return false;
  }

  return true;
}

TypeSlotsMap Intersection(const TypeSlotsMap& lhs, const TypeSlotsMap& rhs) {
  TypeSlotsMap result;

  for (const auto& [lhs_type, lhs_slots] : lhs.type_slots_map) {
    auto rhs_it = rhs.type_slots_map.find(lhs_type);
    if (rhs_it == rhs.type_slots_map.end()) continue;

    std::set<SlotId> temp;
    std::ranges::set_intersection(lhs_slots, rhs_it->second,
                                  std::inserter(temp, temp.begin()));
    if (!temp.empty()) result.type_slots_map[lhs_type] = std::move(temp);
  }

  return result;
}

// ==================== ResourceView ====================

ResourceView::ResourceView(const crane::grpc::ResourceView& rhs) {
  m_cpu_count_ = cpu_t{rhs.cpu_count()};
  m_memory_bytes_ = rhs.memory_bytes();
  m_memory_sw_bytes_ = rhs.memory_sw_bytes();
  m_gres_map_ = FromGrpcGresMap(rhs.gres_map());
}

ResourceView& ResourceView::operator=(const crane::grpc::ResourceView& rhs) {
  m_cpu_count_ = cpu_t{rhs.cpu_count()};
  m_memory_bytes_ = rhs.memory_bytes();
  m_memory_sw_bytes_ = rhs.memory_sw_bytes();
  m_gres_map_ = FromGrpcGresMap(rhs.gres_map());
  return *this;
}

ResourceView::operator crane::grpc::ResourceView() const {
  crane::grpc::ResourceView val{};
  val.set_cpu_count(static_cast<double>(m_cpu_count_));
  val.set_memory_bytes(m_memory_bytes_);
  val.set_memory_sw_bytes(m_memory_sw_bytes_);
  *val.mutable_gres_map() = ToGrpcGresMap(m_gres_map_);
  return val;
}

ResourceView& ResourceView::operator+=(const ResourceV3& rhs) {
  for (const auto& [_, rhs_res_in_node] : rhs.EachNodeResMap())
    *this += rhs_res_in_node;
  return *this;
}

ResourceView& ResourceView::operator-=(const ResourceV3& rhs) {
  for (const auto& [_, rhs_res_in_node] : rhs.EachNodeResMap())
    *this -= rhs_res_in_node;
  return *this;
}

ResourceView& ResourceView::operator+=(const ResourceInNodeV3& rhs) {
  return *this += rhs.ToResourceView();
}

ResourceView& ResourceView::operator-=(const ResourceInNodeV3& rhs) {
  return *this -= rhs.ToResourceView();
}

ResourceView& ResourceView::operator+=(const DedicatedResourceInNode& rhs) {
  for (const auto& [name, type_slots_map] : rhs.name_type_slots_map) {
    GresCount& gc = m_gres_map_[name];
    for (const auto& [type, slots] : type_slots_map.type_slots_map) {
      uint64_t cnt = slots.size();
      gc.total += cnt;
      gc.specified[type] += cnt;
    }
  }
  return *this;
}

ResourceView& ResourceView::operator-=(const DedicatedResourceInNode& rhs) {
  for (const auto& [name, type_slots_map] : rhs.name_type_slots_map) {
    auto it = m_gres_map_.find(name);
    ABSL_ASSERT(it != m_gres_map_.end());
    GresCount& gc = it->second;
    for (const auto& [type, slots] : type_slots_map.type_slots_map) {
      uint64_t cnt = slots.size();
      ABSL_ASSERT(gc.total >= cnt);
      gc.total -= cnt;
      auto type_it = gc.specified.find(type);
      ABSL_ASSERT(type_it != gc.specified.end() && type_it->second >= cnt);
      type_it->second -= cnt;
      if (type_it->second == 0) gc.specified.erase(type_it);
    }
    if (gc.IsZero()) m_gres_map_.erase(it);
  }
  return *this;
}

ResourceView& ResourceView::operator+=(const ResourceView& rhs) {
  m_cpu_count_ += rhs.m_cpu_count_;
  m_memory_bytes_ += rhs.m_memory_bytes_;
  m_memory_sw_bytes_ += rhs.m_memory_sw_bytes_;
  for (const auto& [name, gc] : rhs.m_gres_map_) {
    m_gres_map_[name] += gc;
  }
  return *this;
}

ResourceView& ResourceView::operator-=(const ResourceView& rhs) {
  ABSL_ASSERT(rhs.m_cpu_count_ <= m_cpu_count_);
  ABSL_ASSERT(rhs.m_memory_bytes_ <= m_memory_bytes_);
  ABSL_ASSERT(rhs.m_memory_sw_bytes_ <= m_memory_sw_bytes_);
  m_cpu_count_ -= rhs.m_cpu_count_;
  m_memory_bytes_ -= rhs.m_memory_bytes_;
  m_memory_sw_bytes_ -= rhs.m_memory_sw_bytes_;
  for (const auto& [name, rhs_gc] : rhs.m_gres_map_) {
    auto it = m_gres_map_.find(name);
    ABSL_ASSERT(it != m_gres_map_.end());
    it->second -= rhs_gc;
    if (it->second.IsZero()) m_gres_map_.erase(it);
  }
  return *this;
}

ResourceView& ResourceView::operator*=(uint32_t rhs) {
  m_cpu_count_ *= rhs;
  m_memory_bytes_ *= rhs;
  m_memory_sw_bytes_ *= rhs;
  for (auto& [_, gc] : m_gres_map_) {
    gc *= rhs;
  }
  return *this;
}

bool ResourceView::IsZero() const {
  return m_cpu_count_ == cpu_t{0} && m_memory_bytes_ == 0 &&
         m_memory_sw_bytes_ == 0 &&
         std::ranges::all_of(m_gres_map_, [](const auto& entry) {
           return entry.second.IsZero();
         });
}

void ResourceView::SetToZero() {
  m_cpu_count_ = cpu_t{0};
  m_memory_bytes_ = 0;
  m_memory_sw_bytes_ = 0;
  m_gres_map_.clear();
}

cpu_t ResourceView::GetCpuCount() const { return m_cpu_count_; }
void ResourceView::SetCpuCount(cpu_t count) { m_cpu_count_ = count; }

uint64_t ResourceView::GetMemoryBytes() const { return m_memory_bytes_; }
void ResourceView::SetMemoryBytes(uint64_t bytes) { m_memory_bytes_ = bytes; }

uint64_t ResourceView::GetMemorySwBytes() const { return m_memory_sw_bytes_; }
void ResourceView::SetMemorySwBytes(uint64_t bytes) {
  m_memory_sw_bytes_ = bytes;
}

const GresMap& ResourceView::GetGresMap() const { return m_gres_map_; }
GresMap& ResourceView::GetGresMap() { return m_gres_map_; }

double ResourceView::CpuCountDouble() const {
  return static_cast<double>(m_cpu_count_);
}

uint64_t ResourceView::GpuCount() const {
  auto it = m_gres_map_.find(kResourceTypeGpu);
  if (it == m_gres_map_.end()) return 0;
  return it->second.total;
}

bool ResourceView::GetFeasibleResourceInNode(
    const ResourceInNodeV3& avail_res, ResourceInNodeV3* feasible_res,
    const AffinityManager* affinity_manager) const {
  // Check CPU and memory
  if (m_cpu_count_ > avail_res.GetCpuSet().cpu_count) return false;
  if (m_memory_bytes_ > avail_res.GetMemoryBytes()) return false;
  if (m_memory_sw_bytes_ > avail_res.GetMemorySwBytes()) return false;

  ResourceInNodeV3 candidate;

  auto req_int = static_cast<int64_t>(m_cpu_count_);
  bool is_integer_req = (cpu_t(req_int) == m_cpu_count_) &&
                        !avail_res.GetCpuSet().core_ids.empty();

  if (is_integer_req) {
    auto n = static_cast<uint32_t>(req_int);
    if (avail_res.GetCpuSet().core_ids.size() < n) return false;
    if (affinity_manager != nullptr) {
      candidate.GetCpuSet().core_ids = affinity_manager->SelectCpus(n);
    } else {
      auto it = avail_res.GetCpuSet().core_ids.begin();
      for (uint32_t i = 0; i < n; ++i, ++it)
        candidate.GetCpuSet().core_ids.insert(*it);
    }
  }
  candidate.GetCpuSet().cpu_count = m_cpu_count_;
  candidate.SetMemoryBytes(m_memory_bytes_);
  candidate.SetMemorySwBytes(m_memory_sw_bytes_);

  // Choose slots for each GRES request
  const auto& avail_gres = avail_res.GetGres();
  auto& feasible_gres = candidate.GetGres();

  for (const auto& [dev_name, gres_req] : m_gres_map_) {
    if (gres_req.IsZero()) continue;
    if (dev_name == "shard" &&
        !avail_res.GetGres().name_type_slots_map.contains("shard")) {
      auto gpu = m_gres_map_.find("gpu");
      if (gpu != m_gres_map_.end() && !gpu->second.IsZero()) return false;
      if (!SelectShared(gres_req, avail_res.GetSharedDevices(),
                        &candidate.GetSharedDevices()))
        return false;
      continue;
    }
    auto dres_avail_it = avail_gres.name_type_slots_map.find(dev_name);
    if (dres_avail_it == avail_gres.name_type_slots_map.end()) return false;

    const auto& dres_avail = dres_avail_it->second;

    // Calculate untyped (generic) request = total - sum(specified)
    uint64_t specified_sum = 0;
    for (const auto& [_, cnt] : gres_req.specified) {
      if (cnt > std::numeric_limits<uint64_t>::max() - specified_sum)
        return false;
      specified_sum += cnt;
    }
    uint64_t untyped_cnt =
        gres_req.total > specified_sum ? gres_req.total - specified_sum : 0;

    auto& feasible_res_dev_name = feasible_gres[dev_name];

    // First allocate specified types
    for (const auto& [dev_type, typed_cnt] : gres_req.specified) {
      if (typed_cnt == 0) continue;
      auto avail_slots_it = dres_avail.type_slots_map.find(dev_type);
      if (avail_slots_it == dres_avail.type_slots_map.end()) return false;

      const auto& avail_slots = avail_slots_it->second;
      auto& feasible_res_dev_name_type = feasible_res_dev_name[dev_type];
      uint64_t remaining = typed_cnt;
      for (const auto& slot : avail_slots) {
        if (!ExclusiveSlotAvailable(avail_res, dev_name, slot)) continue;
        if (remaining != 0) {
          feasible_res_dev_name_type.emplace(slot);
          --remaining;
        } else if (untyped_cnt != 0) {
          feasible_res_dev_name_type.emplace(slot);
          --untyped_cnt;
        } else
          break;
      }
      if (remaining != 0) return false;
    }

    // Allocate remaining untyped from other types
    if (untyped_cnt > 0) {
      for (const auto& [type, slots] : dres_avail.type_slots_map) {
        auto typed = gres_req.specified.find(type);
        if (typed != gres_req.specified.end() && typed->second != 0) continue;

        for (const auto& slot : slots) {
          if (untyped_cnt == 0) break;
          if (!ExclusiveSlotAvailable(avail_res, dev_name, slot)) continue;
          feasible_res_dev_name[type].emplace(slot);
          --untyped_cnt;
        }

        if (untyped_cnt == 0) break;
      }
    }

    if (untyped_cnt != 0) return false;
  }

  *feasible_res = std::move(candidate);
  return true;
}

ResourceView operator*(const ResourceView& lhs, uint32_t rhs) {
  ResourceView result(lhs);
  result *= rhs;
  return result;
}

ResourceView operator+(const ResourceView& lhs, const ResourceView& rhs) {
  ResourceView result(lhs);
  result += rhs;
  return result;
}

ResourceView operator-(const ResourceView& lhs, const ResourceView& rhs) {
  ResourceView result(lhs);
  result -= rhs;
  return result;
}

bool operator<=(const ResourceView& lhs, const ResourceInNodeV3& rhs) {
  if (!(lhs <= rhs.ToResourceView())) return false;
  auto shard = lhs.GetGresMap().find("shard");
  if (shard != lhs.GetGresMap().end() && !shard->second.IsZero() &&
      !rhs.GetGres().name_type_slots_map.contains("shard")) {
    auto gpu = lhs.GetGresMap().find("gpu");
    if (gpu != lhs.GetGresMap().end() && !gpu->second.IsZero()) return false;
    SharedDeviceMap selected;
    return SelectShared(shard->second, rhs.GetSharedDevices(), &selected);
  }
  return true;
}

bool operator<=(const ResourceView& lhs, const ResourceView& rhs) {
  if (lhs.m_cpu_count_ > rhs.m_cpu_count_) return false;
  if (lhs.m_memory_bytes_ > rhs.m_memory_bytes_) return false;
  if (lhs.m_memory_sw_bytes_ > rhs.m_memory_sw_bytes_) return false;

  for (const auto& [name, lhs_gc] : lhs.m_gres_map_) {
    if (lhs_gc.IsZero()) continue;
    auto rhs_it = rhs.m_gres_map_.find(name);
    if (rhs_it == rhs.m_gres_map_.end()) return false;
    if (!(lhs_gc <= rhs_it->second)) return false;
  }

  return true;
}

uint64_t operator/(const ResourceView& lhs, const ResourceView& rhs) {
  uint64_t min_quotient = std::numeric_limits<uint64_t>::max();

  // CPU division
  if (rhs.m_cpu_count_ > cpu_t{0}) {
    uint64_t cpu_quotient =
        static_cast<uint64_t>(lhs.m_cpu_count_ / rhs.m_cpu_count_);
    min_quotient = std::min(min_quotient, cpu_quotient);
  }

  // Memory division
  if (rhs.m_memory_bytes_ > 0) {
    uint64_t mem_quotient = lhs.m_memory_bytes_ / rhs.m_memory_bytes_;
    min_quotient = std::min(min_quotient, mem_quotient);
  }

  // Memory+Swap division
  if (rhs.m_memory_sw_bytes_ > 0) {
    uint64_t mem_sw_quotient = lhs.m_memory_sw_bytes_ / rhs.m_memory_sw_bytes_;
    min_quotient = std::min(min_quotient, mem_sw_quotient);
  }

  // GRES division
  for (const auto& [name, rhs_gc] : rhs.m_gres_map_) {
    auto lhs_it = lhs.m_gres_map_.find(name);
    if (lhs_it == lhs.m_gres_map_.end()) {
      return 0;
    }
    uint64_t gres_quotient = lhs_it->second / rhs_gc;
    min_quotient = std::min(min_quotient, gres_quotient);
  }

  return min_quotient;
}

ResourceView ResourceView::Max(const ResourceView& lhs,
                               const ResourceView& rhs) {
  ResourceView result;
  result.m_cpu_count_ = std::max(lhs.m_cpu_count_, rhs.m_cpu_count_);
  result.m_memory_bytes_ = std::max(lhs.m_memory_bytes_, rhs.m_memory_bytes_);
  result.m_memory_sw_bytes_ =
      std::max(lhs.m_memory_sw_bytes_, rhs.m_memory_sw_bytes_);

  // Collect all GRES names
  std::set<std::string> all_names;
  for (const auto& [name, _] : lhs.m_gres_map_) all_names.insert(name);
  for (const auto& [name, _] : rhs.m_gres_map_) all_names.insert(name);

  for (const auto& name : all_names) {
    auto lhs_it = lhs.m_gres_map_.find(name);
    auto rhs_it = rhs.m_gres_map_.find(name);

    if (lhs_it != lhs.m_gres_map_.end() && rhs_it != rhs.m_gres_map_.end()) {
      result.m_gres_map_[name] = GresCountMax(lhs_it->second, rhs_it->second);
    } else if (lhs_it != lhs.m_gres_map_.end()) {
      result.m_gres_map_[name] = lhs_it->second;
    } else {
      result.m_gres_map_[name] = rhs_it->second;
    }
  }

  return result;
}

ResourceView ResourceView::Min(const ResourceView& lhs,
                               const ResourceView& rhs) {
  ResourceView result;
  result.m_cpu_count_ = std::min(lhs.m_cpu_count_, rhs.m_cpu_count_);
  result.m_memory_bytes_ = std::min(lhs.m_memory_bytes_, rhs.m_memory_bytes_);
  result.m_memory_sw_bytes_ =
      std::min(lhs.m_memory_sw_bytes_, rhs.m_memory_sw_bytes_);

  // Only include GRES present in both
  for (const auto& [name, lhs_gc] : lhs.m_gres_map_) {
    auto rhs_it = rhs.m_gres_map_.find(name);
    if (rhs_it != rhs.m_gres_map_.end()) {
      result.m_gres_map_[name] = GresCountMin(lhs_gc, rhs_it->second);
    }
  }

  return result;
}

// ==================== CpuSet ====================

CpuSet::CpuSet(std::set<uint32_t> ids)
    : core_ids(std::move(ids)),
      cpu_count{static_cast<int32_t>(core_ids.size())} {}

CpuSet::CpuSet(cpu_t count) : cpu_count(count) {}

CpuSet& CpuSet::operator+=(const CpuSet& rhs) {
  core_ids.insert(rhs.core_ids.begin(), rhs.core_ids.end());
  cpu_count += rhs.cpu_count;
  return *this;
}

CpuSet& CpuSet::operator-=(const CpuSet& rhs) {
  // Tolerant erase: Ckmin may leave stale core_ids across time windows.
  for (const auto& id : rhs.core_ids) {
    core_ids.erase(id);
  }
  ABSL_ASSERT(cpu_count >= rhs.cpu_count);
  cpu_count -= rhs.cpu_count;
  return *this;
}

bool CpuSet::IsZero() const {
  return core_ids.empty() && cpu_count == cpu_t{0};
}

void CpuSet::SetToZero() {
  core_ids.clear();
  cpu_count = cpu_t{0};
}

bool CpuSet::IsInteger() const { return !core_ids.empty(); }

NumaNodeInfo::NumaNodeInfo(const crane::grpc::NumaNodeInfo& rhs)
    : numa_id(rhs.numa_id()),
      cpu_ids(rhs.cpu_ids().begin(), rhs.cpu_ids().end()) {}

NumaNodeInfo::operator crane::grpc::NumaNodeInfo() const {
  crane::grpc::NumaNodeInfo result;
  result.set_numa_id(numa_id);
  result.mutable_cpu_ids()->Assign(cpu_ids.begin(), cpu_ids.end());
  return result;
}

// ==================== ResourceInNodeV3 ====================

ResourceInNodeV3& ResourceInNodeV3::operator+=(const ResourceInNodeV3& rhs) {
  for (const auto& [slot, device] : rhs.m_shared_devices_) {
    if (device.shard_count() == 0) continue;
    auto it = m_shared_devices_.find(slot);
    if (device.shard_count() > device.shard_total() ||
        (it != m_shared_devices_.end() &&
         (!SameSharedDeviceSnapshot(it->second, device) ||
          it->second.shard_count() >
              device.shard_total() - device.shard_count())))
      throw std::invalid_argument(
          "Shared resource addition violates snapshot/capacity");
  }
  for (const auto& [slot, device] : rhs.m_shared_devices_) {
    if (device.shard_count() == 0) continue;
    auto [it, inserted] = m_shared_devices_.try_emplace(slot, device);
    if (!inserted)
      SetSharedCount(&it->second,
                     it->second.shard_count() + device.shard_count());
  }
  // Only inventory restores shared capacity on exclusive GPU release. An
  // allocation accumulator may retain zero-count metadata after its last user.
  auto gpu = rhs.m_gres_.name_type_slots_map.find("gpu");
  if (m_shared_inventory_ && gpu != rhs.m_gres_.name_type_slots_map.end())
    for (const auto& [type, slots] : gpu->second.type_slots_map)
      for (const auto& slot : slots) {
        auto it = m_shared_devices_.find(slot);
        if (it != m_shared_devices_.end())
          SetSharedCount(&it->second, it->second.shard_total());
      }
  m_cpu_set_ += rhs.m_cpu_set_;
  m_memory_bytes_ += rhs.m_memory_bytes_;
  m_memory_sw_bytes_ += rhs.m_memory_sw_bytes_;
  m_gres_ += rhs.m_gres_;
  return *this;
}

ResourceInNodeV3& ResourceInNodeV3::operator-=(const ResourceInNodeV3& rhs) {
  for (const auto& [slot, device] : rhs.m_shared_devices_) {
    if (device.shard_count() == 0) continue;
    auto it = m_shared_devices_.find(slot);
    if (it == m_shared_devices_.end() ||
        !SameSharedDeviceSnapshot(it->second, device) ||
        device.shard_count() > it->second.shard_count())
      throw std::invalid_argument(
          "Shared resource subtraction violates snapshot/capacity");
  }
  auto gpu = rhs.m_gres_.name_type_slots_map.find("gpu");
  if (m_shared_inventory_ && gpu != rhs.m_gres_.name_type_slots_map.end())
    for (const auto& [type, slots] : gpu->second.type_slots_map)
      for (const auto& slot : slots) {
        auto it = m_shared_devices_.find(slot);
        if (it != m_shared_devices_.end() &&
            it->second.shard_count() != it->second.shard_total())
          throw std::invalid_argument(
              "Exclusive GPU conflicts with shared allocation");
      }
  for (const auto& [slot, device] : rhs.m_shared_devices_)
    if (device.shard_count() != 0) {
      auto& available = m_shared_devices_.at(slot);
      SetSharedCount(&available,
                     available.shard_count() - device.shard_count());
      if (!m_shared_inventory_ && available.shard_count() == 0)
        m_shared_devices_.erase(slot);
    }
  if (m_shared_inventory_ && gpu != rhs.m_gres_.name_type_slots_map.end())
    for (const auto& [type, slots] : gpu->second.type_slots_map)
      for (const auto& slot : slots) {
        auto it = m_shared_devices_.find(slot);
        if (it != m_shared_devices_.end()) SetSharedCount(&it->second, 0);
      }
  m_cpu_set_ -= rhs.m_cpu_set_;
  ABSL_ASSERT(m_memory_bytes_ >= rhs.m_memory_bytes_);
  ABSL_ASSERT(m_memory_sw_bytes_ >= rhs.m_memory_sw_bytes_);
  m_memory_bytes_ -= rhs.m_memory_bytes_;
  m_memory_sw_bytes_ -= rhs.m_memory_sw_bytes_;
  m_gres_ -= rhs.m_gres_;
  return *this;
}

bool ResourceInNodeV3::IsZero() const {
  return m_cpu_set_.IsZero() && m_memory_bytes_ == 0 &&
         m_memory_sw_bytes_ == 0 && m_gres_.IsZero() &&
         std::ranges::all_of(m_shared_devices_, [](const auto& entry) {
           return entry.second.shard_count() == 0;
         });
}

bool ResourceInNodeV3::IsExhausted() const {
  return m_cpu_set_.cpu_count == cpu_t{0} || m_memory_bytes_ == 0 ||
         m_memory_sw_bytes_ == 0;
}

void ResourceInNodeV3::SetToZero() {
  m_cpu_set_.SetToZero();
  m_memory_bytes_ = 0;
  m_memory_sw_bytes_ = 0;
  m_gres_.SetToZero();
  m_shared_devices_.clear();
  m_shared_inventory_ = false;
}

void ResourceInNodeV3::Ckmin(const ResourceInNodeV3& rhs) {
  m_cpu_set_.cpu_count =
      std::min(m_cpu_set_.cpu_count, rhs.m_cpu_set_.cpu_count);
  if (!m_cpu_set_.core_ids.empty() && !rhs.m_cpu_set_.core_ids.empty()) {
    std::set<uint32_t> inter;
    std::ranges::set_intersection(m_cpu_set_.core_ids, rhs.m_cpu_set_.core_ids,
                                  std::inserter(inter, inter.begin()));
    m_cpu_set_.core_ids = std::move(inter);
  }
  m_memory_bytes_ = std::min(m_memory_bytes_, rhs.m_memory_bytes_);
  m_memory_sw_bytes_ = std::min(m_memory_sw_bytes_, rhs.m_memory_sw_bytes_);
  m_gres_ = Intersection(m_gres_, rhs.m_gres_);
  for (auto& [slot, device] : m_shared_devices_) {
    auto it = rhs.m_shared_devices_.find(slot);
    const auto count =
        it != rhs.m_shared_devices_.end() &&
                SameSharedDeviceSnapshot(device, it->second)
            ? std::min(device.shard_count(), it->second.shard_count())
            : 0;
    SetSharedCount(&device, count);
  }
}

const CpuSet& ResourceInNodeV3::GetCpuSet() const { return m_cpu_set_; }
CpuSet& ResourceInNodeV3::GetCpuSet() { return m_cpu_set_; }

uint64_t ResourceInNodeV3::GetMemoryBytes() const { return m_memory_bytes_; }
void ResourceInNodeV3::SetMemoryBytes(uint64_t bytes) {
  m_memory_bytes_ = bytes;
}

uint64_t ResourceInNodeV3::GetMemorySwBytes() const {
  return m_memory_sw_bytes_;
}
void ResourceInNodeV3::SetMemorySwBytes(uint64_t bytes) {
  m_memory_sw_bytes_ = bytes;
}

const DedicatedResourceInNode& ResourceInNodeV3::GetGres() const {
  return m_gres_;
}
DedicatedResourceInNode& ResourceInNodeV3::GetGres() { return m_gres_; }

ResourceView ResourceInNodeV3::ToResourceView() const {
  ResourceView view;

  // CPU: total count (integer + fractional)
  view.SetCpuCount(m_cpu_set_.cpu_count);

  // Memory
  view.SetMemoryBytes(m_memory_bytes_);
  view.SetMemorySwBytes(m_memory_sw_bytes_);

  // Whole GPU availability is nonlinear: the first shard occupies a GPU,
  // subsequent shards do not consume additional physical devices.
  for (const auto& [name, type_slots_map] : m_gres_.name_type_slots_map) {
    for (const auto& [type, slots] : type_slots_map.type_slots_map) {
      uint64_t count = 0;
      for (const auto& slot : slots)
        if (ExclusiveSlotAvailable(*this, name, slot)) ++count;
      if (count == 0) continue;
      auto& gc = view.GetGresMap()[name];
      gc.total += count;
      gc.specified[type] += count;
    }
  }
  for (const auto& [slot, device] : m_shared_devices_) {
    if (device.shard_count() == 0) continue;
    auto& gc = view.GetGresMap()["shard"];
    if (device.shard_count() > std::numeric_limits<uint64_t>::max() - gc.total)
      throw std::overflow_error("Aggregate shard count overflow");
    gc.total += device.shard_count();
    gc.specified[device.type()] += device.shard_count();
  }

  return view;
}

ResourceInNodeV3 operator+(const ResourceInNodeV3& lhs,
                           const ResourceInNodeV3& rhs) {
  ResourceInNodeV3 result(lhs);
  result += rhs;
  return result;
}

ResourceInNodeV3 operator-(const ResourceInNodeV3& lhs,
                           const ResourceInNodeV3& rhs) {
  ResourceInNodeV3 result(lhs);
  result -= rhs;
  return result;
}

bool operator<=(const ResourceInNodeV3& lhs, const ResourceInNodeV3& rhs) {
  if (lhs.GetCpuSet().cpu_count > rhs.GetCpuSet().cpu_count) return false;
  if (lhs.GetMemoryBytes() > rhs.GetMemoryBytes()) return false;
  if (lhs.GetMemorySwBytes() > rhs.GetMemorySwBytes()) return false;
  if (!(lhs.GetGres() <= rhs.GetGres())) return false;
  auto gpu = lhs.GetGres().name_type_slots_map.find("gpu");
  if (gpu != lhs.GetGres().name_type_slots_map.end())
    for (const auto& [type, slots] : gpu->second.type_slots_map)
      for (const auto& slot : slots) {
        if (!ExclusiveSlotAvailable(rhs, "gpu", slot)) return false;
        auto shared = lhs.GetSharedDevices().find(slot);
        if (!lhs.IsSharedInventory() &&
            shared != lhs.GetSharedDevices().end() &&
            shared->second.shard_count() != 0)
          return false;
      }
  for (const auto& [slot, device] : lhs.GetSharedDevices()) {
    if (device.shard_count() == 0) continue;
    auto it = rhs.GetSharedDevices().find(slot);
    if (it == rhs.GetSharedDevices().end() ||
        !SameSharedDeviceSnapshot(device, it->second) ||
        device.shard_count() > it->second.shard_count())
      return false;
  }
  return true;
}

// ==================== ResourceV3 ====================

ResourceV3& ResourceV3::operator+=(const ResourceV3& rhs) {
  for (const auto& [node_id, res_in_node] : rhs.m_each_node_res_map_) {
    m_each_node_res_map_[node_id] += res_in_node;
  }
  return *this;
}

ResourceV3& ResourceV3::operator-=(const ResourceV3& rhs) {
  for (const auto& [node_id, res_in_node] : rhs.m_each_node_res_map_) {
    auto it = m_each_node_res_map_.find(node_id);
    if (it == m_each_node_res_map_.end()) continue;

    it->second -= res_in_node;

    if (it->second.IsZero()) {
      m_each_node_res_map_.erase(it);
    }
  }
  return *this;
}

ResourceV3& ResourceV3::AddResourceInNode(const std::string& craned_id,
                                          const ResourceInNodeV3& rhs) {
  m_each_node_res_map_[craned_id] += rhs;
  return *this;
}

ResourceV3& ResourceV3::SubtractResourceInNode(const std::string& craned_id,
                                               const ResourceInNodeV3& rhs) {
  auto it = m_each_node_res_map_.find(craned_id);
  if (it == m_each_node_res_map_.end()) return *this;

  it->second -= rhs;

  if (it->second.IsZero()) {
    m_each_node_res_map_.erase(it);
  }
  return *this;
}

ResourceInNodeV3& ResourceV3::At(const std::string& craned_id) {
  return m_each_node_res_map_.at(craned_id);
}

const ResourceInNodeV3& ResourceV3::At(const std::string& craned_id) const {
  return m_each_node_res_map_.at(craned_id);
}

bool ResourceV3::IsZero() const { return m_each_node_res_map_.empty(); }

void ResourceV3::SetToZero() { m_each_node_res_map_.clear(); }

ResourceView ResourceV3::View() const {
  ResourceView view;
  for (const auto& [_, res_in_node] : m_each_node_res_map_) {
    view += res_in_node.ToResourceView();
  }
  return view;
}

ResourceV3 operator+(const ResourceV3& lhs, const ResourceV3& rhs) {
  ResourceV3 result(lhs);
  result += rhs;
  return result;
}

ResourceV3 operator-(const ResourceV3& lhs, const ResourceV3& rhs) {
  ResourceV3 result(lhs);
  result -= rhs;
  return result;
}

// ==================== ResourceInNodeV3 gRPC Conversion ====================

ResourceInNodeV3::ResourceInNodeV3(const crane::grpc::ResourceInNodeV3& rhs) {
  // CPU
  m_cpu_set_.core_ids.insert(rhs.cpu_ids().begin(), rhs.cpu_ids().end());
  m_cpu_set_.cpu_count = cpu_t{rhs.cpu_count()};

  // Memory
  m_memory_bytes_ = rhs.memory_bytes();
  m_memory_sw_bytes_ = rhs.memory_sw_bytes();

  // GRES
  m_gres_ = DedicatedResourceInNode(rhs.gres());
  m_shared_inventory_ = rhs.shared_inventory();
  for (const auto& [slot, device] : rhs.shared_devices()) {
    if (slot != device.slot_id() ||
        device.shard_count() > device.shard_total() ||
        device.quota_bytes() != SharedQuota(device, device.shard_count()))
      throw std::invalid_argument("Invalid shared resource snapshot");
    m_shared_devices_.emplace(slot, device);
  }
}

ResourceInNodeV3::operator crane::grpc::ResourceInNodeV3() const {
  crane::grpc::ResourceInNodeV3 val;

  // CPU
  val.mutable_cpu_ids()->Assign(m_cpu_set_.core_ids.begin(),
                                m_cpu_set_.core_ids.end());
  val.set_cpu_count(static_cast<double>(m_cpu_set_.cpu_count));

  // Memory
  val.set_memory_bytes(m_memory_bytes_);
  val.set_memory_sw_bytes(m_memory_sw_bytes_);

  // GRES
  *val.mutable_gres() =
      static_cast<crane::grpc::DedicatedResourceInNode>(m_gres_);
  for (const auto& [slot, device] : m_shared_devices_)
    (*val.mutable_shared_devices())[slot] = device;
  val.set_shared_inventory(m_shared_inventory_);

  return val;
}

// ==================== ResourceV3 gRPC Conversion ====================

ResourceV3::ResourceV3(const crane::grpc::ResourceV3& rhs) {
  for (const auto& [node_id, res_in_node] : rhs.each_node_res_map()) {
    m_each_node_res_map_.emplace(node_id, ResourceInNodeV3(res_in_node));
  }
}

ResourceV3::operator crane::grpc::ResourceV3() const {
  crane::grpc::ResourceV3 val;

  for (const auto& [node_id, res_in_node] : m_each_node_res_map_) {
    (*val.mutable_each_node_res_map())[node_id] =
        static_cast<crane::grpc::ResourceInNodeV3>(res_in_node);
  }

  return val;
}
