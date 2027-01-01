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

#include "BpfRuntime.h"

#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <memory>
#include <system_error>
#include <tuple>
#include <utility>

#include "crane/FileDescriptor.h"

namespace Craned::Common {
namespace {

std::unexpected<std::string> Error(const std::string& operation,
                                   int error = errno) {
  return std::unexpected(operation + ": " +
                         std::system_category().message(error));
}

std::expected<util::FileDescriptor, std::string> LockRuntime(
    const std::filesystem::path& path) {
  util::FileDescriptor fd(
      open(path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600));
  if (fd.Get() < 0) return Error("Open BPF runtime lock");
  while (flock(fd.Get(), LOCK_EX) < 0) {
    if (errno != EINTR) return Error("Lock BPF runtime");
  }
  return fd;
}

using DeviceIdentity = std::tuple<uint32_t, uint32_t, uint32_t>;
DeviceIdentity Identity(const DeviceKey& key) {
  return {key.type, key.major, key.minor};
}

}  // namespace

static_assert(sizeof(DeviceKey) == 12);
static_assert(sizeof(DevicePolicy) == 1544);

void BpfRuntimeInfo::Close_() {
  // Pins and cgroup attachments outlive this process. Never unpin on a normal
  // shutdown, even when there are currently no policy cgroups.
  for (int* fd : {&m_program_fd_, &m_devices_fd_, &m_policies_fd_}) {
    if (*fd >= 0) close(std::exchange(*fd, -1));
  }
  m_program_id_ = 0;
}

BpfResult BpfRuntimeInfo::LoadManagedDeviceIndices_() {
  m_indices_.clear();
  DeviceKey key{}, next{};
  const DeviceKey* previous = nullptr;
  while (bpf_map_get_next_key(m_devices_fd_, previous, &next) == 0) {
    uint32_t index;
    if (bpf_map_lookup_elem(m_devices_fd_, &next, &index) < 0)
      return Error("Read managed device index");
    if (index >= MAX_MANAGED_DEVICES || !m_indices_.insert(index).second)
      return std::unexpected("Invalid or duplicate managed device index");
    key = next;
    previous = &key;
  }
  if (errno != ENOENT) return Error("Enumerate managed devices");
  return {};
}

BpfResult BpfRuntimeInfo::Open_() {
  if (m_program_fd_ >= 0) return {};
  m_program_fd_ = bpf_obj_get((m_paths_.pins / "device_access").c_str());
  if (m_program_fd_ < 0) return Error("Open pinned device program");
  m_devices_fd_ = bpf_obj_get((m_paths_.pins / "managed_devices").c_str());
  if (m_devices_fd_ < 0) {
    auto error = Error("Open pinned managed device map");
    Close_();
    return error;
  }
  m_policies_fd_ = bpf_obj_get((m_paths_.pins / "device_policies").c_str());
  if (m_policies_fd_ < 0) {
    auto error = Error("Open pinned device policy map");
    Close_();
    return error;
  }

  auto result = Validate_();
  if (result) result = LoadManagedDeviceIndices_();
  if (!result) Close_();
  return result;
}

BpfResult BpfRuntimeInfo::Validate_() {
  // BPF map syscalls copy the map's actual key/value sizes, not the sizes of
  // our buffers. Validate metadata before any key enumeration or value I/O.
  bpf_map_info devices{}, policies{};
  uint32_t size = sizeof(devices);
  if (bpf_obj_get_info_by_fd(m_devices_fd_, &devices, &size) < 0)
    return Error("Read pinned managed device map metadata");
  if (devices.type != BPF_MAP_TYPE_HASH ||
      devices.key_size != sizeof(DeviceKey) ||
      devices.value_size != sizeof(uint32_t))
    return std::unexpected("Incompatible managed device map layout");
  if (devices.max_entries < MAX_MANAGED_DEVICES)
    return std::unexpected("Insufficient managed device map capacity");
  if (devices.map_flags & BPF_F_WRONLY_PROG)
    return std::unexpected("Incompatible managed device map access flags");

  size = sizeof(policies);
  if (bpf_obj_get_info_by_fd(m_policies_fd_, &policies, &size) < 0)
    return Error("Read pinned device policy map metadata");
  if (policies.type != BPF_MAP_TYPE_CGROUP_STORAGE ||
      policies.key_size != sizeof(bpf_cgroup_storage_key) ||
      policies.value_size != sizeof(DevicePolicy))
    return std::unexpected("Incompatible device policy map layout");
  if (policies.map_flags & BPF_F_WRONLY_PROG)
    return std::unexpected("Incompatible device policy map access flags");

  bpf_prog_info info{};
  size = sizeof(info);
  if (bpf_obj_get_info_by_fd(m_program_fd_, &info, &size) < 0)
    return Error("Read pinned device program metadata");
  if (info.type != BPF_PROG_TYPE_CGROUP_DEVICE)
    return std::unexpected("Incompatible device program type");
  std::vector<uint32_t> map_ids(info.nr_map_ids);
  info = {};
  info.nr_map_ids = map_ids.size();
  info.map_ids = reinterpret_cast<uintptr_t>(map_ids.data());
  size = sizeof(info);
  if (bpf_obj_get_info_by_fd(m_program_fd_, &info, &size) < 0)
    return Error("Read pinned device program map IDs");
  if (info.nr_map_ids != map_ids.size() ||
      std::ranges::find(map_ids, devices.id) == map_ids.end() ||
      std::ranges::find(map_ids, policies.id) == map_ids.end())
    return std::unexpected("Device program does not reference the pinned maps");
  m_program_id_ = info.id;
  return {};
}

BpfResult BpfRuntimeInfo::Create_(
    const ManagedDeviceKeysBySlot& device_keys_by_slot) {
  std::map<DeviceIdentity, uint32_t> assigned;
  for (const auto& [slot, keys] : device_keys_by_slot) {
    if (keys.empty()) return std::unexpected("Empty device slot: " + slot);
    for (const auto& key : keys) {
      if (key.type != BPF_DEVCG_DEV_CHAR && key.type != BPF_DEVCG_DEV_BLOCK)
        return std::unexpected("Invalid managed device type for " + slot);
      assigned.try_emplace(Identity(key), 0);
    }
  }
  if (assigned.size() > MAX_MANAGED_DEVICES)
    return std::unexpected("Too many managed device files (maximum 4096)");

  // Maps are deliberately not auto-pinned by libbpf: publish the program last,
  // after the entire index table is installed. All managers use the same lock.
  std::unique_ptr<bpf_object, decltype(&bpf_object__close)> object(
      bpf_object__open_file(m_paths_.object.c_str(), nullptr),
      bpf_object__close);
  if (!object) return Error("Open device BPF object");
  int rc = bpf_object__load(object.get());
  if (rc) return Error("Load device BPF object", -rc);
  auto* program =
      bpf_object__find_program_by_name(object.get(), "craned_device_access");
  auto* devices = bpf_object__find_map_by_name(object.get(), "managed_devices");
  auto* policies =
      bpf_object__find_map_by_name(object.get(), "device_policies");
  if (!program || !devices || !policies)
    return std::unexpected("Device BPF object is missing a program or map");

  uint32_t index = 0;
  for (auto& [identity, value] : assigned) {
    const auto& [type, major, minor] = identity;
    DeviceKey key{type, major, minor};
    value = index++;
    if (bpf_map_update_elem(bpf_map__fd(devices), &key, &value, BPF_NOEXIST) <
        0)
      return Error("Initialize managed device index");
  }

  std::error_code ec;
  std::filesystem::create_directories(m_paths_.pins, ec);
  if (ec) return std::unexpected("Create BPF pin directory: " + ec.message());
  // Never replace partial state left by another bootstrap. It needs explicit
  // recovery; an ordinary restart must not invent a new device numbering.
  for (const char* name :
       {"managed_devices", "device_policies", "device_access"})
    if (std::filesystem::exists(m_paths_.pins / name))
      return std::unexpected(
          "Incomplete pinned BPF runtime; recovery required");

  std::vector<std::filesystem::path> published;
  for (const auto& [name, fd] : std::array<std::pair<const char*, int>, 3>{
           {{"managed_devices", bpf_map__fd(devices)},
            {"device_policies", bpf_map__fd(policies)},
            {"device_access", bpf_program__fd(program)}}}) {
    auto path = m_paths_.pins / name;
    if (bpf_obj_pin(fd, path.c_str()) < 0) {
      auto error = Error("Pin device BPF state");
      for (const auto& own_pin : published)
        std::filesystem::remove(own_pin, ec);
      return error;
    }
    published.push_back(std::move(path));
  }
  return Open_();
}

BpfResult BpfRuntimeInfo::ResolveIndices_(
    const ManagedDeviceKeysBySlot& device_keys_by_slot) {
  std::map<DeviceIdentity, DeviceKey> unique_keys;
  for (const auto& [slot, keys] : device_keys_by_slot)
    for (const auto& key : keys) unique_keys.try_emplace(Identity(key), key);

  std::map<DeviceIdentity, uint32_t> indices;
  size_t missing = 0;
  for (const auto& [identity, key] : unique_keys) {
    uint32_t index{};
    if (bpf_map_lookup_elem(m_devices_fd_, &key, &index) == 0) {
      if (index >= MAX_MANAGED_DEVICES || !m_indices_.contains(index))
        return std::unexpected("Invalid managed device index in pinned map");
      indices.emplace(identity, index);
    } else if (errno == ENOENT) {
      ++missing;
    } else {
      return Error("Read managed device index");
    }
  }
  if (m_indices_.size() + missing > MAX_MANAGED_DEVICES)
    return std::unexpected("Too many managed device files (maximum 4096)");
  if (missing > 0) {
    bpf_cgroup_storage_key key{}, next{};
    const bpf_cgroup_storage_key* previous = nullptr;
    size_t active_policies = 0;
    while (bpf_map_get_next_key(m_policies_fd_, previous, &next) == 0) {
      ++active_policies;
      key = next;
      previous = &key;
    }
    if (errno != ENOENT) return Error("Enumerate device policies");
    if (active_policies > 0)
      return std::unexpected(
          "Cannot add managed device keys while device policies are active; "
          "drain all jobs before changing device configuration");
  }

  std::vector<std::pair<DeviceKey, uint32_t>> added;
  uint32_t next = 0;
  for (const auto& [identity, key] : unique_keys) {
    if (indices.contains(identity)) continue;
    while (next < MAX_MANAGED_DEVICES && m_indices_.contains(next)) ++next;
    if (next >= MAX_MANAGED_DEVICES)
      return std::unexpected("No free managed device index");
    if (bpf_map_update_elem(m_devices_fd_, &key, &next, BPF_NOEXIST) < 0) {
      auto error = Error("Add managed device index");
      for (const auto& [added_key, added_index] : added) {
        (void)bpf_map_delete_elem(m_devices_fd_, &added_key);
        m_indices_.erase(added_index);
      }
      return error;
    }
    m_indices_.insert(next);
    indices.emplace(identity, next);
    added.emplace_back(key, next);
  }

  ManagedDeviceIndicesBySlot resolved;
  for (const auto& [slot, keys] : device_keys_by_slot) {
    for (const auto& key : keys) {
      const auto it = indices.find(Identity(key));
      if (it == indices.end())
        return std::unexpected("Missing resolved device index for slot " +
                               slot);
      resolved[slot].push_back(it->second);
    }
  }
  m_device_indices_by_slot_ = std::move(resolved);
  return {};
}

BpfResult BpfRuntimeInfo::Initialize(
    const ManagedDeviceKeysBySlot& device_keys_by_slot) {
  std::lock_guard lock(m_mutex_);
  auto process_lock = LockRuntime(m_paths_.lock);
  if (!process_lock) return std::unexpected(process_lock.error());
  if (m_program_fd_ < 0) {
    auto result = Open_();
    if (!result) {
      std::error_code ec;
      const bool exists =
          std::filesystem::exists(m_paths_.pins / "device_access", ec);
      if (exists || ec) return result;
      result = Create_(device_keys_by_slot);
      if (!result) return result;
    }
  }
  return ResolveIndices_(device_keys_by_slot);
}

BpfResult BpfRuntimeInfo::Connect(
    const ManagedDeviceIndicesBySlot& indices_by_slot) {
  std::lock_guard lock(m_mutex_);
  auto process_lock = LockRuntime(m_paths_.lock);
  if (!process_lock) return std::unexpected(process_lock.error());
  if (auto result = Open_(); !result) return result;
  for (const auto& [slot, values] : indices_by_slot) {
    if (values.empty()) return std::unexpected("Empty device slot: " + slot);
    for (uint32_t index : values)
      if (!m_indices_.contains(index))
        return std::unexpected("Unknown device index for slot: " + slot);
  }
  m_device_indices_by_slot_ = indices_by_slot;
  return {};
}

ManagedDeviceIndicesBySlot BpfRuntimeInfo::DeviceIndicesBySlot() const {
  std::lock_guard lock(m_mutex_);
  return m_device_indices_by_slot_;
}

std::expected<bool, std::string> BpfRuntimeInfo::Attached_(
    int cgroup_fd) const {
  uint32_t count = 0, flags = 0;
  if (bpf_prog_query(cgroup_fd, BPF_CGROUP_DEVICE, 0, &flags, nullptr, &count) <
      0)
    return Error("Query device program attachment");
  if (!count) return false;
  std::vector<uint32_t> ids(count);
  if (bpf_prog_query(cgroup_fd, BPF_CGROUP_DEVICE, 0, &flags, ids.data(),
                     &count) < 0)
    return Error("Read device program attachment");
  if (count != 1 || ids.front() != m_program_id_ || flags != BPF_F_ALLOW_MULTI)
    return std::unexpected(
        "Cgroup has a different device program or attach mode");
  return true;
}

BpfResult BpfRuntimeInfo::VerifyDeviceAccess(
    const std::filesystem::path& cgroup,
    const std::unordered_set<std::string>& slots) {
  std::lock_guard lock(m_mutex_);
  if (m_program_fd_ < 0)
    return std::unexpected("BPF runtime is not initialized");
  util::FileDescriptor fd(
      open(cgroup.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  if (fd.Get() < 0) return Error("Open recovered policy cgroup");
  auto attached = Attached_(fd.Get());
  if (!attached) return std::unexpected(attached.error());
  if (!*attached)
    return std::unexpected("Recovered cgroup has no device program");
  struct stat statbuf{};
  if (fstat(fd.Get(), &statbuf) < 0)
    return Error("Stat recovered policy cgroup");
  bpf_cgroup_storage_key key{};
  key.cgroup_inode_id = statbuf.st_ino;
  key.attach_type = BPF_CGROUP_DEVICE;
  DevicePolicy actual{}, expected{};
  if (bpf_map_lookup_elem(m_policies_fd_, &key, &actual) < 0)
    return Error("Read recovered device policy");
  expected.ready = 1;
  for (const auto& slot : slots) {
    const auto it = m_device_indices_by_slot_.find(slot);
    if (it == m_device_indices_by_slot_.end())
      return std::unexpected("Unknown recovered device slot: " + slot);
    for (const auto index : it->second) {
      const auto word = index >> 6;
      const auto bit = 1ULL << (index & 63);
      expected.read_bits[word] |= bit;
      expected.write_bits[word] |= bit;
      expected.mknod_bits[word] |= bit;
    }
  }
  if (memcmp(&actual, &expected, sizeof(actual)) != 0)
    return std::unexpected(
        "Recovered cgroup device policy differs from allocation");
  return {};
}

BpfResult BpfRuntimeInfo::SetDeviceAccess(
    const std::filesystem::path& cgroup,
    const std::unordered_set<std::string>& slots, bool read, bool write,
    bool mknod) {
  std::lock_guard lock(m_mutex_);
  if (m_program_fd_ < 0)
    return std::unexpected("BPF runtime is not initialized");
  auto process_lock = LockRuntime(m_paths_.lock);
  if (!process_lock) return std::unexpected(process_lock.error());

  DevicePolicy policy{};
  // A false flag means this operation is not restricted, matching the existing
  // SetDeviceAccess contract. Allocated devices allow all three operations.
  for (uint32_t index : m_indices_) {
    auto word = index >> 6;
    uint64_t bit = 1ULL << (index & 63);
    if (!read) policy.read_bits[word] |= bit;
    if (!write) policy.write_bits[word] |= bit;
    if (!mknod) policy.mknod_bits[word] |= bit;
  }
  for (const auto& slot : slots) {
    auto it = m_device_indices_by_slot_.find(slot);
    if (it == m_device_indices_by_slot_.end())
      return std::unexpected("Unknown allocated device slot: " + slot);
    for (uint32_t index : it->second) {
      auto word = index >> 6;
      uint64_t bit = 1ULL << (index & 63);
      policy.read_bits[word] |= bit;
      policy.write_bits[word] |= bit;
      policy.mknod_bits[word] |= bit;
    }
  }
  if (m_indices_.empty()) return {};
  policy.ready = 1;

  util::FileDescriptor fd(
      open(cgroup.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  if (fd.Get() < 0) return Error("Open policy cgroup");
  struct stat statbuf{};
  if (fstat(fd.Get(), &statbuf) < 0) return Error("Stat policy cgroup");
  bpf_cgroup_storage_key key{};
  key.cgroup_inode_id = statbuf.st_ino;
  key.attach_type = BPF_CGROUP_DEVICE;

  auto attached = Attached_(fd.Get());
  if (!attached) return std::unexpected(attached.error());
  if (!*attached && bpf_prog_attach(m_program_fd_, fd.Get(), BPF_CGROUP_DEVICE,
                                    BPF_F_ALLOW_MULTI) < 0)
    return Error("Attach device program");

  // Attach allocates zeroed storage (ready=0). Publish the complete value with
  // one CGROUP_STORAGE update, which replaces the buffer under kernel RCU.
  // Processes are migrated into new cgroups only after this succeeds.
  if (bpf_map_update_elem(m_policies_fd_, &key, &policy, BPF_EXIST) < 0) {
    auto error = Error("Publish device policy");
    if (!*attached)
      bpf_prog_detach2(m_program_fd_, fd.Get(), BPF_CGROUP_DEVICE);
    return error;
  }
  return {};
}

}  // namespace Craned::Common
