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

#include "DeviceManager.h"

#include <sys/sysmacros.h>

#include <filesystem>
#include <fstream>
#include <map>
#include <regex>

#include "CgroupV2Fs.h"
#include "crane/String.h"

namespace Craned::Common {

DeviceEnvInjectorEnum GetDeviceEnvInjectorFromStr(
    const std::optional<std::string>& str) {
  if (!str.has_value()) return DeviceEnvInjectorEnum::CommonDevice;

  static const std::unordered_map<std::string, DeviceEnvInjectorEnum>
      env_str_to_enum_map{
          {"common", DeviceEnvInjectorEnum::CommonDevice},
          {"nvidia", DeviceEnvInjectorEnum::Nvidia},
          {"hip", DeviceEnvInjectorEnum::Hip},
          {"ascend", DeviceEnvInjectorEnum::Ascend},
      };

  if (const auto it = env_str_to_enum_map.find(str.value());
      it != env_str_to_enum_map.end())
    return it->second;

  return DeviceEnvInjectorEnum::InvalidInjector;
}

BasicDevice::BasicDevice(const std::string& device_name,
                         const std::string& device_type,
                         const std::vector<std::string>& device_path,
                         DeviceEnvInjectorEnum env_injector,
                         std::optional<std::string> cdi_name,
                         std::optional<std::string> cni_pipeline)
    : name(device_name),
      type(device_type),
      env_injector(env_injector),
      cdi_name(std::move(cdi_name)),
      cni_pipeline(std::move(cni_pipeline)) {
  device_file_metas.reserve(device_path.size());
  for (const auto& dev_path : device_path) {
    device_file_metas.emplace_back(
        DeviceFileMeta{.path = dev_path, .major = 0, .minor = 0, .op_type = 0});
  }
}

bool BasicDevice::Init() {
  for (auto& device_file_meta : device_file_metas) {
    auto err = DeviceManager::GetDeviceFileMajorMinorOpType(&device_file_meta);
    if (err != CraneErrCode::SUCCESS) return false;
  }
  // Resolve a physical PCI function from the kernel's device topology.
  static const std::regex pci_pattern(
      "[0-9a-fA-F]{4}:[0-9a-fA-F]{2}:[0-9a-fA-F]{2}\\.[0-7]");
  for (const auto& file : device_file_metas) {
    std::error_code ec;
    const auto sys_path = std::filesystem::canonical(
        std::format("/sys/dev/{}/{}:{}", file.op_type == 'b' ? "block" : "char",
                    file.major, file.minor),
        ec);
    if (!ec) {
      for (const auto& part : sys_path) {
        if (std::regex_match(part.string(), pci_pattern))
          pci_addr = part.string();
      }
    }
    const auto filename = std::filesystem::path(file.path).filename().string();
    std::smatch match;
    static const std::regex nvidia_pattern("nvidia([0-9]+)");
    if (std::regex_match(filename, match, nvidia_pattern))
      visibility_id = match[1];
    if (env_injector == DeviceEnvInjectorEnum::Nvidia && visibility_id.empty())
      visibility_id = std::to_string(file.minor);
  }
  // NVIDIA exposes PCI identity here even on drivers without a sysfs PCI link.
  if (env_injector == DeviceEnvInjectorEnum::Nvidia && !visibility_id.empty()) {
    std::error_code ec;
    const std::filesystem::path proc_gpus("/proc/driver/nvidia/gpus");
    if (std::filesystem::is_directory(proc_gpus, ec)) {
      for (const auto& entry :
           std::filesystem::directory_iterator(proc_gpus, ec)) {
        std::ifstream info(entry.path() / "information");
        std::string line, minor, uuid;
        while (std::getline(info, line)) {
          const auto separator = line.find(':');
          if (separator == std::string::npos) continue;
          auto value = line.substr(separator + 1);
          value.erase(0, value.find_first_not_of(" \t"));
          if (line.starts_with("Device Minor:")) minor = value;
          if (line.starts_with("GPU UUID:")) uuid = value;
        }
        if (minor == visibility_id) {
          pci_addr = entry.path().filename().string();
          if (uuid.starts_with("GPU-")) visibility_id = uuid;
          break;
        }
      }
    }
  }
  if (cdi_name && env_injector == DeviceEnvInjectorEnum::Nvidia) {
    const auto separator = cdi_name->rfind('=');
    if (separator != std::string::npos &&
        cdi_name->substr(separator + 1).starts_with("GPU-"))
      visibility_id = cdi_name->substr(separator + 1);
  }
  return true;
}

BasicDevice::operator std::string() const {
  std::vector<std::string> device_files;
  device_files.reserve(device_file_metas.size());
  for (const auto& device_meta : device_file_metas) {
    device_files.push_back(device_meta.path);
  }
  return fmt::format("{}:{}:{}", name, type,
                     util::HostNameListToStr(device_files));
}

CraneErrCode DeviceManager::GetDeviceFileMajorMinorOpType(
    DeviceFileMeta* device_file_meta) {
  struct stat device_file_info{};
  if (stat(device_file_meta->path.c_str(), &device_file_info) == 0) {
    char op_type = 'a';
    if (S_ISBLK(device_file_info.st_mode)) {
      op_type = 'b';
    } else if (S_ISCHR(device_file_info.st_mode)) {
      op_type = 'c';
    }
    device_file_meta->major = major(device_file_info.st_rdev);
    device_file_meta->minor = minor(device_file_info.st_rdev);
    device_file_meta->op_type = op_type;
    return CraneErrCode::SUCCESS;
  } else {  // NOLINT(readability-else-after-return)
    CRANE_ERROR("Failed to stat device file {} err:{}", device_file_meta->path,
                std::strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
}

std::unique_ptr<BasicDevice> DeviceManager::ConstructDevice(
    const std::string& device_name, const std::string& device_type,
    const std::vector<std::string>& device_path,
    DeviceEnvInjectorEnum env_injector, std::optional<std::string> cdi_name,
    std::optional<std::string> cni_pipeline) {
  return std::make_unique<BasicDevice>(device_name, device_type, device_path,
                                       env_injector, std::move(cdi_name),
                                       std::move(cni_pipeline));
}

std::expected<std::string, std::string> DeviceManager::ExtractCdiDeviceName(
    const std::string& cdi_fqn) {
  auto eq_pos = cdi_fqn.rfind('=');
  if (eq_pos == std::string::npos || eq_pos + 1 >= cdi_fqn.size()) {
    return std::unexpected(fmt::format(
        "Malformed CDI FQN '{}': expected '<kind>=<device-name>'", cdi_fqn));
  }
  return cdi_fqn.substr(eq_pos + 1);
}

std::expected<std::unordered_map<std::string, std::string>, std::string>
DeviceManager::GetCniGresAnnotations(
    const crane::grpc::DedicatedResourceInNode& res_in_node) {
  std::unordered_map<std::string, std::string> annotations;
  std::unordered_map<std::string, int> pipeline_counters;

  for (const auto& [dev_name, type_slots_map] : res_in_node.name_type_map()) {
    for (const auto& [dev_type, slots] : type_slots_map.type_slots_map()) {
      for (const auto& slot_id : slots.slots()) {
        auto dev_it = g_this_node_device.find(slot_id);
        if (dev_it == g_this_node_device.end()) continue;
        const auto& dev = dev_it->second;
        if (!dev->cni_pipeline.has_value()) continue;

        auto device_name = ExtractCdiDeviceName(dev->cdi_name.value());
        if (!device_name.has_value()) {
          return std::unexpected(fmt::format("Device {} (slot: {}): {}",
                                             dev->name, slot_id,
                                             device_name.error()));
        }

        const auto& pipeline = dev->cni_pipeline.value();
        int idx = pipeline_counters[pipeline]++;
        std::string anno_key =
            fmt::format("meta-cni/gres/{}/{}", pipeline, idx);
        annotations[anno_key] = device_name.value();
      }
    }
  }

  return annotations;
}

std::unordered_map<std::string, std::string>
DeviceManager::GetDevEnvMapByResInNode(
    const crane::grpc::DedicatedResourceInNode& res_in_node) {
  Common::EnvMap env_map;

  std::unordered_set<std::string> all_res_slots;
  for (const auto& device_type_slots_map :
       res_in_node.name_type_map() | std::ranges::views::values) {
    for (const auto& slots :
         device_type_slots_map.type_slots_map() | std::ranges::views::values)
      all_res_slots.insert(slots.slots().begin(), slots.slots().end());
  }

  std::unordered_map<DeviceEnvInjectorEnum, int> injector_count_map;
  for (const auto& device : g_this_node_device | std::ranges::views::values) {
    if (!all_res_slots.contains(device->slot_id)) continue;
    if (device->env_injector == DeviceEnvInjectorEnum::CommonDevice) continue;
    injector_count_map[device->env_injector]++;
  }
  for (const auto [injector_enum, count] : injector_count_map) {
    if (count == 0) continue;
    for (const auto& env_key : DeviceEnvNameStr[injector_enum])
      env_map.emplace(env_key, util::GenerateCommaSeparatedString(count));
  }

  return env_map;
}

Common::EnvMap DeviceManager::GetDevEnvMapByResInNode(
    const crane::grpc::ResourceInNodeV3& res_in_node) {
  auto physical = res_in_node.gres();
  for (const auto& [slot, allocation] : res_in_node.shared_devices()) {
    if (allocation.shard_count() == 0) continue;
    auto* types = &(*physical.mutable_name_type_map())["gpu"];
    (*types->mutable_type_slots_map())[allocation.type()].add_slots(slot);
  }
  return GetDevEnvMapByResInNode(physical);
}

std::unordered_set<SlotId> DeviceManager::AllocatedSlots(
    const crane::grpc::ResourceInNodeV3& resource) {
  std::unordered_set<SlotId> slots;
  for (const auto& [name, types] : resource.gres().name_type_map())
    for (const auto& [type, allocation] : types.type_slots_map())
      slots.insert(allocation.slots().begin(), allocation.slots().end());
  for (const auto& [slot, allocation] : resource.shared_devices())
    if (allocation.shard_count() != 0) slots.insert(slot);
  return slots;
}

void DeviceManager::SetShardEnv(const crane::grpc::ResourceInNodeV3& resource,
                                bool slurm_compatible, Common::EnvMap* env) {
  env->erase("SLURM_SHARDS_ON_NODE");
  env->erase("SLURM_SHARD_MEM_PER_GPU");
  if (!slurm_compatible) return;
  uint64_t count = 0;
  std::map<std::string, uint64_t> memory;
  for (const auto& [slot, allocation] : resource.shared_devices()) {
    count += allocation.shard_count();
    if (allocation.shard_count() && !allocation.pci_addr().empty() &&
        allocation.quota_bytes())
      memory[allocation.pci_addr()] = allocation.quota_bytes() / (1024 * 1024);
  }
  if (!count) return;
  env->insert_or_assign("SLURM_SHARDS_ON_NODE", std::to_string(count));
  std::vector<std::string> fields;
  for (const auto& [pci, mib] : memory)
    fields.emplace_back(std::format("{}={}M", pci, mib));
  if (!fields.empty())
    env->insert_or_assign("SLURM_SHARD_MEM_PER_GPU",
                          absl::StrJoin(fields, ","));
}

std::expected<void, std::string> DeviceManager::DiscoverSharedDevices(
    SharedDeviceMap* devices, const std::filesystem::path& capacity_file) {
  const auto capacities = CgroupV2FsBackend::ReadDmemValues(capacity_file);
  std::set<std::string> physical_pci;
  std::set<std::string> regions;
  for (auto& [slot, shared] : *devices) {
    const auto it = g_this_node_device.find(slot);
    if (it == g_this_node_device.end() || it->second->name != "gpu")
      return std::unexpected("shard references a missing GPU: " + slot);
    const auto& dev = *it->second;
    shared.set_pci_addr(dev.pci_addr);
    if (shared.region() == "off" ||
        shared.discovery_state() == crane::grpc::SHARED_DEVICE_EXCLUDED) {
      shared.set_discovery_state(crane::grpc::SHARED_DEVICE_EXCLUDED);
      shared.set_reason("DmemRegion=off");
      continue;
    }
    if (shared.region().empty())
      return std::unexpected(
          "Explicit DmemRegion required; automatic discovery is unsupported");
    if (!capacities || !capacities->contains(shared.region()))
      return std::unexpected("Explicit DmemRegion does not exist: " +
                             shared.region());
    if (dev.pci_addr.empty()) {
      shared.set_discovery_state(crane::grpc::SHARED_DEVICE_NONE);
      shared.set_reason("Physical PCI identity unavailable");
      continue;
    }
    if (!physical_pci.insert(dev.pci_addr).second)
      return std::unexpected("GPU aliases provide duplicate shard capacity: " +
                             dev.pci_addr);
    if (!regions.insert(shared.region()).second)
      return std::unexpected(
          "Multiple shared GPUs bind the same dmem region: " + shared.region());
    shared.set_capacity_bytes(capacities->at(shared.region()));
    shared.set_quota_bytes(
        shared.shard_total() == 0
            ? 0
            : shared.shard_count() *
                  (shared.capacity_bytes() / shared.shard_total()));
    if (shared.shard_total() &&
        shared.capacity_bytes() / shared.shard_total() == 0) {
      shared.set_discovery_state(crane::grpc::SHARED_DEVICE_NONE);
      shared.set_reason("Capacity per shard is zero");
      continue;
    }
    shared.set_discovery_state(crane::grpc::SHARED_DEVICE_USABLE);
    shared.set_reason(
        shared.enforce_device_memory()
            ? ""
            : "Scheduling-only sharing; dmem enforcement disabled");
#ifndef CRANE_ENABLE_BPF
    if (shared.enforce_device_memory()) {
      shared.set_discovery_state(crane::grpc::SHARED_DEVICE_NONE);
      shared.set_reason("Device ACL unavailable: built without BPF");
    }
#endif
  }
  return {};
}

std::expected<void, std::string> DeviceManager::ValidateSharedAllocation(
    const crane::grpc::ResourceInNodeV3& resource) {
  for (const auto& [slot, allocation] : resource.shared_devices()) {
    auto found = g_this_node_shared_devices.find(slot);
    if (found == g_this_node_shared_devices.end())
      return std::unexpected("Unknown shared GPU slot: " + slot);
    const auto& inventory = found->second;
    if (allocation.slot_id() != slot || allocation.shard_count() == 0 ||
        allocation.shard_count() > inventory.shard_total() ||
        allocation.shard_total() != inventory.shard_total() ||
        allocation.type() != inventory.type() ||
        allocation.pci_addr() != inventory.pci_addr() ||
        allocation.config_generation() != inventory.config_generation() ||
        allocation.region() != inventory.region() ||
        allocation.capacity_bytes() != inventory.capacity_bytes() ||
        allocation.enforce_device_memory() != inventory.enforce_device_memory())
      return std::unexpected(
          "Shared allocation/configuration snapshot mismatch: " + slot);
    if (allocation.enforce_device_memory() &&
        (inventory.discovery_state() != crane::grpc::SHARED_DEVICE_USABLE ||
         inventory.capacity_bytes() / inventory.shard_total() == 0))
      return std::unexpected("Shared device enforcement unavailable: " +
                             inventory.reason());
    if (inventory.capacity_bytes() &&
        allocation.quota_bytes() !=
            allocation.shard_count() *
                (inventory.capacity_bytes() / inventory.shard_total()))
      return std::unexpected("Shared device byte quota mismatch: " + slot);
  }
  return {};
}

}  // namespace Craned::Common