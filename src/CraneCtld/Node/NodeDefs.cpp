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

#include "Node/NodeDefs.h"

#include <array>
#include <utility>

namespace Ctld {

namespace {

constexpr std::array<std::pair<ControlBit, crane::grpc::CranedControlFlag>, 8>
    kControlBitProtoTable{{
        {kControlDrain, crane::grpc::CRANE_CONTROL_DRAIN},
        {kControlPowerOff, crane::grpc::CRANE_CONTROL_POWEROFF},
        {kControlPowerOffAsap, crane::grpc::CRANE_CONTROL_POWEROFF_ASAP},
        {kControlPowerOffForce, crane::grpc::CRANE_CONTROL_POWEROFF_FORCE},
        {kControlPowerOn, crane::grpc::CRANE_CONTROL_POWERON},
        {kControlSleep, crane::grpc::CRANE_CONTROL_SLEEP},
        {kControlWake, crane::grpc::CRANE_CONTROL_WAKE},
        {kControlUnregisterPower, crane::grpc::CRANE_CONTROL_UNREGISTER_POWER},
    }};

}  // namespace

crane::grpc::CranedControlState ControlMaskToProto(ControlMask mask) {
  crane::grpc::CranedControlState state;
  for (const auto& [bit, flag] : kControlBitProtoTable) {
    if (HasControlBit(mask, bit)) state.add_flags(flag);
  }
  return state;
}

ControlMask ControlMaskFromProto(const crane::grpc::CranedControlState& state) {
  ControlMask mask = kControlNone;
  for (int raw : state.flags()) {
    const auto flag = static_cast<crane::grpc::CranedControlFlag>(raw);
    for (const auto& [bit, known] : kControlBitProtoTable) {
      if (flag == known) {
        SetControlBits(mask, bit);
        break;
      }
    }
  }
  return mask;
}

std::string FormatControlMask(ControlMask mask) {
  if (mask == kControlNone) return "none";
  std::string out;
  for (const auto& [bit, flag] : kControlBitProtoTable) {
    if (!HasControlBit(mask, bit)) continue;
    if (!out.empty()) out.push_back(',');
    out += crane::grpc::CranedControlFlag_Name(flag);
  }
  return out;
}

CranedRemoteMeta::CranedRemoteMeta(
    const crane::grpc::CranedRemoteMeta& grpc_meta)
    : dres_in_node(grpc_meta.dres_in_node()) {
  this->craned_version = grpc_meta.craned_version();
  this->sys_rel_info.name = grpc_meta.sys_rel_info().name();
  this->sys_rel_info.release = grpc_meta.sys_rel_info().release();
  this->sys_rel_info.version = grpc_meta.sys_rel_info().version();
  this->craned_start_time =
      absl::FromUnixSeconds(grpc_meta.craned_start_time().seconds());
  this->system_boot_time =
      absl::FromUnixSeconds(grpc_meta.system_boot_time().seconds());
  if (grpc_meta.has_cpu_load()) this->cpu_load = grpc_meta.cpu_load();
  if (grpc_meta.has_free_memory_mb())
    this->free_memory_mb = grpc_meta.free_memory_mb();

  this->network_interfaces.clear();
  for (const auto& interface : grpc_meta.network_interfaces()) {
    this->network_interfaces.emplace_back(interface);
  }
}

}  // namespace Ctld
