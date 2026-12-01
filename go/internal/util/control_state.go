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

package util

import (
	"strings"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
)

const (
	ControlBitNone            uint32 = 0
	ControlBitDrain           uint32 = 1 << 0
	ControlBitPowerOff        uint32 = 1 << 1
	ControlBitPowerOffAsap    uint32 = 1 << 2
	ControlBitPowerOffForce   uint32 = 1 << 3
	ControlBitPowerOn         uint32 = 1 << 4
	ControlBitSleep           uint32 = 1 << 5
	ControlBitWake            uint32 = 1 << 6
	ControlBitUnregisterPower uint32 = 1 << 7

	ControlBitPowerOffAny = ControlBitPowerOff | ControlBitPowerOffAsap | ControlBitPowerOffForce
)

type controlBitEntry struct {
	bit  uint32
	flag protos.CranedControlFlag
	name string
}

var controlBitTable = []controlBitEntry{
	{ControlBitDrain, protos.CranedControlFlag_CRANE_CONTROL_DRAIN, "drain"},
	{ControlBitPowerOff, protos.CranedControlFlag_CRANE_CONTROL_POWEROFF, "poweroff"},
	{ControlBitPowerOffAsap, protos.CranedControlFlag_CRANE_CONTROL_POWEROFF_ASAP, "poweroff_asap"},
	{ControlBitPowerOffForce, protos.CranedControlFlag_CRANE_CONTROL_POWEROFF_FORCE, "poweroff_force"},
	{ControlBitPowerOn, protos.CranedControlFlag_CRANE_CONTROL_POWERON, "poweron"},
	{ControlBitSleep, protos.CranedControlFlag_CRANE_CONTROL_SLEEP, "sleep"},
	{ControlBitWake, protos.CranedControlFlag_CRANE_CONTROL_WAKE, "wake"},
	{ControlBitUnregisterPower, protos.CranedControlFlag_CRANE_CONTROL_UNREGISTER_POWER, "unregister_power"},
}

func ControlFlagsToMask(state *protos.CranedControlState) uint32 {
	if state == nil {
		return ControlBitNone
	}
	var mask uint32
	for _, flag := range state.Flags {
		for _, entry := range controlBitTable {
			if flag == entry.flag {
				mask |= entry.bit
				break
			}
		}
	}
	return mask
}

func MaskToControlFlags(mask uint32) *protos.CranedControlState {
	state := &protos.CranedControlState{}
	for _, entry := range controlBitTable {
		if mask&entry.bit != 0 {
			state.Flags = append(state.Flags, entry.flag)
		}
	}
	return state
}

func HasControlFlag(state *protos.CranedControlState, flag protos.CranedControlFlag) bool {
	if state == nil {
		return false
	}
	for _, f := range state.Flags {
		if f == flag {
			return true
		}
	}
	return false
}

func FormatControlMask(mask uint32) string {
	if mask == ControlBitNone {
		return ""
	}
	names := make([]string, 0, len(controlBitTable))
	for _, entry := range controlBitTable {
		if mask&entry.bit != 0 {
			names = append(names, entry.name)
		}
	}
	return strings.Join(names, ",")
}
