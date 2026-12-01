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
	"slices"
	"testing"

	"github.com/PKUHPC/CraneSched/go/generated/protos"
)

func TestControlStateMaskRoundTrip(t *testing.T) {
	if got := ControlFlagsToMask(nil); got != ControlBitNone {
		t.Fatalf("nil control state mask = %d, want 0", got)
	}

	input := &protos.CranedControlState{
		Flags: []protos.CranedControlFlag{
			protos.CranedControlFlag_CRANE_CONTROL_POWEROFF_ASAP,
			protos.CranedControlFlag_CRANE_CONTROL_UNSPECIFIED,
			protos.CranedControlFlag_CRANE_CONTROL_DRAIN,
			protos.CranedControlFlag_CRANE_CONTROL_DRAIN,
		},
	}
	mask := ControlFlagsToMask(input)
	wantMask := ControlBitDrain | ControlBitPowerOffAsap
	if mask != wantMask {
		t.Fatalf("mask = %#x, want %#x", mask, wantMask)
	}
	if got := FormatControlMask(mask); got != "drain,poweroff_asap" {
		t.Fatalf("FormatControlMask = %q, want %q", got, "drain,poweroff_asap")
	}

	roundTrip := MaskToControlFlags(mask)
	wantFlags := []protos.CranedControlFlag{
		protos.CranedControlFlag_CRANE_CONTROL_DRAIN,
		protos.CranedControlFlag_CRANE_CONTROL_POWEROFF_ASAP,
	}
	if !slices.Equal(roundTrip.Flags, wantFlags) {
		t.Fatalf("roundTrip flags = %v, want %v", roundTrip.Flags, wantFlags)
	}
}

func TestFormatSlurmNodeStateWithControlFlags(t *testing.T) {
	state := MaskToControlFlags(ControlBitDrain | ControlBitPowerOffAsap)
	got := FormatSlurmNodeState(
		protos.CranedResourceState_CRANE_ALLOC,
		state,
		protos.CranedPowerState_CRANE_POWER_IDLE,
	)
	if got != "alloc+drain+power_down" {
		t.Fatalf("FormatSlurmNodeState = %q, want %q", got, "alloc+drain+power_down")
	}
}
