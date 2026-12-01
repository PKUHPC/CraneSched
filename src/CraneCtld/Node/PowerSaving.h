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

#include <cstdint>
#include <optional>

namespace Ctld::power {

enum class Phase { Ready, Suspending, Off, ResumeRequested, Resuming, Failed };
enum class Action { Suspend, Resume, ResumeFailed };
enum class BootVerification { SystemBootTime, CranedStartTime };
enum class FailureKind {
  None = 0,
  ResumeTimeout = 1,
  ResumeProgramFailed = 2,
  SuspendStillAlive = 3,
};

struct Policy {
  int64_t suspend_time{-1};
  int64_t suspend_timeout{30};
  int64_t resume_timeout{60};
  unsigned suspend_rate{60};
  unsigned resume_rate{300};
  int64_t check_interval{10};
  int64_t program_timeout{60};
  bool batch_dispatch{true};
  bool fail_fast_on_program_error{false};
  BootVerification boot_verification{BootVerification::SystemBootTime};
};

struct State {
  Phase phase{Phase::Ready};
  int64_t boot_time{};
  int64_t deadline{};
  uint64_t sequence{};
  int64_t dispatched_at{};
  std::optional<Action> action;
  uint32_t control_flags{0};
  FailureKind failure_kind{FailureKind::None};

  bool operator==(const State&) const = default;
};

struct Observation {
  bool can_suspend{};
  bool has_demand{};
  int64_t idle_since{};
  bool alive{};
  bool has_jobs{};
  bool manual_power_off{};
  bool manual_power_on{};
};

State Advance(State state, const Policy& policy, Observation node, int64_t now,
              bool suspend_permitted, bool resume_permitted);
bool AcceptRegistration(State& state, int64_t boot_time, int64_t now);
bool FailResumeEarly(State& state, int64_t now);

}  // namespace Ctld::power
