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

#include "PowerSaving.h"

#include <algorithm>

namespace Ctld::power {

State Advance(State state, const Policy& policy, Observation node, int64_t now,
              bool suspend_permitted, bool resume_permitted) {
  auto dispatch = [&](Action action, Phase phase, int64_t timeout) {
    ++state.sequence;
    state.action = action;
    state.phase = phase;
    state.dispatched_at = now;
    state.deadline = timeout ? now + timeout : 0;
  };

  switch (state.phase) {
  case Phase::Ready:
    if (node.manual_power_off && !node.has_jobs && suspend_permitted) {
      state.failure_kind = FailureKind::None;
      dispatch(Action::Suspend, Phase::Suspending, policy.suspend_timeout);
    } else if (node.can_suspend && !node.has_demand && suspend_permitted &&
               policy.suspend_time >= 0 &&
               now - node.idle_since >= policy.suspend_time) {
      state.failure_kind = FailureKind::None;
      dispatch(Action::Suspend, Phase::Suspending, policy.suspend_timeout);
    }
    break;
  case Phase::Suspending:
    if (now >= state.deadline) {
      state.deadline = 0;
      if (node.alive) {
        state.phase = Phase::Failed;
        state.failure_kind = FailureKind::SuspendStillAlive;
      } else {
        state.phase = Phase::Off;
        state.failure_kind = FailureKind::None;
      }
    }
    break;
  case Phase::Off:
  case Phase::ResumeRequested: {
    const bool want_resume = node.has_demand || node.manual_power_on;
    state.phase = want_resume ? Phase::ResumeRequested : Phase::Off;
    if (want_resume && resume_permitted) {
      state.failure_kind = FailureKind::None;
      dispatch(Action::Resume, Phase::Resuming, policy.resume_timeout);
    }
    break;
  }
  case Phase::Resuming:
    if (now >= state.deadline) {
      state.failure_kind = FailureKind::ResumeTimeout;
      dispatch(Action::ResumeFailed, Phase::Failed, 0);
    }
    break;
  case Phase::Failed:
    break;
  }
  return state;
}

bool AcceptRegistration(State& state, int64_t boot_time, int64_t now) {
  if (state.phase == Phase::Resuming && now < state.deadline &&
      boot_time > state.boot_time) {
    state.phase = Phase::Ready;
    state.deadline = 0;
    state.failure_kind = FailureKind::None;
  }
  if (state.phase != Phase::Ready) return false;
  state.boot_time = std::max(state.boot_time, boot_time);
  return true;
}

bool FailResumeEarly(State& state, int64_t now) {
  if (state.phase != Phase::Resuming) return false;
  ++state.sequence;
  state.action = Action::ResumeFailed;
  state.phase = Phase::Failed;
  state.dispatched_at = now;
  state.deadline = 0;
  state.failure_kind = FailureKind::ResumeProgramFailed;
  return true;
}

}  // namespace Ctld::power
