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
    if (node.can_suspend && !node.has_demand && suspend_permitted &&
        policy.suspend_time >= 0 &&
        now - node.idle_since >= policy.suspend_time)
      dispatch(Action::Suspend, Phase::Suspending, policy.suspend_timeout);
    break;
  case Phase::Suspending:
    if (now >= state.deadline) {
      state.phase = Phase::Off;
      state.deadline = 0;
    }
    break;
  case Phase::Off:
  case Phase::ResumeRequested:
    state.phase = node.has_demand ? Phase::ResumeRequested : Phase::Off;
    if (node.has_demand && resume_permitted)
      dispatch(Action::Resume, Phase::Resuming, policy.resume_timeout);
    break;
  case Phase::Resuming:
    if (now >= state.deadline) dispatch(Action::ResumeFailed, Phase::Failed, 0);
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
  }
  if (state.phase != Phase::Ready) return false;
  state.boot_time = std::max(state.boot_time, boot_time);
  return true;
}

}  // namespace Ctld::power
