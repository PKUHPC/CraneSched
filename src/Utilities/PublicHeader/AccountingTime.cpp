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

#include "crane/AccountingTime.h"

#include <google/protobuf/util/time_util.h>

#include <limits>

namespace util::accounting {
namespace {

const absl::Time kMaxTimestamp = absl::FromUnixSeconds(
    google::protobuf::util::TimeUtil::kTimestampMaxSeconds);

bool IsSet(absl::Time value) {
  return value > absl::UnixEpoch() && value < kMaxTimestamp;
}

}  // namespace

absl::Time Normalize(absl::Time value) {
  if (value <= absl::UnixEpoch()) return absl::UnixEpoch();
  if (value >= kMaxTimestamp) return kMaxTimestamp;
  return absl::FromUnixSeconds(absl::ToUnixSeconds(value));
}

absl::Time ClampEnd(absl::Time start, absl::Time end) {
  start = Normalize(start);
  end = Normalize(end);
  return IsSet(start) && IsSet(end) && end < start ? start : end;
}

std::optional<int64_t> ElapsedSeconds(absl::Time start, absl::Time end) {
  start = Normalize(start);
  end = Normalize(end);
  if (!IsSet(start) || !IsSet(end) || end < start) return std::nullopt;
  return absl::ToInt64Seconds(end - start);
}

NodeClockSkewTracker::NodeClockSkewTracker(int64_t warn_threshold_sec,
                                           std::chrono::seconds warn_interval)
    : warn_threshold_sec_(warn_threshold_sec), warn_interval_(warn_interval) {}

ClockSkewObservation NodeClockSkewTracker::Observe(
    const std::string& node_id, int64_t node_unix_sec, int64_t ctld_unix_sec,
    bool always_warn_if_skewed,
    std::chrono::steady_clock::time_point steady_now) {
  const __int128 diff = static_cast<__int128>(node_unix_sec) -
                        static_cast<__int128>(ctld_unix_sec);
  const int64_t skew_sec = diff > std::numeric_limits<int64_t>::max()
                               ? std::numeric_limits<int64_t>::max()
                               : (diff < std::numeric_limits<int64_t>::min()
                                      ? std::numeric_limits<int64_t>::min()
                                      : static_cast<int64_t>(diff));
  const bool is_skewed =
      skew_sec >= warn_threshold_sec_ || skew_sec <= -warn_threshold_sec_;
  // Apply 1s hysteresis below the warn threshold (when threshold >= 2s) so
  // whole-second truncation jitter around the boundary does not flap warn and
  // resolved logs on every heartbeat.
  const int64_t resolve_threshold_sec =
      warn_threshold_sec_ >= 2 ? warn_threshold_sec_ - 2 : 0;
  const bool is_resolved =
      skew_sec <= resolve_threshold_sec && skew_sec >= -resolve_threshold_sec;

  std::lock_guard lock(mu_);
  // Prune stale entries for retired/deleted nodes at a bounded cadence so
  // large clusters with widespread clock skew do not scan the entire table on
  // every heartbeat.
  constexpr auto kStaleRetention =
      std::chrono::seconds(kNodeClockSkewStaleRetentionSec);
  constexpr auto kCleanupInterval =
      std::chrono::seconds(kNodeClockSkewCleanupIntervalSec);
  if (states_.size() >= 64) {
    if (!has_cleanup_schedule_) {
      has_cleanup_schedule_ = true;
      next_cleanup_at_ = steady_now + kCleanupInterval;
    } else if (steady_now >= next_cleanup_at_) {
      for (auto it = states_.begin(); it != states_.end();) {
        if (it->first != node_id && steady_now >= it->second.last_seen &&
            (steady_now - it->second.last_seen) >= kStaleRetention) {
          it = states_.erase(it);
        } else {
          ++it;
        }
      }
      if (states_.size() < 64) {
        has_cleanup_schedule_ = false;
      } else {
        next_cleanup_at_ = steady_now + kCleanupInterval;
      }
    }
  } else {
    has_cleanup_schedule_ = false;
  }

  if (is_skewed) {
    auto& state = states_[node_id];
    state.last_seen = steady_now;
    const bool interval_elapsed =
        !state.has_warned || (steady_now - state.last_warn) >= warn_interval_;
    const bool should_warn = always_warn_if_skewed || interval_elapsed;
    state.skewed = true;
    if (should_warn) {
      state.has_warned = true;
      state.last_warn = steady_now;
      return {.event = ClockSkewEvent::kWarn, .skew_sec = skew_sec};
    }
    return {.event = ClockSkewEvent::kNone, .skew_sec = skew_sec};
  }

  auto it = states_.find(node_id);
  if (it == states_.end()) {
    return {.event = ClockSkewEvent::kNone, .skew_sec = skew_sec};
  }

  auto& state = it->second;
  state.last_seen = steady_now;
  if (state.skewed && is_resolved) {
    state.skewed = false;
    return {.event = ClockSkewEvent::kResolved, .skew_sec = skew_sec};
  }
  if (!state.skewed &&
      (!state.has_warned || (steady_now - state.last_warn) >= warn_interval_)) {
    states_.erase(it);
  }
  return {.event = ClockSkewEvent::kNone, .skew_sec = skew_sec};
}

bool NodeClockSkewTracker::IsSkewed(const std::string& node_id) const {
  std::lock_guard lock(mu_);
  const auto it = states_.find(node_id);
  return it != states_.end() && it->second.skewed;
}

}  // namespace util::accounting
