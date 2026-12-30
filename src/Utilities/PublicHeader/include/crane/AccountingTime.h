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

#include <absl/time/time.h>

#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace util::accounting {

constexpr int64_t kNodeClockSkewWarnThresholdSec = 5;
constexpr int64_t kNodeClockSkewLogIntervalSec = 300;
constexpr int64_t kNodeClockSkewStaleRetentionSec = 3600;
constexpr int64_t kNodeClockSkewCleanupIntervalSec = 600;

enum class ClockSkewEvent : uint8_t {
  kNone = 0,
  kWarn,
  kResolved,
};

struct ClockSkewObservation {
  ClockSkewEvent event{ClockSkewEvent::kNone};
  int64_t skew_sec{0};
};

// Tracks per-node wall-clock offset against CraneCtld and rate-limits repeated
// warnings during periodic heartbeats.
class NodeClockSkewTracker {
 public:
  explicit NodeClockSkewTracker(
      int64_t warn_threshold_sec = kNodeClockSkewWarnThresholdSec,
      std::chrono::seconds warn_interval =
          std::chrono::seconds(kNodeClockSkewLogIntervalSec));

  ClockSkewObservation Observe(
      const std::string& node_id, int64_t node_unix_sec, int64_t ctld_unix_sec,
      bool always_warn_if_skewed,
      std::chrono::steady_clock::time_point steady_now =
          std::chrono::steady_clock::now());

  bool IsSkewed(const std::string& node_id) const;

  int64_t WarnThresholdSec() const { return warn_threshold_sec_; }

 private:
  struct NodeState {
    bool skewed{false};
    bool has_warned{false};
    std::chrono::steady_clock::time_point last_warn{};
    std::chrono::steady_clock::time_point last_seen{};
  };

  int64_t warn_threshold_sec_;
  std::chrono::seconds warn_interval_;
  mutable std::mutex mu_;
  std::unordered_map<std::string, NodeState> states_;
  bool has_cleanup_schedule_{false};
  std::chrono::steady_clock::time_point next_cleanup_at_{};
};

[[nodiscard]] absl::Time Normalize(absl::Time value);
[[nodiscard]] absl::Time ClampEnd(absl::Time start, absl::Time end);
[[nodiscard]] std::optional<int64_t> ElapsedSeconds(absl::Time start,
                                                    absl::Time end);

}  // namespace util::accounting
