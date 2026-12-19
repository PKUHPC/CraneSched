// SPDX-License-Identifier: AGPL-3.0-or-later

#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>

namespace Craned::Common {

struct CpuCfsLimit {
  int64_t period_us;
  int64_t quota_us;
};

// Lengthen the period instead of rounding small allocations up to a larger
// fraction of a CPU. Powers of two preserve the 1/256-core granularity.
inline std::optional<CpuCfsLimit> ComputeCpuCfsLimit(double cores) {
  constexpr int64_t kMinQuotaUs = 1'000;
  constexpr int64_t kMaxPeriodUs = 1'000'000;
  if (!std::isfinite(cores) || cores <= 0) return std::nullopt;

  int64_t period = 1 << 16;
  while (true) {
    const double quota = std::round(cores * period);
    if (quota >= static_cast<double>(std::numeric_limits<int64_t>::max()))
      return std::nullopt;
    if (quota >= kMinQuotaUs)
      return CpuCfsLimit{period, static_cast<int64_t>(quota)};
    if (period == kMaxPeriodUs) return std::nullopt;
    period = std::min(period * 2, kMaxPeriodUs);
  }
}

}  // namespace Craned::Common
