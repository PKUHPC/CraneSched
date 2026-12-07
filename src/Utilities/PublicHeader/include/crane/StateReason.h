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

#pragma once

#include <cstddef>
#include <map>
#include <string>
#include <string_view>

#include "protos/PublicDefs.pb.h"

namespace util {

inline constexpr size_t kMaxStateReasonLength = 256;

// Replaces verbatim secret occurrences (such as registry passwords) before
// general sanitization.
std::string RedactSecretInText(std::string_view text, std::string_view secret);

// Normalizes a user-facing job/step state reason into a bounded single-line
// string while redacting credentials, runtime socket endpoints, and internal
// host paths.
std::string SanitizeStateReason(std::string_view raw,
                                size_t max_len = kMaxStateReasonLength);

// Returns an empty reason for Pending or Completed states, and otherwise
// returns the sanitized state reason. Shared across archival and query paths.
std::string FormatVisibleStateReason(crane::grpc::JobStatus status,
                                     std::string_view raw,
                                     size_t max_len = kMaxStateReasonLength);

// Classifies verbose CRI/runtime lifecycle errors into an allowlisted,
// user-facing diagnostic without exposing raw OCI/CRI errors or internal IDs.
std::string FormatCriLifecycleFailure(std::string_view action,
                                      std::string_view raw_error,
                                      size_t max_len = kMaxStateReasonLength);

std::string FormatCriLifecycleFailure(std::string_view action,
                                      int grpc_status_code,
                                      std::string_view raw_error,
                                      size_t max_len = kMaxStateReasonLength);

// Deterministically aggregates per-node failure reasons for single-node or
// multi-node steps. An empty node key represents a controller-scoped reason.
// Set inputs_already_sanitized=true when values were already sanitized via
// SanitizeStateReason().
std::string AggregateNodeStateReasons(
    const std::map<std::string, std::string>& node_reasons,
    bool multi_node_step, size_t max_len = kMaxStateReasonLength,
    bool inputs_already_sanitized = false);

}  // namespace util
