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

#include "crane/StateReason.h"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <grpcpp/support/status_code_enum.h>
#include <re2/re2.h>

#include <algorithm>
#include <unordered_map>
#include <utility>
#include <vector>

#include "crane/String.h"

namespace util {
namespace {

std::string TruncateUtf8(std::string_view text, size_t max_len) {
  if (max_len == 0) return {};
  if (text.size() <= max_len) return std::string(text);
  constexpr std::string_view kEllipsis = "...";
  if (max_len <= kEllipsis.size()) {
    return std::string(kEllipsis.substr(0, max_len));
  }
  size_t cut = max_len - kEllipsis.size();
  // Step back over UTF-8 continuation bytes (10xxxxxx) to avoid splitting a
  // multi-byte code point.
  while (cut > 0 && (static_cast<unsigned char>(text[cut]) & 0xC0) == 0x80) {
    --cut;
  }
  std::string out(text.substr(0, cut));
  while (!out.empty() && out.back() == ' ') out.pop_back();
  out.append(kEllipsis);
  return out;
}

std::string CollapseWhitespaceAndStripControl(std::string_view raw) {
  std::string out;
  out.reserve(raw.size());
  bool pending_space = false;
  for (size_t i = 0; i < raw.size();) {
    unsigned char ch = static_cast<unsigned char>(raw[i]);
    // Strip ANSI CSI escape sequences (e.g., "\x1b[31m").
    if (ch == 0x1B && i + 1 < raw.size() && raw[i + 1] == '[') {
      i += 2;
      while (i < raw.size()) {
        unsigned char c = static_cast<unsigned char>(raw[i++]);
        if (c >= 0x40 && c <= 0x7E) break;
      }
      pending_space = !out.empty();
      continue;
    }
    if (ch < 0x20 || ch == 0x7F || ch == ' ') {
      pending_space = !out.empty();
      ++i;
      continue;
    }
    if (pending_space) {
      out.push_back(' ');
      pending_space = false;
    }
    out.push_back(static_cast<char>(ch));
    ++i;
  }
  return out;
}

void RedactSensitivePatterns(std::string* text) {
  // 1. URLs with embedded userinfo: scheme://user:pass@host ->
  // scheme://***@host
  static constexpr re2::LazyRE2 kUrlCredentialsRe = {
      R"(([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@]+:[^/\s@]*@)"};
  RE2::GlobalReplace(text, *kUrlCredentialsRe, R"(\1***@)");

  // 2. Auth headers / Bearer / Basic tokens.
  static constexpr re2::LazyRE2 kAuthSchemeRe = {
      R"((?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+)"};
  RE2::GlobalReplace(text, *kAuthSchemeRe, R"(\1 [redacted])");

  static constexpr re2::LazyRE2 kAuthHeaderRe = {
      R"((?i)\b(authorization|proxy-authorization|x-api-key)\s*[:=]\s*[^\s,;\"']+)"};
  RE2::GlobalReplace(text, *kAuthHeaderRe, R"(\1=[redacted])");

  // 3. Key-value secret fields such as password=..., token=..., secret=...
  static constexpr re2::LazyRE2 kSecretKvRe = {
      R"((?i)\b(password|passwd|pwd|secret|token|access_token|refresh_token|identitytoken|registrytoken|auth)\s*[:=]\s*(\"[^\"]*\"|'[^']*'|[^\s,;]+))"};
  RE2::GlobalReplace(text, *kSecretKvRe, R"(\1=[redacted])");

  // 4. Local Unix socket URIs (CRI / craned endpoints).
  static constexpr re2::LazyRE2 kUnixUriRe = {R"(unix://[^\s,;\"')]+)"};
  RE2::GlobalReplace(text, *kUnixUriRe, "[internal-endpoint]");

  // 5. Internal host / runtime / control-plane paths (including default
  // CraneBaseDir /var/crane and BindFS MountBaseDir /mnt/crane).
  static constexpr re2::LazyRE2 kInternalPathRe = {
      R"((/(?:var/)?run/(?:containerd|crio|crane)(?:/[^\s,;\"')]+)?|/var/(?:lib/(?:containerd|containers|crane)|crane)(?:/[^\s,;\"')]+)?|/mnt/crane(?:/[^\s,;\"')]+)?|/etc/(?:crane(?:/[^\s,;\"']+)?|subuid|subgid)|/sys/fs/cgroup(?:/[^\s,;\"')]+)?|/proc/[^\s,;\"')]+))"};
  RE2::GlobalReplace(text, *kInternalPathRe, "[internal-path]");
}

}  // namespace

std::string RedactSecretInText(std::string_view text, std::string_view secret) {
  if (secret.empty() || text.empty()) return std::string(text);
  return absl::StrReplaceAll(text, {{secret, "[redacted]"}});
}

std::string SanitizeStateReason(std::string_view raw, size_t max_len) {
  if (raw.empty() || max_len == 0) return {};
  std::string cleaned = CollapseWhitespaceAndStripControl(raw);
  if (cleaned.empty()) return {};
  RedactSensitivePatterns(&cleaned);
  cleaned = CollapseWhitespaceAndStripControl(cleaned);
  return TruncateUtf8(cleaned, max_len);
}

std::string FormatVisibleStateReason(crane::grpc::JobStatus status,
                                     std::string_view raw, size_t max_len) {
  if (status == crane::grpc::JobStatus::Pending ||
      status == crane::grpc::JobStatus::Completed) {
    return {};
  }
  return SanitizeStateReason(raw, max_len);
}

std::string FormatCriLifecycleFailure(std::string_view action,
                                      std::string_view raw_error,
                                      size_t max_len) {
  return FormatCriLifecycleFailure(action, -1, raw_error, max_len);
}

std::string FormatCriLifecycleFailure(std::string_view action,
                                      int grpc_status_code,
                                      std::string_view raw_error,
                                      size_t max_len) {
  const std::string prefix = absl::StrCat("Failed to ", action);
  const std::string lower =
      absl::AsciiStrToLower(CollapseWhitespaceAndStripControl(raw_error));

  auto finish = [&](std::string_view category) {
    return SanitizeStateReason(absl::StrCat(prefix, ": ", category), max_len);
  };

  // Strict allowlist of user-safe CRI/OCI lifecycle failure categories.
  // Never echo raw runtime error strings, container/sandbox IDs, or host paths.
  if (grpc_status_code ==
          static_cast<int>(grpc::StatusCode::DEADLINE_EXCEEDED) ||
      absl::StrContains(lower, "deadline exceeded") ||
      absl::StrContains(lower, "timed out") ||
      absl::StrContains(lower, "i/o timeout")) {
    return finish("request timed out");
  }
  if (grpc_status_code == static_cast<int>(grpc::StatusCode::UNAVAILABLE) ||
      absl::StrContains(lower, "unix://") ||
      absl::StrContains(lower, "containerd.sock") ||
      absl::StrContains(lower, "crio.sock") ||
      absl::StrContains(lower, "failed to connect to all addresses") ||
      absl::StrContains(lower, "connection refused") ||
      absl::StrContains(lower, "transport is closing")) {
    return finish("container runtime unavailable");
  }
  if (absl::StrContains(lower, "executable file not found") ||
      (absl::StrContains(lower, "exec:") &&
       (absl::StrContains(lower, "no such file or directory") ||
        absl::StrContains(lower, "not found")))) {
    return finish("container executable not found");
  }
  if (absl::StrContains(lower, "exec:") &&
      absl::StrContains(lower, "permission denied")) {
    return finish("permission denied executing container command");
  }
  if (absl::StrContains(lower, "chdir") &&
      (absl::StrContains(lower, "no such file or directory") ||
       absl::StrContains(lower, "not a directory") ||
       absl::StrContains(lower, "permission denied"))) {
    return finish("invalid container working directory");
  }
  if (absl::StrContains(lower, "image not found") ||
      absl::StrContains(lower, "no such image") ||
      absl::StrContains(lower, "failed to resolve image")) {
    return finish("container image not found");
  }
  if (absl::StrContains(lower, "empty status") ||
      absl::StrContains(lower, "no pod sandbox found") ||
      absl::StrContains(lower, "multiple pod sandboxes") ||
      (absl::StrContains(lower, "sandbox") &&
       (absl::StrContains(lower, "not found") ||
        absl::StrContains(lower, "not ready") ||
        absl::StrContains(lower, "does not exist")))) {
    return finish("pod sandbox unavailable");
  }
  if (absl::StrContains(lower, "no space left")) {
    return finish("insufficient disk space on execution node");
  }
  if (grpc_status_code ==
      static_cast<int>(grpc::StatusCode::RESOURCE_EXHAUSTED)) {
    return finish("resource limit exceeded on execution node");
  }
  if (absl::StrContains(lower, "mount") &&
      (absl::StrContains(lower, "no such file") ||
       absl::StrContains(lower, "not found") ||
       absl::StrContains(lower, "permission denied") ||
       absl::StrContains(lower, "not a directory") ||
       absl::StrContains(lower, "read-only file system"))) {
    return finish("container mount setup failed");
  }
  if (absl::StrContains(lower, "unable to find user") ||
      absl::StrContains(lower, "no matching entries in passwd") ||
      absl::StrContains(lower, "no matching entries in group")) {
    return finish("invalid container user or group");
  }
  if (grpc_status_code ==
          static_cast<int>(grpc::StatusCode::PERMISSION_DENIED) ||
      grpc_status_code == static_cast<int>(grpc::StatusCode::UNAUTHENTICATED)) {
    return finish("permission denied by container runtime");
  }
  if (grpc_status_code ==
      static_cast<int>(grpc::StatusCode::INVALID_ARGUMENT)) {
    return finish("invalid container configuration");
  }
  return finish("container runtime error");
}

std::string AggregateNodeStateReasons(
    const std::map<std::string, std::string>& node_reasons,
    bool multi_node_step, size_t max_len, bool inputs_already_sanitized) {
  if (node_reasons.empty() || max_len == 0) return {};

  // Group nodes that reported the exact same sanitized reason while preserving
  // deterministic ordering by each group's lexicographically first node name.
  struct ReasonGroup {
    std::vector<std::string> nodes;
    std::string reason;
    bool has_controller_reason = false;
  };
  std::vector<ReasonGroup> groups;
  std::unordered_map<std::string, size_t> reason_to_group;
  std::unordered_map<std::string_view, std::string> sanitize_cache;

  for (const auto& [node, raw_reason] : node_reasons) {
    std::string clean;
    if (inputs_already_sanitized) {
      clean = raw_reason.size() > max_len ? TruncateUtf8(raw_reason, max_len)
                                          : raw_reason;
    } else {
      auto [cache_it, inserted] = sanitize_cache.emplace(raw_reason, "");
      if (inserted) {
        cache_it->second = SanitizeStateReason(raw_reason, max_len);
      }
      clean = cache_it->second;
    }
    if (clean.empty()) continue;
    auto [it, inserted] = reason_to_group.emplace(clean, groups.size());
    if (inserted) {
      groups.push_back(ReasonGroup{.nodes = {}, .reason = std::move(clean)});
    }
    auto& group = groups[it->second];
    if (node.empty()) {
      group.has_controller_reason = true;
    } else {
      group.nodes.push_back(node);
    }
  }

  if (groups.empty()) return {};

  std::vector<std::string> parts;
  parts.reserve(groups.size());
  for (const auto& group : groups) {
    if (group.nodes.empty() ||
        (!multi_node_step && groups.size() == 1 && group.nodes.size() == 1 &&
         !group.has_controller_reason)) {
      parts.push_back(group.reason);
      continue;
    }
    std::string node_prefix = HostNameListToStr(group.nodes);
    parts.push_back(absl::StrCat(node_prefix, ": ", group.reason));
  }

  size_t full_len = 0;
  for (size_t i = 0; i < parts.size(); ++i) {
    if (i > 0) full_len += 2;
    full_len += parts[i].size();
    if (full_len > max_len) break;
  }
  if (full_len <= max_len) {
    std::string joined;
    joined.reserve(full_len);
    for (size_t i = 0; i < parts.size(); ++i) {
      if (i > 0) joined.append("; ");
      joined.append(parts[i]);
    }
    return joined;
  }

  if (parts.size() == 1) {
    return TruncateUtf8(parts[0], max_len);
  }

  size_t best_count = 0;
  size_t running_len = 0;
  for (size_t i = 0; i + 1 < parts.size(); ++i) {
    if (i > 0) running_len += 2;
    running_len += parts[i].size();
    const size_t remaining = parts.size() - (i + 1);
    const std::string suffix = absl::StrCat("; +", remaining, " more");
    if (running_len + suffix.size() <= max_len) {
      best_count = i + 1;
    } else {
      break;
    }
  }

  if (best_count > 0) {
    const size_t remaining = parts.size() - best_count;
    const std::string suffix = absl::StrCat("; +", remaining, " more");
    std::string out;
    out.reserve(max_len);
    for (size_t i = 0; i < best_count; ++i) {
      if (i > 0) out.append("; ");
      out.append(parts[i]);
    }
    out.append(suffix);
    return out;
  }

  // Reserve room for the omission suffix when even the first group cannot fit
  // alongside "; +N more", so remaining groups are never silently omitted.
  const size_t remaining = parts.size() - 1;
  const std::string suffix = absl::StrCat("; +", remaining, " more");
  constexpr size_t kMinTruncatedHeadLen = 4;
  if (max_len >= suffix.size() + kMinTruncatedHeadLen) {
    return absl::StrCat(TruncateUtf8(parts[0], max_len - suffix.size()),
                        suffix);
  }
  const std::string compact_suffix = absl::StrCat("+", remaining, " more");
  if (compact_suffix.size() <= max_len) {
    return compact_suffix;
  }
  return TruncateUtf8(absl::StrCat(parts[0], suffix), max_len);
}

}  // namespace util
