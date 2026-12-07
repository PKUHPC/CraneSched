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

#include <gtest/gtest.h>

#include <map>
#include <string>

#include "crane/StateReason.h"

namespace {

TEST(StateReason, NormalizesWhitespaceControlCharsAndAnsi) {
  const std::string raw =
      "  \x1b[31mFailed\x1b[0m\tto\nopen\r\n  output   file  ";
  EXPECT_EQ(util::SanitizeStateReason(raw), "Failed to open output file");
}

TEST(StateReason, RedactsCredentialsTokensAndInternalPaths) {
  const std::string raw =
      "pull https://alice:placeholder-pw@registry.invalid/v2 failed: "
      "Authorization: Bearer placeholder.jwt.value password=placeholder-pass "
      "endpoint unix:///run/containerd/containerd.sock path "
      "/var/lib/crane/scripts/Crane-1.1.sh /var/crane/craned/state "
      "/mnt/crane/bindfs-1 /etc/subuid /sys/fs/cgroup/job_1";
  const std::string sanitized = util::SanitizeStateReason(raw, 512);

  EXPECT_EQ(sanitized.find("placeholder-pw"), std::string::npos);
  EXPECT_EQ(sanitized.find("placeholder.jwt"), std::string::npos);
  EXPECT_EQ(sanitized.find("placeholder-pass"), std::string::npos);
  EXPECT_EQ(sanitized.find("containerd.sock"), std::string::npos);
  EXPECT_EQ(sanitized.find("/var/lib/crane"), std::string::npos);
  EXPECT_EQ(sanitized.find("/var/crane"), std::string::npos);
  EXPECT_EQ(sanitized.find("/mnt/crane"), std::string::npos);
  EXPECT_EQ(sanitized.find("/etc/subuid"), std::string::npos);
  EXPECT_EQ(sanitized.find("/sys/fs/cgroup"), std::string::npos);
  EXPECT_NE(sanitized.find("https://***@registry.invalid/v2"),
            std::string::npos);
}

TEST(StateReason, FormatVisibleStateReasonClearsPendingAndCompleted) {
  EXPECT_TRUE(
      util::FormatVisibleStateReason(crane::grpc::Pending, "ignored-reason")
          .empty());
  EXPECT_TRUE(
      util::FormatVisibleStateReason(crane::grpc::Completed, "ignored-reason")
          .empty());
  EXPECT_EQ(util::FormatVisibleStateReason(
                crane::grpc::Failed,
                "Failed to open output file '/home/alice/out': No such file"),
            "Failed to open output file '/home/alice/out': No such file");
}

TEST(StateReason, PreservesUserPathsAndTruncatesUtf8Safely) {
  const std::string user_msg =
      "Failed to change working directory '/home/alice/missing': No such file "
      "or directory";
  EXPECT_EQ(util::SanitizeStateReason(user_msg), user_msg);

  const std::string utf8_msg =
      "Failed to open output file '/home/alice/数据目录/输出.log'";
  const std::string truncated = util::SanitizeStateReason(utf8_msg, 42);
  EXPECT_LE(truncated.size(), 42U);
  EXPECT_TRUE(truncated.ends_with("..."));
  // Verify the byte right before "..." is not a UTF-8 leading byte left
  // dangling without its continuation bytes.
  ASSERT_GT(truncated.size(), 3U);
  const unsigned char last_payload =
      static_cast<unsigned char>(truncated[truncated.size() - 4]);
  EXPECT_FALSE((last_payload & 0xC0) == 0xC0);
}

TEST(StateReason, RedactsVerbatimSecret) {
  EXPECT_EQ(
      util::RedactSecretInText("login failed with p@ss!123 here", "p@ss!123"),
      "login failed with [redacted] here");
  EXPECT_EQ(util::RedactSecretInText("plain message", ""), "plain message");
}

TEST(StateReason, FormatsCriLifecycleErrorsWithoutInternalDetails) {
  EXPECT_EQ(
      util::FormatCriLifecycleFailure(
          "start container",
          "Failed to start container: [gRPC:2] failed to create containerd "
          "task: failed to create shim task: OCI runtime create failed: "
          "runc create failed: unable to start container process: exec: "
          "\"missing-cmd\": executable file not found in $PATH: unknown"),
      "Failed to start container: container executable not found");

  const std::string unavailable = util::FormatCriLifecycleFailure(
      "create pod sandbox",
      "Failed to run pod sandbox: [gRPC:14] failed to connect to all "
      "addresses; unix:///run/containerd/containerd.sock");
  EXPECT_EQ(unavailable,
            "Failed to create pod sandbox: container runtime unavailable");
  EXPECT_EQ(unavailable.find("containerd.sock"), std::string::npos);

  EXPECT_EQ(
      util::FormatCriLifecycleFailure(
          "create container",
          "Failed to create container: [gRPC:4] context deadline exceeded"),
      "Failed to create container: request timed out");

  // Empty pod sandbox status classifies safely without echoing internal IDs.
  const std::string empty_status = util::FormatCriLifecycleFailure(
      "query pod sandbox status",
      "Empty status returned for pod sandbox 'sandbox-placeholder-id'");
  EXPECT_EQ(empty_status,
            "Failed to query pod sandbox status: pod sandbox unavailable");
  EXPECT_EQ(empty_status.find("sandbox-placeholder-id"), std::string::npos);

  // Unrecognized runtime errors map to a fixed generic category without raw
  // runtime text or internal paths.
  const std::string opaque = util::FormatCriLifecycleFailure(
      "start container",
      "opaque runtime detail at /mnt/crane/placeholder with id "
      "ctr-placeholder");
  EXPECT_EQ(opaque, "Failed to start container: container runtime error");
  EXPECT_EQ(opaque.find("ctr-placeholder"), std::string::npos);
  EXPECT_EQ(opaque.find("/mnt/crane"), std::string::npos);
}

TEST(StateReason, AggregatesSingleAndMultiNodeReasonsDeterministically) {
  EXPECT_EQ(
      util::AggregateNodeStateReasons(
          {{"crnd1", "Failed to open output file '/x/out': No such file"}},
          false),
      "Failed to open output file '/x/out': No such file");

  EXPECT_EQ(
      util::AggregateNodeStateReasons(
          {{"crnd2", "Failed to change working directory '/missing'"}}, true),
      "crnd2: Failed to change working directory '/missing'");

  EXPECT_EQ(
      util::AggregateNodeStateReasons(
          {{"crnd2", "Image not found"}, {"crnd1", "Image not found"}}, true),
      "crnd[1-2]: Image not found");

  EXPECT_EQ(util::AggregateNodeStateReasons(
                {{"crnd2", "Disk full"}, {"crnd1", "Image not found"}}, true),
            "crnd1: Image not found; crnd2: Disk full");

  EXPECT_EQ(
      util::AggregateNodeStateReasons({{"", "Controller prolog failed"}}, true),
      "Controller prolog failed");

  const std::string bounded = util::AggregateNodeStateReasons(
      {{"crnd1", "Reason one is quite descriptive"},
       {"crnd2", "Reason two is different"},
       {"crnd3", "Reason three is also different"}},
      true, 55);
  EXPECT_LE(bounded.size(), 55U);
  EXPECT_NE(bounded.find("crnd1: Reason one is quite descriptive"),
            std::string::npos);
  EXPECT_NE(bounded.find("+2 more"), std::string::npos);

  // Tight budget where the first group fits alone, but adding "; +2 more"
  // exceeds max_len: must truncate the head and preserve "+2 more" instead of
  // silently dropping remaining reasons.
  const std::string tight_budget = util::AggregateNodeStateReasons(
      {{"crnd1", "Reason one fits closely within forty chars"},
       {"crnd2", "Reason two is different"},
       {"crnd3", "Reason three is also different"}},
      true, 50);
  EXPECT_LE(tight_budget.size(), 50U);
  EXPECT_NE(tight_budget.find("...; +2 more"), std::string::npos)
      << tight_budget;

  // Overlong first group with additional distinct groups must still preserve
  // the "+N more" omission suffix and UTF-8 boundaries.
  const std::string overlong_first = util::AggregateNodeStateReasons(
      {{"crnd1",
        "Failed to change working directory '/home/alice/长目录路径名称/sub'"},
       {"crnd2", "Another failure on second node"}},
      true, 48);
  EXPECT_LE(overlong_first.size(), 48U);
  EXPECT_NE(overlong_first.find("...; +1 more"), std::string::npos)
      << overlong_first;

  // Single overlong group uses ellipsis without "+N more".
  const std::string single_overlong = util::AggregateNodeStateReasons(
      {{"crnd1", "A single long failure reason that exceeds the budget"}}, true,
      32);
  EXPECT_LE(single_overlong.size(), 32U);
  EXPECT_TRUE(single_overlong.ends_with("...")) << single_overlong;
  EXPECT_EQ(single_overlong.find("more"), std::string::npos);

  // Pre-sanitized fast path matches standard path across many nodes.
  std::map<std::string, std::string> many_nodes;
  for (int i = 1; i <= 256; ++i) {
    many_nodes[std::string("node") + std::to_string(i)] =
        (i % 2 == 0) ? "Image not found" : "Working directory missing";
  }
  const std::string std_agg =
      util::AggregateNodeStateReasons(many_nodes, true, 256, false);
  const std::string fast_agg =
      util::AggregateNodeStateReasons(many_nodes, true, 256, true);
  EXPECT_EQ(std_agg, fast_agg);
  EXPECT_LE(fast_agg.size(), 256U);
}

}  // namespace
