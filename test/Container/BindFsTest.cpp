// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>
#include <sys/stat.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "crane/BindFs.h"
#include "crane/String.h"

namespace bindfs {
namespace {

std::string LegacyV1MountHash(const std::string& user, uint32_t uid_offset,
                              const std::string& group, uint32_t gid_offset,
                              const std::string& source) {
  std::string p = std::format("u{}-{}\x1fg{}-{}\x1fs{}", user, uid_offset,
                              group, gid_offset, source);
  uint32_t a = util::Adler32Of(p);
  uint32_t c = util::Crc32Of(p);
  uint64_t h = (static_cast<uint64_t>(a) << 32) | static_cast<uint64_t>(c);
  return std::format("{:016x}", h);
}

class ScopedTempDir {
 public:
  ScopedTempDir() {
    std::string tmpl =
        (std::filesystem::temp_directory_path() / "crane-bindfs-test-XXXXXX")
            .string();
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    char* created = mkdtemp(buf.data());
    if (created != nullptr) {
      path_ = created;
    }
  }

  ~ScopedTempDir() {
    if (!path_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(path_, ec);
    }
  }

  ScopedTempDir(const ScopedTempDir&) = delete;
  ScopedTempDir& operator=(const ScopedTempDir&) = delete;

  [[nodiscard]] const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
};

TEST(BindFsMountArgsTest, UsesNumericKuidAndKgidAndIncludesIgnoreFlags) {
  const auto args = IdMappedBindFs::BuildMountArgs(
      "/usr/bin/bindfs", "/home/alice/work", "/mnt/crane/1000/deadbeef", 100000,
      200000, 1000, 2000);

  const std::vector<std::string> expected{
      "/usr/bin/bindfs",
      "--uid-offset=100000",
      "--gid-offset=200000",
      "--create-for-user=1000",
      "--create-for-group=2000",
      "--chown-ignore",
      "--chgrp-ignore",
      "-o",
      "allow_other",
      "/home/alice/work",
      "/mnt/crane/1000/deadbeef",
  };
  EXPECT_EQ(args, expected);
}

TEST(BindFsMountArgsTest, FormatsSignedNegativeOffsetsAndBoundaryIds) {
  const auto negative_args = IdMappedBindFs::BuildMountArgs(
      "/usr/bin/bindfs", "/data/src", "/mnt/crane/200000/01234567", -100000,
      -300000, 200000U, 500000U);
  EXPECT_NE(std::ranges::find(negative_args, "--uid-offset=-100000"),
            negative_args.end());
  EXPECT_NE(std::ranges::find(negative_args, "--gid-offset=-300000"),
            negative_args.end());
  EXPECT_NE(std::ranges::find(negative_args, "--create-for-user=200000"),
            negative_args.end());
  EXPECT_NE(std::ranges::find(negative_args, "--create-for-group=500000"),
            negative_args.end());

  const auto boundary_args = IdMappedBindFs::BuildMountArgs(
      "/usr/bin/bindfs", "/data/src", "/mnt/crane/0/01234567",
      static_cast<int64_t>(kBindFsMaxMappedId),
      -static_cast<int64_t>(kBindFsMaxMappedId), 0U, kBindFsMaxMappedId);
  EXPECT_NE(std::ranges::find(boundary_args, "--create-for-user=0"),
            boundary_args.end());
  EXPECT_NE(
      std::ranges::find(boundary_args, std::format("--create-for-group={}",
                                                   kBindFsMaxMappedId)),
      boundary_args.end());
  EXPECT_NE(std::ranges::find(boundary_args, std::format("--uid-offset={}",
                                                         kBindFsMaxMappedId)),
            boundary_args.end());
  EXPECT_NE(std::ranges::find(boundary_args, std::format("--gid-offset=-{}",
                                                         kBindFsMaxMappedId)),
            boundary_args.end());
}

TEST(BindFsMappingTest, ComputesSignedPositiveZeroAndNegativeOffsets) {
  auto positive = IdMappedBindFs::ComputeOffset(101000, 0, 1000, 10, 1000);
  ASSERT_TRUE(positive.has_value()) << positive.error();
  EXPECT_EQ(*positive, 100010);

  // Host owner ID > SubID start requires a negative offset instead of
  // unsigned 32-bit wraparound.
  auto negative = IdMappedBindFs::ComputeOffset(100000, 0, 65536, 0, 200000);
  ASSERT_TRUE(negative.has_value()) << negative.error();
  EXPECT_EQ(*negative, -100000);

  auto nonzero_container_base =
      IdMappedBindFs::ComputeOffset(100000, 1000, 100, 1010, 200000);
  ASSERT_TRUE(nonzero_container_base.has_value())
      << nonzero_container_base.error();
  EXPECT_EQ(*nonzero_container_base, -99990);

  auto zero_ids = IdMappedBindFs::ComputeOffset(0, 0, 1, 0, 0);
  ASSERT_TRUE(zero_ids.has_value()) << zero_ids.error();
  EXPECT_EQ(*zero_ids, 0);

  auto max_boundary = IdMappedBindFs::ComputeOffset(kBindFsMaxMappedId, 0, 1, 0,
                                                    kBindFsMaxMappedId);
  ASSERT_TRUE(max_boundary.has_value()) << max_boundary.error();
  EXPECT_EQ(*max_boundary, 0);

  auto max_positive =
      IdMappedBindFs::ComputeOffset(kBindFsMaxMappedId, 0, 1, 0, 0);
  ASSERT_TRUE(max_positive.has_value()) << max_positive.error();
  EXPECT_EQ(*max_positive, static_cast<int64_t>(kBindFsMaxMappedId));

  auto max_negative =
      IdMappedBindFs::ComputeOffset(0, 0, 1, 0, kBindFsMaxMappedId);
  ASSERT_TRUE(max_negative.has_value()) << max_negative.error();
  EXPECT_EQ(*max_negative, -static_cast<int64_t>(kBindFsMaxMappedId));
}

TEST(BindFsMappingTest, RejectsOutOfRangeBindFsIdsAndMappings) {
  // bindfs 1.18.x rejects translated IDs > INT32_MAX (2147483647) with EIO.
  EXPECT_FALSE(
      IdMappedBindFs::ComputeOffset(100000, 0, 65536, 0, kBindFsMaxMappedId + 1)
          .has_value());
  EXPECT_FALSE(IdMappedBindFs::ComputeOffset(100000, 0, 65536, 0, 3000000000U)
                   .has_value());
  EXPECT_FALSE(IdMappedBindFs::ComputeOffset(100000, 0, 65536, 0, 4294967294U)
                   .has_value());
  EXPECT_FALSE(IdMappedBindFs::ComputeOffset(100000, 0, 65536, 0, 4294967295U)
                   .has_value());

  // Mapped host ID exceeding INT32_MAX must also be rejected.
  EXPECT_FALSE(IdMappedBindFs::ComputeOffset(kBindFsMaxMappedId, 0, 10, 1, 1000)
                   .has_value());
  EXPECT_FALSE(IdMappedBindFs::ComputeOffset(3000000000U, 0, 65536, 0, 1000)
                   .has_value());

  // Container ID outside [container_id, container_id + length) or empty length.
  EXPECT_FALSE(
      IdMappedBindFs::ComputeOffset(100000, 0, 0, 0, 1000).has_value());
  EXPECT_FALSE(
      IdMappedBindFs::ComputeOffset(100000, 10, 10, 9, 1000).has_value());
  EXPECT_FALSE(
      IdMappedBindFs::ComputeOffset(100000, 10, 10, 20, 1000).has_value());
}

TEST(BindFsMountKeyTest, IsolatesPolicyVersionNumericIdsAndSignedOffsets) {
  const std::filesystem::path src = "/data/work";
  const BindFsMetadata base{.policy_version = kBindFsMountPolicyVersion,
                            .source = src,
                            .kuid = 1001,
                            .kgid = 2001,
                            .uid_offset = 100000,
                            .gid_offset = 200000,
                            .counter = 0};
  const std::string v2_hash = base.ComputeHash();

  // Even when legacy usernames/groupnames match the decimal UID/GID or a
  // pure-numeric account name, the v2 policy hash must not collide with v1.
  EXPECT_NE(v2_hash, LegacyV1MountHash("1001", 100000, "2001", 200000, src));
  EXPECT_NE(v2_hash, LegacyV1MountHash("4000", 100000, "5000", 200000, src));

  // Changing effective GID or offset sign must isolate mount reuse keys.
  BindFsMetadata diff_egid = base;
  diff_egid.kgid = 2002;
  EXPECT_NE(v2_hash, diff_egid.ComputeHash());

  BindFsMetadata neg_offsets{.policy_version = kBindFsMountPolicyVersion,
                             .source = src,
                             .kuid = 200000,
                             .kgid = 500000,
                             .uid_offset = -100000,
                             .gid_offset = -200000,
                             .counter = 0};
  BindFsMetadata pos_offsets = neg_offsets;
  pos_offsets.uid_offset = 100000;
  pos_offsets.gid_offset = 200000;
  EXPECT_NE(neg_offsets.ComputeHash(), pos_offsets.ComputeHash());
}

TEST(BindFsMountKeyTest, MetadataRoundTripsSignedOffsetsAndRejectsLegacyJson) {
  BindFsMetadata meta;
  meta.policy_version = kBindFsMountPolicyVersion;
  meta.source = "/data/work";
  meta.kuid = 200000;
  meta.kgid = 500000;
  meta.uid_offset = -100000;
  meta.gid_offset = -300000;
  meta.counter = 2;

  const auto parsed = BindFsMetadata::Unmarshal(meta.Marshal());
  ASSERT_TRUE(parsed.has_value()) << parsed.error();
  EXPECT_EQ(parsed->policy_version, kBindFsMountPolicyVersion);
  EXPECT_EQ(parsed->source, "/data/work");
  EXPECT_EQ(parsed->kuid, 200000U);
  EXPECT_EQ(parsed->kgid, 500000U);
  EXPECT_EQ(parsed->uid_offset, -100000);
  EXPECT_EQ(parsed->gid_offset, -300000);
  EXPECT_EQ(parsed->counter, 2U);

  BindFsMetadata expected = meta;
  expected.counter = 0;  // Identity match ignores reference counter.
  EXPECT_TRUE(expected.MatchesIdentity(*parsed));

  BindFsMetadata wrong_kgid = *parsed;
  wrong_kgid.kgid = 500001;
  EXPECT_FALSE(expected.MatchesIdentity(wrong_kgid));

  BindFsMetadata wrong_offset = *parsed;
  wrong_offset.uid_offset = 100000;
  EXPECT_FALSE(expected.MatchesIdentity(wrong_offset));

  BindFsMetadata wrong_version = *parsed;
  wrong_version.policy_version = 1;
  EXPECT_FALSE(expected.MatchesIdentity(wrong_version));

  // Legacy v1 lock metadata lacks policy_version/kuid/kgid and must fail.
  const std::string legacy_v1_json =
      R"({"source":"/data/work","uid_offset":100000,"gid_offset":200000,"user":"4000","group":"5000","counter":1})";
  EXPECT_FALSE(BindFsMetadata::Unmarshal(legacy_v1_json).has_value());

  // Malformed unsigned/integer JSON fields must not silently wrap or truncate.
  EXPECT_FALSE(
      BindFsMetadata::Unmarshal(
          R"({"policy_version":2,"source":"/data/work","kuid":-1,"kgid":2000,"uid_offset":0,"gid_offset":0,"counter":1})")
          .has_value());
  EXPECT_FALSE(
      BindFsMetadata::Unmarshal(
          R"({"policy_version":2,"source":"/data/work","kuid":5000000000,"kgid":2000,"uid_offset":0,"gid_offset":0,"counter":1})")
          .has_value());
  EXPECT_FALSE(
      BindFsMetadata::Unmarshal(
          R"({"policy_version":2,"source":"/data/work","kuid":1000,"kgid":2000,"uid_offset":1.5,"gid_offset":0,"counter":1})")
          .has_value());
}

TEST(BindFsMappingTest,
     ConstructorRejectsUnsupportedIdsAndSourceRootBeforeMount) {
  ScopedTempDir tmp;
  ASSERT_FALSE(tmp.path().empty());
  const auto src = tmp.path() / "src";
  ASSERT_TRUE(std::filesystem::create_directories(src));
  const auto mount_base = tmp.path() / "mnt";

  struct stat src_st{};
  ASSERT_EQ(stat(src.c_str(), &src_st), 0);

  // Submitter ID or translated submitter ID outside [0, INT32_MAX].
  EXPECT_THROW(
      IdMappedBindFs(src, 3000000000U, 2000U, 0, 0, "/nonexistent/bindfs",
                     "/nonexistent/fusermount3", mount_base),
      std::runtime_error);
  EXPECT_THROW(
      IdMappedBindFs(src, 1000U, 4294967294U, 0, 0, "/nonexistent/bindfs",
                     "/nonexistent/fusermount3", mount_base),
      std::runtime_error);
  EXPECT_THROW(IdMappedBindFs(src, kBindFsMaxMappedId, 2000U, 1, 0,
                              "/nonexistent/bindfs", "/nonexistent/fusermount3",
                              mount_base),
               std::runtime_error);
  EXPECT_THROW(
      IdMappedBindFs(src, 1000U, 2000U, -1001, 0, "/nonexistent/bindfs",
                     "/nonexistent/fusermount3", mount_base),
      std::runtime_error);
  EXPECT_THROW(
      IdMappedBindFs(src, 1000U, 2000U, std::numeric_limits<int64_t>::min(), 0,
                     "/nonexistent/bindfs", "/nonexistent/fusermount3",
                     mount_base),
      std::runtime_error);
  EXPECT_THROW(
      IdMappedBindFs(src, 1000U, 2000U, 0, std::numeric_limits<int64_t>::max(),
                     "/nonexistent/bindfs", "/nonexistent/fusermount3",
                     mount_base),
      std::runtime_error);

  // Valid submitter mapping whose offset translates the source root directory's
  // own UID or GID outside [0, INT32_MAX] (which would return EIO on lstat),
  // constructed dynamically so the test holds for any runner UID/GID including
  // the inclusive upper boundary kBindFsMaxMappedId.
  auto make_valid_axis = [](uint32_t src_id) -> std::pair<uint32_t, int64_t> {
    if (src_id <= kBindFsMaxMappedId) {
      return {src_id, 0};
    }
    const int64_t offset =
        static_cast<int64_t>(kBindFsMaxMappedId) - static_cast<int64_t>(src_id);
    return {kBindFsMaxMappedId, offset};
  };
  auto make_unreadable_source_axis =
      [](uint32_t src_id) -> std::pair<uint32_t, int64_t> {
    if (src_id < kBindFsMaxMappedId) {
      const uint32_t sub_id = src_id + 1;
      return {sub_id, -static_cast<int64_t>(sub_id)};
    }
    return {0U, 1};
  };
  auto expect_source_root_rejected = [&](uid_t kuid, gid_t kgid,
                                         int64_t uid_offset, int64_t gid_offset,
                                         std::string_view expected_axis) {
    try {
      IdMappedBindFs(src, kuid, kgid, uid_offset, gid_offset,
                     "/nonexistent/bindfs", "/nonexistent/fusermount3",
                     mount_base);
      FAIL() << "Expected source-root validation failure for " << expected_axis;
    } catch (const std::runtime_error& e) {
      EXPECT_NE(std::string_view(e.what()).find(expected_axis),
                std::string_view::npos)
          << "Unexpected error: " << e.what();
    }
  };

  const auto [valid_uid, valid_uid_offset] = make_valid_axis(src_st.st_uid);
  const auto [valid_gid, valid_gid_offset] = make_valid_axis(src_st.st_gid);
  const auto [bad_uid, bad_uid_offset] =
      make_unreadable_source_axis(src_st.st_uid);
  const auto [bad_gid, bad_gid_offset] =
      make_unreadable_source_axis(src_st.st_gid);

  expect_source_root_rejected(bad_uid, valid_gid, bad_uid_offset,
                              valid_gid_offset, "source root UID");
  expect_source_root_rejected(valid_uid, bad_gid, valid_uid_offset,
                              bad_gid_offset, "source root GID");

  EXPECT_FALSE(std::filesystem::exists(mount_base));
}

}  // namespace
}  // namespace bindfs
