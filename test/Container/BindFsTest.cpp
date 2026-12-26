// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "crane/BindFs.h"

namespace bindfs {
namespace {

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

TEST(BindFsMountArgsTest, FormatsHighUnsignedNumericIdsWithoutSignOverflow) {
  const auto args = IdMappedBindFs::BuildMountArgs(
      "/usr/local/bin/bindfs", "/data/src", "/mnt/crane/3000000000/01234567",
      523288, 523288, 3000000000U, 3000000001U);

  const std::vector<std::string> expected{
      "/usr/local/bin/bindfs",
      "--uid-offset=523288",
      "--gid-offset=523288",
      "--create-for-user=3000000000",
      "--create-for-group=3000000001",
      "--chown-ignore",
      "--chgrp-ignore",
      "-o",
      "allow_other",
      "/data/src",
      "/mnt/crane/3000000000/01234567",
  };
  EXPECT_EQ(args, expected);
}

}  // namespace
}  // namespace bindfs
