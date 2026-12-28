/**
 * Copyright (c) 2025 Peking University and Peking University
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

#include <sys/types.h>

#include <cstdint>
#include <expected>
#include <filesystem>
#include <limits>
#include <string>
#include <vector>

namespace bindfs {

constexpr static std::string_view kBindFsBin = "/usr/bin/bindfs";
constexpr static std::string_view kFusermountBin = "/usr/bin/fusermount3";
constexpr static std::string_view kBindFsMountBaseDir = "/mnt/crane";

// bindfs 1.18.x enforces [0, INT32_MAX] on both forward (getattr) and reverse
// (create/chown) translated UIDs/GIDs, returning EIO outside that range.
constexpr static uint32_t kBindFsMaxMappedId =
    static_cast<uint32_t>(std::numeric_limits<int32_t>::max());

// Policy version baked into mount-point hashing and lock metadata so upgrades
// that change bindfs CLI semantics (numeric --create-for-user/group,
// --chown-ignore/--chgrp-ignore, signed offsets) never reuse incompatible live
// mounts created by older supervisors.
constexpr static uint32_t kBindFsMountPolicyVersion = 2;

// Metadata stored in lock file and used as mount reuse identity.
struct BindFsMetadata {
  uint32_t policy_version{kBindFsMountPolicyVersion};
  std::filesystem::path source;
  uid_t kuid{0};
  gid_t kgid{0};
  int64_t uid_offset{0};
  int64_t gid_offset{0};
  uint32_t counter{0};

  [[nodiscard]] bool MatchesIdentity(const BindFsMetadata& other) const;
  [[nodiscard]] std::string ComputeHash() const;

  [[nodiscard]] static std::expected<BindFsMetadata, std::string> Unmarshal(
      const std::string& data) noexcept;

  [[nodiscard]] std::string Marshal() const;
};

class IdMappedBindFs {
 public:
  IdMappedBindFs(std::filesystem::path source, uid_t kuid, gid_t kgid,
                 int64_t uid_offset, int64_t gid_offset,
                 std::filesystem::path bindfs_bin = kBindFsBin,
                 std::filesystem::path fusermount_bin = kFusermountBin,
                 std::filesystem::path mount_base_dir = kBindFsMountBaseDir);

  IdMappedBindFs(const IdMappedBindFs&) = delete;
  IdMappedBindFs& operator=(const IdMappedBindFs&) = delete;

  IdMappedBindFs(IdMappedBindFs&&) = delete;
  IdMappedBindFs& operator=(IdMappedBindFs&&) = delete;

  ~IdMappedBindFs();

  std::filesystem::path GetMountedPath() { return m_target_; }
  bool ValidateMetadata(const BindFsMetadata& metadata) const;

  [[nodiscard]] static std::expected<int64_t, std::string> ComputeOffset(
      uint32_t host_id, uint32_t container_id, uint32_t length,
      uint32_t run_as_id, uint32_t host_owner_id);

  [[nodiscard]] static std::vector<std::string> BuildMountArgs(
      const std::filesystem::path& bindfs_bin,
      const std::filesystem::path& source, const std::filesystem::path& target,
      int64_t uid_offset, int64_t gid_offset, uid_t kuid, gid_t kgid);

 private:
  static bool CheckMountValid_(const std::filesystem::path& mount_path);

  std::expected<int, std::string> Mount_() noexcept;
  std::expected<int, std::string> Unmount_() noexcept;

  [[nodiscard]] std::expected<void, std::string> CreateMountPoint_() noexcept;
  [[nodiscard]] std::expected<void, std::string> ReleaseMountPoint_() noexcept;

  BindFsMetadata m_identity_;

  std::filesystem::path m_bindfs_bin_;
  std::filesystem::path m_fusermount_bin_;
  std::filesystem::path m_mount_base_dir_;

  std::filesystem::path m_target_;
  std::filesystem::path m_target_lock_;
};

}  // namespace bindfs
