#include "crane/BindFs.h"

#include <subprocess/subprocess.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <unistd.h>

#include <expected>
#include <filesystem>
#include <format>
#include <limits>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "crane/FileLock.h"
#include "crane/String.h"
#include "linux/magic.h"

// Workaround if no magic.h available
#ifndef FUSE_SUPER_MAGIC
#  define FUSE_SUPER_MAGIC 0x65735546
#endif

namespace bindfs {

namespace {

std::expected<uint32_t, std::string> ReadUint32Field(const nlohmann::json& json,
                                                     const char* field) {
  const auto& value = json.at(field);
  if (!value.is_number_unsigned()) {
    return std::unexpected(
        std::format("Type mismatch: '{}' must be an unsigned integer", field));
  }
  const uint64_t raw = value.get<uint64_t>();
  if (raw > std::numeric_limits<uint32_t>::max()) {
    return std::unexpected(
        std::format("Range error: '{}' exceeds uint32_t maximum", field));
  }
  return static_cast<uint32_t>(raw);
}

std::expected<int64_t, std::string> ReadInt64Field(const nlohmann::json& json,
                                                   const char* field) {
  const auto& value = json.at(field);
  if (!value.is_number_integer()) {
    return std::unexpected(std::format(
        "Type mismatch: '{}' must be a signed 64-bit integer", field));
  }
  if (value.is_number_unsigned() &&
      value.get<uint64_t>() >
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return std::unexpected(
        std::format("Range error: '{}' exceeds int64_t maximum", field));
  }
  return value.get<int64_t>();
}

std::expected<void, std::string> ValidateTranslatedId(
    std::string_view label, uint32_t id, int64_t offset,
    const std::filesystem::path* source = nullptr) {
  const int64_t base = static_cast<int64_t>(id);
  const int64_t min_offset = -base;
  const int64_t max_offset = static_cast<int64_t>(kBindFsMaxMappedId) - base;
  if (offset < min_offset || offset > max_offset) {
    if (source != nullptr) {
      return std::unexpected(std::format(
          "Bindfs {} {} for '{}' with offset {} translates outside [0, {}]",
          label, id, source->string(), offset, kBindFsMaxMappedId));
    }
    return std::unexpected(
        std::format("Bindfs {} {} with offset {} translates outside [0, {}]",
                    label, id, offset, kBindFsMaxMappedId));
  }
  return {};
}

std::expected<void, std::string> ValidateSubmitterMapping(uid_t kuid,
                                                          gid_t kgid,
                                                          int64_t uid_offset,
                                                          int64_t gid_offset) {
  if (kuid > kBindFsMaxMappedId) {
    return std::unexpected(std::format(
        "Bindfs host UID {} exceeds bindfs maximum representable ID {}", kuid,
        kBindFsMaxMappedId));
  }
  if (kgid > kBindFsMaxMappedId) {
    return std::unexpected(std::format(
        "Bindfs host GID {} exceeds bindfs maximum representable ID {}", kgid,
        kBindFsMaxMappedId));
  }
  if (auto res = ValidateTranslatedId("host UID", kuid, uid_offset); !res) {
    return res;
  }
  if (auto res = ValidateTranslatedId("host GID", kgid, gid_offset); !res) {
    return res;
  }
  return {};
}

std::expected<void, std::string> ValidateSourceRootOwnership(
    const std::filesystem::path& source, int64_t uid_offset,
    int64_t gid_offset) {
  struct stat st{};
  if (stat(source.c_str(), &st) != 0) {
    return std::unexpected(std::format("Failed to stat bindfs source '{}': {}",
                                       source.string(), strerror(errno)));
  }
  if (auto res = ValidateTranslatedId("source root UID", st.st_uid, uid_offset,
                                      &source);
      !res) {
    return res;
  }
  if (auto res = ValidateTranslatedId("source root GID", st.st_gid, gid_offset,
                                      &source);
      !res) {
    return res;
  }
  return {};
}

}  // namespace

bool BindFsMetadata::MatchesIdentity(const BindFsMetadata& other) const {
  return (policy_version == other.policy_version && source == other.source &&
          kuid == other.kuid && kgid == other.kgid &&
          uid_offset == other.uid_offset && gid_offset == other.gid_offset);
}

std::string BindFsMetadata::ComputeHash() const {
  std::string p =
      std::format("v{}\x1fu{}:{}\x1fg{}:{}\x1fs{}", policy_version, kuid,
                  uid_offset, kgid, gid_offset, source.string());

  uint32_t a = util::Adler32Of(p);
  uint32_t c = util::Crc32Of(p);
  uint64_t h = (static_cast<uint64_t>(a) << 32) | static_cast<uint64_t>(c);

  return std::format("{:016x}", h);  // 16 hex chars, lowercase
}

// Serialization for BindFsMetadata
std::string BindFsMetadata::Marshal() const {
  nlohmann::json json;
  json["policy_version"] = policy_version;
  json["source"] = source.string();
  json["kuid"] = kuid;
  json["kgid"] = kgid;
  json["uid_offset"] = uid_offset;
  json["gid_offset"] = gid_offset;
  json["counter"] = counter;
  return json.dump();
}

std::expected<BindFsMetadata, std::string> BindFsMetadata::Unmarshal(
    const std::string& data) noexcept {
  try {
    nlohmann::json json = nlohmann::json::parse(data);
    if (!json.is_object()) {
      return std::unexpected("Type mismatch: metadata must be a JSON object");
    }

    BindFsMetadata metadata;
    auto policy_version = ReadUint32Field(json, "policy_version");
    if (!policy_version) return std::unexpected(policy_version.error());
    metadata.policy_version = *policy_version;

    const auto& source_field = json.at("source");
    if (!source_field.is_string()) {
      return std::unexpected("Type mismatch: 'source' must be a string");
    }
    metadata.source = source_field.get<std::string>();

    auto kuid = ReadUint32Field(json, "kuid");
    if (!kuid) return std::unexpected(kuid.error());
    metadata.kuid = static_cast<uid_t>(*kuid);

    auto kgid = ReadUint32Field(json, "kgid");
    if (!kgid) return std::unexpected(kgid.error());
    metadata.kgid = static_cast<gid_t>(*kgid);

    auto uid_offset = ReadInt64Field(json, "uid_offset");
    if (!uid_offset) return std::unexpected(uid_offset.error());
    metadata.uid_offset = *uid_offset;

    auto gid_offset = ReadInt64Field(json, "gid_offset");
    if (!gid_offset) return std::unexpected(gid_offset.error());
    metadata.gid_offset = *gid_offset;

    auto counter = ReadUint32Field(json, "counter");
    if (!counter) return std::unexpected(counter.error());
    metadata.counter = *counter;

    return metadata;
  } catch (const nlohmann::json::parse_error& e) {
    return std::unexpected(std::format("JSON parse error: {}", e.what()));
  } catch (const nlohmann::json::out_of_range& e) {
    return std::unexpected(std::format("Missing required field: {}", e.what()));
  } catch (const nlohmann::json::type_error& e) {
    return std::unexpected(std::format("Type mismatch: {}", e.what()));
  } catch (const std::exception& e) {
    return std::unexpected(std::format("Unmarshal failed: {}", e.what()));
  }
}

bool IdMappedBindFs::ValidateMetadata(const BindFsMetadata& metadata) const {
  return m_identity_.MatchesIdentity(metadata);
}

std::expected<int64_t, std::string> IdMappedBindFs::ComputeOffset(
    uint32_t host_id, uint32_t container_id, uint32_t length,
    uint32_t run_as_id, uint32_t host_owner_id) {
  if (length == 0 || run_as_id < container_id ||
      static_cast<uint64_t>(run_as_id) - static_cast<uint64_t>(container_id) >=
          static_cast<uint64_t>(length)) {
    return std::unexpected(std::format(
        "Container ID {} is outside userns mapping [container_id={}, "
        "length={}]",
        run_as_id, container_id, length));
  }
  if (host_owner_id > kBindFsMaxMappedId) {
    return std::unexpected(std::format(
        "Bindfs host owner ID {} exceeds bindfs maximum representable ID {}",
        host_owner_id, kBindFsMaxMappedId));
  }
  const uint64_t mapped_id =
      static_cast<uint64_t>(host_id) +
      (static_cast<uint64_t>(run_as_id) - static_cast<uint64_t>(container_id));
  if (mapped_id > kBindFsMaxMappedId) {
    return std::unexpected(std::format(
        "Bindfs mapped host ID {} (host_id={} + run_as={} - container_id={}) "
        "exceeds bindfs maximum representable ID {}",
        mapped_id, host_id, run_as_id, container_id, kBindFsMaxMappedId));
  }
  return static_cast<int64_t>(mapped_id) - static_cast<int64_t>(host_owner_id);
}

bool IdMappedBindFs::CheckMountValid_(const std::filesystem::path& mount_path) {
  namespace fs = std::filesystem;
  std::error_code ec;
  bool exists = fs::exists(mount_path, ec);
  if (ec || !exists) {
    return false;
  }
  auto realpath = fs::canonical(mount_path, ec);
  if (ec) {
    return false;
  }

  struct statfs sfs{};
  if (statfs(realpath.c_str(), &sfs) != 0) {
    perror("statfs");
    return false;
  }

  return (sfs.f_type == FUSE_SUPER_MAGIC);
}

std::vector<std::string> IdMappedBindFs::BuildMountArgs(
    const std::filesystem::path& bindfs_bin,
    const std::filesystem::path& source, const std::filesystem::path& target,
    int64_t uid_offset, int64_t gid_offset, uid_t kuid, gid_t kgid) {
  // Always pass numeric UID/GID to --create-for-user/--create-for-group:
  // bindfs parses pure-numeric strings with strtol before getpwnam/getgrnam,
  // so passing a numeric username/groupname would resolve to the wrong
  // UID/GID instead of kuid/kgid.
  return {
      bindfs_bin.string(),
      std::format("--uid-offset={}", uid_offset),
      std::format("--gid-offset={}", gid_offset),
      std::format("--create-for-user={}", kuid),
      std::format("--create-for-group={}", kgid),
      "--chown-ignore",
      "--chgrp-ignore",
      "-o",
      "allow_other",
      source.string(),
      target.string(),
  };
}

std::expected<int, std::string> IdMappedBindFs::Mount_() noexcept {
  /*
 bindfs \
   --uid-offset=523288 \
   --gid-offset=523288 \
   --create-for-user=1000 \
   --create-for-group=1000 \
   --chown-ignore \
   --chgrp-ignore \
   -o allow_other \
   /home/leo/test /mnt/test
 */
  const auto arg_storage = BuildMountArgs(
      m_bindfs_bin_, m_identity_.source, m_target_, m_identity_.uid_offset,
      m_identity_.gid_offset, m_identity_.kuid, m_identity_.kgid);
  std::vector<const char*> args;
  args.reserve(arg_storage.size() + 1);
  for (const auto& arg : arg_storage) args.push_back(arg.c_str());
  args.push_back(nullptr);

  subprocess_s subprocess{};
  int result = subprocess_create(args.data(), 0, &subprocess);
  if (0 != result) {
    return std::unexpected(std::format("spawn failed: {}", strerror(errno)));
  }

  if (subprocess_join(&subprocess, &result) != 0) {
    subprocess_destroy(&subprocess);
    return std::unexpected("join failed");
  }
  subprocess_destroy(&subprocess);

  if (result != 0) {
    return std::unexpected(std::format("rc: {}", result));
  }

  return result;
}

std::expected<int, std::string> IdMappedBindFs::Unmount_() noexcept {
  std::vector<const char*> args{m_fusermount_bin_.c_str(), "-u",
                                m_target_.c_str(), nullptr};

  subprocess_s subprocess{};
  int result = subprocess_create(args.data(), 0, &subprocess);
  if (result != 0) {
    return std::unexpected(std::format("spawn failed: {}", strerror(errno)));
  }

  if (subprocess_join(&subprocess, &result) != 0) {
    subprocess_destroy(&subprocess);
    return std::unexpected("join failed");
  }
  subprocess_destroy(&subprocess);

  if (result != 0) {
    return std::unexpected(std::format("rc: {}", result));
  }

  return result;
}

std::expected<void, std::string> IdMappedBindFs::CreateMountPoint_() noexcept {
  namespace fs = std::filesystem;

  std::error_code ec;
  bool lock_exists = fs::exists(m_target_lock_, ec);
  if (ec) {
    return std::unexpected(std::format("Failed to stat lock file {}: {}",
                                       m_target_lock_.string(), ec.message()));
  }

  if (!lock_exists) {
    // Create parent directories if not exist
    // e.g., <mount_base_dir> (root, 700)
    //           - <uid> (user, 700)
    //             - <hash> (mount point)
    fs::create_directories(m_target_, ec);
    if (ec) {
      return std::unexpected(std::format("Failed to create directories {}: {}",
                                         m_target_.string(), ec.message()));
    }

    fs::path parent_path = m_target_.parent_path();  // <uid>
    fs::permissions(parent_path, fs::perms::owner_all, ec);
    if (ec) {
      return std::unexpected(std::format("Failed to chmod directory {}: {}",
                                         parent_path.string(), ec.message()));
    }
    if (chown(parent_path.c_str(), m_identity_.kuid, m_identity_.kgid) != 0) {
      return std::unexpected(std::format("Failed to chown directory {}: {}",
                                         parent_path.string(),
                                         strerror(errno)));
    }

    parent_path = parent_path.parent_path();  // <mount_base_dir>
    fs::permissions(parent_path, fs::perms::owner_all, ec);
    if (ec) {
      return std::unexpected(std::format("Failed to chmod directory {}: {}",
                                         parent_path.string(), ec.message()));
    }
    if (chown(parent_path.c_str(), 0, 0) != 0) {
      return std::unexpected(std::format("Failed to chown directory {}: {}",
                                         parent_path.string(),
                                         strerror(errno)));
    }
  }

  // Try to obtain the file lock
  auto lk =
      util::FileLockGuard::Acquire(m_target_lock_, util::FileLockType::WRITE);
  if (!lk)
    return std::unexpected(std::format("Failed to acquire lock for {}: {}",
                                       m_target_lock_.string(), lk.error()));

  BindFsMetadata metadata;
  auto lk_meta_expt = lk->ReadMetadata();
  if (!lk_meta_expt) return std::unexpected(lk_meta_expt.error());

  if (lk_meta_expt->empty()) {
    metadata = m_identity_;
    metadata.counter = 0;
  } else {
    auto meta_expt = BindFsMetadata::Unmarshal(lk_meta_expt.value());
    if (!meta_expt) return std::unexpected(meta_expt.error());
    metadata = std::move(meta_expt.value());
  }

  if (!ValidateMetadata(metadata)) {
    return std::unexpected("Bindfs metadata validation failed");
  }

  bool valid = CheckMountValid_(m_target_);

  if (metadata.counter > 0) {
    // Check if the mount is still valid
    if (!valid)
      return std::unexpected(
          std::format("Bindfs mount {} is corrupted.", m_target_.string()));

    // Already mounted, just increment counter
    metadata.counter += 1;
    auto write_result = lk->WriteMetadata(metadata.Marshal());
    if (!write_result) return std::unexpected(write_result.error());

    return {};
  }

  // If the counter is 0 but mount is valid (due to unmount failure),
  // treat it as valid to avoid remounting over existing mount
  if (!valid) {
    auto mount_expt = Mount_();
    if (!mount_expt) return std::unexpected(mount_expt.error());
  }

  // Update the mount counter
  metadata.counter += 1;

  // Write back the updated metadata
  auto write_result = lk->WriteMetadata(metadata.Marshal());
  if (!write_result) {
    // Try best to unmount when lock failed
    auto unmount_expt = Unmount_();
    if (!unmount_expt)
      CRANE_ERROR("Failed to unmount bindfs after writing error: {}",
                  unmount_expt.error());
    return std::unexpected(write_result.error());
  }

  return {};
}

std::expected<void, std::string> IdMappedBindFs::ReleaseMountPoint_() noexcept {
  namespace fs = std::filesystem;

  // Acquire the lock to modify counter
  auto lk =
      util::FileLockGuard::Acquire(m_target_lock_, util::FileLockType::WRITE);
  if (!lk) {
    return std::unexpected(std::format("Failed to acquire lock for {}: {}",
                                       m_target_lock_.string(), lk.error()));
  }

  // Read current metadata
  auto lk_meta_expt = lk->ReadMetadata();
  if (!lk_meta_expt) {
    return std::unexpected(
        std::format("Failed to read metadata: {}", lk_meta_expt.error()));
  }

  auto meta_expt = BindFsMetadata::Unmarshal(lk_meta_expt.value());
  if (!meta_expt) {
    return std::unexpected(
        std::format("Failed to unmarshal metadata: {}", meta_expt.error()));
  }

  BindFsMetadata metadata = std::move(meta_expt.value());
  if (!ValidateMetadata(metadata)) {
    return std::unexpected("Bindfs metadata validation failed");
  }

  if (metadata.counter == 0) {
    CRANE_WARN("Counter already 0 for {}", m_target_lock_.string());
    return {};
  }

  // Decrement counter
  metadata.counter--;

  if (metadata.counter > 0) {
    // Write back the updated metadata (counter > 0, keep lock file)
    auto write_result = lk->WriteMetadata(metadata.Marshal());
    if (!write_result) {
      return std::unexpected(write_result.error());
    }

    return {};
  }

  // Last reference, unmount the bindfs
  CRANE_TRACE("Unmounting bindfs {} (counter reached 0)", m_target_.string());
  auto unmount_expt = Unmount_();
  if (!unmount_expt) {
    CRANE_ERROR("Unmount bindfs failed: {}", unmount_expt.error());
  }

  // Remove the mount directory if empty (only if unmount succeeded)
  if (unmount_expt) {
    std::error_code ec;
    bool exists = fs::exists(m_target_, ec);
    if (ec) {
      CRANE_WARN("Failed to stat mount directory {}: {}", m_target_.string(),
                 ec.message());
    } else if (exists) {
      bool empty = fs::is_empty(m_target_, ec);
      if (ec) {
        CRANE_WARN("Failed to check mount directory {}: {}", m_target_.string(),
                   ec.message());
      } else if (empty) {
        fs::remove(m_target_, ec);
        if (ec) {
          CRANE_WARN("Failed to remove mount directory {}: {}",
                     m_target_.string(), ec.message());
        }
      }
    }
  }

  // Write metadata with counter=0, then release lock and remove lock file
  // Do this even if unmount failed, because counter reflects process count
  auto write_result = lk->WriteMetadata(metadata.Marshal());
  if (!write_result) {
    return std::unexpected(write_result.error());
  }

  // Explicitly release the lock before removing the lock file
  lk->Release();

  // Remove the lock file as counter reached 0 (no active processes)
  std::error_code ec;
  fs::remove(m_target_lock_, ec);
  if (ec) {
    CRANE_WARN("Failed to remove lock file {}: {}", m_target_lock_.string(),
               ec.message());
  }

  // Return error if unmount failed (after cleanup)
  if (!unmount_expt) {
    return std::unexpected(unmount_expt.error());
  }

  return {};
}

// NOTE: kuid/kgid are the kernel (real, init userns) uid/gid of the user.
IdMappedBindFs::IdMappedBindFs(std::filesystem::path source, uid_t kuid,
                               gid_t kgid, int64_t uid_offset,
                               int64_t gid_offset,
                               std::filesystem::path bindfs_bin,
                               std::filesystem::path fusermount_bin,
                               std::filesystem::path mount_base_dir)
    : m_identity_{.policy_version = kBindFsMountPolicyVersion,
                  .source = std::move(source),
                  .kuid = kuid,
                  .kgid = kgid,
                  .uid_offset = uid_offset,
                  .gid_offset = gid_offset,
                  .counter = 0},
      m_bindfs_bin_(std::move(bindfs_bin)),
      m_fusermount_bin_(std::move(fusermount_bin)),
      m_mount_base_dir_(std::move(mount_base_dir)) {
  if (auto mapping_valid = ValidateSubmitterMapping(
          m_identity_.kuid, m_identity_.kgid, m_identity_.uid_offset,
          m_identity_.gid_offset);
      !mapping_valid) {
    throw std::runtime_error(mapping_valid.error());
  }

  // bindfs only support directory.
  if (!std::filesystem::exists(m_identity_.source) ||
      !std::filesystem::is_directory(m_identity_.source)) {
    throw std::runtime_error(
        "Source path does not exist or is not a directory");
  }
  m_identity_.source = std::filesystem::canonical(m_identity_.source);

  if (auto root_valid = ValidateSourceRootOwnership(
          m_identity_.source, m_identity_.uid_offset, m_identity_.gid_offset);
      !root_valid) {
    throw std::runtime_error(root_valid.error());
  }

  if (m_mount_base_dir_.empty())
    m_mount_base_dir_ = std::filesystem::path(kBindFsMountBaseDir);
  if (m_mount_base_dir_.is_relative()) {
    throw std::runtime_error(
        std::format("Bindfs mount base dir must be absolute: {}",
                    m_mount_base_dir_.string()));
  }

  // e.g., <mount_base_dir>/1000/9f8b7c6d5e4f3a2b
  m_target_ = m_mount_base_dir_ / std::to_string(m_identity_.kuid) /
              m_identity_.ComputeHash();
  m_target_lock_ = std::filesystem::path(m_target_.string() + ".lock");

  auto result = CreateMountPoint_();
  if (!result) {
    CRANE_ERROR("Failed to create bindfs {} for {}: {}", m_target_,
                m_identity_.source, result.error());
    throw std::runtime_error(result.error());
  }

  CRANE_INFO("Bindfs {} created for {}", m_target_, m_identity_.source);
};

IdMappedBindFs::~IdMappedBindFs() {
  auto result = ReleaseMountPoint_();
  if (!result) {
    CRANE_ERROR("Failed to release bindfs {}: {}", m_target_, result.error());
  } else {
    CRANE_INFO("Bindfs {} released", m_target_);
  }
}

}  // namespace bindfs
