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

#include "CtldPublicDefs.h"
// Precompiled header comes first!

#include "Account/AccountDefs.h"
#include "Database/DbClient.h"
#include "absl/container/flat_hash_map.h"
#include "crane/AtomicHashMap.h"
#include "crane/Lock.h"
#include "crane/PluginClient.h"

namespace Ctld {

struct PdJobInScheduler;

template <typename K, typename V,
          typename Hash = absl::container_internal::hash_default_hash<K>>
using HashMap = absl::flat_hash_map<K, V, Hash>;

using LicensesAtomicMap = util::AtomicHashMap<HashMap, LicenseId, License>;
using LicensesMetaRawMap = LicensesAtomicMap::RawMap;

using LicensesMapExclusivePtr =
    util::ScopeExclusivePtr<LicensesMetaRawMap, util::rw_mutex>;

class LicenseManager {
 public:
  LicenseManager();

  ~LicenseManager() = default;

  int Init(const std::unordered_map<LicenseId, uint32_t>& lic_id_to_count_map);

  LicensesMapExclusivePtr GetLicensesMapExclusivePtr();

  void GetLicensesInfo(const crane::grpc::QueryLicensesInfoRequest* request,
                       crane::grpc::QueryLicensesInfoReply* response);

  std::expected<void, std::string> CheckLicensesLegal(
      const google::protobuf::RepeatedPtrField<crane::grpc::JobToCtld::License>&
          lic_id_to_count,
      bool is_license_or);

  using LicenseSnapshotMap = std::unordered_map<LicenseId, License>;

  LicenseSnapshotMap SnapshotAvailableLicenses();
  static bool TryAllocateFromSnapshot(LicenseSnapshotMap* avail_license_map,
                                      PdJobInScheduler* job_ptr);

  void FreeReserved(
      const std::unordered_map<LicenseId, uint32_t>& actual_license);

  bool MallocLicense(
      const std::unordered_map<LicenseId, uint32_t>& actual_license);

  void MallocLicenseWhenRecoverRunning(
      const std::unordered_map<LicenseId, uint32_t>& actual_license);

  void FreeLicense(
      const std::unordered_map<LicenseId, uint32_t>& actual_license);

  /* TODO：multi-cluster synchronization */

  CraneExpectedRich<void> AddLicenseResource(
      const std::string& name, const std::string& server,
      const std::vector<std::string>& clusters,
      const std::unordered_map<crane::grpc::LicenseResource::Field,
                               std::string>& operators);

  CraneExpectedRich<void> ModifyLicenseResource(
      const std::string& name, const std::string& server,
      const std::vector<std::string>& clusters,
      const std::unordered_map<crane::grpc::LicenseResource::Field,
                               std::string>& operators);

  CraneExpectedRich<void> RemoveLicenseResource(
      const std::string& name, const std::string& server,
      const std::vector<std::string>& clusters);

  // Force-delete all license resources
  std::vector<crane::grpc::RichError> PurgeAllLicenseResources();

  CraneExpectedRich<void> QueryLicenseResource(
      const std::string& name, const std::string& server,
      const std::vector<std::string>& clusters,
      std::list<LicenseResourceInDb>* res_licenses);

 private:
  CraneExpectedRich<void> CheckAndUpdateFields_(
      const std::vector<std::string>& clusters,
      const std::unordered_map<crane::grpc::LicenseResource::Field,
                               std::string>& operators,
      LicenseResourceInDb* res_resource);

  void UpdateLicense_(const LicenseResourceInDb& license_resource,
                      uint32_t cluster_allowed, License* license);

  absl::flat_hash_map<std::pair<LicenseId, std::string>, /* license_id, server
                                                          */
                      std::unique_ptr<LicenseResourceInDb>>
      m_license_resource_map_;

  util::rw_mutex m_rw_resource_mutex_;

  LicensesAtomicMap m_licenses_map_;
};

}  // namespace Ctld

inline std::unique_ptr<Ctld::LicenseManager> g_license_manager;
