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

#include <functional>
#include <optional>

#include "AccountDefs.h"
#include "Database/DbClient.h"
#include "Security/VaultClient.h"
#include "crane/Lock.h"
#include "crane/Pointer.h"

namespace Ctld {

class AccountManager {
 public:
  using AccountMutexSharedPtr =
      util::ScopeConstSharedPtr<Account, util::rw_mutex>;
  using AccountMapMutexSharedPtr = util::ScopeConstSharedPtr<
      std::unordered_map<std::string, std::unique_ptr<Account>>,
      util::rw_mutex>;
  using UserMutexSharedPtr = util::ScopeConstSharedPtr<User, util::rw_mutex>;
  using UserMapMutexSharedPtr = util::ScopeConstSharedPtr<
      std::unordered_map<std::string, std::unique_ptr<User>>, util::rw_mutex>;
  using QosMutexSharedPtr = util::ScopeConstSharedPtr<Qos, util::rw_mutex>;
  using QosMapMutexSharedPtr = util::ScopeConstSharedPtr<
      std::unordered_map<std::string, std::unique_ptr<Qos>>, util::rw_mutex>;
  using WckeyMutexSharedPtr = util::ScopeConstSharedPtr<Wckey, util::rw_mutex>;

  using TxnAction = crane::grpc::TxnAction;
  using ModifyField = crane::grpc::ModifyField;
  // value, modify_field, reference_count(if modify_field == Qos else nullopt)
  using ModifyRecord =
      std::tuple<std::string, crane::grpc::ModifyField, std::optional<int>>;

  AccountManager();

  ~AccountManager() = default;

  CraneExpected<void> AddUser(uint32_t uid, const User& new_user);

  CraneExpected<void> AddAccount(uint32_t uid, const Account& new_account);

  CraneExpected<void> AddQos(uint32_t uid, const Qos& new_qos);

  CraneExpected<void> AddUserWckey(uint32_t uid, const Wckey& wckey);

  CraneExpectedRich<void> DeleteUser(uint32_t uid, const std::string& name,
                                     const std::string& account);

  CraneExpectedRich<void> DeleteAccount(uint32_t uid, const std::string& name);

  CraneExpectedRich<void> DeleteQos(uint32_t uid, const std::string& name);

  // Force-delete all accounts (cascade: users first, then leaf-to-root
  // accounts)
  std::vector<crane::grpc::RichError> PurgeAllAccounts(uint32_t uid);

  // Force-delete all QoS entries
  std::vector<crane::grpc::RichError> PurgeAllQos(uint32_t uid);

  // Force-delete all wckeys (skip root user's wckeys)
  std::vector<crane::grpc::RichError> PurgeAllWckeys(uint32_t uid);

  CraneExpectedRich<void> DeleteWckey(uint32_t uid, const std::string& name,
                                      const std::string& user_name, bool force);

  CraneExpectedRich<std::set<User>> QueryAllUserInfo(uint32_t uid);

  CraneExpected<std::vector<Wckey>> QueryAllWckeyInfo(
      uint32_t uid, std::unordered_set<std::string> wckey_list);

  CraneExpectedRich<User> QueryUserInfo(uint32_t uid,
                                        const std::string& username);

  CraneExpectedRich<std::set<Account>> QueryAllAccountInfo(uint32_t uid);

  CraneExpectedRich<Account> QueryAccountInfo(uint32_t uid,
                                              const std::string& account);

  CraneExpectedRich<std::set<Qos>> QueryAllQosInfo(uint32_t uid);

  CraneExpectedRich<Qos> QueryQosInfo(uint32_t uid, const std::string& qos);

  UserMutexSharedPtr GetExistedUserInfo(const std::string& name);
  UserMapMutexSharedPtr GetAllUserInfo();

  AccountMutexSharedPtr GetExistedAccountInfo(const std::string& name);
  AccountMapMutexSharedPtr GetAllAccountInfo();

  QosMutexSharedPtr GetExistedQosInfo(const std::string& name);
  QosMapMutexSharedPtr GetAllQosInfo();

  WckeyMutexSharedPtr GetExistedWckeyInfo(const std::string& name,
                                          const std::string& user_name);
  CraneExpected<std::string> GetExistedDefaultWckeyName(
      const std::string& user_name);

  /* ---------------------------------------------------------------------------
   * ModifyUser-related functions
   * ---------------------------------------------------------------------------
   */

  std::vector<CraneExpectedRich<void>> ModifyAccount(
      uint32_t uid, const std::string& account_name,
      const std::string& partition,
      const std::vector<crane::grpc::ModifyFieldOperation>& operations,
      bool force);

  std::vector<CraneExpectedRich<void>> ModifyUser(
      uint32_t uid, const std::string& name, const std::string& account,
      const std::string& partition,
      const std::vector<crane::grpc::ModifyFieldOperation>& operations,
      bool force);
  CraneExpected<void> ModifyDefaultWckey(uint32_t uid, const std::string& name,
                                         const std::string& user_name);
  std::vector<CraneExpectedRich<void>> ModifyQos(
      uint32_t uid, const std::string& name,
      const std::vector<crane::grpc::ModifyFieldOperation>& operation);

  CraneExpectedRich<void> BlockAccount(uint32_t uid, const std::string& name,
                                       bool block);

  CraneExpectedRich<void> BlockUser(uint32_t uid, const std::string& name,
                                    const std::string& account, bool block);

  CraneExpected<std::list<Txn>> QueryTxnList(
      uint32_t uid,
      const std::unordered_map<std::string, std::string>& conditions,
      int64_t start_time, int64_t end_time);

  bool CheckUserPermissionToPartition(const std::string& name,
                                      const std::string& account,
                                      const std::string& partition);

  CraneExpected<void> CheckIfUserOfAccountIsEnabled(const std::string& user,
                                                    const std::string& account);

  CraneExpected<void> CheckQosLimitOnJob(const std::string& user,
                                         const std::string& account,
                                         JobInCtld* job);

  CraneExpected<std::string> CheckUidIsAdmin(uint32_t uid);

  CraneExpectedRich<void> CheckIfUidHasPermOnUser(uint32_t uid,
                                                  const std::string& username,
                                                  bool read_only_priv);

  CraneExpected<void> CheckModifyPartitionAcl(
      uint32_t uid, const std::string& partition_name,
      const std::unordered_set<std::string>& accounts);

  bool IsCertificatePendingRevocation(uint32_t uid,
                                      const std::string& serial_number);

  CraneExpected<std::string> SignUserCertificate(uint32_t uid,
                                                 const std::string& csr_content,
                                                 const std::string& alt_names);

  CraneExpected<void> ConfirmUserCertificate(uint32_t uid,
                                             const std::string& serial_number);

  void ConfirmUserCertificateIfPending(uint32_t uid,
                                       const std::string& serial_number);

  CraneExpectedRich<void> ResetUserCertificate(uint32_t uid,
                                               const std::string& username);

 private:
  void InitDataMap_();
  void DrainUserPendingRevocationsNoLock_(User* user);

  CraneExpectedRich<const User*> GetUserInfoByUidNoLock_(uint32_t uid);

  const User* GetUserInfoNoLock_(const std::string& name);
  const User* GetExistedUserInfoNoLock_(const std::string& name);

  const Wckey* GetExistedWckeyInfoNoLock_(const std::string& name,
                                          const std::string& user_name);
  const Wckey* GetWckeyInfoNoLock_(const std::string& name,
                                   const std::string& user_name);

  const Account* GetAccountInfoNoLock_(const std::string& name);
  const Account* GetExistedAccountInfoNoLock_(const std::string& name);

  const Qos* GetQosInfoNoLock_(const std::string& name);
  const Qos* GetExistedQosInfoNoLock_(const std::string& name);
  CraneExpectedRich<void> CheckQosPreemptAcyclicNoLock_(const Qos& qos);

  /* ---------------------------------------------------------------------------
   * ModifyUser-related functions(no lock)
   * ---------------------------------------------------------------------------
   */

  std::vector<CraneExpectedRich<void>> CheckModifyAccountOperations(
      Account* account, const std::string& partition,
      const std::vector<crane::grpc::ModifyFieldOperation>& operations,
      std::string* log, std::vector<ModifyRecord>* modify_record, bool force);
  std::vector<CraneExpectedRich<void>> CheckModifyUserOperations(
      const User& op_user, const Account& account, const std::string& partition,
      const std::vector<crane::grpc::ModifyFieldOperation>& operations,
      bool force, User* res_user, std::string* log);

  std::vector<CraneExpectedRich<void>> CheckAddUserAllowedPartitionNoLock_(
      User* user, const Account& account,
      const std::unordered_set<std::string>& partition_list);
  CraneExpectedRich<void> CheckAndSetUserAllowedPartitionNoLock_(
      const Account& account,
      const std::unordered_set<std::string>& partition_list, User* user);
  std::vector<CraneExpectedRich<void>> CheckAddUserAllowedQosNoLock_(
      User* user, const Account& account, const std::string& partition,
      const std::unordered_set<std::string>& qos_list);
  CraneExpectedRich<void> CheckSetUserAllowedQosNoLock_(
      User* user, const Account& account, const std::string& partition,
      const std::unordered_set<std::string>& qos_list, std::string& default_qos,
      bool force);
  CraneExpected<void> CheckSetUserDefaultQosNoLock_(
      User* user, const std::string& account, const std::string& partition,
      const std::string& qos);
  CraneExpectedRich<void> CheckAndDeleteUserAllowedPartitionNoLock_(
      User* user, const std::string& account, const std::string& partition);
  CraneExpected<void> CheckDeleteUserAllowedQosNoLock_(
      const User& user, const std::string& account,
      const std::string& partition, const std::string& qos, bool force);
  CraneExpectedRich<int64_t> CheckSetUserJobsLimitNoLock_(
      const std::string& account, const std::string& partition,
      const std::string& value, User* res_user);
  CraneExpectedRich<int64_t> CheckSetUserWallLimitNoLock_(
      const std::string& account, const std::string& partition,
      const std::string& value, User* res_user);
  CraneExpectedRich<void> CheckSetUserTresLimitNoLock_(
      const std::string& account, const std::string& partition,
      const std::string& value, User* res_user);

  /* ---------------------------------------------------------------------------
   * ModifyAccount-related functions(no lock)
   * ---------------------------------------------------------------------------
   */
  CraneExpectedRich<void> CheckAndModifyUserDefaultAccountNoLock_(
      const User& op_user, User* user, const std::string& value);
  CraneExpectedRich<void> CheckAndModifyUserAdminLevelNoLock_(
      const User& op_user, User* user, const std::string& value);
  std::vector<CraneExpectedRich<void>> CheckAddAccountAllowedPartitionNoLock_(
      Account* account, const std::unordered_set<std::string>& partition_list);
  std::vector<CraneExpectedRich<void>> CheckAddAccountAllowedQosNoLock_(
      Account* account, const std::unordered_set<std::string>& qos_list);
  CraneExpectedRich<void> CheckSetAccountAllowedPartitionNoLock_(
      const Account& account,
      const std::unordered_set<std::string>& partition_list, bool force);
  CraneExpectedRich<void> CheckSetAccountAllowedQosNoLock_(
      const Account& account, const std::unordered_set<std::string>& qos_list,
      bool force);
  CraneExpectedRich<void> CheckSetAccountDefaultQosNoLock_(
      const Account* account, const std::string& qos);
  CraneExpectedRich<void> CheckDeleteAccountAllowedPartitionNoLock_(
      const Account* account, const std::string& partition, bool force);
  CraneExpectedRich<void> CheckDeleteAccountAllowedQosNoLock_(
      const Account* account, const std::string& qos, bool force);
  CraneExpectedRich<int64_t> CheckSetAccountJobsLimitNoLock_(
      const std::string& partition, const std::string& value,
      Account* res_account);
  CraneExpectedRich<int64_t> CheckSetAccountWallLimitNoLock_(
      const std::string& partition, const std::string& value,
      Account* res_account);
  CraneExpectedRich<void> CheckSetAccountTresLimitNoLock_(
      const std::string& partition, const std::string& value,
      Account* res_account);

  // Compare the user's permission levels for operations.
  CraneExpectedRich<void> CheckIfUserHasHigherPrivThan_(
      const User& op_user, User::AdminLevel admin_level);

  // Determine if the operating user has permissions for the account,
  // e.g. admin or coordinator
  CraneExpectedRich<void> CheckIfUserHasPermOnAccountNoLock_(
      const User& op_user, const std::string& account, bool read_only_priv);

  /**
   * Check whether the operating user has permissions to access the target user.
   * Permissions are granted if any of the following three conditions are met:
   * 1. The operating user is the same as the target user.
   * 2. The operating user's level is higher than the target user's level.
   * 3. The operating user is the coordinator of the target user's account.
   * If the read_only_priv is true, it means the operating user is the
   * coordinator of any target user's account.
   */
  CraneExpectedRich<void> CheckIfUserHasPermOnUserNoLock_(const User& op_user,
                                                          const User* user,
                                                          bool read_only_priv);

  // Determine if the operating user has permissions for a specific account of a
  // particular user.
  // 1. The operating user's permissions are greater than the target user's.
  // 2. The operating user is the coordinator of the account.
  CraneExpectedRich<void> CheckIfUserHasPermOnUserOfAccountNoLock_(
      const User& op_user, const User* user, std::string* account,
      bool read_only_priv);

  CraneExpectedRich<void> CheckPartitionIsAllowedNoLock_(
      const Account* account, const std::string& partition, bool check_parent,
      bool is_user);

  CraneExpectedRich<void> CheckQosIsAllowedNoLock_(const Account* account,
                                                   const std::string& qos,
                                                   bool check_parent,
                                                   bool is_user);

  bool IncQosReferenceCountInDb_(const std::string& name, int num);

  CraneExpected<void> AddUser_(const std::string& actor_name, const User& user,
                               const Account* account, const User* stale_user);

  CraneExpected<void> AddAccount_(const std::string& actor_name,
                                  const Account& account, const Account* parent,
                                  const Account* stale_account);

  CraneExpected<void> AddQos_(const std::string& actor_name, const Qos& qos,
                              const Qos* stale_qos);

  CraneExpected<void> AddWckey_(const Wckey& wckey, const Wckey* stale_wckey,
                                const User* user);

  CraneExpectedRich<void> DeleteUser_(const std::string& actor_name,
                                      const User& user,
                                      const std::string& account);

  CraneExpectedRich<void> DeleteAccount_(const std::string& actor_name,
                                         const Account& account);

  void DeleteAccountSubtreeNoLock_(const std::string& actor_name,
                                   const std::string& account_name,
                                   std::vector<crane::grpc::RichError>& errors);

  CraneExpectedRich<void> DeleteQos_(const std::string& actor_name,
                                     const std::string& name);

  CraneExpectedRich<void> DeleteWckey_(const std::string& name,
                                       const std::string& user_name,
                                       bool to_delete_default);

  CraneExpected<void> SetUserDefaultWckey_(const std::string& new_def_wckey,
                                           const std::string& user);

  CraneExpectedRich<void> CheckAndDeleteUserAllowedQos_(
      User* user, const std::string& qos, const std::string& account,
      const std::string& partition, bool force);
  CraneExpectedRich<void> CheckAndDeleteUserAllowedQosInSinglePartition(
      User* user, const std::string& qos, const std::string& account,
      const std::string& partition, const bool force);
  void SetAccountAllowedPartition_(
      Account* account, std::unordered_set<std::string>& partition_list,
      std::vector<ModifyRecord>* modify_record);
  void SetAccountAllowedQos_(Account* account,
                             std::unordered_set<std::string>& qos_list,
                             std::vector<ModifyRecord>* modify_record);

  CraneExpectedRich<void> BlockUserNoLock_(const std::string& actor_name,
                                           const std::string& name,
                                           const std::string& account,
                                           bool block);

  CraneExpectedRich<void> BlockAccountNoLock_(const std::string& actor_name,
                                              const std::string& name,
                                              bool block);

  void EmplacePartitionResource_(const std::string& partition,
                                 PartitionToLimitMap* partition_to_limit_map);

  bool IsAllowedPartitionOfAnyNodeNoLock_(const Account* account,
                                          const std::string& partition,
                                          int depth = 0);

  bool IsDefaultQosOfAnyNodeNoLock_(const Account* account,
                                    const std::string& qos);
  bool IsDefaultQosOfAnyPartitionNoLock_(const User* user,
                                         const std::string& qos);

  void AddTxnLogToDB_(const std::string& actor_name, const std::string& target,
                      TxnAction action, const std::string& info);

  bool PaternityTestNoLock_(const std::string& parent,
                            const std::string& child);
  bool PaternityTestNoLockDFS_(const std::string& parent,
                               const std::string& child);
  struct WckeyKey {
    std::string name;
    std::string user_name;

    template <typename H>
    friend H AbslHashValue(H h, const WckeyKey& key) {
      return H::combine(std::move(h), key.name, key.user_name);
    }
    bool operator==(const WckeyKey& other) const {
      return name == other.name && user_name == other.user_name;
    }
  };

  struct WcKeyHash {
    std::size_t operator()(const WckeyKey& key) const {
      return absl::Hash<WckeyKey>{}(key);
    }
  };

  std::unordered_map<std::string /*account name*/, std::unique_ptr<Account>>
      m_account_map_;
  util::rw_mutex m_rw_account_mutex_;
  std::unordered_map<std::string /*user name*/, std::unique_ptr<User>>
      m_user_map_;
  util::rw_mutex m_rw_user_mutex_;
  std::unordered_map<std::string /*Qos name*/, std::unique_ptr<Qos>> m_qos_map_;
  absl::flat_hash_map<std::string, absl::flat_hash_set<std::string>>
      m_qos_preempted_by_map_;
  util::rw_mutex m_rw_qos_mutex_;
  std::unordered_map<WckeyKey, std::unique_ptr<Wckey>, WcKeyHash> m_wckey_map_;
  util::rw_mutex m_rw_wckey_mutex_;

  enum class CertIssueDecision {
    kIssueFresh,
    kReplaceUnconfirmed,
    kRejectDuplicate,
  };

  static CertIssueDecision DecideUserCertificateIssuance(const User& user);
  static void PreparePendingCertificateIssuance(User* user,
                                                const std::string& new_serial);
  static void RecordPendingCertificateRevocation(User* user,
                                                 const std::string& serial);
  static bool DrainPendingRevocations(
      User* user, const std::function<bool(const std::string&)>& revoke_fn);
  static bool IsSerialPendingRevocation(const User& user,
                                        const std::string& serial);

  friend class AccountCertificatePolicyTestPeer;
};

}  // namespace Ctld

inline std::unique_ptr<Ctld::AccountManager> g_account_manager;
