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

#include "AccountManager.h"

#include <stdexcept>

#include "Accounting/AccountMetaContainer.h"
#include "Security/VaultClient.h"
#include "protos/PublicDefs.pb.h"
#include "range/v3/algorithm/contains.hpp"

namespace Ctld {

AccountManager::AccountManager() { InitDataMap_(); }

CraneExpected<void> AccountManager::AddUser(uint32_t uid,
                                            const User& new_user) {
  CraneExpectedRich<void> result;

  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::write_lock_guard account_guard(m_rw_account_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error().code());
  const User* op_user = user_result.value();

  result = CheckIfUserHasHigherPrivThan_(*op_user, new_user.admin_level);
  if (!result) return std::unexpected{result.error().code()};

  if (!IsValidEntityName(new_user.name))
    return std::unexpected(CraneErrCode::ERR_INVALID_USERNAME);

  // User must specify an account
  if (new_user.default_account.empty())
    return std::unexpected(CraneErrCode::ERR_NO_ACCOUNT_SPECIFIED);

  const std::string& object_account = new_user.default_account;
  const std::string& name = new_user.name;

  // Avoid duplicate insertion
  const User* stale_user = GetUserInfoNoLock_(name);
  if (stale_user && !stale_user->deleted) {
    if (stale_user->account_to_attrs_map.contains(object_account))
      return std::unexpected(CraneErrCode::ERR_USER_ALREADY_EXISTS);
    result = CheckIfUserHasHigherPrivThan_(*op_user, stale_user->admin_level);
    if (!result) return std::unexpected{result.error().code()};
  }

  // Check whether the account exists
  const Account* account = GetExistedAccountInfoNoLock_(object_account);
  if (!account) return std::unexpected(CraneErrCode::ERR_INVALID_ACCOUNT);

  // Check if user's allowed partition is a subset of parent's allowed
  // partition
  for (const auto& [partition, qos] :
       new_user.account_to_attrs_map.at(object_account)
           .allowed_partition_qos_map) {
    result = CheckPartitionIsAllowedNoLock_(account, partition, false, true);
    if (!result) return std::unexpected{result.error().code()};
  }

  return AddUser_(op_user->name, new_user, account, stale_user);
}

CraneExpected<void> AccountManager::AddAccount(uint32_t uid,
                                               const Account& new_account) {
  std::string actor_name;
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    util::read_lock_guard account_guard(m_rw_account_mutex_);
    CraneExpectedRich<void> result;
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error().code());
    const User* op_user = user_result.value();
    // When creating an account without a parent, the permission level of
    // op_user must be Operator or higher.
    if (new_account.parent_account.empty())
      result = CheckIfUserHasHigherPrivThan_(*op_user, User::None);
    else {
      result = CheckIfUserHasPermOnAccountNoLock_(
          *op_user, new_account.parent_account, false);
      if (!result && result.error().code() == CraneErrCode::ERR_INVALID_ACCOUNT)
        return std::unexpected(CraneErrCode::ERR_INVALID_PARENT_ACCOUNT);
    }
    if (!result) return std::unexpected{result.error().code()};
    actor_name = op_user->name;
  }

  util::write_lock_guard account_guard(m_rw_account_mutex_);
  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  const std::string& name = new_account.name;
  if (!IsValidEntityName(name))
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  // Avoid duplicate insertion
  const Account* stale_account = GetAccountInfoNoLock_(name);
  if (stale_account && !stale_account->deleted)
    return std::unexpected(CraneErrCode::ERR_ACCOUNT_ALREADY_EXISTS);

  const Account* find_parent = nullptr;
  if (!new_account.parent_account.empty()) {
    // Check whether the account's parent account exists
    find_parent = GetExistedAccountInfoNoLock_(new_account.parent_account);
    if (!find_parent)
      return std::unexpected(CraneErrCode::ERR_INVALID_PARENT_ACCOUNT);

    // check allowed partition authority
    for (const auto& par : new_account.allowed_partition) {
      if (!ranges::contains(find_parent->allowed_partition, par))  // not find
        return std::unexpected(
            CraneErrCode::ERR_PARENT_ACCOUNT_PARTITION_MISSING);
    }

    // check allowed qos list authority
    for (const auto& qos : new_account.allowed_qos_list) {
      if (!ranges::contains(find_parent->allowed_qos_list, qos))  // not find
        return std::unexpected(CraneErrCode::ERR_PARENT_ACCOUNT_QOS_MISSING);
    }
  } else {  // No parent account
    // Check whether partitions exists
    for (const auto& p : new_account.allowed_partition) {
      if (!g_config.Partitions.contains(p)) {
        return std::unexpected(CraneErrCode::ERR_INVALID_PARTITION);
      }
    }

    for (const auto& qos : new_account.allowed_qos_list) {
      const Qos* find_qos = GetExistedQosInfoNoLock_(qos);
      if (!find_qos) return std::unexpected(CraneErrCode::ERR_INVALID_QOS);
    }
  }

  // Check if default_qos is in allowed_qos_list.
  if (!new_account.default_qos.empty()) {
    if (!ranges::contains(new_account.allowed_qos_list,
                          new_account.default_qos))
      return std::unexpected(CraneErrCode::ERR_DEFAULT_QOS_NOT_INHERITED);
  }

  return AddAccount_(actor_name, new_account, find_parent, stale_account);
}

CraneExpected<void> AccountManager::AddQos(uint32_t uid, const Qos& new_qos) {
  std::string actor_name;
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error().code());
    const User* op_user = user_result.value();

    auto result = CheckIfUserHasHigherPrivThan_(*op_user, User::None);
    if (!result) return std::unexpected{result.error().code()};
    actor_name = op_user->name;
  }

  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  if (!IsValidEntityName(new_qos.name))
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);

  const Qos* find_qos = GetQosInfoNoLock_(new_qos.name);

  // Avoid duplicate insertion
  if (find_qos && !find_qos->deleted)
    return std::unexpected(CraneErrCode::ERR_DB_QOS_ALREADY_EXISTS);

  for (const auto& preempt_qos_name : new_qos.preempt) {
    if (preempt_qos_name == new_qos.name)
      return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
    if (!GetExistedQosInfoNoLock_(preempt_qos_name))
      return std::unexpected(CraneErrCode::ERR_INVALID_QOS);
  }

  if (new_qos.preempt_mode != crane::grpc::PREEMPT_MODE_OFF &&
      new_qos.preempt_mode != crane::grpc::PREEMPT_MODE_CANCEL)
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);

  auto preempt_check_result = CheckQosPreemptAcyclicNoLock_(new_qos);
  if (!preempt_check_result)
    return std::unexpected(preempt_check_result.error().code());

  return AddQos_(actor_name, new_qos, find_qos);
}

CraneExpected<void> AccountManager::AddUserWckey(uint32_t uid,
                                                 const Wckey& new_wckey) {
  if (new_wckey.name.empty())
    return std::unexpected(CraneErrCode::ERR_INVALID_WCKEY);
  if (!IsValidEntityName(new_wckey.name))
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  util::write_lock_guard user_guard(m_rw_user_mutex_);
  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error().code());
  const User* op_user = user_result.value();

  const User* user_exist = GetExistedUserInfoNoLock_(new_wckey.user_name);
  if (user_exist == nullptr) {
    return std::unexpected(CraneErrCode::ERR_INVALID_USER);
  }

  if (op_user->uid != 0) {
    auto result =
        CheckIfUserHasHigherPrivThan_(*op_user, user_exist->admin_level);
    if (!result) return std::unexpected{result.error().code()};
  }

  util::write_lock_guard wckey_guard(m_rw_wckey_mutex_);
  // validate user existence under write lock
  const Wckey* find_wckey =
      GetWckeyInfoNoLock_(new_wckey.name, new_wckey.user_name);
  // Avoid duplicate insertion
  if (find_wckey && !find_wckey->deleted)
    return std::unexpected(CraneErrCode::ERR_WCKEY_ALREADY_EXISTS);

  return AddWckey_(new_wckey, find_wckey, user_exist);
}

CraneExpectedRich<void> AccountManager::DeleteUser(uint32_t uid,
                                                   const std::string& name,
                                                   const std::string& account) {
  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::write_lock_guard account_guard(m_rw_account_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected{user_result.error()};
  const User* op_user = user_result.value();

  const User* user = GetExistedUserInfoNoLock_(name);
  if (!user)
    return std::unexpected{FormatRichErr(CraneErrCode::ERR_INVALID_USER, name)};

  auto result = CheckIfUserHasHigherPrivThan_(*op_user, user->admin_level);
  if (!result) return result;
  // The provided account is invalid.
  if (!account.empty() && !user->account_to_attrs_map.contains(account))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_USER_ACCOUNT_MISMATCH,
                      fmt::format("user: {}, account: {}", name, account))};

  if (g_account_meta_container->UserHasJob(user->name))
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_USER_HAS_JOB,
                                         fmt::format("user: {}", name)));

  return DeleteUser_(op_user->name, *user, account);
}

CraneExpectedRich<void> AccountManager::DeleteAccount(uint32_t uid,
                                                      const std::string& name) {
  std::string actor_name;
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    util::read_lock_guard account_guard(m_rw_account_mutex_);

    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected{user_result.error()};
    const User* op_user = user_result.value();

    auto result = CheckIfUserHasPermOnAccountNoLock_(*op_user, name, false);
    if (!result) return result;
    actor_name = op_user->name;
  }

  util::write_lock_guard account_guard(m_rw_account_mutex_);
  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  const Account* account = GetExistedAccountInfoNoLock_(name);
  if (!account)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_INVALID_ACCOUNT, account->name)};

  // Cannot delete because there are child nodes.
  if (!account->child_accounts.empty() || !account->users.empty())
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_ACCOUNT_HAS_CHILDREN, account->name)};

  return DeleteAccount_(actor_name, *account);
}

CraneExpectedRich<void> AccountManager::DeleteQos(uint32_t uid,
                                                  const std::string& name) {
  std::string actor_name;
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected{user_result.error()};
    const User* op_user = user_result.value();

    auto result = CheckIfUserHasHigherPrivThan_(*op_user, User::None);
    if (!result) return result;
    actor_name = op_user->name;
  }

  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  const Qos* qos = GetExistedQosInfoNoLock_(name);
  if (!qos)
    return std::unexpected{FormatRichErr(CraneErrCode::ERR_INVALID_QOS, name)};

  // Cannot delete because the QoS is still in use.
  if (qos->reference_count != 0)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_QOS_REFERENCES_EXIST, name)};

  return DeleteQos_(actor_name, name);
}

std::vector<crane::grpc::RichError> AccountManager::PurgeAllAccounts(
    uint32_t uid) {
  std::vector<crane::grpc::RichError> errors;
  std::string actor_name;

  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return errors;
    actor_name = user_result.value()->name;
  }

  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::write_lock_guard account_guard(m_rw_account_mutex_);
  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  // Find top-level accounts and delete each subtree (post-order).
  // Skip the default ROOT account (and its root user) — it's the
  // bootstrap account for uid=0 and must remain for authentication.
  std::vector<std::string> top_accounts;
  for (const auto& [name, acct_ptr] : m_account_map_) {
    if (!acct_ptr->deleted && acct_ptr->parent_account.empty() &&
        name != "ROOT") {
      top_accounts.push_back(name);
    }
  }

  for (const auto& acct : top_accounts) {
    DeleteAccountSubtreeNoLock_(actor_name, acct, errors);
  }

  return errors;
}

std::vector<crane::grpc::RichError> AccountManager::PurgeAllQos(uint32_t uid) {
  std::vector<crane::grpc::RichError> errors;
  std::string actor_name;

  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return errors;
    actor_name = user_result.value()->name;
  }

  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  // Skip the default UNLIMITED QoS — it's the bootstrap QoS for the
  // ROOT account and is referenced by kUnlimitedQosName.
  std::vector<std::string> qos_names;
  for (const auto& [name, qos_ptr] : m_qos_map_) {
    if (!qos_ptr->deleted && name != kUnlimitedQosName)
      qos_names.emplace_back(name);
  }
  for (const auto& name : qos_names) {
    auto res = DeleteQos_(actor_name, name);
    if (!res) {
      errors.push_back(res.error());
    }
  }

  return errors;
}

std::vector<crane::grpc::RichError> AccountManager::PurgeAllWckeys(
    uint32_t uid) {
  std::vector<crane::grpc::RichError> errors;

  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::write_lock_guard wckey_guard(m_rw_wckey_mutex_);

  // Collect non-deleted wckeys, skip root user's wckeys
  std::vector<std::pair<std::string, std::string>> wckey_pairs;
  for (const auto& [key, wckey_ptr] : m_wckey_map_) {
    if (!wckey_ptr->deleted && key.user_name != "root") {
      wckey_pairs.emplace_back(key.name, key.user_name);
    }
  }

  for (const auto& [name, user_name] : wckey_pairs) {
    auto res = DeleteWckey_(name, user_name, true);
    if (!res) errors.push_back(res.error());
  }

  return errors;
}

CraneExpectedRich<void> AccountManager::DeleteWckey(
    uint32_t uid, const std::string& name, const std::string& user_name,
    bool force) {
  util::write_lock_guard user_guard(m_rw_user_mutex_);
  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error());
  const User* op_user = user_result.value();

  const User* p_target_user = GetExistedUserInfoNoLock_(user_name);
  if (!p_target_user)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_USER, user_name));

  if (op_user->uid != 0) {
    auto result =
        CheckIfUserHasHigherPrivThan_(*op_user, p_target_user->admin_level);
    if (!result) return result;
  }

  bool to_delete_default = false;
  if (!force && p_target_user->default_wckey == name) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_DEL_DEFAULT_WCKEY, name));
  } else if (force && p_target_user->default_wckey == name) {
    to_delete_default = true;
  }

  util::write_lock_guard wckey_guard(m_rw_wckey_mutex_);
  const Wckey* wckey = GetExistedWckeyInfoNoLock_(name, user_name);
  if (!wckey)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_WCKEY, name));

  return DeleteWckey_(name, user_name, to_delete_default);
}

AccountManager::UserMutexSharedPtr AccountManager::GetExistedUserInfo(
    const std::string& name) {
  m_rw_user_mutex_.lock_shared();

  const User* user = GetExistedUserInfoNoLock_(name);
  if (!user) {
    m_rw_user_mutex_.unlock_shared();
    return UserMutexSharedPtr{nullptr};
  }

  return UserMutexSharedPtr{user, &m_rw_user_mutex_};
}

AccountManager::UserMapMutexSharedPtr AccountManager::GetAllUserInfo() {
  m_rw_user_mutex_.lock_shared();

  if (m_user_map_.empty()) {
    m_rw_user_mutex_.unlock_shared();
    return UserMapMutexSharedPtr{nullptr};
  }

  return UserMapMutexSharedPtr{&m_user_map_, &m_rw_user_mutex_};
}

AccountManager::AccountMutexSharedPtr AccountManager::GetExistedAccountInfo(
    const std::string& name) {
  m_rw_account_mutex_.lock_shared();

  const Account* account = GetExistedAccountInfoNoLock_(name);
  if (!account) {
    m_rw_account_mutex_.unlock_shared();
    return AccountMutexSharedPtr{nullptr};
  }

  return AccountMutexSharedPtr{account, &m_rw_account_mutex_};
}

AccountManager::AccountMapMutexSharedPtr AccountManager::GetAllAccountInfo() {
  m_rw_account_mutex_.lock_shared();

  if (m_account_map_.empty()) {
    m_rw_account_mutex_.unlock_shared();
    return AccountMapMutexSharedPtr{nullptr};
  }

  return AccountMapMutexSharedPtr{&m_account_map_, &m_rw_account_mutex_};
}

AccountManager::QosMutexSharedPtr AccountManager::GetExistedQosInfo(
    const std::string& name) {
  m_rw_qos_mutex_.lock_shared();

  const Qos* qos = GetExistedQosInfoNoLock_(name);
  if (!qos) {
    m_rw_qos_mutex_.unlock_shared();
    return QosMutexSharedPtr{nullptr};
  }

  return QosMutexSharedPtr{qos, &m_rw_qos_mutex_};
}

AccountManager::QosMapMutexSharedPtr AccountManager::GetAllQosInfo() {
  m_rw_qos_mutex_.lock_shared();

  if (m_qos_map_.empty()) {
    m_rw_qos_mutex_.unlock_shared();
    return QosMapMutexSharedPtr{nullptr};
  }

  return QosMapMutexSharedPtr{&m_qos_map_, &m_rw_qos_mutex_};
}

CraneExpected<std::string> AccountManager::GetExistedDefaultWckeyName(
    const std::string& user_name) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);

  const User* user = GetExistedUserInfoNoLock_(user_name);
  if (!user) return std::unexpected(CraneErrCode::ERR_INVALID_USER);
  if (user->default_wckey.empty())
    return std::unexpected(CraneErrCode::ERR_NO_DEFAULT_WCKEY);

  return user->default_wckey;
}

AccountManager::WckeyMutexSharedPtr AccountManager::GetExistedWckeyInfo(
    const std::string& name, const std::string& user_name) {
  m_rw_wckey_mutex_.lock_shared();

  const Wckey* wckey = GetExistedWckeyInfoNoLock_(name, user_name);
  if (!wckey) {
    m_rw_wckey_mutex_.unlock_shared();
    return WckeyMutexSharedPtr{nullptr};
  }

  return WckeyMutexSharedPtr{wckey, &m_rw_wckey_mutex_};
}

CraneExpectedRich<std::set<User>> AccountManager::QueryAllUserInfo(
    uint32_t uid) {
  std::set<User> res_user_set;

  util::read_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error());
  const User* op_user = user_result.value();

  // Operators and above can query all users.
  if (CheckIfUserHasHigherPrivThan_(*op_user, User::None)) {
    // The rules for querying user information are the same as those for
    // querying accounts
    for (const auto& user : m_user_map_ | std::views::values) {
      if (user->deleted) continue;
      res_user_set.emplace(*user);
    }
  } else {
    util::read_lock_guard account_guard(m_rw_account_mutex_);
    std::queue<std::string> queue;
    for (const auto& acct : op_user->account_to_attrs_map | std::views::keys) {
      queue.push(acct);
      while (!queue.empty()) {
        std::string father = queue.front();
        for (const auto& user : m_account_map_.at(father)->users) {
          res_user_set.emplace(*(m_user_map_.at(user)));
        }
        queue.pop();
        for (const auto& child : m_account_map_.at(father)->child_accounts) {
          queue.push(child);
        }
      }
    }
  }

  return res_user_set;
}

CraneExpected<std::vector<Wckey>> AccountManager::QueryAllWckeyInfo(
    uint32_t uid, std::unordered_set<std::string> wckey_list) {
  std::vector<Wckey> res_wckey_list;

  util::read_lock_guard wckey_guard(m_rw_wckey_mutex_);
  util::read_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error().code());
  const User* op_user = user_result.value();

  // Operators and above can query all wckeys.
  if (CheckIfUserHasHigherPrivThan_(*op_user, User::None)) {
    if (wckey_list.empty()) {
      for (const auto& wckey : m_wckey_map_ | std::views::values) {
        if (wckey->deleted) continue;
        res_wckey_list.emplace_back(*wckey);
      }
    } else {
      for (const auto& wckey : m_wckey_map_ | std::views::values) {
        if (wckey->deleted) continue;
        if (wckey_list.contains(wckey->name))
          res_wckey_list.emplace_back(*wckey);
      }
    }
  } else {
    return std::unexpected(CraneErrCode::ERR_PERMISSION_USER);
  }

  return res_wckey_list;
}

CraneExpectedRich<User> AccountManager::QueryUserInfo(
    uint32_t uid, const std::string& username) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error());
  const User* op_user = user_result.value();

  // Query the specified user information.
  util::read_lock_guard account_guard(m_rw_account_mutex_);

  const User* user = GetExistedUserInfoNoLock_(username);
  if (!user)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_USER, username));

  auto result = CheckIfUserHasPermOnUserNoLock_(*op_user, user, true);
  if (!result) return std::unexpected(result.error());

  return *user;
}

CraneExpectedRich<std::set<Account>> AccountManager::QueryAllAccountInfo(
    uint32_t uid) {
  User res_user;
  std::set<Account> res_account_set;

  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    util::read_lock_guard account_guard(m_rw_account_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error());
    res_user = *user_result.value();
  }

  util::read_lock_guard account_guard(m_rw_account_mutex_);

  if (CheckIfUserHasHigherPrivThan_(res_user, User::None)) {
    // If an administrator user queries account information, all
    // accounts are returned, variable user_account not used
    for (const auto& account : m_account_map_ | std::views::values) {
      if (account->deleted) continue;
      res_account_set.emplace(*account);
    }
  } else {
    // Otherwise, only all sub-accounts under your own accounts will be
    // returned
    std::queue<std::string> queue;
    for (const auto& acct : res_user.account_to_attrs_map | std::views::keys) {
      // Z->A->B--->C->E
      //    |->D    |->F
      // If we query account C, [Z,A,B,C,E,F] is included.
      std::string p_name = m_account_map_.at(acct)->parent_account;
      while (!p_name.empty()) {
        res_account_set.emplace(*(m_account_map_.at(p_name)));
        p_name = m_account_map_.at(p_name)->parent_account;
      }

      queue.push(acct);
      while (!queue.empty()) {
        std::string father = queue.front();
        const auto& account_content = m_account_map_.at(father);
        res_account_set.emplace(*(account_content));
        queue.pop();
        for (const auto& child : account_content->child_accounts) {
          queue.push(child);
        }
      }
    }
  }

  return res_account_set;
}

CraneExpectedRich<Account> AccountManager::QueryAccountInfo(
    uint32_t uid, const std::string& account) {
  User res_user;

  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    util::read_lock_guard account_guard(m_rw_account_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error());
    res_user = *user_result.value();
  }

  util::read_lock_guard account_guard(m_rw_account_mutex_);

  const Account* account_ptr = GetAccountInfoNoLock_(account);
  auto result = CheckIfUserHasPermOnAccountNoLock_(res_user, account, true);
  if (!result) return std::unexpected{result.error()};

  return *account_ptr;
}

CraneExpectedRich<std::set<Qos>> AccountManager::QueryAllQosInfo(uint32_t uid) {
  User res_user;

  std::set<Qos> res_qos_set;

  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error());
    const User* op_user = user_result.value();
    res_user = *op_user;
  }

  util::read_lock_guard qos_guard(m_rw_qos_mutex_);

  if (CheckIfUserHasHigherPrivThan_(res_user, User::None)) {
    for (const auto& qos : m_qos_map_ | std::views::values) {
      if (qos->deleted) continue;
      res_qos_set.emplace(*qos);
    }
  } else {
    for (const auto& item :
         res_user.account_to_attrs_map | std::views::values) {
      for (const auto& part_qos_map :
           item.allowed_partition_qos_map | std::views::values) {
        for (const auto& qos : part_qos_map.second) {
          res_qos_set.emplace(*(m_qos_map_.at(qos)));
        }
      }
    }
  }

  return res_qos_set;
}

CraneExpectedRich<Qos> AccountManager::QueryQosInfo(uint32_t uid,
                                                    const std::string& qos) {
  User res_user;

  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error());
    const User* op_user = user_result.value();
    res_user = *op_user;
  }

  util::read_lock_guard qos_guard(m_rw_qos_mutex_);

  const Qos* qos_ptr = GetExistedQosInfoNoLock_(qos);
  if (!qos_ptr)
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_QOS, qos));

  if (res_user.admin_level < User::Operator) {
    bool found = false;
    for (const auto& item :
         res_user.account_to_attrs_map | std::views::values) {
      for (const auto& part_qos_map :
           item.allowed_partition_qos_map | std::views::values) {
        found = std::ranges::contains(part_qos_map.second, qos);
      }
    }
    if (!found)
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_QOS_MISSING, qos));
  }

  return *qos_ptr;
}

std::vector<CraneExpectedRich<void>>
AccountManager::CheckModifyAccountOperations(
    Account* account, const std::string& partition,
    const std::vector<crane::grpc::ModifyFieldOperation>& operations,
    std::string* log, std::vector<ModifyRecord>* modify_record, bool force) {
  std::vector<CraneExpectedRich<void>> rich_error_list;
  for (const auto& operation : operations) {
    if (operation.type() == crane::grpc::OperationType::Overwrite &&
        operation.modify_field() == crane::grpc::ModifyField::Partition) {
      std::unordered_set<std::string> partition_list(
          operation.value_list().begin(), operation.value_list().end());

      auto rich_result = CheckSetAccountAllowedPartitionNoLock_(
          *account, partition_list, force);
      if (!rich_result) {
        if (rich_result.error().description().empty())
          rich_result.error().set_description(
              absl::StrJoin(operation.value_list(), ","));
        rich_error_list.emplace_back(rich_result);
        continue;
      }
      SetAccountAllowedPartition_(account, partition_list, modify_record);
      *log += fmt::format("Set: partition_list: {}\n",
                          fmt::join(partition_list, ","));
    } else if (operation.type() == crane::grpc::OperationType::Overwrite &&
               operation.modify_field() == crane::grpc::ModifyField::Qos) {
      std::unordered_set<std::string> qos_list(operation.value_list().begin(),
                                               operation.value_list().end());
      auto rich_result =
          CheckSetAccountAllowedQosNoLock_(*account, qos_list, force);
      if (!rich_result) {
        if (rich_result.error().description().empty())
          rich_result.error().set_description(
              absl::StrJoin(operation.value_list(), ","));
        rich_error_list.emplace_back(rich_result);
        continue;
      }
      SetAccountAllowedQos_(account, qos_list, modify_record);
      *log += fmt::format("Set: qos_list: {}\n", fmt::join(qos_list, ","));
    } else {
      std::unordered_set<std::string> value_list(operation.value_list().begin(),
                                                 operation.value_list().end());
      switch (operation.type()) {
      case crane::grpc::OperationType::Add: {
        switch (operation.modify_field()) {
        case ModifyField::Partition: {
          auto rich_result_list =
              CheckAddAccountAllowedPartitionNoLock_(account, value_list);
          if (!rich_result_list.empty()) {
            rich_error_list.insert(rich_error_list.end(),
                                   rich_result_list.begin(),
                                   rich_result_list.end());
            continue;
          }

          for (const auto partition_item : value_list) {
            account->allowed_partition.emplace_back(partition_item);
          }
          *log += fmt::format("Add: partition_list: {}\n",
                              fmt::join(value_list, ","));
          break;
        }
        case ModifyField::Qos: {
          auto rich_result_list =
              CheckAddAccountAllowedQosNoLock_(account, value_list);
          if (!rich_result_list.empty()) {
            rich_error_list.insert(rich_error_list.end(),
                                   rich_result_list.begin(),
                                   rich_result_list.end());
            continue;
          }

          for (const auto qos : value_list) {
            if (account->default_qos.empty()) {
              account->default_qos = qos;
            }
            account->allowed_qos_list.emplace_back(qos);
            modify_record->emplace_back(qos, ModifyField::Qos,
                                        std::optional<int>(1));
          }
          *log +=
              fmt::format("Add: qos_list: {}\n", fmt::join(value_list, ","));
          break;
        }
        default: {
          std::unreachable();
        }
        }
        break;
      }
      case crane::grpc::OperationType::Overwrite: {
        switch (operation.modify_field()) {
        case crane::grpc::ModifyField::Description: {
          auto val = operation.value_list()[0];
          account->description = val;
          *log += fmt::format("description: {}\n", val);
          break;
        }
        case crane::grpc::ModifyField::DefaultQos: {
          auto val = operation.value_list()[0];
          auto result = CheckSetAccountDefaultQosNoLock_(account, val);
          if (!result) {
            rich_error_list.emplace_back(result);
            continue;
          }
          account->default_qos = val;
          *log += fmt::format("default_qos: {}\n", val);
          break;
        }
        case ModifyField::MaxSubmitJobs: {
          auto rich_result = CheckSetAccountJobsLimitNoLock_(
              partition, operation.value_list()[0], account);
          if (!rich_result) {
            rich_error_list.emplace_back(std::unexpected{rich_result.error()});
            continue;
          }
          account->partition_to_limit_map[partition].max_submit_jobs =
              rich_result.value();
          *log += fmt::format("partition: {} max_submit_jobs: {}\n", partition,
                              operation.value_list()[0]);
          break;
        }
        case ModifyField::MaxJobs: {
          auto rich_result = CheckSetAccountJobsLimitNoLock_(
              partition, operation.value_list()[0], account);
          if (!rich_result) {
            rich_error_list.emplace_back(std::unexpected{rich_result.error()});
            continue;
          }
          account->partition_to_limit_map[partition].max_jobs =
              rich_result.value();
          *log += fmt::format("partition: {} max_jobs: {}\n", partition,
                              operation.value_list()[0]);
          break;
        }
        case ModifyField::MaxWall: {
          auto rich_result = CheckSetAccountWallLimitNoLock_(
              partition, operation.value_list()[0], account);
          if (!rich_result) {
            rich_error_list.emplace_back(std::unexpected{rich_result.error()});
            continue;
          }
          account->partition_to_limit_map[partition].max_wall =
              absl::Seconds(rich_result.value());
          *log += fmt::format("partition: {} max_wall: {}\n", partition,
                              operation.value_list()[0]);
          break;
        }
        case ModifyField::MaxWallDurationPerJob: {
          auto rich_result = CheckSetAccountWallLimitNoLock_(
              partition, operation.value_list()[0], account);
          if (!rich_result) {
            rich_error_list.emplace_back(std::unexpected{rich_result.error()});
            continue;
          }
          account->partition_to_limit_map[partition].max_wall_duration_per_job =
              absl::Seconds(rich_result.value());
          *log += fmt::format("partition: {} max_wall_duration_per_job: {}\n",
                              partition, operation.value_list()[0]);
          break;
        }
        case ModifyField::MaxTres: {
          auto val = absl::StrJoin(operation.value_list(), ",");
          auto rich_result =
              CheckSetAccountTresLimitNoLock_(partition, val, account);
          if (!rich_result) {
            rich_error_list.emplace_back(std::unexpected{rich_result.error()});
            continue;
          }
          if (!util::ConvertStringToResourceView(
                  val, &account->partition_to_limit_map[partition].max_tres)) {
            rich_error_list.emplace_back(std::unexpected{FormatRichErr(
                CraneErrCode::ERR_CONVERT_TO_RESOURCE_VIEW, val)});
            continue;
          }
          *log += fmt::format("partition: {} max_tres: {}\n", partition, val);
          break;
        }
        case ModifyField::MaxTresPerJob: {
          auto val = absl::StrJoin(operation.value_list(), ",");
          auto rich_result =
              CheckSetAccountTresLimitNoLock_(partition, val, account);
          if (!rich_result) {
            rich_error_list.emplace_back(std::unexpected{rich_result.error()});
            continue;
          }
          if (!util::ConvertStringToResourceView(
                  val, &account->partition_to_limit_map[partition]
                            .max_tres_per_job)) {
            rich_error_list.emplace_back(std::unexpected{FormatRichErr(
                CraneErrCode::ERR_CONVERT_TO_RESOURCE_VIEW, val)});
            continue;
          }
          *log += fmt::format("partition: {} max_tres_per_job: {}\n", partition,
                              val);
          break;
        }

        default:
          std::unreachable();
        }
        break;
      }
      case crane::grpc::OperationType::Delete: {
        switch (operation.modify_field()) {
        case crane::grpc::ModifyField::Partition: {
          for (const auto partition : value_list) {
            auto result = CheckDeleteAccountAllowedPartitionNoLock_(
                account, partition, force);
            if (!result) {
              rich_error_list.emplace_back(result);
              continue;
            }
            modify_record->emplace_back(partition, ModifyField::Partition,
                                        std::nullopt);
            account->allowed_partition.remove(partition);
            account->partition_to_limit_map.erase(partition);
          }
          *log += fmt::format("Del: partition_list: {}\n",
                              fmt::join(value_list, ","));
          break;
        }

        case crane::grpc::ModifyField::Qos: {
          for (const auto qos : value_list) {
            auto result =
                CheckDeleteAccountAllowedQosNoLock_(account, qos, force);
            if (!result) {
              rich_error_list.emplace_back(result);
              continue;
            }

            modify_record->emplace_back(qos, ModifyField::Qos, std::nullopt);
            account->allowed_qos_list.remove(qos);
            if (account->default_qos == qos) {
              account->default_qos = account->allowed_qos_list.empty()
                                         ? ""
                                         : account->allowed_qos_list.front();
            }
          }

          *log +=
              fmt::format("Del: qos_list: {}\n", fmt::join(value_list, ","));
          break;
        }

        default:
          std::unreachable();
        }
        break;
      }
      default:
        std::unreachable();
      }
    }
  }

  return rich_error_list;
}

std::vector<CraneExpectedRich<void>> AccountManager::ModifyAccount(
    uint32_t uid, const std::string& account_name, const std::string& partition,
    const std::vector<crane::grpc::ModifyFieldOperation>& operations,
    bool force) {
  std::vector<CraneExpectedRich<void>> rich_error_list;

  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::write_lock_guard account_guard(m_rw_account_mutex_);
  util::write_lock_guard qos_guard(m_rw_qos_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) {
    rich_error_list.emplace_back(std::unexpected{user_result.error()});
    return rich_error_list;
  }

  const User* op_user = user_result.value();

  const Account* account = GetExistedAccountInfoNoLock_(account_name);
  if (!account) {
    rich_error_list.emplace_back(std::unexpected{
        FormatRichErr(CraneErrCode::ERR_INVALID_ACCOUNT, account_name)});
    return rich_error_list;
  }

  auto result =
      CheckIfUserHasPermOnAccountNoLock_(*op_user, account_name, false);
  if (!result) {
    rich_error_list.emplace_back(result);
    return rich_error_list;
  }
  std::string actor_name = op_user->name;

  Account res_account(*account);
  std::string log = "";
  std::vector<ModifyRecord> modify_record;
  // check operations validity
  auto check_result = CheckModifyAccountOperations(
      &res_account, partition, operations, &log, &modify_record, force);
  if (!check_result.empty()) {
    return check_result;
  }
  // Accumulate every cascade on one copy per identity. The same user can
  // occur in several accounts and in several QoS deletion records.
  std::unordered_map<std::string, std::unique_ptr<Account>> changed_accounts;
  std::unordered_map<std::string, std::unique_ptr<User>> changed_users;
  std::unordered_map<std::string, int> qos_reference_deltas;

  auto account_copy = [&](const std::string& name) -> Account& {
    auto it = changed_accounts.find(name);
    if (it != changed_accounts.end()) return *it->second;
    const auto* original = GetExistedAccountInfoNoLock_(name);
    if (!original)
      throw std::runtime_error(
          fmt::format("Cascade account '{}' not found", name));
    return *changed_accounts.emplace(name, std::make_unique<Account>(*original))
                .first->second;
  };
  auto user_copy = [&](const std::string& name) -> User& {
    auto it = changed_users.find(name);
    if (it != changed_users.end()) return *it->second;
    const auto* original = GetExistedUserInfoNoLock_(name);
    if (!original)
      throw std::runtime_error(
          fmt::format("Cascade user '{}' not found", name));
    return *changed_users.emplace(name, std::make_unique<User>(*original))
                .first->second;
  };

  try {
    auto cascade = [&](auto&& self, const std::string& name, ModifyField field,
                       const std::string& value) -> void {
      auto& copy = account_copy(name);
      auto& allowed = field == ModifyField::Qos ? copy.allowed_qos_list
                                                : copy.allowed_partition;
      if (!ranges::contains(allowed, value)) return;
      for (const auto& child : copy.child_accounts)
        self(self, child, field, value);
      for (const auto& username : copy.users) {
        auto& user = user_copy(username);
        auto attrs = user.account_to_attrs_map.find(name);
        if (attrs == user.account_to_attrs_map.end())
          throw std::runtime_error(fmt::format(
              "Cascade user '{}' is not in account '{}'", username, name));
        if (field == ModifyField::Partition) {
          attrs->second.allowed_partition_qos_map.erase(value);
          attrs->second.partition_to_limit_map.erase(value);
        } else {
          for (auto& [partition, qos] :
               attrs->second.allowed_partition_qos_map) {
            qos.second.remove(value);
            if (qos.first == value)
              qos.first = qos.second.empty() ? "" : qos.second.front();
          }
        }
      }
      allowed.remove(value);
      if (field == ModifyField::Partition) {
        copy.partition_to_limit_map.erase(value);
      } else if (copy.default_qos == value) {
        copy.default_qos = allowed.empty() ? "" : allowed.front();
      }
    };

    // Keep deletion/addition order: adding permission back to the target does
    // not restore permissions already removed from its descendants or users.
    for (const auto& [name, field, val] : modify_record) {
      if (field == ModifyField::Partition || !val) {
        cascade(cascade, account_name, field, name);
      } else {
        auto& allowed = account_copy(account_name).allowed_qos_list;
        if (!ranges::contains(allowed, name)) allowed.emplace_back(name);
      }
    }
    // Include explicit default, description and partition-limit operations.
    account_copy(account_name) = std::move(res_account);

    // References count account associations, not users or partitions.
    for (const auto& [name, copy] : changed_accounts) {
      const auto& original = *m_account_map_.at(name);
      std::unordered_set<std::string> before(original.allowed_qos_list.begin(),
                                             original.allowed_qos_list.end());
      std::unordered_set<std::string> after(copy->allowed_qos_list.begin(),
                                            copy->allowed_qos_list.end());
      for (const auto& qos : before)
        if (!after.contains(qos)) --qos_reference_deltas[qos];
      for (const auto& qos : after)
        if (!before.contains(qos)) ++qos_reference_deltas[qos];
    }
    Txn txn;
    txn.creation_time = ToUnixSeconds(absl::Now());
    txn.actor = actor_name;
    txn.target = account_name;
    txn.action = TxnAction::ModifyAccount;
    txn.info = log;

    // with_transaction can replay this callback. It must only read the
    // accumulated result; no plans or live maps are modified before commit.
    bool committed =
        g_db_client->CommitTransaction([&](mongocxx::client_session* session) {
          for (const auto& [name, copy] : changed_accounts)
            if (!g_db_client->UpdateAccount(*copy))
              throw std::runtime_error(
                  fmt::format("Failed to update account '{}'", name));
          for (const auto& [name, copy] : changed_users)
            if (!g_db_client->UpdateUser(*copy))
              throw std::runtime_error(
                  fmt::format("Failed to update user '{}'", name));
          for (const auto& [name, delta] : qos_reference_deltas)
            if (delta != 0 && !IncQosReferenceCountInDb_(name, delta))
              throw std::runtime_error(
                  fmt::format("Failed to update QoS '{}' references", name));
          if (!g_db_client->InsertTxn(txn))
            throw std::runtime_error(
                "Failed to insert account modification log");
        });
    if (!committed)
      throw std::runtime_error("Account modification transaction failed");
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to modify account '{}': {}", account_name, e.what());
    rich_error_list.emplace_back(
        std::unexpected{FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "")});
    return rich_error_list;
  }

  // Copies were allocated before the transaction. Publish the exact persisted
  // objects under the existing write locks, without a second cascade.
  for (auto& [name, copy] : changed_accounts)
    m_account_map_.at(name).swap(copy);
  for (auto& [name, copy] : changed_users) m_user_map_.at(name).swap(copy);
  for (const auto& [name, delta] : qos_reference_deltas)
    m_qos_map_.at(name)->reference_count += delta;
  return rich_error_list;
}

std::vector<CraneExpectedRich<void>> AccountManager::CheckModifyUserOperations(
    const User& op_user, const Account& account, const std::string& partition,
    const std::vector<crane::grpc::ModifyFieldOperation>& operations,
    bool force, User* res_user, std::string* log) {
  const std::string& account_name = account.name;
  std::vector<CraneExpectedRich<void>> rich_error_list;

  for (const auto& operation : operations) {
    if (operation.type() == crane::grpc::OperationType::Delete) {
      switch (operation.modify_field()) {
      case crane::grpc::ModifyField::Partition: {
        for (const auto& value : operation.value_list()) {
          auto rich_result = CheckAndDeleteUserAllowedPartitionNoLock_(
              res_user, account_name, value);

          if (!rich_result) {
            rich_error_list.emplace_back(rich_result);
          }
        }
        *log += fmt::format("Del: account: {}, partition: {}\n", account_name,
                            fmt::join(operation.value_list(), ","));
        break;
      }
      case crane::grpc::ModifyField::Qos: {
        for (const auto& qos : operation.value_list()) {
          auto rich_result = CheckAndDeleteUserAllowedQos_(
              res_user, qos, account_name, partition, force);
          if (!rich_result) {
            rich_error_list.emplace_back(rich_result);
          }
        }
        *log += fmt::format("Del: account: {}, partition: {}, qos: {}\n",
                            account_name, partition,
                            fmt::join(operation.value_list(), ","));
        break;
      }
      default:
        std::unreachable();
      }
    } else {
      switch (operation.modify_field()) {
      case ModifyField::AdminLevel: {
        auto rich_result = CheckAndModifyUserAdminLevelNoLock_(
            op_user, res_user, operation.value_list()[0]);

        if (!rich_result) {
          rich_error_list.emplace_back(rich_result);
        } else {
          *log += fmt::format("admin_level: {}\n", operation.value_list()[0]);
        }

        break;
      }
      case ModifyField::Partition: {
        std::unordered_set<std::string> partition_list{
            operation.value_list().begin(), operation.value_list().end()};

        if (operation.type() == crane::grpc::OperationType::Add) {
          // has side effect
          auto rich_result_list = CheckAddUserAllowedPartitionNoLock_(
              res_user, account, partition_list);
          if (!rich_result_list.empty()) {
            rich_error_list.insert(rich_error_list.end(),
                                   rich_result_list.begin(),
                                   rich_result_list.end());
          } else {
            *log += fmt::format("Add: account: {}, partition: {}\n",
                                account_name, fmt::join(partition_list, ","));
          }
        } else if (operation.type() == crane::grpc::OperationType::Overwrite) {
          // has side effect
          auto rich_result = CheckAndSetUserAllowedPartitionNoLock_(
              account, partition_list, res_user);
          if (!rich_result) {
            rich_error_list.emplace_back(rich_result);
          } else {
            *log += fmt::format("Set: account: {}, partition_list:[{}]\n",
                                account_name, fmt::join(partition_list, ","));
          }
        }

        break;
      }
      case ModifyField::Qos: {
        std::unordered_set<std::string> qos_list(operation.value_list().begin(),
                                                 operation.value_list().end());
        if (operation.type() == crane::grpc::OperationType::Add) {
          // has side effect
          auto rich_result_list = CheckAddUserAllowedQosNoLock_(
              res_user, account, partition, qos_list);
          if (!rich_result_list.empty()) {
            rich_error_list.insert(rich_error_list.end(),
                                   rich_result_list.begin(),
                                   rich_result_list.end());
          }
          *log +=
              fmt::format("Add: account: {}, partition: {}, qos: {}\n",
                          account_name, partition, fmt::join(qos_list, ","));
        } else if (operation.type() == crane::grpc::OperationType::Overwrite) {
          std::string default_qos = "";
          if (!operation.value_list().empty())
            default_qos = operation.value_list()[0];
          // has side effect
          auto rich_result = CheckSetUserAllowedQosNoLock_(
              res_user, account, partition, qos_list, default_qos, force);
          if (!rich_result) {
            rich_error_list.emplace_back(rich_result);
          }
          *log +=
              fmt::format("Set: account: {}, partition: {}, qos_list: {}\n",
                          account_name, partition, fmt::join(qos_list, ","));
        }
        break;
      }
      case ModifyField::DefaultQos: {
        // has side effect
        auto result = CheckSetUserDefaultQosNoLock_(
            res_user, account_name, partition, operation.value_list()[0]);
        if (!result) {
          auto rich_error = std::unexpected{
              FormatRichErr(result.error(), operation.value_list()[0])};
          rich_error_list.emplace_back(rich_error);
        }
        *log += fmt::format("account: {}, partition: {}, default_qos: {}\n",
                            account_name, partition, operation.value_list()[0]);
        break;
      }
      case ModifyField::DefaultAccount: {
        auto rich_result = CheckAndModifyUserDefaultAccountNoLock_(
            op_user, res_user, operation.value_list()[0]);
        if (!rich_result) rich_error_list.emplace_back(rich_result);
        break;
      }
      case ModifyField::MaxSubmitJobs: {
        auto rich_result = CheckSetUserJobsLimitNoLock_(
            account_name, partition, operation.value_list()[0], res_user);
        if (!rich_result)
          rich_error_list.emplace_back(std::unexpected{rich_result.error()});
        else {
          res_user->account_to_attrs_map[account_name]
              .partition_to_limit_map[partition]
              .max_submit_jobs = rich_result.value();
          *log += fmt::format(
              "Set: account: {}, partition: {}, max_submit_jobs: {}\n",
              account_name, partition, operation.value_list()[0]);
        }
        break;
      }
      case ModifyField::MaxJobs: {
        auto rich_result = CheckSetUserJobsLimitNoLock_(
            account_name, partition, operation.value_list()[0], res_user);
        if (!rich_result)
          rich_error_list.emplace_back(std::unexpected{rich_result.error()});
        else {
          res_user->account_to_attrs_map[account_name]
              .partition_to_limit_map[partition]
              .max_jobs = rich_result.value();
          *log +=
              fmt::format("Set: account: {}, partition: {}, max_jobs: {}\n",
                          account_name, partition, operation.value_list()[0]);
        }
        break;
      }
      case ModifyField::MaxWall: {
        auto rich_result = CheckSetUserWallLimitNoLock_(
            account_name, partition, operation.value_list()[0], res_user);
        if (!rich_result)
          rich_error_list.emplace_back(std::unexpected{rich_result.error()});
        else {
          res_user->account_to_attrs_map[account_name]
              .partition_to_limit_map[partition]
              .max_wall = absl::Seconds(rich_result.value());
          *log +=
              fmt::format("Set: account: {}, partition: {}, max_wall: {}\n",
                          account_name, partition, operation.value_list()[0]);
        }
        break;
      }
      case ModifyField::MaxWallDurationPerJob: {
        auto rich_result = CheckSetUserWallLimitNoLock_(
            account_name, partition, operation.value_list()[0], res_user);
        if (!rich_result)
          rich_error_list.emplace_back(std::unexpected{rich_result.error()});
        else {
          res_user->account_to_attrs_map[account_name]
              .partition_to_limit_map[partition]
              .max_wall_duration_per_job = absl::Seconds(rich_result.value());
          *log += fmt::format(
              "Set: account: {}, partition: {}, max_wall_duration_per_job: "
              "{}\n",
              account_name, partition, operation.value_list()[0]);
        }
        break;
      }
      case ModifyField::MaxTres: {
        auto val = absl::StrJoin(operation.value_list(), ",");
        auto rich_result = CheckSetUserTresLimitNoLock_(account_name, partition,
                                                        val, res_user);
        if (!rich_result) {
          rich_error_list.emplace_back(std::unexpected{rich_result.error()});
          continue;
        }

        if (!util::ConvertStringToResourceView(
                val, &res_user->account_to_attrs_map[account_name]
                          .partition_to_limit_map[partition]
                          .max_tres)) {
          rich_error_list.emplace_back(std::unexpected{
              FormatRichErr(CraneErrCode::ERR_CONVERT_TO_RESOURCE_VIEW, val)});
          continue;
        }
        *log += fmt::format("Set: account: {}, partition: {}, max_tres: {}\n",
                            account_name, partition, val);
        break;
      }
      case ModifyField::MaxTresPerJob: {
        auto val = absl::StrJoin(operation.value_list(), ",");
        auto rich_result = CheckSetUserTresLimitNoLock_(account_name, partition,
                                                        val, res_user);
        if (!rich_result) {
          rich_error_list.emplace_back(std::unexpected{rich_result.error()});
          continue;
        }
        if (!util::ConvertStringToResourceView(
                val, &res_user->account_to_attrs_map[account_name]
                          .partition_to_limit_map[partition]
                          .max_tres_per_job)) {
          rich_error_list.emplace_back(std::unexpected{
              FormatRichErr(CraneErrCode::ERR_CONVERT_TO_RESOURCE_VIEW, val)});
          continue;
        }
        *log += fmt::format(
            "Set: account: {}, partition: {}, max_tres_per_job: {}\n",
            account_name, partition, val);
        break;
      }
      default:
        std::unreachable();
      }
    }
  }
  return rich_error_list;
}

std::vector<CraneExpectedRich<void>> AccountManager::ModifyUser(
    uint32_t uid, const std::string& name, const std::string& account,
    const std::string& partition,
    const std::vector<crane::grpc::ModifyFieldOperation>& operations,
    bool force) {
  std::vector<CraneExpectedRich<void>> rich_error_list;
  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::read_lock_guard account_guard(m_rw_account_mutex_);
  util::read_lock_guard qos_guard(m_rw_qos_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) {
    rich_error_list.emplace_back(std::unexpected{user_result.error()});
    return rich_error_list;
  }

  const User* user = GetExistedUserInfoNoLock_(name);
  if (!user) {
    rich_error_list.emplace_back(
        std::unexpected{FormatRichErr(CraneErrCode::ERR_INVALID_USER, name)});
    return rich_error_list;
  }
  const User* op_user = user_result.value();
  std::string actual_account = account;
  std::string actor_name;

  auto result = CheckIfUserHasPermOnUserOfAccountNoLock_(
      *op_user, user, &actual_account, false);
  if (!result) {
    rich_error_list.emplace_back(result);
    return rich_error_list;
  }
  actor_name = op_user->name;

  const Account* account_ptr = GetExistedAccountInfoNoLock_(actual_account);
  if (!account_ptr) {
    rich_error_list.emplace_back(std::unexpected{
        FormatRichErr(CraneErrCode::ERR_INVALID_ACCOUNT, actual_account)});
    return rich_error_list;
  }

  User res_user(*user);
  std::string log = "";
  // check user
  auto check_result = CheckModifyUserOperations(
      *op_user, *account_ptr, partition, operations, force, &res_user, &log);
  if (!check_result.empty()) {
    return check_result;
  }
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        g_db_client->UpdateUser(res_user);
        AddTxnLogToDB_(actor_name, name, TxnAction::ModifyUser, log);
      };

  // Update to database
  if (!g_db_client->CommitTransaction(callback)) {
    rich_error_list.emplace_back(
        std::unexpected{FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "")});
    return rich_error_list;
  }

  // Update the memory
  m_user_map_[name] = std::make_unique<User>(std::move(res_user));
  return rich_error_list;
}

std::vector<CraneExpectedRich<void>> AccountManager::ModifyQos(
    uint32_t uid, const std::string& name,
    const std::vector<crane::grpc::ModifyFieldOperation>& operations) {
  std::vector<CraneExpectedRich<void>> rich_error_list;
  std::string actor_name = "";
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) {
      rich_error_list.emplace_back(std::unexpected{user_result.error()});
      return rich_error_list;
    }
    const User* op_user = user_result.value();
    actor_name = op_user->name;

    auto result = CheckIfUserHasHigherPrivThan_(*op_user, User::None);
    if (!result) {
      rich_error_list.emplace_back(result);
      return rich_error_list;
    }
  }

  util::write_lock_guard qos_guard(m_rw_qos_mutex_);
  const Qos* p = GetExistedQosInfoNoLock_(name);
  if (!p) {
    rich_error_list.emplace_back(
        std::unexpected{FormatRichErr(CraneErrCode::ERR_INVALID_QOS, name)});
    return rich_error_list;
  }

  // check operations
  bool preempt_modified = false;
  for (const auto& operation : operations) {
    auto item = Qos::GetModifyFieldStr(operation.modify_field());

    if (item == Qos::FieldStringOfPreempt()) {
      preempt_modified = true;
      for (const auto& qos_name : operation.value_list()) {
        if (qos_name == name) {
          rich_error_list.emplace_back(std::unexpected{FormatRichErr(
              CraneErrCode::ERR_INVALID_PARAM,
              "QoS {} cannot list itself in its preempt set", qos_name)});
        } else if (!GetExistedQosInfoNoLock_(qos_name)) {
          rich_error_list.emplace_back(std::unexpected{
              FormatRichErr(CraneErrCode::ERR_INVALID_QOS, qos_name)});
        }
      }
      continue;
    }

    if (item == Qos::FieldStringOfPreemptMode()) {
      if (operation.value_list().empty()) {
        rich_error_list.emplace_back(std::unexpected{
            FormatRichErr(CraneErrCode::ERR_INVALID_PARAM,
                          "preempt_mode requires a value (OFF or CANCEL)")});
        continue;
      }
      const auto& v = operation.value_list()[0];
      // TODO(preempt): accept REQUEUE / SUSPEND once the scheduler supports
      // those modes. The proto enum already reserves both values.
      if (v != "OFF" && v != "CANCEL") {
        rich_error_list.emplace_back(std::unexpected{FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "invalid preempt_mode {}: expected OFF or CANCEL", v)});
      }
      continue;
    }

    if (operation.value_list().empty()) {
      rich_error_list.emplace_back(std::unexpected{FormatRichErr(
          CraneErrCode::ERR_INVALID_PARAM, "{} requires a value", item)});
      continue;
    }
    auto value = operation.value_list()[0];
    int64_t value_number;
    if (item != Qos::FieldStringOfDescription() &&
        item != Qos::FieldStringOfMaxTresPerUser() &&
        item != Qos::FieldStringOfMaxTresPerAccount() &&
        item != Qos::FieldStringOfMaxTres()) {
      bool ok = util::ConvertStringToInt64(value, &value_number);
      if (!ok) {
        rich_error_list.emplace_back(std::unexpected{
            FormatRichErr(CraneErrCode::ERR_CONVERT_TO_INTEGER, value)});
      }

      if (item == Qos::FieldStringOfMaxTimeLimitPerJob() &&
          !CheckIfTimeLimitSecIsValid(value_number)) {
        rich_error_list.emplace_back(std::unexpected{
            FormatRichErr(CraneErrCode::ERR_TIME_LIMIT, value)});
      }
    } else if (item == Qos::FieldStringOfMaxTresPerUser() ||
               item == Qos::FieldStringOfMaxTresPerAccount() ||
               item == Qos::FieldStringOfMaxTres()) {
      ResourceView resource_view;
      if (!util::ConvertStringToResourceView(value, &resource_view)) {
        rich_error_list.emplace_back(std::unexpected{
            FormatRichErr(CraneErrCode::ERR_CONVERT_TO_RESOURCE_VIEW, value)});
      }
    }
  }

  if (!rich_error_list.empty()) {
    return rich_error_list;
  }

  Qos res_qos(*p);
  std::string log;

  for (const auto& operation : operations) {
    std::string value =
        operation.value_list().empty() ? "" : operation.value_list()[0];
    switch (operation.modify_field()) {
    case crane::grpc::ModifyField::Description: {
      res_qos.description = value;
      log += fmt::format("description: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::Priority: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.priority = value_number;
      log += fmt::format("priority: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxJobsPerUser: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_jobs_per_user = value_number;
      log += fmt::format("max_jobs_per_user: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxCpusPerUser: {
      res_qos.max_cpus_per_user = cpu_t(std::stod(value));
      log += fmt::format("max_cpus_per_user: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxJobsPerAccount: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_jobs_per_account = value_number;
      log += fmt::format("max_jobs_per_account: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxSubmitJobsPerUser: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_submit_jobs_per_user = value_number;
      log += fmt::format("max_submit_jobs_per_user: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxSubmitJobsPerAccount: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_submit_jobs_per_account = value_number;
      log += fmt::format("max_submit_jobs_per_account: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxTresPerUser: {
      util::ConvertStringToResourceView(value, &res_qos.max_tres_per_user);
      log += fmt::format("max_tres_per_user: {}\n",
                         util::ReadableResourceView(res_qos.max_tres_per_user));
      break;
    }
    case crane::grpc::ModifyField::MaxTresPerAccount: {
      util::ConvertStringToResourceView(value, &res_qos.max_tres_per_account);
      log +=
          fmt::format("max_tres_per_account: {}\n",
                      util::ReadableResourceView(res_qos.max_tres_per_account));
      break;
    }
    case crane::grpc::ModifyField::MaxTres: {
      util::ConvertStringToResourceView(value, &res_qos.max_tres);
      log += fmt::format("max_tres: {}\n",
                         util::ReadableResourceView(res_qos.max_tres));
      break;
    }
    case crane::grpc::ModifyField::MaxJobs: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_jobs = value_number;
      log += fmt::format("max_jobs: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxSubmitJobs: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_submit_jobs = value_number;
      log += fmt::format("max_submit_jobs: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxWall: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_wall = absl::Seconds(value_number);
      log += fmt::format("max_wall: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::MaxTimeLimitPerJob: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.max_time_limit_per_job = absl::Seconds(value_number);
      log += fmt::format("max_time_limit_per_job: {}\n", value);
      break;
    }
    case crane::grpc::ModifyField::Flags: {
      int64_t value_number;
      util::ConvertStringToInt64(value, &value_number);
      res_qos.flags.FromInt64(value_number);
      log += fmt::format("flags: {}\n", res_qos.flags.ToString());
      break;
    }
    case crane::grpc::ModifyField::Preempt: {
      res_qos.preempt.clear();
      res_qos.preempt.insert(operation.value_list().begin(),
                             operation.value_list().end());
      log += fmt::format("preempt: [{}]\n", fmt::join(res_qos.preempt, ", "));
      break;
    }
    case crane::grpc::ModifyField::ModifyPreemptMode: {
      // TODO(preempt): extend once REQUEUE / SUSPEND are implemented.
      if (value == "CANCEL")
        res_qos.preempt_mode = crane::grpc::PreemptMode::PREEMPT_MODE_CANCEL;
      else
        res_qos.preempt_mode = crane::grpc::PreemptMode::PREEMPT_MODE_OFF;
      log += fmt::format("preempt_mode: {}\n", value);
      break;
    }
    default:
      std::unreachable();
    }
  }

  if (preempt_modified) {
    auto preempt_check_result = CheckQosPreemptAcyclicNoLock_(res_qos);
    if (!preempt_check_result) {
      rich_error_list.emplace_back(
          std::unexpected{preempt_check_result.error()});
      return rich_error_list;
    }
  }

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        g_db_client->UpdateQos(res_qos);
        AddTxnLogToDB_(actor_name, name, TxnAction::ModifyQos, log);
      };

  // Update to database
  if (!g_db_client->CommitTransaction(callback)) {
    rich_error_list.emplace_back(
        std::unexpected{FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "")});
    return rich_error_list;
  }

  const auto& old_preempt = m_qos_map_[name]->preempt;
  for (const auto& victim : old_preempt)
    if (!res_qos.preempt.contains(victim))
      m_qos_preempted_by_map_[victim].erase(name);
  for (const auto& victim : res_qos.preempt)
    if (!old_preempt.contains(victim))
      m_qos_preempted_by_map_[victim].insert(name);

  m_qos_map_[name] = std::make_unique<Ctld::Qos>(std::move(res_qos));

  return rich_error_list;
}

CraneExpected<void> AccountManager::ModifyDefaultWckey(
    uint32_t uid, const std::string& name, const std::string& user_name) {
  util::write_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error().code());
  const User* op_user = user_result.value();

  const User* p_target_user = GetExistedUserInfoNoLock_(user_name);
  if (!p_target_user) return std::unexpected(CraneErrCode::ERR_INVALID_USER);
  if (op_user->uid != 0) {
    auto result =
        CheckIfUserHasHigherPrivThan_(*op_user, p_target_user->admin_level);
    if (!result) return std::unexpected{result.error().code()};
  }

  util::write_lock_guard wckey_guard(m_rw_wckey_mutex_);

  const Wckey* p = GetExistedWckeyInfoNoLock_(name, user_name);
  if (!p) return std::unexpected(CraneErrCode::ERR_INVALID_WCKEY);

  return SetUserDefaultWckey_(name, user_name);
}

CraneExpectedRich<void> AccountManager::BlockAccount(uint32_t uid,
                                                     const std::string& name,
                                                     bool block) {
  std::string actor_name;
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    util::read_lock_guard account_guard(m_rw_account_mutex_);

    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error());
    const User* op_user = user_result.value();

    auto result = CheckIfUserHasPermOnAccountNoLock_(*op_user, name, false);
    if (!result) return result;
    actor_name = op_user->name;
  }

  util::write_lock_guard account_guard(m_rw_account_mutex_);

  const Account* account = GetExistedAccountInfoNoLock_(name);
  if (!account)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_ACCOUNT, name));

  if (account->blocked == block) return {};

  return BlockAccountNoLock_(actor_name, name, block);
}

CraneExpectedRich<void> AccountManager::BlockUser(uint32_t uid,
                                                  const std::string& name,
                                                  const std::string& account,
                                                  bool block) {
  util::write_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error());

  const User* user = GetExistedUserInfoNoLock_(name);
  if (!user)
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_USER, name));

  std::string actual_account = account;
  std::string actor_name;
  {
    util::read_lock_guard account_guard(m_rw_account_mutex_);
    auto result = CheckIfUserHasPermOnUserOfAccountNoLock_(
        *user_result.value(), user, &actual_account, false);
    if (!result) return result;
    actor_name = user_result.value()->name;
  }

  if (user->account_to_attrs_map.at(actual_account).blocked == block) return {};

  return BlockUserNoLock_(actor_name, name, actual_account, block);
}

CraneExpected<std::list<Txn>> AccountManager::QueryTxnList(
    uint32_t uid,
    const std::unordered_map<std::string, std::string>& conditions,
    int64_t start_time, int64_t end_time) {
  auto result = CheckUidIsAdmin(uid);
  if (!result) return std::unexpected(result.error());

  std::list<Txn> txn_list;
  g_db_client->SelectTxns(conditions, start_time, end_time, &txn_list);

  return std::move(txn_list);
}

bool AccountManager::CheckUserPermissionToPartition(
    const std::string& name, const std::string& account,
    const std::string& partition) {
  UserMutexSharedPtr user_share_ptr = GetExistedUserInfo(name);
  if (!user_share_ptr) return false;

  if (user_share_ptr->uid == 0 ||
      user_share_ptr->account_to_attrs_map.at(account)
          .allowed_partition_qos_map.contains(partition)) {
    return true;
  }

  return false;
}

CraneExpected<void> AccountManager::CheckIfUserOfAccountIsEnabled(
    const std::string& user, const std::string& account) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);
  util::read_lock_guard account_guard(m_rw_account_mutex_);
  std::string account_name = account;

  do {
    const Account* account_ptr = GetExistedAccountInfoNoLock_(account_name);
    if (account_ptr->blocked) {
      CRANE_DEBUG("Ancestor account '{}' is blocked", account_ptr->name);
      return std::unexpected(CraneErrCode::ERR_BLOCKED_ACCOUNT);
    }
    account_name = account_ptr->parent_account;
  } while (!account_name.empty());

  const User* user_ptr = GetExistedUserInfoNoLock_(user);
  if (user_ptr->account_to_attrs_map.at(account).blocked) {
    CRANE_DEBUG("User '{}' is blocked", user_ptr->name);
    return std::unexpected(CraneErrCode::ERR_BLOCKED_USER);
  }
  return {};
}

CraneExpected<void> AccountManager::CheckQosLimitOnJob(
    const std::string& user, const std::string& account, JobInCtld* job) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);

  {
    job->account_chain.clear();
    const auto account_map_ptr = g_account_manager->GetAllAccountInfo();
    std::string account_name = job->account;
    do {
      job->account_chain.emplace_back(account_name);
      account_name = account_map_ptr->at(account_name)->parent_account;
    } while (!account_name.empty());
  }

  const User* user_share_ptr = GetExistedUserInfoNoLock_(user);
  if (!user_share_ptr) {
    CRANE_ERROR(
        "The current user {} is not in the user list when submitting the "
        "job",
        user);
    return std::unexpected(CraneErrCode::ERR_INVALID_OP_USER);
  }

  if (job->uid != 0) {
    auto partition_it = user_share_ptr->account_to_attrs_map.at(account)
                            .allowed_partition_qos_map.find(job->partition_id);
    if (partition_it == user_share_ptr->account_to_attrs_map.at(account)
                            .allowed_partition_qos_map.end()) {
      CRANE_ERROR(
          "This user {} does not have partition {} permission when "
          "submitting "
          "the job",
          user, job->partition_id);
      return std::unexpected(CraneErrCode::ERR_PARTITION_MISSING);
    }
    if (job->qos.empty()) {
      // Default qos
      job->SetQos(partition_it->second.first);
      if (job->qos.empty()) {
        CRANE_ERROR(
            "The user '{}' has no QOS available for this partition '{}' to "
            "be "
            "used",
            job->Username(), job->partition_id);
        return std::unexpected(CraneErrCode::ERR_HAS_NO_QOS_IN_PARTITION);
      }
    } else {
      // Check whether job.qos in the qos list
      if (!ranges::contains(partition_it->second.second, job->qos)) {
        CRANE_ERROR(
            "The set qos '{}' is not in partition's allowed qos list when "
            "submitting the job",
            job->qos);
        return std::unexpected(CraneErrCode::ERR_HAS_ALLOWED_QOS_IN_PARTITION);
      }
    }
  } else {
    if (job->qos.empty()) {
      job->SetQos(kUnlimitedQosName);
    }
  }
  return {};
}

CraneExpected<std::string> AccountManager::CheckUidIsAdmin(uint32_t uid) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);
  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) {
    return std::unexpected(CraneErrCode::ERR_INVALID_USER);
  }
  const User* user_ptr = user_result.value();

  if (user_ptr->admin_level >= User::Operator) return {};

  return std::unexpected(CraneErrCode::ERR_USER_NO_PRIVILEGE);
}

CraneExpectedRich<void> AccountManager::CheckIfUidHasPermOnUser(
    uint32_t uid, const std::string& username, bool read_only_priv) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);
  util::read_lock_guard account_guard(m_rw_account_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected{user_result.error()};

  const User* user = GetExistedUserInfoNoLock_(username);
  if (!user)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_USER, username));

  return CheckIfUserHasPermOnUserNoLock_(*user_result.value(), user,
                                         read_only_priv);
}

AccountManager::CertIssueDecision AccountManager::DecideUserCertificateIssuance(
    const User& user) {
  if (user.cert_number.empty()) return CertIssueDecision::kIssueFresh;
  if (!user.cert_confirmed) return CertIssueDecision::kReplaceUnconfirmed;
  return CertIssueDecision::kRejectDuplicate;
}

void AccountManager::RecordPendingCertificateRevocation(
    User* user, const std::string& serial) {
  if (!user || serial.empty()) return;
  if (!ranges::contains(user->pending_revoke_certs, serial)) {
    user->pending_revoke_certs.push_back(serial);
  }
}

void AccountManager::PreparePendingCertificateIssuance(
    User* user, const std::string& new_serial) {
  if (!user) return;
  if (!user->cert_number.empty() && user->cert_number != new_serial) {
    RecordPendingCertificateRevocation(user, user->cert_number);
  }
  user->pending_revoke_certs.remove(new_serial);
  user->cert_number = new_serial;
  user->cert_confirmed = false;
}

bool AccountManager::DrainPendingRevocations(
    User* user, const std::function<bool(const std::string&)>& revoke_fn) {
  if (!user || user->pending_revoke_certs.empty()) return false;
  bool changed = false;
  for (auto it = user->pending_revoke_certs.begin();
       it != user->pending_revoke_certs.end();) {
    if (revoke_fn(*it)) {
      it = user->pending_revoke_certs.erase(it);
      changed = true;
    } else {
      ++it;
    }
  }
  return changed;
}

bool AccountManager::IsSerialPendingRevocation(const User& user,
                                               const std::string& serial) {
  if (serial.empty()) return false;
  return ranges::contains(user.pending_revoke_certs, serial);
}

bool AccountManager::IsCertificatePendingRevocation(
    uint32_t uid, const std::string& serial_number) {
  util::read_lock_guard user_guard(m_rw_user_mutex_);
  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return false;
  return IsSerialPendingRevocation(*user_result.value(), serial_number);
}

void AccountManager::DrainUserPendingRevocationsNoLock_(User* user) {
  if (!user || user->pending_revoke_certs.empty() || !g_vault_client) return;

  User candidate = *user;
  const bool changed =
      DrainPendingRevocations(&candidate, [](const std::string& serial) {
        if (!g_vault_client->RevokeCert(serial)) {
          CRANE_WARN(
              "Failed to revoke pending certificate {}; keeping it tracked "
              "and locally denied until revocation succeeds.",
              serial);
          return false;
        }
        return true;
      });
  if (!changed) return;

  bool updated = false;
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        updated = g_db_client->UpdateUser(candidate);
      };
  if (g_db_client->CommitTransaction(callback) && updated) {
    user->pending_revoke_certs = candidate.pending_revoke_certs;
  } else {
    CRANE_WARN(
        "Failed to clear revoked certificates from database for user {}; "
        "will retry later.",
        user->name);
  }
}

CraneExpected<std::string> AccountManager::SignUserCertificate(
    uint32_t uid, const std::string& csr_content,
    const std::string& alt_names) {
  util::write_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error().code());
  const User* op_user = user_result.value();

  // Only reject as duplicate once the issued certificate has been confirmed by
  // the client. An unconfirmed serial indicates a previous local save or
  // delivery failure and may be safely replaced and revoked.
  const auto decision = DecideUserCertificateIssuance(*op_user);
  if (decision == CertIssueDecision::kRejectDuplicate) {
    return std::unexpected(CraneErrCode::ERR_DUPLICATE_CERTIFICATE);
  }
  const std::string previous_unconfirmed_serial =
      decision == CertIssueDecision::kReplaceUnconfirmed ? op_user->cert_number
                                                         : std::string{};

  std::string common_name =
      g_config.ListenConf.TlsConfig.DomainSuffix.empty()
          ? std::to_string(uid)
          : std::format("{}.{}", uid,
                        g_config.ListenConf.TlsConfig.DomainSuffix);
  auto sign_response =
      g_vault_client->Sign(csr_content, common_name, alt_names);
  if (!sign_response)
    return std::unexpected(CraneErrCode::ERR_SIGN_CERTIFICATE);

  User updated_user = *op_user;
  PreparePendingCertificateIssuance(&updated_user,
                                    sign_response->serial_number);

  bool updated = false;
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        updated = g_db_client->UpdateUser(updated_user);
      };

  // Update to database
  if (!g_db_client->CommitTransaction(callback) || !updated) {
    if (!g_vault_client->RevokeCert(sign_response->serial_number)) {
      CRANE_WARN(
          "Failed to revoke uncommitted certificate {} for user {} after "
          "database update failure; recording pending revocation.",
          sign_response->serial_number, op_user->name);
      User rollback_user = *op_user;
      RecordPendingCertificateRevocation(&rollback_user,
                                         sign_response->serial_number);
      RecordPendingCertificateRevocation(m_user_map_[op_user->name].get(),
                                         sign_response->serial_number);
      bool persisted = false;
      mongocxx::client_session::with_transaction_cb persist_revoke =
          [&](mongocxx::client_session* session) {
            persisted = g_db_client->UpdateUser(rollback_user);
          };
      if (!g_db_client->CommitTransaction(persist_revoke) || !persisted) {
        CRANE_ERROR(
            "Failed to persist pending revocation for uncommitted certificate "
            "{} of user {} after Vault revocation also failed; keeping it "
            "locally denied in memory. If CraneCtld restarts before "
            "reconciliation, revoke manually via: "
            "vault write pki/revoke serial_number={}",
            sign_response->serial_number, op_user->name,
            sign_response->serial_number);
      }
    }
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);
  }

  *m_user_map_[op_user->name] = updated_user;
  DrainUserPendingRevocationsNoLock_(m_user_map_[op_user->name].get());

  if (!previous_unconfirmed_serial.empty() &&
      previous_unconfirmed_serial != sign_response->serial_number) {
    CRANE_INFO("Replaced unconfirmed certificate {} for user {} with {}.",
               previous_unconfirmed_serial, op_user->name,
               sign_response->serial_number);
  } else {
    CRANE_INFO("The user {} successfully signed the pending certificate {}.",
               op_user->name, sign_response->serial_number);
  }

  return sign_response->certificate;
}

CraneExpected<void> AccountManager::ConfirmUserCertificate(
    uint32_t uid, const std::string& serial_number) {
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return std::unexpected(user_result.error().code());
    const User* op_user = user_result.value();
    if (op_user->cert_number.empty() || op_user->cert_number != serial_number ||
        IsSerialPendingRevocation(*op_user, serial_number)) {
      return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
    }
    if (op_user->cert_confirmed && op_user->pending_revoke_certs.empty()) {
      return {};
    }
  }

  util::write_lock_guard user_guard(m_rw_user_mutex_);
  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error().code());
  const User* op_user = user_result.value();
  if (op_user->cert_number.empty() || op_user->cert_number != serial_number ||
      IsSerialPendingRevocation(*op_user, serial_number)) {
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }
  if (op_user->cert_confirmed) {
    DrainUserPendingRevocationsNoLock_(m_user_map_[op_user->name].get());
    return {};
  }

  User updated_user = *op_user;
  updated_user.cert_confirmed = true;

  bool updated = false;
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        updated = g_db_client->UpdateUser(updated_user);
      };
  if (!g_db_client->CommitTransaction(callback) || !updated) {
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);
  }

  *m_user_map_[op_user->name] = updated_user;
  DrainUserPendingRevocationsNoLock_(m_user_map_[op_user->name].get());
  CRANE_INFO("Confirmed certificate {} for user {}.", serial_number,
             op_user->name);
  return {};
}

void AccountManager::ConfirmUserCertificateIfPending(
    uint32_t uid, const std::string& serial_number) {
  {
    util::read_lock_guard user_guard(m_rw_user_mutex_);
    auto user_result = GetUserInfoByUidNoLock_(uid);
    if (!user_result) return;
    const User* op_user = user_result.value();
    if (op_user->cert_confirmed || op_user->cert_number.empty() ||
        op_user->cert_number != serial_number) {
      return;
    }
  }

  auto result = ConfirmUserCertificate(uid, serial_number);
  if (!result) {
    CRANE_WARN("Failed to confirm pending certificate {} for uid {}: {}",
               serial_number, uid, static_cast<int>(result.error()));
  }
}

CraneExpected<void> AccountManager::CheckModifyPartitionAcl(
    uint32_t uid, const std::string& partition_name,
    const std::unordered_set<std::string>& accounts) {
  CraneExpectedRich<void> result{};

  util::read_lock_guard user_guard(m_rw_user_mutex_);
  util::read_lock_guard account_guard(m_rw_account_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected{user_result.error().code()};
  const User* op_user = user_result.value();
  result = CheckIfUserHasHigherPrivThan_(*op_user, User::None);
  if (!result) return std::unexpected{result.error().code()};

  for (const auto& account_name : accounts) {
    const Account* account = GetAccountInfoNoLock_(account_name);
    if (!account) return std::unexpected{CraneErrCode::ERR_INVALID_ACCOUNT};
    result =
        CheckPartitionIsAllowedNoLock_(account, partition_name, false, false);
    if (!result) return std::unexpected{result.error().code()};
  }

  return {};
}

CraneExpectedRich<void> AccountManager::ResetUserCertificate(
    uint32_t uid, const std::string& username) {
  util::write_lock_guard user_guard(m_rw_user_mutex_);

  auto user_result = GetUserInfoByUidNoLock_(uid);
  if (!user_result) return std::unexpected(user_result.error());
  const User* op_user = user_result.value();

  const auto p_target_user = GetExistedUserInfoNoLock_(username);
  if (!p_target_user)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_USER, username));

  auto result = CheckIfUserHasHigherPrivThan_(*op_user, User::None);
  if (!result) return result;

  DrainUserPendingRevocationsNoLock_(m_user_map_[p_target_user->name].get());
  if (!m_user_map_[p_target_user->name]->pending_revoke_certs.empty())
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_REVOKE_CERTIFICATE, username));

  if (!p_target_user->cert_number.empty() &&
      !g_vault_client->RevokeCert(p_target_user->cert_number))
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_REVOKE_CERTIFICATE, username));

  User updated_user = *m_user_map_[p_target_user->name];
  updated_user.cert_number.clear();
  updated_user.cert_confirmed = false;
  updated_user.pending_revoke_certs.clear();

  // Clear the certificate serial and confirmation state in the database.
  bool updated = false;
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        updated = g_db_client->UpdateUser(updated_user);
      };

  // Update to database
  if (!g_db_client->CommitTransaction(callback) || !updated)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, ""));

  CRANE_DEBUG("Reset User {} Certificate {}", p_target_user->name,
              p_target_user->cert_number);

  m_user_map_[p_target_user->name]->cert_number.clear();
  m_user_map_[p_target_user->name]->cert_confirmed = false;
  m_user_map_[p_target_user->name]->pending_revoke_certs.clear();

  return {};
}

/******************************************
 * NOLOCK
 ******************************************/

std::vector<CraneExpectedRich<void>>
AccountManager::CheckAddUserAllowedPartitionNoLock_(
    User* user, const Account& account,
    const std::unordered_set<std::string>& partition_list) {
  std::vector<CraneExpectedRich<void>> rich_error_list;
  const std::string& account_name = account.name;
  for (const auto& partition : partition_list) {
    auto result =
        CheckPartitionIsAllowedNoLock_(&account, partition, false, true);
    if (!result) {
      rich_error_list.emplace_back(result);
      continue;
    }

    if (user->account_to_attrs_map.at(account_name)
            .allowed_partition_qos_map.contains(partition)) {
      rich_error_list.emplace_back(std::unexpected(FormatRichErr(
          CraneErrCode::ERR_PARTITION_ALREADY_EXISTS, partition)));
    }
  }
  if (!rich_error_list.empty()) {
    return rich_error_list;
  }
  for (const auto& partition : partition_list) {
    user->account_to_attrs_map[account_name]
        .allowed_partition_qos_map[partition] =
        std::pair<std::string, std::list<std::string>>{
            account.default_qos,
            std::list<std::string>{account.allowed_qos_list}};
  }

  return rich_error_list;
}

CraneExpectedRich<void> AccountManager::CheckAndSetUserAllowedPartitionNoLock_(
    const Account& account,
    const std::unordered_set<std::string>& partition_list, User* user) {
  std::list<std::string> delete_partitions;
  for (const auto& [partition, _] :
       user->account_to_attrs_map.at(account.name).allowed_partition_qos_map) {
    if (!partition_list.contains(partition)) {
      delete_partitions.emplace_back(partition);
    }
  }

  user->account_to_attrs_map[account.name]
      .allowed_partition_qos_map.clear();  // clear the partitions
  for (const auto& partition : partition_list) {
    auto result =
        CheckPartitionIsAllowedNoLock_(&account, partition, false, true);
    if (!result) return result;

    // modify the user
    user->account_to_attrs_map[account.name]
        .allowed_partition_qos_map[partition] =
        std::pair<std::string, std::list<std::string>>{
            account.default_qos,
            std::list<std::string>{account.allowed_qos_list}};
  }

  for (const auto& partition : delete_partitions) {
    auto& partition_to_limit_map =
        user->account_to_attrs_map[account.name].partition_to_limit_map;
    if (partition_to_limit_map.contains(partition))
      partition_to_limit_map.erase(partition);
  }

  return {};
}

std::vector<CraneExpectedRich<void>>
AccountManager::CheckAddUserAllowedQosNoLock_(
    User* user, const Account& account, const std::string& partition,
    const std::unordered_set<std::string>& qos_list) {
  const std::string& account_name = account.name;
  const std::string& name = user->name;
  //  check if add item already the user's allowed qos
  const auto& attrs_in_account_map =
      user->account_to_attrs_map.at(account_name);
  std::vector<CraneExpectedRich<void>> rich_error_list;
  for (const auto& qos : qos_list) {
    auto result = CheckQosIsAllowedNoLock_(&account, qos, false, true);
    if (!result) {
      rich_error_list.emplace_back(result);
      continue;
    }
    if (partition.empty()) {
      // When the user has no partition, QoS cannot be added.
      if (attrs_in_account_map.allowed_partition_qos_map.empty()) {
        rich_error_list.emplace_back(std::unexpected(
            FormatRichErr(CraneErrCode::ERR_USER_EMPTY_PARTITION, user->name)));
        break;
      }

      bool is_allowed = false;
      for (const auto& [par, pair] :
           attrs_in_account_map.allowed_partition_qos_map) {
        const std::list<std::string>& list = pair.second;
        if (!ranges::contains(list, qos)) {
          is_allowed = true;
          break;
        }
      }
      if (!is_allowed) {
        rich_error_list.emplace_back(std::unexpected(
            FormatRichErr(CraneErrCode::ERR_QOS_ALREADY_EXISTS, qos)));
      }
    } else {
      auto iter =
          attrs_in_account_map.allowed_partition_qos_map.find(partition);
      if (iter == attrs_in_account_map.allowed_partition_qos_map.end()) {
        rich_error_list.emplace_back(std::unexpected(
            FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)));
      }
      const std::list<std::string>& list = iter->second.second;
      if (ranges::contains(list, qos)) {
        rich_error_list.emplace_back(std::unexpected(
            FormatRichErr(CraneErrCode::ERR_QOS_ALREADY_EXISTS, qos)));
      }
    }
  }
  if (!rich_error_list.empty()) {
    return rich_error_list;
  }
  for (const auto& qos : qos_list) {
    if (partition.empty()) {
      // add to all partition
      for (auto& [par, pair] :
           user->account_to_attrs_map[account_name].allowed_partition_qos_map) {
        std::list<std::string>& list = pair.second;
        if (!ranges::contains(list, qos)) {
          if (pair.first.empty()) {
            pair.first = qos;
          }
          list.emplace_back(qos);
        }
      }
    } else {
      // add to exacted partition
      auto iter = user->account_to_attrs_map[account_name]
                      .allowed_partition_qos_map.find(partition);
      std::list<std::string>& list = iter->second.second;
      if (iter->second.first.empty()) {
        iter->second.first = qos;
      }
      list.push_back(qos);
    }
  }
  return rich_error_list;
}

CraneExpectedRich<void> AccountManager::CheckSetUserAllowedQosNoLock_(
    User* user, const Account& account, const std::string& partition,
    const std::unordered_set<std::string>& qos_list, std::string& default_qos,
    bool force) {
  for (const auto& qos : qos_list) {
    auto result = CheckQosIsAllowedNoLock_(&account, qos, false, true);
    if (!result) return result;
  }

  const std::string& account_name = account.name;

  std::unordered_map<std::string,
                     std::pair<std::string, std::list<std::string>>>
      cache_allowed_partition_qos_map;
  const auto& attrs_in_account_map =
      user->account_to_attrs_map.at(account_name);
  if (partition.empty()) {
    cache_allowed_partition_qos_map =
        attrs_in_account_map.allowed_partition_qos_map;
  } else {
    auto iter = attrs_in_account_map.allowed_partition_qos_map.find(partition);
    if (iter == attrs_in_account_map.allowed_partition_qos_map.end()) {
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition));
    }
    cache_allowed_partition_qos_map.insert({iter->first, iter->second});
  }

  for (const auto& [par, pair] : cache_allowed_partition_qos_map) {
    if (!ranges::contains(qos_list, pair.first)) {
      if (!force && !pair.first.empty())
        return std::unexpected{
            FormatRichErr(CraneErrCode::ERR_SET_ALLOWED_QOS,
                          fmt::to_string(fmt::join(qos_list, ",")))};
    }
  }

  if (partition.empty()) {
    // Set the qos of all partition
    for (auto& [par, pair] :
         user->account_to_attrs_map[account_name].allowed_partition_qos_map) {
      if (!ranges::contains(qos_list, pair.first))
        pair.first = qos_list.empty() ? "" : default_qos;
      pair.second.assign(std::make_move_iterator(qos_list.begin()),
                         std::make_move_iterator(qos_list.end()));
    }
  } else {
    // Set the qos of a specified partition
    auto iter =
        user->account_to_attrs_map[account_name].allowed_partition_qos_map.find(
            partition);

    if (!ranges::contains(qos_list, iter->second.first))
      iter->second.first = qos_list.empty() ? "" : default_qos;

    iter->second.second.assign(std::make_move_iterator(qos_list.begin()),
                               std::make_move_iterator(qos_list.end()));
  }
  return {};
}

CraneExpected<void> AccountManager::CheckSetUserDefaultQosNoLock_(
    User* user, const std::string& account, const std::string& partition,
    const std::string& qos) {
  const auto& attrs_in_account = user->account_to_attrs_map.at(account);
  if (partition.empty()) {
    bool is_allowed = false;
    for (const auto& [par, pair] : attrs_in_account.allowed_partition_qos_map) {
      if (ranges::contains(pair.second, qos) && qos != pair.first) {
        is_allowed = true;
        break;
      }
    }

    if (!is_allowed) return std::unexpected(CraneErrCode::ERR_SET_DEFAULT_QOS);
  } else {
    auto iter = attrs_in_account.allowed_partition_qos_map.find(partition);

    if (iter == attrs_in_account.allowed_partition_qos_map.end())
      return std::unexpected(CraneErrCode::ERR_PARTITION_MISSING);

    if (!ranges::contains(iter->second.second, qos))
      return std::unexpected(CraneErrCode::ERR_QOS_MISSING);

    if (iter->second.first == qos)
      return std::unexpected(CraneErrCode::ERR_DUPLICATE_DEFAULT_QOS);
  }

  if (partition.empty()) {
    for (auto& [par, pair] :
         user->account_to_attrs_map[account].allowed_partition_qos_map) {
      if (ranges::contains(pair.second, qos) && qos != pair.first)
        pair.first = qos;
    }
  } else {
    auto iter =
        user->account_to_attrs_map[account].allowed_partition_qos_map.find(
            partition);

    iter->second.first = qos;
  }
  return {};
}

CraneExpectedRich<void>
AccountManager::CheckAndDeleteUserAllowedPartitionNoLock_(
    User* user, const std::string& account, const std::string& partition) {
  if (!user->account_to_attrs_map.at(account)
           .allowed_partition_qos_map.contains(partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  // modify the user
  user->account_to_attrs_map[account].allowed_partition_qos_map.erase(
      partition);

  user->account_to_attrs_map[account].partition_to_limit_map.erase(partition);

  return {};
}

CraneExpectedRich<void> AccountManager::CheckAndModifyUserAdminLevelNoLock_(
    const User& op_user, User* user, const std::string& value) {
  auto result = CheckIfUserHasHigherPrivThan_(op_user, user->admin_level);
  if (!result) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PERMISSION_USER, op_user.name)};
  }
  User::AdminLevel new_level;
  if (value == "none")
    new_level = User::None;
  else if (value == "operator")
    new_level = User::Operator;
  else if (value == "admin")
    new_level = User::Admin;
  else {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_INVALID_ADMIN_LEVEL, "")};
  }

  if (op_user.admin_level <= new_level) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PERMISSION_USER, op_user.name)};
  }
  // modify the user
  user->admin_level = new_level;
  return {};
}

CraneExpectedRich<void> AccountManager::CheckAndModifyUserDefaultAccountNoLock_(
    const User& op_user, User* user, const std::string& value) {
  auto result = CheckIfUserHasHigherPrivThan_(op_user, user->admin_level);
  if (!result) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PERMISSION_USER, op_user.name)};
  }
  if (!user->account_to_attrs_map.contains(value)) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_USER_ACCESS_TO_ACCOUNT_DENIED, value)};
  }
  // modify the user
  user->default_account = value;
  return {};
}

CraneExpected<void> AccountManager::CheckDeleteUserAllowedQosNoLock_(
    const User& user, const std::string& account, const std::string& partition,
    const std::string& qos, bool force) {
  const auto& attrs_in_account = user.account_to_attrs_map.at(account);
  if (partition.empty()) {
    bool is_allowed = false;
    for (const auto& [par, pair] : attrs_in_account.allowed_partition_qos_map) {
      if (ranges::contains(pair.second, qos)) {
        is_allowed = true;
        if (pair.first == qos && !force)
          return std::unexpected(
              CraneErrCode::ERR_DEFAULT_QOS_MODIFICATION_DENIED);
      }
      if (!is_allowed) return std::unexpected(CraneErrCode::ERR_QOS_MISSING);
    }
  } else {
    // Delete the qos of a specified partition
    auto iter = attrs_in_account.allowed_partition_qos_map.find(partition);

    if (iter == attrs_in_account.allowed_partition_qos_map.end())
      return std::unexpected(CraneErrCode::ERR_PARTITION_MISSING);

    if (!ranges::contains(iter->second.second, qos))
      return std::unexpected(CraneErrCode::ERR_QOS_MISSING);

    if (qos == iter->second.first && !force)
      return std::unexpected(CraneErrCode::ERR_DEFAULT_QOS_MODIFICATION_DENIED);
  }

  return {};
}

CraneExpectedRich<int64_t> AccountManager::CheckSetUserJobsLimitNoLock_(
    const std::string& account, const std::string& partition,
    const std::string& value, User* res_user) {
  auto& attrs_in_account = res_user->account_to_attrs_map.at(account);
  if (!attrs_in_account.allowed_partition_qos_map.contains(partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  int64_t value_number;
  bool ok = util::ConvertStringToInt64(value, &value_number);
  if (!ok)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_CONVERT_TO_INTEGER, value)};

  if (!attrs_in_account.partition_to_limit_map.contains(partition))
    EmplacePartitionResource_(partition,
                              &(attrs_in_account.partition_to_limit_map));

  return value_number;
}

CraneExpectedRich<int64_t> AccountManager::CheckSetUserWallLimitNoLock_(
    const std::string& account, const std::string& partition,
    const std::string& value, User* res_user) {
  auto& attrs_in_account = res_user->account_to_attrs_map.at(account);
  if (!attrs_in_account.allowed_partition_qos_map.contains(partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  int64_t value_number;
  bool ok = util::ConvertStringToInt64(value, &value_number);
  if (!ok)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_CONVERT_TO_INTEGER, value)};

  if (!attrs_in_account.partition_to_limit_map.contains(partition))
    EmplacePartitionResource_(partition,
                              &(attrs_in_account.partition_to_limit_map));

  return value_number;
}

CraneExpectedRich<void> AccountManager::CheckSetUserTresLimitNoLock_(
    const std::string& account, const std::string& partition,
    const std::string& value, User* res_user) {
  auto& attrs_in_account = res_user->account_to_attrs_map.at(account);
  if (!attrs_in_account.allowed_partition_qos_map.contains(partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  if (!attrs_in_account.partition_to_limit_map.contains(partition))
    EmplacePartitionResource_(partition,
                              &(attrs_in_account.partition_to_limit_map));

  return {};
}

std::vector<CraneExpectedRich<void>>
AccountManager::CheckAddAccountAllowedPartitionNoLock_(
    Account* account, const std::unordered_set<std::string>& partition_list) {
  std::vector<CraneExpectedRich<void>> rich_error_list;
  for (const auto& partition : partition_list) {
    auto result =
        CheckPartitionIsAllowedNoLock_(account, partition, true, false);
    if (!result) {
      rich_error_list.emplace_back(result);
      continue;
    }
    if (ranges::contains(account->allowed_partition, partition)) {
      rich_error_list.emplace_back(std::unexpected{FormatRichErr(
          CraneErrCode::ERR_PARTITION_ALREADY_EXISTS, partition)});
    }
  }

  return rich_error_list;
}

std::vector<CraneExpectedRich<void>>
AccountManager::CheckAddAccountAllowedQosNoLock_(
    Account* account, const std::unordered_set<std::string>& qos_list) {
  std::vector<CraneExpectedRich<void>> rich_error_list;
  for (const auto& qos : qos_list) {
    auto result = CheckQosIsAllowedNoLock_(account, qos, true, false);
    if (!result) {
      rich_error_list.emplace_back(result);
      continue;
    }

    if (ranges::contains(account->allowed_qos_list, qos)) {
      rich_error_list.emplace_back(std::unexpected{
          FormatRichErr(CraneErrCode::ERR_QOS_ALREADY_EXISTS, qos)});
      continue;
    }
  }

  return rich_error_list;
}

CraneExpectedRich<void> AccountManager::CheckSetAccountAllowedPartitionNoLock_(
    const Account& account,
    const std::unordered_set<std::string>& partition_list, bool force) {
  for (const auto& partition : partition_list) {
    auto result =
        CheckPartitionIsAllowedNoLock_(&account, partition, true, false);
    if (!result) return result;
  }

  for (const auto& par : account.allowed_partition) {
    if (!ranges::contains(partition_list, par)) {
      if (!force && IsAllowedPartitionOfAnyNodeNoLock_(&account, par))
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_CHILD_HAS_PARTITION, par));
    }
  }

  return {};
}

CraneExpectedRich<void> AccountManager::CheckSetAccountAllowedQosNoLock_(
    const Account& account, const std::unordered_set<std::string>& qos_list,
    bool force) {
  for (const auto& qos : qos_list) {
    auto result = CheckQosIsAllowedNoLock_(&account, qos, true, false);
    if (!result) return result;
  }

  for (const auto& qos : account.allowed_qos_list) {
    if (!ranges::contains(qos_list, qos)) {
      if (!force && IsDefaultQosOfAnyNodeNoLock_(&account, qos))
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_SET_ACCOUNT_QOS, qos));
    }
  }

  return {};
}

CraneExpectedRich<void> AccountManager::CheckSetAccountDefaultQosNoLock_(
    const Account* account, const std::string& qos) {
  auto result = CheckQosIsAllowedNoLock_(account, qos, false, false);
  if (!result) return result;

  if (account->default_qos == qos)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_DUPLICATE_DEFAULT_QOS, qos)};

  return {};
}

CraneExpectedRich<void>
AccountManager::CheckDeleteAccountAllowedPartitionNoLock_(
    const Account* account, const std::string& partition, bool force) {
  auto result =
      CheckPartitionIsAllowedNoLock_(account, partition, false, false);
  if (!result) return result;

  if (!force && IsAllowedPartitionOfAnyNodeNoLock_(account, partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_CHILD_HAS_PARTITION, partition)};

  return {};
}

CraneExpectedRich<void> AccountManager::CheckDeleteAccountAllowedQosNoLock_(
    const Account* account, const std::string& qos, bool force) {
  auto result = CheckQosIsAllowedNoLock_(account, qos, false, false);
  if (!result) return result;

  if (!force && account->default_qos == qos)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_DEFAULT_QOS_MODIFICATION_DENIED, qos));

  if (!force && IsDefaultQosOfAnyNodeNoLock_(account, qos))
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CHILD_HAS_DEFAULT_QOS, qos));

  return {};
}

CraneExpectedRich<int64_t> AccountManager::CheckSetAccountJobsLimitNoLock_(
    const std::string& partition, const std::string& value,
    Account* res_account) {
  if (!ranges::contains(res_account->allowed_partition, partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  int64_t value_number;
  bool ok = util::ConvertStringToInt64(value, &value_number);
  if (!ok)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_CONVERT_TO_INTEGER, value)};

  if (!res_account->partition_to_limit_map.contains(partition))
    EmplacePartitionResource_(partition,
                              &(res_account->partition_to_limit_map));

  return value_number;
}

CraneExpectedRich<int64_t> AccountManager::CheckSetAccountWallLimitNoLock_(
    const std::string& partition, const std::string& value,
    Account* res_account) {
  if (!ranges::contains(res_account->allowed_partition, partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  int64_t value_number;
  bool ok = util::ConvertStringToInt64(value, &value_number);
  if (!ok)
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_CONVERT_TO_INTEGER, value)};

  if (!res_account->partition_to_limit_map.contains(partition))
    EmplacePartitionResource_(partition,
                              &(res_account->partition_to_limit_map));

  return value_number;
}

CraneExpectedRich<void> AccountManager::CheckSetAccountTresLimitNoLock_(
    const std::string& partition, const std::string& value,
    Account* res_account) {
  if (!ranges::contains(res_account->allowed_partition, partition))
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};

  if (!res_account->partition_to_limit_map.contains(partition))
    EmplacePartitionResource_(partition,
                              &(res_account->partition_to_limit_map));

  return {};
}

CraneExpectedRich<void> AccountManager::CheckIfUserHasHigherPrivThan_(
    const User& op_user, User::AdminLevel admin_level) {
  if (op_user.admin_level <= admin_level)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_PERMISSION_USER, op_user.name));

  return {};
}

CraneExpectedRich<void> AccountManager::CheckIfUserHasPermOnAccountNoLock_(
    const User& op_user, const std::string& account, bool read_only_priv) {
  if (account.empty())
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_NO_ACCOUNT_SPECIFIED,
                                         "the account is empty"));

  const Account* account_ptr = GetExistedAccountInfoNoLock_(account);
  if (!account_ptr)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_ACCOUNT, account));

  if (op_user.admin_level == User::None) {
    if (read_only_priv) {
      // In current implementation, if a user is the coordinator of an
      // account, it must exist in user->account_to_attrs_map.
      // This is guaranteed by the procedure of adding coordinator, where
      // the coordinator is specified only when adding a user to an account.
      // Thus, user->account_to_attrs_map must cover all the accounts he
      // coordinates, and it's ok to skip checking
      // user->coordinator_accounts.
      for (const auto& [acc, item] : op_user.account_to_attrs_map)
        if (acc == account || PaternityTestNoLock_(acc, account)) return {};
    } else {
      for (const auto& acc : op_user.coordinator_accounts)
        if (acc == account || PaternityTestNoLock_(acc, account)) return {};
    }

    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_USER_ACCESS_TO_ACCOUNT_DENIED, op_user.name));
  }

  return {};
}

CraneExpectedRich<void>
AccountManager::CheckIfUserHasPermOnUserOfAccountNoLock_(const User& op_user,
                                                         const User* user,
                                                         std::string* account,
                                                         bool read_only_priv) {
  CRANE_ASSERT(user != nullptr);

  if (account->empty()) *account = user->default_account;

  if (op_user.admin_level < user->admin_level)
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_PERMISSION_USER, op_user.name));

  if (!user->account_to_attrs_map.contains(*account))
    return std::unexpected(FormatRichErr(
        CraneErrCode::ERR_USER_ACCOUNT_MISMATCH,
        fmt::format("user: {}, account: {}", user->name, *account)));

  return CheckIfUserHasPermOnAccountNoLock_(op_user, *account, read_only_priv);
}

CraneExpectedRich<void> AccountManager::CheckIfUserHasPermOnUserNoLock_(
    const User& op_user, const User* user, bool read_only_priv) {
  CRANE_ASSERT(user != nullptr);

  if (CheckIfUserHasHigherPrivThan_(op_user, user->admin_level) ||
      op_user.name == user->name)
    return {};

  for (const auto& [acct, item] : user->account_to_attrs_map) {
    if (CheckIfUserHasPermOnAccountNoLock_(op_user, acct, read_only_priv))
      return {};
  }

  return std::unexpected(
      FormatRichErr(CraneErrCode::ERR_PERMISSION_USER, op_user.name));
}

CraneExpectedRich<void> AccountManager::CheckPartitionIsAllowedNoLock_(
    const Account* account, const std::string& partition, bool check_parent,
    bool is_user) {
  CRANE_ASSERT(account != nullptr);

  // check if new partition existed
  if (!g_config.Partitions.contains(partition))
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARTITION, partition));

  if (!check_parent) {
    // check if account has access to new partition
    if (!ranges::contains(account->allowed_partition, partition)) {
      if (is_user)
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_PARENT_ACCOUNT_PARTITION_MISSING, partition));
      return std::unexpected(
          FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition));
    }
  } else {
    // Check if parent account has access to the partition
    if (!account->parent_account.empty()) {
      const Account* parent =
          GetExistedAccountInfoNoLock_(account->parent_account);
      if (!ranges::contains(parent->allowed_partition, partition))
        return std::unexpected(FormatRichErr(
            CraneErrCode::ERR_PARENT_ACCOUNT_PARTITION_MISSING, partition));
    }
  }

  return {};
}

CraneExpectedRich<void> AccountManager::CheckQosIsAllowedNoLock_(
    const Account* account, const std::string& qos, bool check_parent,
    bool is_user) {
  CRANE_ASSERT(account != nullptr);

  // check if the qos existed
  if (!GetExistedQosInfoNoLock_(qos))
    return std::unexpected(FormatRichErr(CraneErrCode::ERR_INVALID_QOS, qos));

  if (!check_parent) {
    // check if account has access to new qos
    if (!ranges::contains(account->allowed_qos_list, qos)) {
      if (is_user)
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_PARENT_ACCOUNT_QOS_MISSING, qos));
      return std::unexpected(FormatRichErr(CraneErrCode::ERR_QOS_MISSING, qos));
    }
  } else {
    // Check if parent account has access to the qos
    if (!account->parent_account.empty()) {
      const Account* parent =
          GetExistedAccountInfoNoLock_(account->parent_account);
      if (!ranges::contains(parent->allowed_qos_list, qos))
        return std::unexpected(
            FormatRichErr(CraneErrCode::ERR_PARENT_ACCOUNT_QOS_MISSING, qos));
    }
  }

  return {};
}

void AccountManager::InitDataMap_() {
  util::write_lock_guard user_guard(m_rw_user_mutex_);
  util::write_lock_guard account_guard(m_rw_account_mutex_);
  util::write_lock_guard qos_guard(m_rw_qos_mutex_);
  util::write_lock_guard wckey_guard(m_rw_wckey_mutex_);

  std::list<User> user_list;
  g_db_client->SelectAllUser(&user_list);
  for (auto& user : user_list) {
    auto& slot = m_user_map_[user.name];
    slot = std::make_unique<User>(user);
    if (g_config.VaultConf.Enabled && g_vault_client &&
        !slot->pending_revoke_certs.empty()) {
      DrainUserPendingRevocationsNoLock_(slot.get());
    }
  }

  std::list<Account> account_list;
  g_db_client->SelectAllAccount(&account_list);
  for (auto& account : account_list) {
    m_account_map_[account.name] = std::make_unique<Account>(account);
  }

  std::list<Qos> qos_list;
  g_db_client->SelectAllQos(&qos_list);
  for (auto& qos : qos_list) {
    m_qos_map_[qos.name] = std::make_unique<Qos>(qos);
  }
  for (auto& [qos_name, qos_ptr] : m_qos_map_) {
    if (qos_ptr->deleted) continue;
    for (const auto& victim : qos_ptr->preempt)
      m_qos_preempted_by_map_[victim].insert(qos_name);
  }

  std::list<Wckey> wckey_list;
  g_db_client->SelectAllWckey(&wckey_list);
  for (auto& wckey : wckey_list) {
    m_wckey_map_[{wckey.name, wckey.user_name}] =
        std::make_unique<Wckey>(wckey);
  }
}

CraneExpectedRich<const User*> AccountManager::GetUserInfoByUidNoLock_(
    uint32_t uid) {
  PasswordEntry entry(uid);

  if (!entry.Valid()) {
    CRANE_ERROR("Uid {} not existed", uid);
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_INVALID_UID, std::to_string(uid))};
  }
  const User* user = GetExistedUserInfoNoLock_(entry.Username());

  if (!user) {
    CRANE_ERROR("User '{}' is not a user of Crane", entry.Username());
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_INVALID_OP_USER, entry.Username())};
  }

  return user;
}

/*
 * Get the user info form mongodb
 */
const User* AccountManager::GetUserInfoNoLock_(const std::string& name) {
  auto find_res = m_user_map_.find(name);
  if (find_res == m_user_map_.end()) return nullptr;
  return find_res->second.get();
}

/*
 * Get the user info form mongodb and deletion flag marked false
 */
const User* AccountManager::GetExistedUserInfoNoLock_(const std::string& name) {
  const User* user = GetUserInfoNoLock_(name);
  if (user && !user->deleted) return user;
  return nullptr;
}

/*
 * Get the wckey info form mongodb
 */
const Wckey* AccountManager::GetWckeyInfoNoLock_(const std::string& name,
                                                 const std::string& user_name) {
  auto find_res = m_wckey_map_.find({name, user_name});
  if (find_res == m_wckey_map_.end()) return nullptr;
  return find_res->second.get();
}

/*
 * Get the wckey info form mongodb and deletion flag marked false
 */
const Wckey* AccountManager::GetExistedWckeyInfoNoLock_(
    const std::string& name, const std::string& user_name) {
  const Wckey* wckey = GetWckeyInfoNoLock_(name, user_name);
  if (wckey && !wckey->deleted) return wckey;
  return nullptr;
}

const Account* AccountManager::GetAccountInfoNoLock_(const std::string& name) {
  auto find_res = m_account_map_.find(name);
  if (find_res == m_account_map_.end()) return nullptr;

  return find_res->second.get();
}

const Account* AccountManager::GetExistedAccountInfoNoLock_(
    const std::string& name) {
  const Account* account = GetAccountInfoNoLock_(name);
  if (account && !account->deleted) return account;
  return nullptr;
}

const Qos* AccountManager::GetQosInfoNoLock_(const std::string& name) {
  auto find_res = m_qos_map_.find(name);
  if (find_res == m_qos_map_.end()) return nullptr;

  return find_res->second.get();
}

const Qos* AccountManager::GetExistedQosInfoNoLock_(const std::string& name) {
  const Qos* qos = GetQosInfoNoLock_(name);
  if (qos && !qos->deleted) return qos;
  return nullptr;
}

CraneExpectedRich<void> AccountManager::CheckQosPreemptAcyclicNoLock_(
    const Qos& qos) {
  std::vector<const Qos*> pending_qos_list{&qos};
  std::unordered_set<const Qos*> visited_qos_set;

  while (!pending_qos_list.empty()) {
    const Qos* current_qos = pending_qos_list.back();
    pending_qos_list.pop_back();

    for (const auto& next_qos_name : current_qos->preempt) {
      if (next_qos_name == qos.name) {
        return std::unexpected{FormatRichErr(
            CraneErrCode::ERR_INVALID_PARAM,
            "QoS preempt graph cannot contain cycles: {} is reachable from its "
            "preempt set",
            qos.name)};
      }

      const Qos* next_qos = GetExistedQosInfoNoLock_(next_qos_name);
      if (!next_qos) {
        return std::unexpected{
            FormatRichErr(CraneErrCode::ERR_INVALID_QOS, next_qos_name)};
      }

      if (visited_qos_set.insert(next_qos).second)
        pending_qos_list.emplace_back(next_qos);
    }
  }

  return {};
}

bool AccountManager::IncQosReferenceCountInDb_(const std::string& name,
                                               int num) {
  return g_db_client->UpdateEntityOne(MongodbClient::EntityType::QOS, "$inc",
                                      name, "reference_count", num);
}

CraneExpected<void> AccountManager::AddUser_(const std::string& actor_name,
                                             const User& user,
                                             const Account* account,
                                             const User* stale_user) {
  const std::string& object_account = user.default_account;
  const std::string& name = user.name;

  bool add_coordinator = false;
  if (!user.coordinator_accounts.empty()) add_coordinator = true;

  User res_user;
  if (stale_user && !stale_user->deleted) {
    res_user = *stale_user;
    res_user.account_to_attrs_map[object_account] =
        user.account_to_attrs_map.at(object_account);
    if (add_coordinator)
      res_user.coordinator_accounts.push_back(object_account);
  } else {
    res_user = user;
  }

  const std::list<std::string>& parent_allowed_partition =
      account->allowed_partition;
  if (!res_user.account_to_attrs_map[object_account]
           .allowed_partition_qos_map.empty()) {
    for (auto&& [partition, qos] : res_user.account_to_attrs_map[object_account]
                                       .allowed_partition_qos_map) {
      qos.first = account->default_qos;
      qos.second = account->allowed_qos_list;
    }
  } else {
    // Inherit
    for (const auto& partition : parent_allowed_partition) {
      res_user.account_to_attrs_map[object_account]
          .allowed_partition_qos_map[partition] =
          std::pair<std::string, std::list<std::string>>{
              account->default_qos,
              std::list<std::string>{account->allowed_qos_list}};
    }
  }
  res_user.account_to_attrs_map[object_account].blocked = false;

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        // Update the user's account
        g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                     "$addToSet", object_account, "users",
                                     name);
        if (add_coordinator) {
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                       "$addToSet", object_account,
                                       "coordinators", name);
        }

        if (stale_user) {
          // There is a same user but was deleted or user would like to add
          // user to a new account,here will overwrite it with the same name
          g_db_client->UpdateUser(res_user);
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::USER, "$set",
                                       name, "creation_time",
                                       ToUnixSeconds(absl::Now()));
        } else {
          // Insert the new user
          g_db_client->InsertUser(res_user);
        }
        AddTxnLogToDB_(actor_name, name, TxnAction::AddUser,
                       res_user.UserToString());
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);
  }

  m_account_map_[object_account]->users.emplace_back(name);
  if (add_coordinator) {
    m_account_map_[object_account]->coordinators.emplace_back(name);
  }
  m_user_map_[name] = std::make_unique<User>(std::move(res_user));

  return {};
}

CraneExpected<void> AccountManager::AddAccount_(const std::string& actor_name,
                                                const Account& account,
                                                const Account* parent,
                                                const Account* stale_account) {
  const std::string& name = account.name;

  Account res_account(account);
  if (parent != nullptr) {
    if (res_account.allowed_partition.empty()) {
      // Inherit
      res_account.allowed_partition =
          std::list<std::string>{parent->allowed_partition};
    }

    if (res_account.allowed_qos_list.empty()) {
      // Inherit
      res_account.allowed_qos_list =
          std::list<std::string>{parent->allowed_qos_list};
    }
  }

  if (res_account.default_qos.empty()) {
    if (!res_account.allowed_qos_list.empty())
      res_account.default_qos = res_account.allowed_qos_list.front();
  }

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        if (!res_account.parent_account.empty()) {
          // update the parent account's child_account_list
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                       "$addToSet", res_account.parent_account,
                                       "child_accounts", name);
        }

        if (stale_account) {
          // There is a same account but was deleted,here will delete the
          // original account and overwrite it with the same name
          g_db_client->UpdateAccount(res_account);
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                       "$set", name, "creation_time",
                                       ToUnixSeconds(absl::Now()));
        } else {
          // Insert the new account
          g_db_client->InsertAccount(res_account);
        }
        for (const auto& qos : res_account.allowed_qos_list) {
          IncQosReferenceCountInDb_(qos, 1);
        }
        AddTxnLogToDB_(actor_name, name, TxnAction::AddAccount,
                       res_account.AccountToString());
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);
  }
  if (!res_account.parent_account.empty()) {
    m_account_map_[res_account.parent_account]->child_accounts.emplace_back(
        name);
  }
  for (const auto& qos : res_account.allowed_qos_list) {
    m_qos_map_[qos]->reference_count++;
  }
  m_account_map_[name] = std::make_unique<Account>(std::move(res_account));

  return {};
}

CraneExpected<void> AccountManager::AddQos_(const std::string& actor_name,
                                            const Qos& qos,
                                            const Qos* stale_qos) {
  // There is a same qos but was deleted,here will delete the original
  // qos and overwrite it with the same name
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        if (stale_qos) {
          g_db_client->UpdateQos(qos);
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::QOS, "$set",
                                       qos.name, "creation_time",
                                       ToUnixSeconds(absl::Now()));
        } else {
          g_db_client->InsertQos(qos);
        }
        AddTxnLogToDB_(actor_name, qos.name, TxnAction::AddQos,
                       qos.QosToString());
      };

  if (!g_db_client->CommitTransaction(callback))
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);

  for (const auto& victim : qos.preempt)
    m_qos_preempted_by_map_[victim].insert(qos.name);
  m_qos_map_[qos.name] = std::make_unique<Qos>(qos);

  return {};
}

CraneExpected<void> AccountManager::AddWckey_(const Wckey& wckey,
                                              const Wckey* stale_wckey,
                                              const User* user) {
  Wckey res_wckey;

  if (stale_wckey && !stale_wckey->deleted) {
    res_wckey = *stale_wckey;
  } else {
    res_wckey = wckey;
  }
  res_wckey.is_default = true;

  std::string old_def_wckey;
  bool update_wckey = false;
  if (!m_user_map_[user->name]->default_wckey.empty() &&
      m_user_map_[user->name]->default_wckey != res_wckey.name) {
    old_def_wckey = m_user_map_[user->name]->default_wckey;
    update_wckey = true;
  }

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        if (stale_wckey) {
          g_db_client->UpdateWckey(res_wckey);
          MongodbClient::FilterFields filter_fields = {
              {"name", res_wckey.name},
              {"user_name", res_wckey.user_name}};
          g_db_client->UpdateEntityOneByFields(
              MongodbClient::EntityType::WCKEY, "$set", filter_fields,
              "creation_time", ToUnixSeconds(absl::Now()));
          if (update_wckey) {
            filter_fields = {{"name", old_def_wckey},
                             {"user_name", res_wckey.user_name}};
            g_db_client->UpdateEntityOneByFields(
                MongodbClient::EntityType::WCKEY, "$set", filter_fields,
                "is_default", false);
          }

          g_db_client->UpdateEntityOne(MongodbClient::EntityType::USER, "$set",
                                       res_wckey.user_name, "default_wckey",
                                       res_wckey.name);
        } else {
          g_db_client->InsertWckey(res_wckey);
          if (update_wckey) {
            MongodbClient::FilterFields filter_fields = {
                {"name", old_def_wckey},
                {"user_name", res_wckey.user_name}};
            g_db_client->UpdateEntityOneByFields(
                MongodbClient::EntityType::WCKEY, "$set", filter_fields,
                "is_default", false);
          }

          g_db_client->UpdateEntityOne(MongodbClient::EntityType::USER, "$set",
                                       res_wckey.user_name, "default_wckey",
                                       res_wckey.name);
        }
      };
  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);
  }
  if (update_wckey &&
      m_wckey_map_.contains({old_def_wckey, res_wckey.user_name})) {
    m_wckey_map_[{old_def_wckey, res_wckey.user_name}]->is_default = false;
  }
  m_wckey_map_[{res_wckey.name, res_wckey.user_name}] =
      std::make_unique<Wckey>(res_wckey);
  m_user_map_[user->name]->default_wckey = res_wckey.name;

  return {};
}

CraneExpectedRich<void> AccountManager::DeleteUser_(
    const std::string& actor_name, const User& user,
    const std::string& account) {
  const std::string& name = user.name;

  std::list<std::string> remove_accounts;
  std::list<std::string> remove_coordinator_accounts;

  User res_user(user);

  if (account.empty()) {
    // Delete the user
    for (const auto& kv : user.account_to_attrs_map) {
      remove_accounts.emplace_back(kv.first);
    }
    for (const auto& coordinatorAccount : user.coordinator_accounts) {
      remove_coordinator_accounts.emplace_back(coordinatorAccount);
    }
    res_user.deleted = true;
  } else {
    // Remove user from account
    remove_accounts.emplace_back(account);
    if (ranges::contains(user.coordinator_accounts, account))
      remove_coordinator_accounts.emplace_back(account);

    res_user.account_to_attrs_map.erase(account);
    if (res_user.default_account == account) {
      if (res_user.account_to_attrs_map.empty())
        res_user.deleted = true;
      else
        res_user.default_account = res_user.account_to_attrs_map.begin()->first;
    }
  }

  if (g_config.VaultConf.Enabled && res_user.deleted) {
    DrainUserPendingRevocationsNoLock_(m_user_map_[user.name].get());
    res_user.pending_revoke_certs =
        m_user_map_[user.name]->pending_revoke_certs;
    if (!res_user.pending_revoke_certs.empty())
      return std::unexpected{
          FormatRichErr(CraneErrCode::ERR_REVOKE_CERTIFICATE, user.name)};
    if (!res_user.cert_number.empty() &&
        !g_vault_client->RevokeCert(res_user.cert_number))
      return std::unexpected{
          FormatRichErr(CraneErrCode::ERR_REVOKE_CERTIFICATE, user.name)};
  }
  if (res_user.deleted) {
    res_user.cert_number.clear();
    res_user.cert_confirmed = false;
    res_user.pending_revoke_certs.clear();
  }

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        // delete form the parent accounts' users list
        for (const auto& remove_account : remove_accounts) {
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                       "$pull", remove_account,
                                       /*account name*/ "users", name);
        }
        for (const auto& coordinatorAccount : remove_coordinator_accounts) {
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                       "$pull", coordinatorAccount,
                                       /*account name*/ "coordinators", name);
        }
        g_db_client->UpdateUser(res_user);
        AddTxnLogToDB_(
            actor_name, name, TxnAction::DeleteUser,
            fmt::format("remove_accounts: {}, remove_coordinator_accounts: {}, "
                        "deleted: {}",
                        fmt::join(remove_accounts, ", "),
                        fmt::join(remove_coordinator_accounts, ", "),
                        res_user.deleted));
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "")};
  }

  for (auto& remove_account : remove_accounts) {
    m_account_map_[remove_account]->users.remove(name);
  }
  for (auto& coordinatorAccount : remove_coordinator_accounts) {
    m_account_map_[coordinatorAccount]->coordinators.remove(name);
  }

  g_account_meta_container->DeleteUserMeta(name);

  m_user_map_[name] = std::make_unique<User>(std::move(res_user));

  return {};
}

CraneExpectedRich<void> AccountManager::DeleteAccount_(
    const std::string& actor_name, const Account& account) {
  const std::string& name = account.name;

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        if (!account.parent_account.empty()) {
          // delete form the parent account's child account list
          g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT,
                                       "$pull", account.parent_account,
                                       "child_accounts", name);
        }
        // Delete the account
        g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT, "$set",
                                     name, "deleted", true);
        for (const auto& qos : account.allowed_qos_list) {
          IncQosReferenceCountInDb_(qos, -1);
        }
        AddTxnLogToDB_(actor_name, name, TxnAction::DeleteAccount, "");
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, "")};
  }

  if (!account.parent_account.empty()) {
    m_account_map_[account.parent_account]->child_accounts.remove(name);
  }
  m_account_map_[name]->deleted = true;

  for (const auto& qos : account.allowed_qos_list) {
    m_qos_map_[qos]->reference_count--;
  }

  g_account_meta_container->DeleteAccountMeta(name);

  return {};
}

/**
 * @note need write lock(m_rw_user_mutex_ && m_rw_account_mutex_ &&
 * m_rw_qos_mutex_)
 */
void AccountManager::DeleteAccountSubtreeNoLock_(
    const std::string& actor_name, const std::string& account_name,
    std::vector<crane::grpc::RichError>& errors) {
  const Account* account = GetExistedAccountInfoNoLock_(account_name);
  if (!account) return;

  // Post-order: recurse into children first.
  // Copy the child list since DeleteAccount_ modifies the parent's list.
  std::list<std::string> children(account->child_accounts);
  for (const auto& child : children) {
    DeleteAccountSubtreeNoLock_(actor_name, child, errors);
  }

  // Delete all users under this account.
  // Copy the user list since DeleteUser_ modifies the account's list.
  std::list<std::string> users(account->users);
  for (const auto& user_name : users) {
    const User* user = GetExistedUserInfoNoLock_(user_name);
    if (user) DeleteUser_(actor_name, *user, account_name);
  }

  // Clean up external coordinators: users from other accounts who are
  // coordinators of this account.  DeleteUser_ above only handles users
  // that belong to this account — coordinators from other accounts are
  // not covered.  Remove stale coordinator_accounts references on them.
  account = GetExistedAccountInfoNoLock_(account_name);
  if (account) {
    for (const auto& coord_name : account->coordinators) {
      auto it = m_user_map_.find(coord_name);
      if (it != m_user_map_.end() && !it->second->deleted) {
        it->second->coordinator_accounts.remove(account_name);
      }
    }
  }

  // Now this account is a leaf — delete it.
  account = GetExistedAccountInfoNoLock_(account_name);
  if (account) {
    auto res = DeleteAccount_(actor_name, *account);
    if (!res) errors.push_back(res.error());
  }
}

CraneExpectedRich<void> AccountManager::DeleteQos_(
    const std::string& actor_name, const std::string& name) {
  auto preempted_by_it = m_qos_preempted_by_map_.find(name);
  std::vector<std::string> referencing_qos_names;
  if (preempted_by_it != m_qos_preempted_by_map_.end())
    referencing_qos_names.assign(preempted_by_it->second.begin(),
                                 preempted_by_it->second.end());

  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        g_db_client->UpdateEntityOne(MongodbClient::EntityType::QOS, "$set",
                                     name, "deleted", true);
        for (const auto& ref_name : referencing_qos_names) {
          Qos updated_qos(*m_qos_map_[ref_name]);
          updated_qos.preempt.erase(name);
          g_db_client->UpdateQos(updated_qos);
        }
        AddTxnLogToDB_(actor_name, name, TxnAction::DeleteQos, "");
      };

  if (!g_db_client->CommitTransaction(callback))
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, ""));

  m_qos_map_[name]->deleted = true;
  for (const auto& ref_name : referencing_qos_names)
    m_qos_map_[ref_name]->preempt.erase(name);
  m_qos_preempted_by_map_.erase(name);

  for (const auto& victim : m_qos_map_[name]->preempt)
    m_qos_preempted_by_map_[victim].erase(name);

  g_account_meta_container->DeleteQosMeta(name);

  return {};
}

CraneExpectedRich<void> AccountManager::DeleteWckey_(
    const std::string& name, const std::string& user_name,
    bool to_delete_default) {
  // Update to database
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        MongodbClient::FilterFields filter_fields = {{"name", name},
                                                     {"user_name", user_name}};
        g_db_client->UpdateEntityOneByFields(MongodbClient::EntityType::WCKEY,
                                             "$set", filter_fields, "deleted",
                                             true);
        g_db_client->UpdateEntityOne(MongodbClient::EntityType::USER, "$set",
                                     user_name, "default_wckey", "");
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, ""));
  }

  if (m_wckey_map_[{name, user_name}])
    m_wckey_map_[{name, user_name}]->deleted = true;

  if (to_delete_default) m_user_map_[user_name]->default_wckey.clear();

  return {};
}

CraneExpected<void> AccountManager::SetUserDefaultWckey_(
    const std::string& new_def_wckey, const std::string& user_name) {
  WckeyKey new_wckey_key = {.name = new_def_wckey, .user_name = user_name};
  auto it = m_wckey_map_.find(new_wckey_key);
  if (it != m_wckey_map_.end() && it->second && it->second->is_default) {
    return {};
  }

  std::string old_def_wckey;
  bool need_update_table = false;
  auto& user = *(m_user_map_[user_name]);
  if (!user.default_wckey.empty() && user.default_wckey != new_def_wckey) {
    need_update_table = true;
    old_def_wckey = user.default_wckey;
  }

  // Update to database
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        g_db_client->UpdateEntityOne(MongodbClient::EntityType::USER, "$set",
                                     user_name, "default_wckey", new_def_wckey);
        // update wckey table
        MongodbClient::FilterFields filter_fields = {{"name", new_def_wckey},
                                                     {"user_name", user_name}};
        g_db_client->UpdateEntityOneByFields(MongodbClient::EntityType::WCKEY,
                                             "$set", filter_fields,
                                             "is_default", true);
        if (need_update_table) {
          filter_fields = {{"name", old_def_wckey}, {"user_name", user_name}};
          g_db_client->UpdateEntityOneByFields(MongodbClient::EntityType::WCKEY,
                                               "$set", filter_fields,
                                               "is_default", false);
        }
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(CraneErrCode::ERR_UPDATE_DATABASE);
  }

  m_wckey_map_[new_wckey_key]->is_default = true;
  m_user_map_[user_name]->default_wckey = new_def_wckey;
  if (need_update_table) {
    auto old_it = m_wckey_map_.find({old_def_wckey, user_name});
    if (old_it != m_wckey_map_.end() && old_it->second)
      old_it->second->is_default = false;
  }

  return {};
}

CraneExpectedRich<void> AccountManager::CheckAndDeleteUserAllowedQos_(
    User* user, const std::string& qos, const std::string& account,
    const std::string& partition, bool force) {
  if (partition.empty()) {
    // Delete the qos of all partition
    for (auto& [par, pair] :
         user->account_to_attrs_map[account].allowed_partition_qos_map) {
      auto result = CheckAndDeleteUserAllowedQosInSinglePartition(
          user, qos, account, par, force);
      if (!result) {
        return result;
      }
    }
  } else {
    return CheckAndDeleteUserAllowedQosInSinglePartition(user, qos, account,
                                                         partition, force);
  }
  return {};
}

CraneExpectedRich<void>
AccountManager::CheckAndDeleteUserAllowedQosInSinglePartition(
    User* user, const std::string& qos, const std::string& account,
    const std::string& partition, const bool force) {
  // Delete the qos of a specified partition
  auto& map_ = user->account_to_attrs_map[account].allowed_partition_qos_map;
  auto iter = map_.find(partition);

  if (iter == map_.end()) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_PARTITION_MISSING, partition)};
  }

  if (std::find(iter->second.second.begin(), iter->second.second.end(), qos) ==
      iter->second.second.end()) {
    return std::unexpected{FormatRichErr(CraneErrCode::ERR_QOS_MISSING, qos)};
  }

  if (qos == iter->second.first && !force) {
    return std::unexpected{
        FormatRichErr(CraneErrCode::ERR_DEFAULT_QOS_MODIFICATION_DENIED, qos)};
  }

  iter->second.second.remove(qos);
  if (qos == iter->second.first) {
    iter->second.first =
        iter->second.second.empty() ? "" : iter->second.second.front();
  }
  return {};
}

void AccountManager::SetAccountAllowedPartition_(
    Account* account, std::unordered_set<std::string>& partition_list,
    std::vector<ModifyRecord>* modify_record) {
  std::list<std::string> deleted_partition;
  for (const auto& par : account->allowed_partition) {
    if (!ranges::contains(partition_list, par))
      deleted_partition.emplace_back(par);
  }

  int add_num = 0;
  for (const auto& partition : partition_list) {
    if (!ranges::contains(account->allowed_partition, partition)) add_num++;
  }

  for (const auto& partition : deleted_partition) {
    modify_record->emplace_back(partition, ModifyField::Partition,
                                std::nullopt);
    account->allowed_partition.remove(partition);
    account->partition_to_limit_map.erase(partition);
  }

  if (add_num > 0) {
    account->allowed_partition =
        std::list<std::string>(partition_list.begin(), partition_list.end());
  }

  return;
}

void AccountManager::SetAccountAllowedQos_(
    Account* account, std::unordered_set<std::string>& qos_list,
    std::vector<ModifyRecord>* modify_record) {
  std::list<std::string> deleted_qos;
  for (const auto& qos : account->allowed_qos_list) {
    if (!ranges::contains(qos_list, qos)) deleted_qos.emplace_back(qos);
  }

  std::list<std::string> add_qos;
  for (const auto& qos : qos_list) {
    if (!ranges::contains(account->allowed_qos_list, qos))
      add_qos.emplace_back(qos);
  }

  for (const auto& qos : deleted_qos) {
    modify_record->emplace_back(qos, ModifyField::Qos, std::nullopt);

    account->allowed_qos_list.remove(qos);
    if (account->default_qos == qos) {
      std::list<std::string> temp{account->allowed_qos_list};
      temp.remove(qos);
      account->default_qos = temp.empty() ? "" : temp.front();
    }
  }

  if (!add_qos.empty()) {
    account->allowed_qos_list =
        std::list<std::string>(qos_list.begin(), qos_list.end());
    for (const auto& qos : add_qos) {
      modify_record->emplace_back(qos, ModifyField::Qos, std::optional<int>(1));
    }
  }

  if (account->default_qos.empty() && !account->allowed_qos_list.empty()) {
    account->default_qos = account->allowed_qos_list.front();
  }

  return;
}

CraneExpectedRich<void> AccountManager::BlockUserNoLock_(
    const std::string& actor_name, const std::string& name,
    const std::string& account, bool block) {
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        g_db_client->UpdateEntityOne(
            MongodbClient::EntityType::USER, "$set", name,
            "account_to_attrs_map." + account + ".blocked", block);
        AddTxnLogToDB_(actor_name, name, TxnAction::ModifyUser,
                       fmt::format("Set: account_to_attrs_map.{}.blocked: {}",
                                   account, block));
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, ""));
  }

  m_user_map_[name]->account_to_attrs_map[account].blocked = block;

  return {};
}

CraneExpectedRich<void> AccountManager::BlockAccountNoLock_(
    const std::string& actor_name, const std::string& name, bool block) {
  mongocxx::client_session::with_transaction_cb callback =
      [&](mongocxx::client_session* session) {
        g_db_client->UpdateEntityOne(MongodbClient::EntityType::ACCOUNT, "$set",
                                     name, "blocked", block);
        AddTxnLogToDB_(actor_name, name, TxnAction::ModifyAccount,
                       fmt::format("blocked: {}", block));
      };

  if (!g_db_client->CommitTransaction(callback)) {
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_UPDATE_DATABASE, ""));
  }

  m_account_map_[name]->blocked = block;

  return {};
}

void AccountManager::EmplacePartitionResource_(
    const std::string& partition, PartitionToLimitMap* partition_to_limit_map) {
  ResourceView resource;
  resource.SetCpuCount(kUnlimitedCpu);
  resource.SetMemoryBytes(kMaxJobMemoryBytes);
  resource.SetMemorySwBytes(kMaxJobMemoryBytes);
  partition_to_limit_map->emplace(
      partition,
      PartitionResourceLimit{
          .max_tres = resource,
          .max_tres_per_job = resource,
          .max_jobs = std::numeric_limits<uint32_t>::max(),
          .max_submit_jobs = std::numeric_limits<uint32_t>::max(),
          .max_wall = absl::ZeroDuration(),
          .max_wall_duration_per_job = absl::Seconds(kJobMaxTimeLimitSec)});
}

/**
 * @note need read lock(m_rw_user_mutex_ && m_rw_account_mutex_)
 */
bool AccountManager::IsAllowedPartitionOfAnyNodeNoLock_(
    const Account* account, const std::string& partition, int depth) {
  if (depth > 0 && ranges::contains(account->allowed_partition, partition))
    return true;

  for (const auto& child : account->child_accounts) {
    if (IsAllowedPartitionOfAnyNodeNoLock_(GetExistedAccountInfoNoLock_(child),
                                           partition, depth + 1)) {
      return true;
    }
  }

  for (const auto& user : account->users) {
    const User* p = GetExistedUserInfoNoLock_(user);
    for (const auto& item : p->account_to_attrs_map) {
      if (item.second.allowed_partition_qos_map.contains(partition))
        return true;
    }
  }
  return false;
}

/**
 * @note need read lock(m_rw_user_mutex_ && m_rw_account_mutex_)
 */
bool AccountManager::IsDefaultQosOfAnyNodeNoLock_(const Account* account,
                                                  const std::string& qos) {
  CRANE_ASSERT(account != nullptr);
  if (account->default_qos == qos) return true;

  for (const auto& child : account->child_accounts) {
    if (IsDefaultQosOfAnyNodeNoLock_(GetExistedAccountInfoNoLock_(child),
                                     qos)) {
      return true;
    }
  }

  for (const auto& user : account->users) {
    if (IsDefaultQosOfAnyPartitionNoLock_(GetExistedUserInfoNoLock_(user),
                                          qos)) {
      return true;
    }
  }
  return false;
}

bool AccountManager::IsDefaultQosOfAnyPartitionNoLock_(const User* user,
                                                       const std::string& qos) {
  CRANE_ASSERT(user != nullptr);

  for (const auto& [account, item] : user->account_to_attrs_map) {
    if (std::any_of(item.allowed_partition_qos_map.begin(),
                    item.allowed_partition_qos_map.end(),
                    [&qos](const auto& p) { return p.second.first == qos; })) {
      return true;
    }
  }

  return false;
}

void AccountManager::AddTxnLogToDB_(const std::string& actor_name,
                                    const std::string& target, TxnAction action,
                                    const std::string& info) {
  Txn txn;
  txn.creation_time = ToUnixSeconds(absl::Now());
  txn.actor = actor_name;
  txn.target = target;
  txn.action = action;
  txn.info = info;
  g_db_client->InsertTxn(txn);
}

bool AccountManager::PaternityTestNoLock_(const std::string& parent,
                                          const std::string& child) {
  if (parent == child || GetExistedAccountInfoNoLock_(parent) == nullptr ||
      GetExistedAccountInfoNoLock_(child) == nullptr) {
    return false;
  }
  return PaternityTestNoLockDFS_(parent, child);
}

bool AccountManager::PaternityTestNoLockDFS_(const std::string& parent,
                                             const std::string& child) {
  for (const auto& child_of_account : m_account_map_[parent]->child_accounts) {
    if (child_of_account == child ||
        PaternityTestNoLockDFS_(child_of_account, child)) {
      return true;
    }
  }
  return false;
}

}  // namespace Ctld
