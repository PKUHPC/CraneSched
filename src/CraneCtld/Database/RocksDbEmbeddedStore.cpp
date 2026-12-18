/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 */

#include "RocksDbEmbeddedStore.h"

#include <google/protobuf/wire_format_lite.h>
#include <rocksdb/cache.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/slice_transform.h>

#include <algorithm>
#include <unordered_set>

namespace Ctld {

namespace {

constexpr std::array<std::string_view, 8> kCfNames{
    "job_fixed",   "job_var", "step_fixed", "step_var",
    "reservation", "meta",    "outbox",     "array_results"};

constexpr std::string_view kJobFixedPrefix = "job_fixed/";
constexpr std::string_view kJobVarPrefix = "job_var/";
constexpr std::string_view kStepFixedPrefix = "step_fixed/";
constexpr std::string_view kStepVarPrefix = "step_var/";
constexpr std::string_view kNextStepIdPrefix = "meta/next_step_id/";

constexpr std::string_view kNextJobIdKey = "meta/next_job_id";
constexpr std::string_view kNextJobDbIdKey = "meta/next_job_db_id";
constexpr std::string_view kNextStepDbIdKey = "meta/next_step_db_id";

constexpr uint32_t kFirstCommonStepId = kPrimaryStepId + 1;

constexpr uint64_t MiB(uint32_t value) { return uint64_t{value} * 1024 * 1024; }

int ToRocksDbInt(uint32_t value) { return static_cast<int>(value); }

}  // namespace

RocksDbEmbeddedStore::~RocksDbEmbeddedStore() { Close(); }

bool RocksDbEmbeddedStore::Init(std::string const& db_path) {
  db_path_ = db_path + ".rocksdb";
  std::error_code ec;
  std::filesystem::create_directories(db_path_, ec);
  if (ec) {
    CRANE_ERROR("Failed to create RocksDB directory {}: {}", db_path_.string(),
                ec.message());
    return false;
  }

  if (!Open_(true)) return false;
  if (!InitMeta_()) return false;
  if (!LoadNextStepIdCache_()) return false;

  if (!g_config.RocksDb.SyncWrites &&
      g_config.RocksDb.ManualWalSyncIntervalMs > 0) {
    manual_wal_thread_stop_ = false;
    manual_wal_thread_ = std::thread([this] {
      while (!manual_wal_thread_stop_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(
            g_config.RocksDb.ManualWalSyncIntervalMs));
        if (manual_wal_thread_stop_ || db_ == nullptr) break;
        auto status = db_->SyncWAL();
        if (!status.ok())
          CRANE_WARN("RocksDB SyncWAL failed: {}", ToString_(status));
      }
    });
  }

  CRANE_INFO(
      "Embedded DB backend RocksDB initialized at {}, sync_writes={}, "
      "manual_wal_sync_ms={}, compression={}",
      db_path_.string(), g_config.RocksDb.SyncWrites,
      g_config.RocksDb.ManualWalSyncIntervalMs, g_config.RocksDb.Compression);
  return true;
}

bool RocksDbEmbeddedStore::Open_(bool create) {
  rocksdb::Options options;
  options.create_if_missing = create;
  options.create_missing_column_families = create;
  options.IncreaseParallelism(ToRocksDbInt(g_config.RocksDb.MaxBackgroundJobs));
  options.write_buffer_size = MiB(g_config.RocksDb.WriteBufferSizeMB);
  options.max_write_buffer_number =
      ToRocksDbInt(g_config.RocksDb.MaxWriteBufferNumber);
  options.target_file_size_base = MiB(g_config.RocksDb.TargetFileSizeBaseMB);
  options.max_background_jobs =
      ToRocksDbInt(g_config.RocksDb.MaxBackgroundJobs);
  options.compression = ParseCompression_(g_config.RocksDb.Compression);

  std::vector<rocksdb::ColumnFamilyDescriptor> cf_descs;
  auto add_cf = [&](std::string const& name) {
    cf_descs.emplace_back(name, rocksdb::ColumnFamilyOptions(options));
  };

  add_cf(rocksdb::kDefaultColumnFamilyName);
  for (auto name : kCfNames) add_cf(std::string{name});

  std::vector<rocksdb::ColumnFamilyHandle*> opened_handles;
  std::unique_ptr<rocksdb::DB> db;
  auto status = rocksdb::DB::Open(options, db_path_.string(), cf_descs,
                                  &opened_handles, &db);
  if (!status.ok()) {
    CRANE_ERROR("Failed to open RocksDB at {}: {}", db_path_.string(),
                ToString_(status));
    return false;
  }
  db_ = std::move(db);

  default_cf_handle_ = opened_handles[0];
  for (size_t i = 0; i < kCfNames.size(); ++i) {
    cf_handles_[i] = opened_handles[i + 1];
  }

  return true;
}

bool RocksDbEmbeddedStore::WipeKeepingIds(
    const std::filesystem::path& directory) {
  rocksdb::Options options;
  options.create_if_missing = false;
  options.create_missing_column_families = false;
  std::vector<std::string> families;
  auto list_status =
      rocksdb::DB::ListColumnFamilies(options, directory.string(), &families);
  if (!list_status.ok()) {
    CRANE_ERROR("Failed to list RocksDB column families at {}: {}",
                directory.string(), list_status.ToString());
    return false;
  }
  if (std::ranges::find(families, "meta") == families.end()) {
    CRANE_ERROR("Missing meta column family in {}", directory.string());
    return false;
  }

  std::vector<rocksdb::ColumnFamilyDescriptor> cf_descs;
  cf_descs.reserve(families.size());
  for (const auto& name : families) {
    cf_descs.emplace_back(name, rocksdb::ColumnFamilyOptions(options));
  }

  std::vector<rocksdb::ColumnFamilyHandle*> opened_handles;
  std::unique_ptr<rocksdb::DB> db;
  auto status = rocksdb::DB::Open(options, directory.string(), cf_descs,
                                  &opened_handles, &db);
  if (!status.ok()) {
    CRANE_ERROR("Failed to open RocksDB at {}: {}", directory.string(),
                ToString_(status));
    return false;
  }
  struct HandleGuard {
    rocksdb::DB* db;
    std::vector<rocksdb::ColumnFamilyHandle*>& handles;
    ~HandleGuard() {
      for (auto* handle : handles) {
        if (handle != nullptr && db != nullptr) {
          auto s = db->DestroyColumnFamilyHandle(handle);
          if (!s.ok())
            CRANE_WARN("Failed to destroy RocksDB CF handle: {}", ToString_(s));
        }
      }
    }
  } handle_guard{db.get(), opened_handles};

  rocksdb::ColumnFamilyHandle* meta_handle = nullptr;
  for (auto* handle : opened_handles) {
    if (handle->GetName() == "meta") {
      meta_handle = handle;
      break;
    }
  }
  if (meta_handle == nullptr) {
    CRANE_ERROR("Missing meta column family handle in {}", directory.string());
    return false;
  }

  rocksdb::WriteBatch batch;
  // One range tombstone and the inclusive last key cover arbitrary binary keys.
  auto clear = [&](rocksdb::ColumnFamilyHandle* handle) {
    std::unique_ptr<rocksdb::Iterator> iter(
        db->NewIterator(ReadOptions_(), handle));
    iter->SeekToLast();
    auto iter_status = iter->status();
    if (iter_status.ok() && iter->Valid()) {
      if (!iter->key().empty())
        iter_status = batch.DeleteRange(handle, "", iter->key());
      if (iter_status.ok()) iter_status = batch.Delete(handle, iter->key());
    }
    if (!iter_status.ok())
      CRANE_ERROR("Cannot clear {}: {}", handle->GetName(),
                  iter_status.ToString());
    return iter_status.ok();
  };
  for (auto* handle : opened_handles) {
    if (!clear(handle)) return false;
  }
  if (batch.Count() == 0) return true;

  job_id_t job_id;
  db_id_t job_db_id, step_db_id;
  auto retain = [&](std::string_view name, auto* value) {
    auto key = MetaKey_(name);
    std::string raw;
    auto get_status = db->Get(ReadOptions_(), meta_handle, key, &raw);
    if (!get_status.ok() || raw.size() != sizeof(*value)) {
      CRANE_ERROR("Missing or invalid identifier {} in {}", name,
                  directory.string());
      return false;
    }
    std::memcpy(value, raw.data(), sizeof(*value));
    if (*value <= 0) {
      CRANE_ERROR("Missing or invalid identifier {} in {}", name,
                  directory.string());
      return false;
    }
    auto put_status = batch.Put(
        meta_handle, key,
        rocksdb::Slice(reinterpret_cast<const char*>(value), sizeof(*value)));
    if (!put_status.ok()) {
      CRANE_ERROR("Failed to retain identifier {} in {}: {}", name,
                  directory.string(), put_status.ToString());
      return false;
    }
    return true;
  };
  if (!retain(kNextJobIdKey, &job_id) || !retain(kNextJobDbIdKey, &job_db_id) ||
      !retain(kNextStepDbIdKey, &step_db_id))
    return false;
  rocksdb::WriteOptions write_options;
  write_options.sync = true;
  status = db->Write(write_options, &batch);
  if (!status.ok())
    CRANE_ERROR("Failed to wipe {}: {}", directory.string(), status.ToString());
  return status.ok();
}

void RocksDbEmbeddedStore::Close() {
  manual_wal_thread_stop_ = true;
  if (manual_wal_thread_.joinable()) manual_wal_thread_.join();

  if (db_ != nullptr && !g_config.RocksDb.SyncWrites) {
    auto status = db_->SyncWAL();
    if (!status.ok())
      CRANE_WARN("RocksDB final SyncWAL failed: {}", ToString_(status));
  }

  for (auto*& handle : cf_handles_) {
    if (handle != nullptr && db_ != nullptr) {
      auto status = db_->DestroyColumnFamilyHandle(handle);
      if (!status.ok())
        CRANE_WARN("Failed to destroy RocksDB CF handle: {}",
                   ToString_(status));
      handle = nullptr;
    }
  }

  if (default_cf_handle_ != nullptr && db_ != nullptr) {
    auto status = db_->DestroyColumnFamilyHandle(default_cf_handle_);
    if (!status.ok())
      CRANE_WARN("Failed to destroy RocksDB default CF handle: {}",
                 ToString_(status));
    default_cf_handle_ = nullptr;
  }

  db_.reset();
}

bool RocksDbEmbeddedStore::ResetNextJobId(job_id_t next_job_id,
                                          db_id_t next_job_db_id) {
  absl::MutexLock lock_jobs(&job_id_mu_);
  rocksdb::WriteBatch batch;
  if (next_job_id > 0 &&
      !PutScalar_(&batch, Cf::Meta, MetaKey_(kNextJobIdKey), next_job_id))
    return false;
  if (next_job_db_id > 0 &&
      !PutScalar_(&batch, Cf::Meta, MetaKey_(kNextJobDbIdKey), next_job_db_id))
    return false;

  if (next_job_id > 0) {
    absl::MutexLock lock_steps(&step_id_mu_);
    db_id_t next_step_db_id = 1;
    if (!DeleteNextStepIdKeys_(&batch)) return false;
    if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextStepDbIdKey),
                    next_step_db_id))
      return false;
  }

  if (!WriteBatch_(&batch, "rocksdb_reset_next_job_id")) return false;

  if (next_job_id > 0) next_job_id_ = next_job_id;
  if (next_job_db_id > 0) next_job_db_id_ = next_job_db_id;
  if (next_job_id > 0) {
    absl::MutexLock lock_steps(&step_id_mu_);
    next_step_id_map_.clear();
    next_step_db_id_ = 1;
  }
  return true;
}

bool RocksDbEmbeddedStore::ResetNextStepDbId() {
  absl::MutexLock lock_steps(&step_id_mu_);
  rocksdb::WriteBatch batch;
  db_id_t next_step_db_id = 1;
  if (!DeleteNextStepIdKeys_(&batch)) return false;
  if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextStepDbIdKey),
                  next_step_db_id))
    return false;
  if (!WriteBatch_(&batch, "rocksdb_reset_next_step_db_id")) return false;
  next_step_id_map_.clear();
  next_step_db_id_ = next_step_db_id;
  return true;
}

bool RocksDbEmbeddedStore::ResetJobStepIdCounter(job_id_t job_id) {
  absl::MutexLock lock_steps(&step_id_mu_);
  rocksdb::WriteBatch batch;
  batch.Delete(Handle_(Cf::Meta), NextStepIdKey(job_id));
  if (!WriteBatch_(&batch, "rocksdb_reset_job_step_id")) return false;
  next_step_id_map_.erase(job_id);
  return true;
}

bool RocksDbEmbeddedStore::PurgeAllJobHistory() {
  rocksdb::WriteBatch batch;
  auto delete_all = [&](Cf cf) -> bool {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(ReadOptions_(), Handle_(cf)));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      batch.Delete(Handle_(cf), it->key());
    }
    if (!it->status().ok()) {
      CRANE_ERROR("RocksDB iterator failed during purge all: {}",
                  ToString_(it->status()));
      return false;
    }
    return true;
  };

  if (!delete_all(Cf::JobFixed) || !delete_all(Cf::JobVar) ||
      !delete_all(Cf::StepFixed) || !delete_all(Cf::StepVar) ||
      !delete_all(Cf::Outbox) || !delete_all(Cf::ArrayResults))
    return false;

  {
    absl::MutexLock lock_steps(&step_id_mu_);
    if (!DeleteNextStepIdKeys_(&batch)) return false;
  }

  if (!WriteBatch_(&batch, "rocksdb_purge_all_job_history")) return false;
  {
    absl::MutexLock lock_steps(&step_id_mu_);
    next_step_id_map_.clear();
  }
  return true;
}

bool RocksDbEmbeddedStore::RetrieveLastSnapshot(DbSnapshot* snapshot) {
  using JobStatus = crane::grpc::JobStatus;
  using RuntimeAttr = crane::grpc::RuntimeAttrOfJob;

  std::unordered_map<db_id_t, RuntimeAttr> runtime_attrs;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(ReadOptions_(), Handle_(Cf::JobVar)));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      db_id_t id;
      if (!ParseDbId_(it->key().ToString(), kJobVarPrefix, &id)) continue;
      RuntimeAttr attr;
      if (!ParseProto_(it->value().ToString(), &attr, it->key().ToString()))
        return false;
      runtime_attrs.emplace(id, std::move(attr));
    }
    if (!it->status().ok()) {
      CRANE_ERROR("Failed to scan RocksDB job_var: {}",
                  ToString_(it->status()));
      return false;
    }
  }

  rocksdb::WriteBatch cleanup_batch;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(ReadOptions_(), Handle_(Cf::JobFixed)));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      db_id_t id;
      if (!ParseDbId_(it->key().ToString(), kJobFixedPrefix, &id)) continue;
      auto attr_it = runtime_attrs.find(id);
      if (attr_it == runtime_attrs.end()) {
        cleanup_batch.Delete(Handle_(Cf::JobFixed), it->key());
        continue;
      }

      JobInEmbeddedDb job_data;
      *job_data.mutable_runtime_attr() = std::move(attr_it->second);
      if (!ParseProto_(it->value().ToString(), job_data.mutable_job_to_ctld(),
                       it->key().ToString()))
        return false;

      JobStatus status = job_data.runtime_attr().status();
      // A cancelled parent can still own unfinished children. Its active row
      // exists until the local parent settlement is committed.
      if (job_data.job_to_ctld().has_array_spec() &&
          !job_data.runtime_attr().has_array_task()) {
        snapshot->pending_queue.emplace(id, std::move(job_data));
        continue;
      }
      switch (status) {
      case crane::grpc::Pending:
        snapshot->pending_queue.emplace(id, std::move(job_data));
        break;
      case crane::grpc::Running:
      case crane::grpc::Suspended:
      case crane::grpc::Starting:
      case crane::grpc::Configuring:
      case crane::grpc::Completing:
        snapshot->running_queue.emplace(id, std::move(job_data));
        break;
      default:
        snapshot->final_queue.emplace(id, std::move(job_data));
        break;
      }
    }
    if (!it->status().ok()) {
      CRANE_ERROR("Failed to scan RocksDB job_fixed: {}",
                  ToString_(it->status()));
      return false;
    }
  }

  return cleanup_batch.Count() == 0 ||
         WriteBatch_(&cleanup_batch, "rocksdb_retrieve_job_cleanup");
}

bool RocksDbEmbeddedStore::RetrieveStepInfo(StepDbSnapshot* snapshot) {
  using RuntimeAttr = crane::grpc::RuntimeAttrOfStep;

  struct ActiveJobAttempt {
    job_id_t job_id{0};
    int32_t requeue_count{0};
  };
  std::unordered_map<db_id_t, ActiveJobAttempt> active_by_db_id;
  std::unordered_map<job_id_t, int32_t> active_requeue_by_job_id;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(ReadOptions_(), Handle_(Cf::JobVar)));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      db_id_t id;
      if (!ParseDbId_(it->key().ToString(), kJobVarPrefix, &id)) continue;
      crane::grpc::RuntimeAttrOfJob attr;
      if (!ParseProto_(it->value().ToString(), &attr, it->key().ToString()))
        return false;
      if (attr.status() == crane::grpc::Pending ||
          IsFinishedStepStatus(attr.status())) {
        continue;
      }
      active_by_db_id.emplace(
          id, ActiveJobAttempt{attr.job_id(), attr.requeue_count()});
      active_requeue_by_job_id.emplace(attr.job_id(), attr.requeue_count());
    }
    if (!it->status().ok()) {
      CRANE_ERROR("Failed to scan RocksDB job_var during step recovery: {}",
                  ToString_(it->status()));
      return false;
    }
  }

  std::unordered_map<db_id_t, RuntimeAttr> runtime_attrs;
  std::unordered_map<job_id_t, uint32_t> max_step_id_by_job;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(ReadOptions_(), Handle_(Cf::StepVar)));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      db_id_t id;
      if (!ParseDbId_(it->key().ToString(), kStepVarPrefix, &id)) continue;
      RuntimeAttr attr;
      if (!ParseProto_(it->value().ToString(), &attr, it->key().ToString()))
        return false;
      runtime_attrs.emplace(id, std::move(attr));
    }
    if (!it->status().ok()) {
      CRANE_ERROR("Failed to scan RocksDB step_var: {}",
                  ToString_(it->status()));
      return false;
    }
  }

  rocksdb::WriteBatch cleanup_batch;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(ReadOptions_(), Handle_(Cf::StepFixed)));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      db_id_t id;
      if (!ParseDbId_(it->key().ToString(), kStepFixedPrefix, &id)) continue;
      auto attr_it = runtime_attrs.find(id);
      if (attr_it == runtime_attrs.end()) {
        cleanup_batch.Delete(Handle_(Cf::StepFixed), it->key());
        continue;
      }

      StepInEmbeddedDb step;
      *step.mutable_runtime_attr() = std::move(attr_it->second);
      if (!ParseProto_(it->value().ToString(), step.mutable_step_to_ctld(),
                       it->key().ToString()))
        return false;

      auto job_id = step.step_to_ctld().job_id();
      const auto& step_attr = step.runtime_attr();
      bool belongs_to_active_attempt = false;
      if (step_attr.job_db_id() > 0) {
        auto job_it = active_by_db_id.find(step_attr.job_db_id());
        belongs_to_active_attempt =
            job_it != active_by_db_id.end() &&
            job_it->second.job_id == job_id &&
            job_it->second.requeue_count == step_attr.requeue_count();
      } else {
        auto job_it = active_requeue_by_job_id.find(job_id);
        belongs_to_active_attempt = job_it != active_requeue_by_job_id.end() &&
                                    job_it->second == step_attr.requeue_count();
      }
      if (belongs_to_active_attempt) {
        max_step_id_by_job[job_id] =
            std::max<uint32_t>(max_step_id_by_job[job_id], step_attr.step_id());
      }
      snapshot->steps[job_id].push_back(std::move(step));
    }
    if (!it->status().ok()) {
      CRANE_ERROR("Failed to scan RocksDB step_fixed: {}",
                  ToString_(it->status()));
      return false;
    }
  }

  if (cleanup_batch.Count() > 0 &&
      !WriteBatch_(&cleanup_batch, "rocksdb_retrieve_step_cleanup"))
    return false;

  return RebuildMissingNextStepIds_(max_step_id_by_job);
}

bool RocksDbEmbeddedStore::RetrieveReservationInfo(
    std::unordered_map<ResvId, crane::grpc::CreateReservationRequest>*
        reservation_info_map) {
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ReadOptions_(), Handle_(Cf::Reservation)));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    crane::grpc::CreateReservationRequest info;
    if (!ParseProto_(it->value().ToString(), &info, it->key().ToString()))
      return false;
    reservation_info_map->emplace(it->key().ToString(), std::move(info));
  }
  if (!it->status().ok()) {
    CRANE_ERROR("Failed to scan RocksDB reservation CF: {}",
                ToString_(it->status()));
    return false;
  }
  return true;
}

bool RocksDbEmbeddedStore::BeginTransaction(RocksStoreKind kind,
                                            rocks_txn_id_t* txn_id) {
  absl::MutexLock lock(&txn_mu_);
  auto id = next_txn_id_++;
  auto [it, inserted] = pending_batches_.try_emplace(id);
  it->second.kind = kind;
  *txn_id = id;
  return true;
}

bool RocksDbEmbeddedStore::CommitTransaction(rocks_txn_id_t txn_id) {
  PendingBatch batch;
  {
    absl::MutexLock lock(&txn_mu_);
    auto it = pending_batches_.find(txn_id);
    if (it == pending_batches_.end()) {
      CRANE_ERROR("RocksDB commit references unknown txn id {}", txn_id);
      return false;
    }
    batch = std::move(it->second);
    pending_batches_.erase(it);
  }
  if (batch.batch.Count() == 0) return true;
  return WriteBatch_(&batch.batch, "rocksdb_txn_commit");
}

bool RocksDbEmbeddedStore::UpdateRuntimeAttrOfJob(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::RuntimeAttrOfJob const& attr) {
  return StoreProto_(txn_id, RocksStoreKind::JobVar, JobVarKey(db_id), attr);
}

bool RocksDbEmbeddedStore::UpdateJobToCtld(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::JobToCtld const& job_to_ctld) {
  return StoreProto_(txn_id, RocksStoreKind::JobFixed, JobFixedKey(db_id),
                     job_to_ctld);
}

bool RocksDbEmbeddedStore::UpdateRuntimeAttrOfJobIfExists(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::RuntimeAttrOfJob const& attr) {
  return StoreProtoIfExists_(txn_id, RocksStoreKind::JobVar, JobVarKey(db_id),
                             attr);
}

bool RocksDbEmbeddedStore::UpdateJobToCtldIfExists(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::JobToCtld const& job_to_ctld) {
  return StoreProtoIfExists_(txn_id, RocksStoreKind::JobFixed,
                             JobFixedKey(db_id), job_to_ctld);
}

bool RocksDbEmbeddedStore::FetchJobDataInDb(rocks_txn_id_t /*txn_id*/,
                                            db_id_t db_id,
                                            JobInEmbeddedDb* job_in_db) {
  return GetProto_(Cf::JobFixed, JobFixedKey(db_id),
                   job_in_db->mutable_job_to_ctld()) &&
         GetProto_(Cf::JobVar, JobVarKey(db_id),
                   job_in_db->mutable_runtime_attr());
}

bool RocksDbEmbeddedStore::AppendJobsToPendingAndAdvanceJobIds(
    const std::vector<JobInCtld*>& jobs,
    const std::vector<ExtraVariableWrite>& extra_variable_writes) {
  absl::MutexLock lock_jobs(&job_id_mu_);
  job_id_t job_id{next_job_id_};
  db_id_t job_db_id{next_job_db_id_};
  rocksdb::WriteBatch batch;
  struct AssignedJobIds {
    JobInCtld* job;
    job_id_t job_id;
    db_id_t job_db_id;
  };
  std::vector<AssignedJobIds> assigned;
  assigned.reserve(jobs.size());

  for (auto* job : jobs) {
    const auto assigned_job_id = job_id++;
    const auto assigned_db_id = job_db_id++;
    auto attr = job->RuntimeAttr();
    attr.set_job_id(assigned_job_id);
    attr.set_job_db_id(assigned_db_id);
    if (!PutProto_(&batch, Cf::JobFixed, JobFixedKey(assigned_db_id),
                   job->JobToCtld()) ||
        !PutProto_(&batch, Cf::JobVar, JobVarKey(assigned_db_id), attr))
      return false;
    assigned.push_back({job, assigned_job_id, assigned_db_id});
  }

  for (const auto& extra : extra_variable_writes) {
    if (!PutProto_(&batch, Cf::JobVar, JobVarKey(extra.db_id),
                   *extra.runtime_attr))
      return false;
  }

  if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextJobIdKey), job_id) ||
      !PutScalar_(&batch, Cf::Meta, MetaKey_(kNextJobDbIdKey), job_db_id))
    return false;

  if (!WriteBatch_(&batch, "rocksdb_append_jobs")) return false;
  for (const auto& item : assigned) {
    item.job->SetJobId(item.job_id);
    item.job->SetJobDbId(item.job_db_id);
  }
  next_job_id_ = job_id;
  next_job_db_id_ = job_db_id;
  return true;
}

bool RocksDbEmbeddedStore::CommitTerminal(const TerminalBatch& change) {
  if (change.jobs.empty() && change.steps.empty() &&
      change.active_jobs.empty() && change.active_steps.empty() &&
      change.purge_steps.empty() && change.new_primaries.empty())
    return true;
  absl::MutexLock lock(&step_id_mu_);
  rocksdb::WriteBatch batch;
  const auto archived_at = absl::ToUnixSeconds(absl::Now());
  auto put_snapshot = [&](const std::string& key, auto snapshot) {
    snapshot.set_archived_at_unix_seconds(archived_at);
    return PutProto_(&batch, Cf::Outbox, key, snapshot);
  };
  auto next_db_id = next_step_db_id_;
  struct PrimaryId {
    StepInCtld* step;
    step_db_id_t id;
  };
  std::vector<PrimaryId> assigned;
  for (auto* step : change.new_primaries) {
    const auto id = next_db_id++;
    auto attr = step->RuntimeAttr();
    attr.set_step_db_id(id);
    if (attr.step_id() != kPrimaryStepId || attr.job_db_id() <= 0) return false;
    if (IsFinishedStepStatus(attr.status())) {
      StepInEmbeddedDb snapshot;
      *snapshot.mutable_step_to_ctld() = step->StepToCtld();
      *snapshot.mutable_runtime_attr() = attr;
      const auto key =
          OutboxStepKey(attr.job_db_id(), attr.requeue_count(), attr.step_id());
      if (!put_snapshot(key, std::move(snapshot))) return false;
    } else if (!PutProto_(&batch, Cf::StepFixed, StepFixedKey(id),
                          step->StepToCtld()) ||
               !PutProto_(&batch, Cf::StepVar, StepVarKey(id), attr))
      return false;
    auto it = next_step_id_map_.find(step->job_id);
    const step_id_t next =
        it == next_step_id_map_.end()
            ? kPrimaryStepId + 1
            : std::max<step_id_t>(it->second, kPrimaryStepId + 1);
    if (!PutScalar_(&batch, Cf::Meta, NextStepIdKey(step->job_id), next))
      return false;
    assigned.push_back({step, id});
  }
  if (!assigned.empty() &&
      !PutScalar_(&batch, Cf::Meta, MetaKey_(kNextStepDbIdKey), next_db_id))
    return false;
  for (const auto& attr : change.active_jobs) {
    if (!PutProto_(&batch, Cf::JobVar, JobVarKey(attr.job_db_id()), attr))
      return false;
  }
  for (const auto& attr : change.active_steps) {
    if (!PutProto_(&batch, Cf::StepVar, StepVarKey(attr.step_db_id()), attr))
      return false;
  }
  for (auto id : change.purge_steps) {
    batch.Delete(Handle_(Cf::StepFixed), StepFixedKey(id));
    batch.Delete(Handle_(Cf::StepVar), StepVarKey(id));
  }
  for (const auto& job : change.jobs) {
    const auto& attr = job.runtime_attr();
    const auto id = attr.job_db_id();
    if (id <= 0 || !IsFinishedStepStatus(attr.status())) return false;
    const auto key = OutboxJobKey(id, attr.requeue_count());
    if (!put_snapshot(key, job)) return false;
    if (auto it = change.successors.find(id); it != change.successors.end()) {
      if (it->second.job_db_id() != id ||
          it->second.job_id() != attr.job_id() ||
          it->second.requeue_count() != attr.requeue_count() + 1 ||
          it->second.status() != crane::grpc::Pending)
        return false;
      if (!PutProto_(&batch, Cf::JobVar, JobVarKey(id), it->second))
        return false;
    } else {
      if (change.record_array_results && attr.has_array_task()) {
        if (attr.array_parent_db_id() <= 0) return false;
        const auto key = fmt::format("{}/{}", attr.array_parent_db_id(),
                                     attr.array_task().task_id());
        crane::grpc::RuntimeAttrOfJob result;
        result.set_array_parent_db_id(attr.array_parent_db_id());
        *result.mutable_array_task() = attr.array_task();
        result.set_job_id(attr.job_id());
        result.set_status(attr.status());
        result.set_exit_code(attr.exit_code());
        *result.mutable_start_time() = attr.start_time();
        if (!PutProto_(&batch, Cf::ArrayResults, key, result)) return false;
      }
      batch.Delete(Handle_(Cf::JobVar), JobVarKey(id));
      batch.Delete(Handle_(Cf::JobFixed), JobFixedKey(id));
    }
    batch.Delete(Handle_(Cf::Meta), NextStepIdKey(attr.job_id()));
  }
  // Delete completed parents after collecting all child results in this batch.
  for (const auto& job : change.jobs) {
    if (job.job_to_ctld().has_array_spec() &&
        !job.runtime_attr().has_array_task()) {
      auto prefix = std::to_string(job.runtime_attr().job_db_id());
      batch.DeleteRange(Handle_(Cf::ArrayResults), prefix + "/", prefix + "0");
    }
  }
  for (const auto& step : change.steps) {
    const auto& attr = step.runtime_attr();
    if (attr.job_db_id() <= 0 || !IsFinishedStepStatus(attr.status()))
      return false;
    const auto key =
        OutboxStepKey(attr.job_db_id(), attr.requeue_count(), attr.step_id());
    if (!put_snapshot(key, step)) return false;
    if (change.retain_steps.contains(attr.step_db_id())) {
      if (!PutProto_(&batch, Cf::StepVar, StepVarKey(attr.step_db_id()), attr))
        return false;
    } else {
      batch.Delete(Handle_(Cf::StepVar), StepVarKey(attr.step_db_id()));
      batch.Delete(Handle_(Cf::StepFixed), StepFixedKey(attr.step_db_id()));
    }
  }
  if (!WriteBatch_(&batch, "rocksdb_commit_terminal")) return false;
  for (auto [step, id] : assigned) {
    step->SetStepDbId(id);
    auto& next = next_step_id_map_[step->job_id];
    next = std::max<step_id_t>(next, kPrimaryStepId + 1);
  }
  next_step_db_id_ = next_db_id;
  for (const auto& job : change.jobs)
    next_step_id_map_.erase(job.runtime_attr().job_id());
  return true;
}

bool RocksDbEmbeddedStore::ReadArrayResults(
    std::vector<ArrayChildResult>* results) {
  results->clear();
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ReadOptions_(), Handle_(Cf::ArrayResults)));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    crane::grpc::RuntimeAttrOfJob attr;
    if (!ParseProto_(it->value().ToString(), &attr, it->key().ToString()) ||
        !attr.has_array_task())
      return false;
    results->push_back(
        {attr.array_parent_db_id(), attr.array_task().array_job_id(),
         attr.array_task().task_id(), attr.job_id(), attr.status(),
         attr.exit_code(), attr.start_time().seconds()});
  }
  return it->status().ok();
}

bool RocksDbEmbeddedStore::ReadOutbox(std::string_view after, size_t limit,
                                      std::vector<OutboxEntry>* entries) {
  entries->clear();
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ReadOptions_(), Handle_(Cf::Outbox)));
  it->Seek(rocksdb::Slice(after.data(), after.size()));
  if (!after.empty() && it->Valid() && it->key().ToStringView() == after)
    it->Next();
  while (it->Valid() && entries->size() < limit) {
    entries->push_back({it->key().ToString(), it->value().ToString()});
    it->Next();
  }
  if (it->status().ok()) return true;
  CRANE_ERROR("Outbox scan failed: {}", it->status().ToString());
  entries->clear();
  return false;
}

std::optional<EmbeddedDbClient::OutboxStats>
RocksDbEmbeddedStore::GetOutboxStats() {
  auto options = ReadOptions_();
  options.fill_cache = false;
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(options, Handle_(Cf::Outbox)));
  OutboxStats stats;
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    ++stats.records;
    stats.bytes += it->key().size() + it->value().size();
    // Both snapshot messages store the enqueue time in field 3. Skip the
    // Job/Step payload without allocating or decoding either protobuf.
    google::protobuf::io::CodedInputStream input(
        reinterpret_cast<const uint8_t*>(it->value().data()),
        it->value().size());
    while (const auto tag = input.ReadTag()) {
      if (tag == (3 << 3)) {
        uint64_t seconds;
        if (input.ReadVarint64(&seconds) && seconds > 0 &&
            (stats.oldest_timestamp == 0 || seconds < stats.oldest_timestamp))
          stats.oldest_timestamp = seconds;
        break;
      }
      if (!google::protobuf::internal::WireFormatLite::SkipField(&input, tag))
        break;
    }
  }
  if (!it->status().ok()) return std::nullopt;
  return stats;
}

bool RocksDbEmbeddedStore::ConfirmOutbox(const std::vector<std::string>& keys) {
  rocksdb::WriteBatch batch;
  for (const auto& key : keys) batch.Delete(Handle_(Cf::Outbox), key);
  return keys.empty() || WriteBatch_(&batch, "rocksdb_confirm_outbox");
}

bool RocksDbEmbeddedStore::PurgeEndedJobs(
    const std::unordered_map<job_id_t, job_db_id_t>& job_ids) {
  rocksdb::WriteBatch batch;
  for (const auto& [job_id, db_id] : job_ids) {
    batch.Delete(Handle_(Cf::JobVar), JobVarKey(db_id));
    batch.Delete(Handle_(Cf::JobFixed), JobFixedKey(db_id));
    batch.Delete(Handle_(Cf::Meta), NextStepIdKey(job_id));
  }

  auto begin = std::chrono::steady_clock::now();
  if (!WriteBatch_(&batch, "rocksdb_purge_jobs")) return false;
  {
    absl::MutexLock lock_steps(&step_id_mu_);
    for (const auto& job_id : job_ids | std::views::keys)
      next_step_id_map_.erase(job_id);
  }
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - begin)
                        .count();
  CRANE_TRACE(
      "EmbeddedDbRocksDBDiag embedded_backend=RocksDB op=purge_jobs "
      "rocksdb_purge_job_count={} rocksdb_write_batch_ops={} "
      "rocksdb_write_ms={} rocksdb_sync={}",
      job_ids.size(), batch.Count(), elapsed_ms, g_config.RocksDb.SyncWrites);
  return true;
}

bool RocksDbEmbeddedStore::AppendSteps(const std::vector<StepInCtld*>& steps) {
  absl::MutexLock lock_steps(&step_id_mu_);
  db_id_t step_db_id{next_step_db_id_};
  auto next_step_id_map{next_step_id_map_};
  std::unordered_set<job_id_t> touched_job_ids;
  rocksdb::WriteBatch batch;
  struct AssignedStepIds {
    StepInCtld* step;
    step_id_t step_id;
    step_db_id_t step_db_id;
  };
  std::vector<AssignedStepIds> assigned;
  assigned.reserve(steps.size());

  for (auto* step : steps) {
    auto& next_step_id = next_step_id_map[step->job_id];
    touched_job_ids.insert(step->job_id);
    // A COMMON may arrive before PRIMARY. Older stores can still have 1
    // as the next ID after appending DAEMON.
    next_step_id = std::max(next_step_id, kFirstCommonStepId);
    step_id_t step_id = 0;
    if (step->StepType() == crane::grpc::DAEMON)
      step_id = kDaemonStepId;
    else if (step->StepType() == crane::grpc::PRIMARY)
      step_id = kPrimaryStepId;
    else
      step_id = next_step_id++;
    const auto assigned_db_id = step_db_id++;
    auto attr = step->RuntimeAttr();
    attr.set_step_id(step_id);
    attr.set_step_db_id(assigned_db_id);
    if (!PutProto_(&batch, Cf::StepFixed, StepFixedKey(assigned_db_id),
                   step->StepToCtld()) ||
        !PutProto_(&batch, Cf::StepVar, StepVarKey(assigned_db_id), attr))
      return false;
    assigned.push_back({step, step_id, assigned_db_id});
  }

  for (const auto& job_id : touched_job_ids) {
    if (!PutScalar_(&batch, Cf::Meta, NextStepIdKey(job_id),
                    next_step_id_map[job_id]))
      return false;
  }
  if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextStepDbIdKey), step_db_id))
    return false;

  if (!WriteBatch_(&batch, "rocksdb_append_steps")) return false;
  for (const auto& item : assigned) {
    item.step->SetStepId(item.step_id);
    item.step->SetStepDbId(item.step_db_id);
  }
  next_step_id_map_ = std::move(next_step_id_map);
  next_step_db_id_ = step_db_id;
  return true;
}

bool RocksDbEmbeddedStore::PurgeEndedSteps(
    const std::vector<step_db_id_t>& db_ids) {
  rocksdb::WriteBatch batch;
  for (const auto& id : db_ids) {
    batch.Delete(Handle_(Cf::StepVar), StepVarKey(id));
    batch.Delete(Handle_(Cf::StepFixed), StepFixedKey(id));
  }
  auto begin = std::chrono::steady_clock::now();
  if (!WriteBatch_(&batch, "rocksdb_purge_steps")) return false;
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - begin)
                        .count();
  CRANE_TRACE(
      "EmbeddedDbRocksDBDiag embedded_backend=RocksDB op=purge_steps "
      "rocksdb_purge_step_count={} rocksdb_write_batch_ops={} "
      "rocksdb_write_ms={} rocksdb_sync={}",
      db_ids.size(), batch.Count(), elapsed_ms, g_config.RocksDb.SyncWrites);
  return true;
}

bool RocksDbEmbeddedStore::UpdateRuntimeAttrOfStep(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::RuntimeAttrOfStep const& attr) {
  return StoreProto_(txn_id, RocksStoreKind::StepVar, StepVarKey(db_id), attr);
}

bool RocksDbEmbeddedStore::UpdateStepToCtld(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::StepToCtld const& step_to_ctld) {
  return StoreProto_(txn_id, RocksStoreKind::StepFixed, StepFixedKey(db_id),
                     step_to_ctld);
}

bool RocksDbEmbeddedStore::UpdateRuntimeAttrOfStepIfExists(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::RuntimeAttrOfStep const& attr) {
  return StoreProtoIfExists_(txn_id, RocksStoreKind::StepVar, StepVarKey(db_id),
                             attr);
}

bool RocksDbEmbeddedStore::UpdateStepToCtldIfExists(
    rocks_txn_id_t txn_id, db_id_t db_id,
    crane::grpc::StepToCtld const& step_to_ctld) {
  return StoreProtoIfExists_(txn_id, RocksStoreKind::StepFixed,
                             StepFixedKey(db_id), step_to_ctld);
}

bool RocksDbEmbeddedStore::FetchStepDataInDb(rocks_txn_id_t /*txn_id*/,
                                             db_id_t db_id,
                                             StepInEmbeddedDb* step_in_db) {
  return GetProto_(Cf::StepFixed, StepFixedKey(db_id),
                   step_in_db->mutable_step_to_ctld()) &&
         GetProto_(Cf::StepVar, StepVarKey(db_id),
                   step_in_db->mutable_runtime_attr());
}

bool RocksDbEmbeddedStore::UpdateReservationInfo(
    rocks_txn_id_t txn_id, const ResvId& name,
    const crane::grpc::CreateReservationRequest& reservation_req) {
  return StoreProto_(txn_id, RocksStoreKind::Reservation, name,
                     reservation_req);
}

bool RocksDbEmbeddedStore::DeleteReservationInfo(rocks_txn_id_t txn_id,
                                                 const ResvId& name) {
  return DeleteKey_(txn_id, RocksStoreKind::Reservation, name);
}

std::string RocksDbEmbeddedStore::JobFixedKey(db_id_t db_id) {
  return fmt::format("{}{}", kJobFixedPrefix, db_id);
}

std::string RocksDbEmbeddedStore::JobVarKey(db_id_t db_id) {
  return fmt::format("{}{}", kJobVarPrefix, db_id);
}

std::string RocksDbEmbeddedStore::StepFixedKey(step_db_id_t db_id) {
  return fmt::format("{}{}", kStepFixedPrefix, db_id);
}

std::string RocksDbEmbeddedStore::StepVarKey(step_db_id_t db_id) {
  return fmt::format("{}{}", kStepVarPrefix, db_id);
}

std::string RocksDbEmbeddedStore::NextStepIdKey(job_id_t job_id) {
  return fmt::format("{}{}", kNextStepIdPrefix, job_id);
}

rocksdb::ColumnFamilyHandle* RocksDbEmbeddedStore::Handle_(Cf cf) const {
  return cf_handles_[static_cast<size_t>(cf)];
}

rocksdb::ColumnFamilyHandle* RocksDbEmbeddedStore::Handle_(
    RocksStoreKind kind) const {
  switch (kind) {
  case RocksStoreKind::JobVar:
    return Handle_(Cf::JobVar);
  case RocksStoreKind::JobFixed:
    return Handle_(Cf::JobFixed);
  case RocksStoreKind::StepVar:
    return Handle_(Cf::StepVar);
  case RocksStoreKind::StepFixed:
    return Handle_(Cf::StepFixed);
  case RocksStoreKind::Reservation:
    return Handle_(Cf::Reservation);
  }
  return nullptr;
}

rocksdb::WriteOptions RocksDbEmbeddedStore::WriteOptions_() {
  rocksdb::WriteOptions opts;
  opts.sync = g_config.RocksDb.SyncWrites;
  return opts;
}

rocksdb::ReadOptions RocksDbEmbeddedStore::ReadOptions_() {
  rocksdb::ReadOptions opts;
  return opts;
}

bool RocksDbEmbeddedStore::WriteBatch_(rocksdb::WriteBatch* batch,
                                       std::string_view op_name) {
  auto begin = std::chrono::steady_clock::now();
  auto status = db_->Write(WriteOptions_(), batch);
  auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - begin)
                        .count();
  if (!status.ok()) {
    CRANE_ERROR(
        "RocksDB write failed: op={} ops={} elapsed_ms={} sync={} error={}",
        op_name, batch->Count(), elapsed_ms, g_config.RocksDb.SyncWrites,
        ToString_(status));
    return false;
  }
  CRANE_TRACE(
      "EmbeddedDbRocksDBDiag embedded_backend=RocksDB op={} "
      "rocksdb_write_batch_ops={} rocksdb_write_bytes={} rocksdb_write_ms={} "
      "rocksdb_sync={}",
      op_name, batch->Count(), batch->GetDataSize(), elapsed_ms,
      g_config.RocksDb.SyncWrites);
  return true;
}

bool RocksDbEmbeddedStore::PutProto_(
    rocksdb::WriteBatch* batch, Cf cf, std::string const& key,
    google::protobuf::MessageLite const& value) {
  batch->Put(Handle_(cf), key, SerializeProto_(value));
  return true;
}

bool RocksDbEmbeddedStore::PutScalar_(rocksdb::WriteBatch* batch, Cf cf,
                                      std::string const& key, const void* value,
                                      size_t size) {
  batch->Put(Handle_(cf), key, ScalarValue_(value, size));
  return true;
}

bool RocksDbEmbeddedStore::GetProto_(
    Cf cf, std::string const& key, google::protobuf::MessageLite* value) const {
  std::string data;
  auto status = db_->Get(ReadOptions_(), Handle_(cf), key, &data);
  if (!status.ok()) {
    if (status.IsNotFound()) return false;
    CRANE_ERROR("RocksDB failed to fetch proto key {}: {}", key,
                ToString_(status));
    return false;
  }
  return ParseProto_(data, value, key);
}

bool RocksDbEmbeddedStore::GetScalar_(Cf cf, std::string const& key,
                                      void* value, size_t size) const {
  std::string data;
  auto status = db_->Get(ReadOptions_(), Handle_(cf), key, &data);
  if (!status.ok()) {
    if (status.IsNotFound()) return false;
    CRANE_ERROR("RocksDB failed to fetch scalar key {}: {}", key,
                ToString_(status));
    return false;
  }
  if (data.size() != size) {
    CRANE_ERROR("RocksDB scalar key {} size mismatch: expect {}, got {}", key,
                size, data.size());
    return false;
  }
  std::memcpy(value, data.data(), size);
  return true;
}

bool RocksDbEmbeddedStore::StoreProto_(
    rocks_txn_id_t txn_id, RocksStoreKind kind, std::string const& key,
    google::protobuf::MessageLite const& value) {
  if (txn_id == 0) {
    rocksdb::WriteBatch batch;
    if (!PutProto_(&batch, CfFromStoreKind_(kind), key, value)) return false;
    return WriteBatch_(&batch, "rocksdb_store_proto");
  }

  absl::MutexLock lock(&txn_mu_);
  auto it = pending_batches_.find(txn_id);
  if (it == pending_batches_.end()) {
    CRANE_ERROR("RocksDB store references unknown txn id {}", txn_id);
    return false;
  }
  it->second.batch.Put(Handle_(kind), key, SerializeProto_(value));
  return true;
}

bool RocksDbEmbeddedStore::StoreProtoIfExists_(
    rocks_txn_id_t txn_id, RocksStoreKind kind, std::string const& key,
    google::protobuf::MessageLite const& value) {
  std::string existing;
  const auto status =
      db_->Get(ReadOptions_(), Handle_(CfFromStoreKind_(kind)), key, &existing);
  if (!status.ok()) {
    if (status.IsNotFound()) return kind != RocksStoreKind::JobVar;
    CRANE_ERROR("Failed to check RocksDB key {}: {}", key, status.ToString());
    return false;
  }
  return StoreProto_(txn_id, kind, key, value);
}

bool RocksDbEmbeddedStore::DeleteKey_(rocks_txn_id_t txn_id,
                                      RocksStoreKind kind,
                                      std::string const& key) {
  if (txn_id == 0) {
    rocksdb::WriteBatch batch;
    batch.Delete(Handle_(kind), key);
    return WriteBatch_(&batch, "rocksdb_delete_key");
  }

  absl::MutexLock lock(&txn_mu_);
  auto it = pending_batches_.find(txn_id);
  if (it == pending_batches_.end()) {
    CRANE_ERROR("RocksDB delete references unknown txn id {}", txn_id);
    return false;
  }
  it->second.batch.Delete(Handle_(kind), key);
  return true;
}

bool RocksDbEmbeddedStore::InitMeta_() {
  rocksdb::WriteBatch batch;
  job_id_t next_job_id = 1;
  db_id_t next_job_db_id = 1;
  db_id_t next_step_db_id = 1;

  if (!GetScalar_(Cf::Meta, MetaKey_(kNextJobIdKey), &next_job_id)) {
    if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextJobIdKey), next_job_id))
      return false;
  }
  if (!GetScalar_(Cf::Meta, MetaKey_(kNextJobDbIdKey), &next_job_db_id)) {
    if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextJobDbIdKey),
                    next_job_db_id))
      return false;
  }
  if (!GetScalar_(Cf::Meta, MetaKey_(kNextStepDbIdKey), &next_step_db_id)) {
    if (!PutScalar_(&batch, Cf::Meta, MetaKey_(kNextStepDbIdKey),
                    next_step_db_id))
      return false;
  }

  if (batch.Count() > 0 && !WriteBatch_(&batch, "rocksdb_init_meta")) {
    return false;
  }

  {
    absl::MutexLock lock(&job_id_mu_);
    next_job_id_ = next_job_id;
    next_job_db_id_ = next_job_db_id;
  }
  {
    absl::MutexLock lock(&step_id_mu_);
    next_step_db_id_ = next_step_db_id;
  }
  return true;
}

bool RocksDbEmbeddedStore::LoadNextStepIdCache_() {
  absl::MutexLock lock(&step_id_mu_);
  next_step_id_map_.clear();

  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ReadOptions_(), Handle_(Cf::Meta)));
  for (it->Seek(std::string{kNextStepIdPrefix}); it->Valid(); it->Next()) {
    auto key = it->key().ToString();
    if (!key.starts_with(kNextStepIdPrefix)) break;
    job_id_t job_id =
        std::stoul(key.substr(std::string{kNextStepIdPrefix}.size()));
    uint32_t next_step_id;
    auto data = it->value().ToString();
    if (data.size() != sizeof(next_step_id)) {
      CRANE_ERROR("Invalid RocksDB next_step_id entry size for key {}", key);
      return false;
    }
    std::memcpy(&next_step_id, data.data(), sizeof(next_step_id));
    next_step_id_map_[job_id] = next_step_id;
  }
  if (!it->status().ok()) {
    CRANE_ERROR("Failed to scan RocksDB next_step_id keys: {}",
                ToString_(it->status()));
    return false;
  }
  return true;
}

bool RocksDbEmbeddedStore::RebuildMissingNextStepIds_(
    const std::unordered_map<job_id_t, uint32_t>& max_step_id_by_job) {
  absl::MutexLock lock(&step_id_mu_);
  rocksdb::WriteBatch batch;
  std::vector<std::pair<job_id_t, uint32_t>> rebuilt_entries;
  for (const auto& [job_id, max_step_id] : max_step_id_by_job) {
    if (!next_step_id_map_.contains(job_id)) {
      auto next_step_id =
          std::max<step_id_t>(max_step_id + 1, kPrimaryStepId + 1);
      if (!PutScalar_(&batch, Cf::Meta, NextStepIdKey(job_id), next_step_id))
        return false;
      rebuilt_entries.emplace_back(job_id, next_step_id);
    }
  }
  if (batch.Count() > 0 &&
      !WriteBatch_(&batch, "rocksdb_rebuild_next_step_id")) {
    return false;
  }
  for (const auto& [job_id, next_step_id] : rebuilt_entries)
    next_step_id_map_[job_id] = next_step_id;
  return true;
}

bool RocksDbEmbeddedStore::DeleteNextStepIdKeys_(rocksdb::WriteBatch* batch) {
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ReadOptions_(), Handle_(Cf::Meta)));
  for (it->Seek(std::string{kNextStepIdPrefix}); it->Valid(); it->Next()) {
    auto key = it->key().ToString();
    if (!key.starts_with(kNextStepIdPrefix)) break;
    batch->Delete(Handle_(Cf::Meta), key);
  }
  if (!it->status().ok()) {
    CRANE_ERROR("Failed to scan RocksDB next_step_id keys for deletion: {}",
                ToString_(it->status()));
    return false;
  }
  return true;
}

rocksdb::CompressionType RocksDbEmbeddedStore::ParseCompression_(
    std::string compression) {
  absl::AsciiStrToLower(&compression);
  if (compression == "lz4") return rocksdb::kLZ4Compression;
  if (compression == "snappy") return rocksdb::kSnappyCompression;
  if (compression == "zlib") return rocksdb::kZlibCompression;
  if (compression == "zstd") return rocksdb::kZSTD;
  if (compression == "none" || compression == "no")
    return rocksdb::kNoCompression;
  CRANE_WARN("Unknown RocksDB compression '{}', fallback to lz4", compression);
  return rocksdb::kLZ4Compression;
}

bool RocksDbEmbeddedStore::IsNotFound_(rocksdb::Status const& status) {
  return status.IsNotFound() || status.IsInvalidArgument();
}

std::string RocksDbEmbeddedStore::ToString_(rocksdb::Status const& status) {
  return status.ToString();
}

bool RocksDbEmbeddedStore::ParseProto_(std::string const& data,
                                       google::protobuf::MessageLite* value,
                                       std::string_view key) {
  if (!value->ParseFromArray(data.data(), static_cast<int>(data.size()))) {
    CRANE_ERROR("Failed to parse RocksDB proto key {}", key);
    return false;
  }
  return true;
}

std::string RocksDbEmbeddedStore::SerializeProto_(
    google::protobuf::MessageLite const& value) {
  std::string data;
  data.resize(value.ByteSizeLong());
  value.SerializeToArray(data.data(), static_cast<int>(data.size()));
  return data;
}

std::string RocksDbEmbeddedStore::ScalarValue_(const void* value, size_t size) {
  return {static_cast<const char*>(value), size};
}

bool RocksDbEmbeddedStore::ParseDbId_(std::string const& key,
                                      std::string_view prefix, db_id_t* id) {
  if (!key.starts_with(prefix)) return false;
  *id = std::stol(key.substr(prefix.size()));
  return true;
}

std::string RocksDbEmbeddedStore::MetaKey_(std::string_view name) {
  return std::string{name};
}

RocksDbEmbeddedStore::Cf RocksDbEmbeddedStore::CfFromStoreKind_(
    RocksStoreKind kind) {
  switch (kind) {
  case RocksStoreKind::JobVar:
    return Cf::JobVar;
  case RocksStoreKind::JobFixed:
    return Cf::JobFixed;
  case RocksStoreKind::StepVar:
    return Cf::StepVar;
  case RocksStoreKind::StepFixed:
    return Cf::StepFixed;
  case RocksStoreKind::Reservation:
    return Cf::Reservation;
  }
  return Cf::Reservation;
}

}  // namespace Ctld
