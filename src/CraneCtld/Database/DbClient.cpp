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

#include "DbClient.h"

#include <algorithm>
#include <bsoncxx/exception/exception.hpp>
#include <cstdint>
#include <limits>
#include <mongocxx/exception/exception.hpp>

#include "crane/AccountingTime.h"

namespace Ctld {

using bsoncxx::builder::basic::kvp;
using namespace std::chrono_literals;

namespace {
using TimeRange = std::pair<std::chrono::sys_seconds /*start*/,
                            std::chrono::sys_seconds /*end*/>;

// EfficientSplitTimeRange(start, end)
//
// Why this exists (and why it looks a bit “state-machine-ish”):
// The caller queries multiple bucketed summary collections (hour/day/month). To
// minimize DB work, we want to cover [start, end) with as few ranges as
// possible, while *only* emitting ranges that align with the bucket boundaries
// each table can serve.
//
// Semantics:
// - Input is treated as [start, end) (half-open).
// - Output ranges are contiguous, non-overlapping, and cover exactly [start,
// end).
// - Each range is tagged with the coarsest job summary granularity we are
//   allowed to use.
//
// Allowed range shapes (constraints come from bucket boundary alignment):
// - MONTH: one or more full months, only when `cur` is exactly at a month
//   boundary (00:00 of day 1). We stop at the start of the month that contains
//   `end` so we never include a trailing partial month.
// - DAY: one or more full days, but never crossing a month boundary, and never
//   including a trailing partial day (when `end` is not at 00:00).
// - HOUR: catch-all for anything that is not a full-day-aligned chunk.
//   Despite the name, we emit “remainder of current day”:
//     [cur, min(next day boundary, end))
//   This keeps behavior compatible with the existing hourly job summary query
//   path.
// @returns idx: HOUR = 0, DAY = 1, MONTH = 2
std::array<std::vector<TimeRange>, 3> SplitToTimeRange(
    std::chrono::sys_seconds start, std::chrono::sys_seconds end) {
  using namespace std::chrono;
  std::array<std::vector<TimeRange>, 3> result;
  const int HOUR = 0;
  const int DAY = 1;
  const int MONTH = 2;

  if (start >= end) return result;

  auto cur = start;
  while (cur < end) {
    // We always advance `cur` forward, emitting the largest legal chunk.
    // Invariants:
    // - `cur` is always the next uncovered point in [start, end)
    // - every push_back emits [cur, something] and then sets cur = something
    auto cur_day = floor<days>(cur);
    sys_seconds cur_day_start = sys_seconds{cur_day};
    // 00:00 means "no offset from the start of this day".
    bool cur_at_day_boundary = (cur - cur_day_start == seconds{0});

    // Only consider MONTH/DAY merges when we are exactly at 00:00.
    // If not at a day boundary, we must fall back to HOUR.
    if (cur_at_day_boundary) {
      year_month_day ymd{cur_day};

      // MONTH merge is only legal at a month boundary (day==1 at 00:00).
      // We can merge multiple full months at once, but we cannot include the
      // month containing `end` unless `end` is also at that month boundary.
      if (static_cast<unsigned>(ymd.day()) == 1) {
        // year-month-day(1)
        sys_days month_start = sys_days{ymd.year() / ymd.month() / 1};

        // `end_month_start` is the month boundary of the month containing
        // `end`. Using it as the stop point ensures we never include a partial
        // month.
        auto end_day = floor<days>(end);
        year_month_day end_ymd{end_day};
        sys_days end_month_start =
            sys_days{end_ymd.year() / end_ymd.month() / 1};

        // `end_month_start` is the month boundary of the month containing
        // `end`. If `end_month_start` == `month_start`, then `end` lies within
        // the `month_start`, and we cannot do a MONTH merge.
        if (end_month_start > month_start) {
          result[MONTH].push_back(
              {sys_seconds{month_start}, sys_seconds{end_month_start}});
          cur = sys_seconds{end_month_start};
          continue;
        }
      }

      // DAY merge: we can merge consecutive full days, but we must not cross a
      // month boundary, and we must not include the final partial day.
      year_month ym{ymd.year(), ymd.month()};
      sys_days next_month_start = sys_days{(ym + months{1}) / 1};

      // floor<days>(end) is the start of the day containing `end`.
      // If `end` is not at 00:00, that last day is partial and must not be
      // included in DAY/MONTH merges.
      sys_seconds end_trunc_to_day = sys_seconds{floor<days>(end)};
      sys_seconds day_end =
          std::min(sys_seconds{next_month_start}, end_trunc_to_day);

      if (day_end > cur) {
        result[DAY].push_back({cur, day_end});
        cur = day_end;
        continue;
      }
      // Otherwise, `end` lies within the same day, but not at 00:00; we must
      // fall through to HOUR to cover the partial-day remainder.
    }

    // HOUR fallback: cover until next day boundary (or end), then loop.
    // Note: This does NOT emit fixed 1-hour slices; it emits at most 1 segment
    // per day when we’re in the fallback path.
    sys_seconds next_day = cur_day_start + days{1};
    sys_seconds hour_end = std::min(next_day, end);
    result[HOUR].push_back({cur, hour_end});
    cur = hour_end;
  }
  return result;
}

std::optional<std::pair<job_id_t, uint32_t>> RuntimeAttrToArrayIdentity_(
    const crane::grpc::RuntimeAttrOfJob& runtime_attr) {
  if (runtime_attr.has_array_task()) {
    return std::pair{runtime_attr.array_task().array_job_id(),
                     runtime_attr.array_task().task_id()};
  }

  return std::nullopt;
}

struct ArraySpecDbFields {
  int64_t start{-1};
  int64_t end{-1};
  int64_t stride{-1};
  int64_t max_concurrent{-1};
};

ArraySpecDbFields JobToCtldToArraySpecFields_(
    const crane::grpc::JobToCtld& job_to_ctld) {
  ArraySpecDbFields fields;
  if (!job_to_ctld.has_array_spec()) {
    return fields;
  }

  const auto& array_spec = job_to_ctld.array_spec();
  fields.start = array_spec.start();
  fields.end = array_spec.end();
  if (array_spec.has_stride()) {
    fields.stride = array_spec.stride();
  }
  if (array_spec.has_max_concurrent()) {
    fields.max_concurrent = array_spec.max_concurrent();
  }
  return fields;
}

void AppendUnionWithRanges(mongocxx::pipeline& pipeline,
                           const std::string& coll,
                           const bsoncxx::document::view& match_bson,
                           bool first_is_match) {
  using namespace bsoncxx::builder::basic;
  if (first_is_match) {
    pipeline.match(match_bson);
  } else {
    pipeline.append_stage(
        make_document(
            kvp("$unionWith",
                make_document(kvp("coll", coll),
                              kvp("pipeline", make_array(make_document(kvp(
                                                  "$match", match_bson)))))))
            .view());
  }
}

void SetJobSummaryQueryTimeFilter(const std::string& time_field,
                                  const std::vector<TimeRange>& range,
                                  bsoncxx::builder::basic::document& document) {
  bsoncxx::builder::basic::array time_array;
  for (auto& r : range)
    time_array.append(bsoncxx::builder::basic::make_document(
        kvp(time_field,
            bsoncxx::builder::basic::make_document(
                kvp("$gte", bsoncxx::types::b_date{std::chrono::time_point_cast<
                                std::chrono::milliseconds>(r.first)}),
                kvp("$lt", bsoncxx::types::b_date{std::chrono::time_point_cast<
                               std::chrono::milliseconds>(r.second)})))));
  document.append(kvp("$or", time_array));
}

template <typename T>
  requires std::is_same_v<std::remove_cvref_t<T>,
                          crane::grpc::QueryJobSizeSummaryRequest> ||
           std::is_same_v<std::remove_cvref_t<T>,
                          crane::grpc::QueryJobSummaryRequest>
void SetJobSummaryQueryCommonFilter(
    const T* request, bsoncxx::builder::basic::document& match_doc) {
  constexpr bool is_size_request =
      std::is_same_v<std::remove_cvref_t<T>,
                     crane::grpc::QueryJobSizeSummaryRequest>;
  // account
  if (request && request->filter_accounts_size() > 0) {
    bsoncxx::builder::basic::array arr;
    for (const auto& account : request->filter_accounts()) arr.append(account);
    match_doc.append(kvp(
        "account", bsoncxx::builder::basic::make_document(kvp("$in", arr))));
  }
  // username
  if (request && request->filter_users_size() > 0) {
    bsoncxx::builder::basic::array arr;
    for (const auto& user : request->filter_users()) arr.append(user);
    match_doc.append(kvp(
        "username", bsoncxx::builder::basic::make_document(kvp("$in", arr))));
  }

  // submit gid (id_group)
  if (request && request->filter_gids_size() > 0) {
    bsoncxx::builder::basic::array arr;
    for (const auto& gid : request->filter_gids())
      arr.append(static_cast<int32_t>(gid));
    match_doc.append(kvp(
        "id_group", bsoncxx::builder::basic::make_document(kvp("$in", arr))));
  }
  // qos
  if (request && request->filter_qoss_size() > 0) {
    bsoncxx::builder::basic::array arr;
    for (const auto& qos : request->filter_qoss()) arr.append(qos);
    match_doc.append(
        kvp("qos", bsoncxx::builder::basic::make_document(kvp("$in", arr))));
  }
  // wckey
  if (request && request->filter_wckeys_size() > 0) {
    bsoncxx::builder::basic::array arr;
    for (const auto& wckey : request->filter_wckeys()) arr.append(wckey);
    match_doc.append(
        kvp("wckey", bsoncxx::builder::basic::make_document(kvp("$in", arr))));
  }

  if constexpr (is_size_request) {
    if (request && request->filter_job_ids_size() > 0) {
      bsoncxx::builder::basic::array arr;
      for (const auto& job_id : request->filter_job_ids())
        arr.append(static_cast<int32_t>(job_id));
      match_doc.append(kvp(
          "job_id", bsoncxx::builder::basic::make_document(kvp("$in", arr))));
    }

    // partition
    if (request && request->filter_partitions_size() > 0) {
      bsoncxx::builder::basic::array arr;
      for (const auto& partition : request->filter_partitions())
        arr.append(partition);
      match_doc.append(
          kvp("partition_name",
              bsoncxx::builder::basic::make_document(kvp("$in", arr))));
    }

    // nodename_list
    if (request && request->filter_nodename_list_size() > 0) {
      bsoncxx::builder::basic::array arr;
      for (const auto& nodename : request->filter_nodename_list())
        arr.append(nodename);
      match_doc.append(
          kvp("nodename_list",
              bsoncxx::builder::basic::make_document(kvp("$in", arr))));
    }
  }

  return;
}

bsoncxx::document::value MakePendingAggregationFilter_() {
  using bsoncxx::builder::basic::make_array;
  using bsoncxx::builder::basic::make_document;

  return make_document(
      kvp("aggregated", make_document(kvp("$ne", true))),
      kvp("state",
          make_document(kvp(
              "$in",
              make_array(
                  static_cast<int32_t>(crane::grpc::JobStatus::Cancelled),
                  static_cast<int32_t>(crane::grpc::JobStatus::Completed),
                  static_cast<int32_t>(crane::grpc::JobStatus::OutOfMemory),
                  static_cast<int32_t>(crane::grpc::JobStatus::ExceedTimeLimit),
                  static_cast<int32_t>(crane::grpc::JobStatus::Failed))))));
}

}  // namespace

bool MongodbClient::Connect() {
  try {
    m_connect_pool_ =
        std::make_unique<mongocxx::pool>(mongocxx::uri{m_connect_uri_});
    mongocxx::pool::entry client = m_connect_pool_->acquire();

    // Probe MongoDB server version for feature gating.
    // We must not crash on old servers (e.g. 4.0) that don't support
    // the $unionWith stage used by job summary queries.
    try {
      using bsoncxx::builder::basic::kvp;
      using bsoncxx::builder::basic::make_document;

      auto admin_db = (*client)["admin"];
      auto build_info =
          admin_db.run_command(make_document(kvp("buildInfo", 1)));
      auto view = build_info.view();

      auto ver_arr_ele = view["versionArray"];
      if (ver_arr_ele && ver_arr_ele.type() == bsoncxx::type::k_array) {
        auto arr = ver_arr_ele.get_array().value;
        int idx = 0;
        for (auto&& ele : arr) {
          if (ele.type() == bsoncxx::type::k_int32) {
            int v = ele.get_int32().value;
            if (idx == 0) m_mongo_server_version_.major = v;
            if (idx == 1) m_mongo_server_version_.minor = v;
            if (idx == 2) m_mongo_server_version_.patch = v;
          }
          ++idx;
          if (idx >= 3) break;
        }
      }

      // Job summary queries require $unionWith (MongoDB >= 4.4).
      m_job_summary_enabled_ = MongoVersionAtLeast_(4, 4);

      if (!m_job_summary_enabled_) {
        CRANE_LOGGER_WARN(
            m_logger_,
            "MongoDB {}.{}.{} detected (<4.4). Job summary aggregation/query "
            "disabled.",
            m_mongo_server_version_.major, m_mongo_server_version_.minor,
            m_mongo_server_version_.patch);
      } else {
        CRANE_LOGGER_INFO(m_logger_, "MongoDB {}.{}.{} detected.",
                          m_mongo_server_version_.major,
                          m_mongo_server_version_.minor,
                          m_mongo_server_version_.patch);
      }
    } catch (const std::exception& e) {
      // If we cannot detect the server version, be conservative.
      m_mongo_server_version_ = {};
      m_job_summary_enabled_ = false;
      CRANE_LOGGER_WARN(m_logger_,
                        "Failed to probe MongoDB buildInfo; job summary "
                        "disabled. error={}",
                        e.what());
    }

    std::vector<std::string> database_name = client->list_database_names();

    if (std::ranges::find(database_name, m_db_name_) == database_name.end()) {
      CRANE_INFO(
          "Mongodb: database {} is not existed, crane will create the new "
          "database.",
          m_db_name_);
    }
  } catch (const mongocxx::exception& e) {
    CRANE_CRITICAL(e.what());
    return false;
  }

  return CheckDefaultRootAccountUserAndInit_();
}

std::optional<crane::grpc::ArraySpec> MongodbClient::ViewToArraySpec_(
    const bsoncxx::document::view& view) {
  auto start = ViewValueOr_(view["array_start"], int64_t{-1});
  auto end = ViewValueOr_(view["array_end"], int64_t{-1});
  if (start < 0 || end < 0 || end < start) return std::nullopt;

  crane::grpc::ArraySpec array_spec;
  array_spec.set_start(static_cast<uint32_t>(start));
  array_spec.set_end(static_cast<uint32_t>(end));

  if (auto stride = ViewValueOr_(view["array_stride"], int64_t{-1});
      stride > 0) {
    array_spec.set_stride(static_cast<uint32_t>(stride));
  }

  if (auto max_concurrent =
          ViewValueOr_(view["array_max_concurrent"], int64_t{-1});
      max_concurrent > 0) {
    array_spec.set_max_concurrent(static_cast<uint32_t>(max_concurrent));
  }

  return array_spec;
}

bool MongodbClient::CheckDefaultRootAccountUserAndInit_() {
  Qos qos;
  if (!SelectQos("name", kUnlimitedQosName, &qos)) {
    CRANE_TRACE("Default Qos {} not found, crane will create it",
                kUnlimitedQosName);

    qos.name = kUnlimitedQosName;
    qos.description = "Crane default qos for unlimited resource";
    qos.priority = 0;
    qos.max_jobs_per_user =
        std::numeric_limits<decltype(qos.max_jobs_per_user)>::max();
    qos.max_running_jobs_per_user =
        std::numeric_limits<decltype(qos.max_running_jobs_per_user)>::max();
    qos.max_time_limit_per_job = absl::Seconds(kJobMaxTimeLimitSec);
    qos.max_cpus_per_user = kUnlimitedCpu;
    qos.reference_count = 1;
    qos.max_submit_jobs_per_user =
        std::numeric_limits<decltype(qos.max_submit_jobs_per_user)>::max();
    qos.max_submit_jobs_per_account =
        std::numeric_limits<decltype(qos.max_submit_jobs_per_account)>::max();
    qos.max_jobs_per_account =
        std::numeric_limits<decltype(qos.max_jobs_per_account)>::max();
    qos.max_submit_jobs =
        std::numeric_limits<decltype(qos.max_submit_jobs)>::max();
    qos.max_submit_jobs_per_user =
        std::numeric_limits<decltype(qos.max_submit_jobs_per_user)>::max();
    qos.max_submit_jobs_per_account =
        std::numeric_limits<decltype(qos.max_submit_jobs_per_account)>::max();
    qos.max_jobs = std::numeric_limits<decltype(qos.max_jobs)>::max();
    qos.max_wall = absl::ZeroDuration();
    qos.max_tres.SetCpuCount(kUnlimitedCpu);
    qos.max_tres.SetMemoryBytes(kMaxJobMemoryBytes);
    qos.max_tres.SetMemorySwBytes(kMaxJobMemoryBytes);
    qos.max_tres_per_user.SetCpuCount(kUnlimitedCpu);
    qos.max_tres_per_user.SetMemoryBytes(kMaxJobMemoryBytes);
    qos.max_tres_per_user.SetMemorySwBytes(kMaxJobMemoryBytes);
    qos.max_tres_per_account.SetCpuCount(kUnlimitedCpu);
    qos.max_tres_per_account.SetMemoryBytes(kMaxJobMemoryBytes);
    qos.max_tres_per_account.SetMemorySwBytes(kMaxJobMemoryBytes);

    if (!InsertQos(qos)) {
      CRANE_ERROR("Failed to insert default qos {}!", kUnlimitedQosName);
      return false;
    }
  }

  Account root_account;
  if (!SelectAccount("name", "ROOT", &root_account)) {
    CRANE_TRACE("Default account ROOT not found. insert ROOT account into DB.");

    root_account.name = "ROOT";
    root_account.description = "Crane default account for root user";
    root_account.default_qos = kUnlimitedQosName;
    root_account.allowed_qos_list.emplace_back(root_account.default_qos);
    root_account.users.emplace_back("root");

    if (!InsertAccount(root_account)) {
      CRANE_ERROR("Failed to insert default ROOT account!");
      return false;
    }
  }

  User root_user;
  if (!SelectUser("uid", 0, &root_user)) {
    CRANE_TRACE("Default user ROOT not found. Insert it into DB.");

    root_user.name = "root";
    root_user.default_account = "ROOT";
    root_user.admin_level = User::Root;
    root_user.uid = 0;
    root_user.account_to_attrs_map[root_user.default_account] =
        User::AttrsInAccount{User::PartToAllowedQosMap{}, PartitionToLimitMap{},
                             false};

    if (!InsertUser(root_user)) {
      CRANE_ERROR("Failed to insert default user ROOT!");
      return false;
    }
  }

  return true;
}

static void AppendDemoteOlderAttemptsBulkOp_(mongocxx::bulk_write& bulk,
                                             job_id_t job_id,
                                             int32_t requeue_count) {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  if (requeue_count <= 0) return;
  auto clear_filter = make_document(
      kvp("job_id", static_cast<int32_t>(job_id)), kvp("is_latest", true),
      kvp("requeue_count", make_document(kvp("$lt", requeue_count))));
  auto clear_update =
      make_document(kvp("$set", make_document(kvp("is_latest", false))));
  bulk.append(
      mongocxx::model::update_many{clear_filter.view(), clear_update.view()});
}

static void AppendUpsertJobBulkOps_(mongocxx::bulk_write& bulk, job_id_t job_id,
                                    int32_t requeue_count, bool is_latest,
                                    bsoncxx::document::view job_doc) {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::sub_document;

  if (is_latest) {
    // Demote strictly older attempts for this job_id before upserting the
    // requeued attempt (no-op when requeue_count <= 0).
    AppendDemoteOlderAttemptsBulkOp_(bulk, job_id, requeue_count);
  }

  bsoncxx::builder::basic::document filter;
  filter.append(kvp("job_id", static_cast<int32_t>(job_id)));
  filter.append(kvp("requeue_count", requeue_count));

  bsoncxx::builder::basic::document update_doc;
  update_doc.append(kvp("$set", job_doc));
  if (!job_doc["deadline"]) {
    update_doc.append(kvp("$unset", [](sub_document unset) {
      unset.append(kvp("deadline", ""));
    }));
  }
  update_doc.append(kvp("$setOnInsert", [](sub_document set_on_insert) {
    set_on_insert.append(kvp("steps", bsoncxx::types::b_array{}));
  }));

  mongocxx::model::update_one upsert_op{filter.view(), update_doc.view()};
  upsert_op.upsert(true);
  bulk.append(upsert_op);
}

template <typename Entry, typename SizeFn>
static size_t NextRequeueTxnChunkEnd_(const std::vector<Entry>& entries,
                                      size_t offset, SizeFn&& entry_bytes) {
  // Bound transactional requeue writes by both count and payload size to stay
  // well below MongoDB 4.0's 16 MiB single-transaction oplog limit.
  constexpr size_t kRequeueTxnChunkSize = 50;
  constexpr size_t kRequeueTxnMaxBytes = 8 * 1024 * 1024;
  size_t end = offset;
  size_t chunk_bytes = 0;
  while (end < entries.size() && (end - offset) < kRequeueTxnChunkSize) {
    const size_t bytes = entry_bytes(entries[end]);
    if (end > offset && chunk_bytes + bytes > kRequeueTxnMaxBytes) {
      break;
    }
    chunk_bytes += bytes;
    ++end;
  }
  return end;
}

bool MongodbClient::HasNewerRequeueRecord_(mongocxx::client_session& session,
                                           job_id_t job_id,
                                           int32_t requeue_count) {
  using bsoncxx::builder::basic::make_document;
  mongocxx::options::find opts;
  opts.projection(make_document(kvp("_id", 0), kvp("job_id", 1)));
  auto filter = make_document(
      kvp("job_id", static_cast<int32_t>(job_id)),
      kvp("requeue_count", make_document(kvp("$gt", requeue_count))));
  return static_cast<bool>(
      (*GetClient_())[m_db_name_][m_job_collection_name_].find_one(
          session, filter.view(), opts));
}

bool MongodbClient::RunRequeueAwareWrite_(
    int32_t requeue_count,
    const mongocxx::client_session::with_transaction_cb& callback) {
  if (requeue_count <= 0) {
    auto* session = GetSession_();
    if (!session) return false;
    callback(session);
    return true;
  }
  return CommitTransaction(callback);
}

bool MongodbClient::InsertRecoveredJob(
    const crane::grpc::JobInEmbeddedDb& job_in_embedded_db) {
  const auto& attr = job_in_embedded_db.runtime_attr();
  const job_id_t job_id = attr.job_id();
  const int32_t requeue_count = attr.requeue_count();

  try {
    if (!GetClient_() || !GetSession_()) return false;
    mongocxx::options::bulk_write bulk_options;
    auto exec_upsert = [&](mongocxx::client_session* session) {
      const bool is_latest =
          !HasNewerRequeueRecord_(*session, job_id, requeue_count);
      document job_doc = JobInEmbeddedDbToDocument_(job_in_embedded_db);
      job_doc.append(kvp("is_latest", is_latest));
      auto bulk =
          (*GetClient_())[m_db_name_][m_job_collection_name_].create_bulk_write(
              *session, bulk_options);
      AppendUpsertJobBulkOps_(bulk, job_id, requeue_count, is_latest,
                              job_doc.view());
      if (!bulk.execute()) {
        throw std::runtime_error(
            "InsertRecoveredJob bulk write returned empty result");
      }
    };

    if (RunRequeueAwareWrite_(requeue_count, exec_upsert)) {
      if (m_job_summary_enabled_) NotifyJobAggregationWorker_(1);
      return true;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory JobInCtld.");
  return false;
}

bool MongodbClient::InsertJob(JobInCtld* job) {
  if (job->EndTime() < job->StartTime()) {
    CRANE_ERROR("Job #{} end time {} is invalid, start time {}.", job->JobId(),
                job->EndTime(), job->StartTime());
    return false;
  }
  if (job->EndTimeInUnixSecond() == kJobMaxTimeStampSec) {
    CRANE_ERROR("Job #{} end time {} is invalid default value", job->JobId(),
                job->EndTime());
    return false;
  }
  const int32_t requeue_count = static_cast<int32_t>(job->RequeueCount());
  document job_doc = JobInCtldToDocument_(job);
  job_doc.append(kvp("is_latest", true));

  try {
    if (!GetClient_() || !GetSession_()) return false;
    mongocxx::options::bulk_write bulk_options;
    auto exec_upsert = [&](mongocxx::client_session* session) {
      auto bulk =
          (*GetClient_())[m_db_name_][m_job_collection_name_].create_bulk_write(
              *session, bulk_options);
      AppendUpsertJobBulkOps_(bulk, job->JobId(), requeue_count, true,
                              job_doc.view());
      if (!bulk.execute()) {
        throw std::runtime_error("InsertJob bulk write returned empty result");
      }
    };

    if (RunRequeueAwareWrite_(requeue_count, exec_upsert)) {
      if (m_job_summary_enabled_) NotifyJobAggregationWorker_(1);
      return true;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory JobInCtld.");
  return false;
}

bool MongodbClient::InsertJobs(const std::unordered_set<JobInCtld*>& jobs) {
  if (jobs.empty()) return false;
  size_t inserted_count = 0;
  try {
    if (!GetClient_() || !GetSession_()) return false;
    struct RequeueJobEntry {
      job_id_t job_id;
      int32_t requeue_count;
      document job_doc;
    };
    std::vector<JobInCtld*> fresh_jobs;
    std::vector<RequeueJobEntry> requeue_entries;
    fresh_jobs.reserve(jobs.size());
    for (JobInCtld* job : jobs) {
      const int32_t requeue_count = static_cast<int32_t>(job->RequeueCount());
      if (requeue_count <= 0) {
        fresh_jobs.push_back(job);
      } else {
        document job_doc = JobInCtldToDocument_(job);
        job_doc.append(kvp("is_latest", true));
        requeue_entries.push_back(
            RequeueJobEntry{job->JobId(), requeue_count, std::move(job_doc)});
      }
    }

    mongocxx::options::bulk_write bulk_options;
    if (!fresh_jobs.empty()) {
      auto bulk =
          (*GetClient_())[m_db_name_][m_job_collection_name_].create_bulk_write(
              *GetSession_(), bulk_options);
      for (JobInCtld* job : fresh_jobs) {
        document job_doc = JobInCtldToDocument_(job);
        job_doc.append(kvp("is_latest", true));
        AppendUpsertJobBulkOps_(bulk, job->JobId(), 0, true, job_doc.view());
      }
      if (!bulk.execute()) {
        CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory JobInCtld.");
        return false;
      }
      inserted_count += fresh_jobs.size();
    }

    for (size_t offset = 0; offset < requeue_entries.size();) {
      const size_t end = NextRequeueTxnChunkEnd_(
          requeue_entries, offset, [](const RequeueJobEntry& entry) {
            return entry.job_doc.view().length();
          });
      const bool txn_ok =
          CommitTransaction([&](mongocxx::client_session* session) {
            auto bulk = (*GetClient_())[m_db_name_][m_job_collection_name_]
                            .create_bulk_write(*session, bulk_options);
            for (size_t i = offset; i < end; ++i) {
              const auto& entry = requeue_entries[i];
              AppendUpsertJobBulkOps_(bulk, entry.job_id, entry.requeue_count,
                                      true, entry.job_doc.view());
            }
            if (!bulk.execute()) {
              throw std::runtime_error(
                  "InsertJobs requeue bulk write returned empty result");
            }
          });
      if (!txn_ok) {
        if (m_job_summary_enabled_ && inserted_count > 0) {
          NotifyJobAggregationWorker_(inserted_count);
        }
        CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory JobInCtld.");
        return false;
      }
      inserted_count += (end - offset);
      offset = end;
    }

    if (m_job_summary_enabled_) NotifyJobAggregationWorker_(inserted_count);
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
    if (m_job_summary_enabled_ && inserted_count > 0) {
      NotifyJobAggregationWorker_(inserted_count);
    }
  }

  CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory JobInCtld.");
  return false;
}

void MongodbClient::AppendJobIdSelectorClause_(
    const crane::grpc::QueryJobsInfoRequest* request, document& filter) {
  if (request->filter_job_ids().empty()) return;

  const bool expand_array_parent_selector =
      request->mode() == crane::grpc::QUERY_JOBS_INFO_QUEUE ||
      request->mode() == crane::grpc::QUERY_JOBS_INFO_ACCOUNTING;

  filter.append(kvp("$or", [request,
                            expand_array_parent_selector](sub_array or_array) {
    for (const auto& selector : request->filter_job_ids()) {
      if (selector.has_array_task_id()) {
        or_array.append([&](sub_document match_doc) {
          match_doc.append(kvp("array_job_id",
                               static_cast<std::int32_t>(selector.job_id())));
          match_doc.append(kvp("array_task_id", static_cast<std::int32_t>(
                                                    selector.array_task_id())));
        });
        continue;
      }

      if (!expand_array_parent_selector) {
        or_array.append([&](sub_document match_doc) {
          match_doc.append(
              kvp("job_id", static_cast<std::int32_t>(selector.job_id())));
        });
      } else {
        or_array.append([&](sub_document match_doc) {
          match_doc.append(
              kvp("$or", [job_id = selector.job_id()](sub_array id_or_array) {
                id_or_array.append([job_id](sub_document job_id_doc) {
                  job_id_doc.append(
                      kvp("job_id", static_cast<std::int32_t>(job_id)));
                });
                id_or_array.append([job_id](sub_document array_job_id_doc) {
                  array_job_id_doc.append(
                      kvp("array_job_id", static_cast<std::int32_t>(job_id)));
                });
              }));
        });
      }
    }
  }));
}

// Step filter map keyed by (job_id, array_task_id). The sentinel kNoArrayTaskId
// (UINT32_MAX-1, Slurm NO_VAL) stands for "no array_task_id" — i.e. a plain
// job_id selector or the array parent itself. CheckJobValidity bounds task
// counts via kMaxArrayTaskCount, so a real array_task_id never reaches the
// sentinel value.
using RequestedStepMap =
    absl::flat_hash_map<std::pair<job_id_t, array_task_id_t>,
                        std::unordered_set<step_id_t>>;

static RequestedStepMap BuildRequestedStepMap_(
    const crane::grpc::QueryJobsInfoRequest* request) {
  RequestedStepMap map;
  for (const auto& selector : request->filter_job_ids()) {
    array_task_id_t task_id = selector.has_array_task_id()
                                  ? selector.array_task_id()
                                  : kNoArrayTaskId;
    const auto& steps = selector.steps();
    // Empty `steps` is the "all steps" sentinel: once a key has been inserted
    // with an empty set, later non-empty inputs must not narrow it.
    auto [it, inserted] = map.try_emplace({selector.job_id(), task_id});
    if (steps.empty()) {
      it->second.clear();
    } else if (inserted || !it->second.empty()) {
      it->second.insert(steps.begin(), steps.end());
    }
  }
  return map;
}

// Empty result means "all steps"; this covers both "no matching step filter"
// and an explicit empty-step selector.
static std::unordered_set<step_id_t> RequestedStepsForJob_(
    job_id_t job_id, int64_t array_job_id, int64_t array_task_id,
    const RequestedStepMap& map) {
  std::array<std::pair<job_id_t, array_task_id_t>, 3> keys;
  size_t n = 0;
  if (array_job_id >= 0 && array_task_id >= 0) {
    keys[n++] = {static_cast<job_id_t>(array_job_id),
                 static_cast<array_task_id_t>(array_task_id)};
    keys[n++] = {static_cast<job_id_t>(array_job_id), kNoArrayTaskId};
  }
  keys[n++] = {job_id, kNoArrayTaskId};

  std::unordered_set<step_id_t> result;
  for (size_t i = 0; i < n; ++i) {
    auto it = map.find(keys[i]);
    if (it == map.end()) continue;
    // Empty set is the "all steps" sentinel; collapse and short-circuit.
    if (it->second.empty()) return {};
    result.insert(it->second.begin(), it->second.end());
  }
  return result;
}

static bool ShouldAppendStep_(const std::unordered_set<step_id_t>& req_steps,
                              int64_t step_id) {
  return req_steps.empty() ||
         (step_id >= 0 && req_steps.contains(static_cast<step_id_t>(step_id)));
}

static bool HasStepInfo_(const crane::grpc::JobInfo& job_info,
                         int64_t step_id) {
  for (const auto& step_info : job_info.step_info_list()) {
    if (step_info.step_id() == step_id) return true;
  }
  return false;
}

static int64_t BsonInt64Or_(const bsoncxx::document::element& elem,
                            int64_t default_value) {
  if (!elem) return default_value;
  switch (elem.type()) {
  case bsoncxx::type::k_bool:
    return static_cast<int64_t>(elem.get_bool().value);
  case bsoncxx::type::k_int32:
    return static_cast<int64_t>(elem.get_int32().value);
  case bsoncxx::type::k_int64:
    return elem.get_int64().value;
  case bsoncxx::type::k_double:
    return static_cast<int64_t>(elem.get_double().value);
  default:
    return default_value;
  }
}

static bool MatchesInMemorySubmitTime_(bsoncxx::document::view view,
                                       const crane::grpc::JobInfo& job_info) {
  if (!job_info.has_submit_time()) return true;
  auto submit_elem = view["time_submit"];
  return !submit_elem ||
         BsonInt64Or_(submit_elem, -1) == job_info.submit_time().seconds();
}

template <typename PopulateStepFn>
static void AppendMatchingSteps_(bsoncxx::document::view view, job_id_t job_id,
                                 int64_t array_job_id, int64_t array_task_id,
                                 const RequestedStepMap& req_step_map,
                                 crane::grpc::JobInfo* job_info_ptr,
                                 PopulateStepFn&& populate_step) {
  auto steps_elem = view["steps"];
  if (!steps_elem || steps_elem.type() != bsoncxx::type::k_array) return;
  auto req_steps =
      RequestedStepsForJob_(job_id, array_job_id, array_task_id, req_step_map);
  for (const auto& elem : steps_elem.get_array().value) {
    auto step_doc = elem.get_document().value;
    int64_t step_id = BsonInt64Or_(step_doc["step_id"], -1);
    if (!ShouldAppendStep_(req_steps, step_id)) continue;
    if (HasStepInfo_(*job_info_ptr, step_id)) continue;
    auto* step_info = job_info_ptr->add_step_info_list();
    populate_step(step_doc, step_info);
    step_info->set_job_id(job_id);
    if (job_info_ptr->has_deadline_time()) {
      step_info->mutable_deadline_time()->CopyFrom(
          job_info_ptr->deadline_time());
    }
  }
}

bool MongodbClient::FetchJobRecords(
    const crane::grpc::QueryJobsInfoRequest* request,
    std::unordered_map<job_id_t, crane::grpc::JobInfo>* job_info_map,
    size_t limit) {
  using bsoncxx::builder::basic::make_document;
  if (limit == 0) return true;
  document filter;
  filter.append(kvp("is_latest", true), kvp("has_job_info", true));
  if (!request->filter_job_ids().empty()) {
    AppendJobIdSelectorClause_(request, filter);
  }
  auto req_step_map = BuildRequestedStepMap_(request);

  bool has_submit_time_interval = request->has_filter_submit_time_interval();
  if (has_submit_time_interval) {
    const auto& interval = request->filter_submit_time_interval();
    filter.append(kvp("time_submit", [&interval](sub_document time_submit_doc) {
      if (interval.has_lower_bound()) {
        time_submit_doc.append(kvp("$gte", interval.lower_bound().seconds()));
      }
      if (interval.has_upper_bound()) {
        time_submit_doc.append(kvp("$lte", interval.upper_bound().seconds()));
      }
    }));
  }

  bool has_start_time_interval = request->has_filter_start_time_interval();
  if (has_start_time_interval) {
    const auto& interval = request->filter_start_time_interval();
    filter.append(kvp("time_start", [&interval](sub_document time_start_doc) {
      if (interval.has_lower_bound()) {
        time_start_doc.append(kvp("$gte", interval.lower_bound().seconds()));
      }
      if (interval.has_upper_bound()) {
        time_start_doc.append(kvp("$lte", interval.upper_bound().seconds()));
      }
    }));
  }

  bool has_end_time_interval = request->has_filter_end_time_interval();
  if (has_end_time_interval) {
    const auto& interval = request->filter_end_time_interval();
    filter.append(kvp("time_end", [&interval](sub_document time_end_doc) {
      if (interval.has_lower_bound()) {
        time_end_doc.append(kvp("$gte", interval.lower_bound().seconds()));
      }
      if (interval.has_upper_bound()) {
        time_end_doc.append(kvp("$lte", interval.upper_bound().seconds()));
      }
    }));
  }

  bool has_accounts_constraint = !request->filter_accounts().empty();
  if (has_accounts_constraint) {
    filter.append(kvp("account", [&request](sub_document account_doc) {
      array account_array;
      for (const auto& account : request->filter_accounts()) {
        account_array.append(account);
      }
      account_doc.append(kvp("$in", account_array));
    }));
  }

  bool has_users_constraint = !request->filter_users().empty();
  if (has_users_constraint) {
    filter.append(kvp("username", [&request](sub_document user_doc) {
      array user_array;
      for (const auto& user : request->filter_users()) {
        user_array.append(user);
      }
      user_doc.append(kvp("$in", user_array));
    }));
  }

  bool has_job_names_constraint = !request->filter_job_names().empty();
  if (has_job_names_constraint) {
    filter.append(kvp("job_name", [&request](sub_document job_name_doc) {
      array job_name_array;
      for (const auto& job_name : request->filter_job_names()) {
        job_name_array.append(job_name);
      }
      job_name_doc.append(kvp("$in", job_name_array));
    }));
  }

  bool has_qos_constraint = !request->filter_qos().empty();
  if (has_qos_constraint) {
    filter.append(kvp("qos", [&request](sub_document qos_doc) {
      array qos_array;
      for (const auto& qos : request->filter_qos()) {
        qos_array.append(qos);
      }
      qos_doc.append(kvp("$in", qos_array));
    }));
  }

  bool has_partitions_constraint = !request->filter_partitions().empty();
  if (has_partitions_constraint) {
    filter.append(kvp("partition_name", [&request](sub_document partition_doc) {
      array partition_array;
      for (const auto& partition : request->filter_partitions()) {
        partition_array.append(partition);
      }
      partition_doc.append(kvp("$in", partition_array));
    }));
  }

  bool has_job_status_constraint = !request->filter_states().empty();
  if (has_job_status_constraint) {
    filter.append(kvp("state", [&request](sub_document state_doc) {
      array state_array;
      for (const auto& state : request->filter_states()) {
        state_array.append(state);
      }
      state_doc.append(kvp("$in", state_array));
    }));
  }

  bool has_nodename_list_constraint = !request->filter_nodename_list().empty();
  if (has_nodename_list_constraint) {
    filter.append(
        kvp("nodename_list", [&request](sub_document nodename_list_doc) {
          array nodename_list_array;
          for (const auto& nodename : request->filter_nodename_list()) {
            nodename_list_array.append(nodename);
          }
          nodename_list_doc.append(kvp("$in", nodename_list_array));
        }));
  }

  bool has_job_types_constraint = !request->filter_job_types().empty();
  if (has_job_types_constraint) {
    filter.append(kvp("type", [&request](sub_document type_doc) {
      array type_array;
      for (const auto& type : request->filter_job_types()) {
        type_array.append(static_cast<std::int32_t>(type));
      }
      type_doc.append(kvp("$in", type_array));
    }));
  }

  const size_t mongo_limit =
      std::min(limit, static_cast<size_t>(std::numeric_limits<int32_t>::max()));
  auto sort_doc =
      make_document(kvp("state", 1), kvp("priority", -1), kvp("job_id", -1));

  // 0  job_id        job_db_id      mod_time       deleted       account
  // 5  cpus_req      mem_req        job_name       env           id_user
  // 10 id_group      nodelist       nodes_alloc   node_inx    partition_name
  // 15 priority      time_eligible  time_start    time_end    time_suspended
  // 20 script        state          timelimit     time_submit work_dir
  // 25 submit_line   exit_code      username       qos        get_user_env
  // 30 type          extra_attr     reservation    exclusive  cpus_alloc
  // 35 mem_alloc     device_map     meta_pod     meta_container has_job_info
  // 40 licenses_alloc nodename_list wckey  using_default_wckey cluster
  // 45 submit_hostname req_nodes    exclude_nodes execution_nodes deadline
  // 50 array_job_id  array_task_id  array_start  array_end      array_stride
  // 55 array_max_concurrent requeue_count
  try {
    auto coll = (*GetClient_())[m_db_name_][m_job_collection_name_];
    mongocxx::cursor cursor = [&]() {
      if (MongoVersionAtLeast_(4, 4)) {
        mongocxx::options::find find_options;
        find_options.sort(sort_doc.view());
        find_options.limit(static_cast<int64_t>(mongo_limit));
        find_options.allow_disk_use(true);
        return coll.find(filter.view(), find_options);
      }
      // allowDiskUse on find() was introduced in MongoDB 4.4. On 4.0/4.2, use
      // a 3-stage aggregate pipeline so unindexed sorts can still spill to
      // disk without hitting the 32 MiB blocking-sort limit.
      mongocxx::pipeline pipeline;
      pipeline.match(filter.view());
      pipeline.sort(sort_doc.view());
      pipeline.limit(static_cast<std::int32_t>(mongo_limit));
      mongocxx::options::aggregate agg_options;
      agg_options.allow_disk_use(true);
      return coll.aggregate(pipeline, agg_options);
    }();
    for (auto view : cursor) {
      job_id_t job_id = view["job_id"].get_int32().value;
      int64_t array_job_id = ViewValueOr_(view["array_job_id"], int64_t{-1});
      int64_t array_task_id = ViewValueOr_(view["array_task_id"], int64_t{-1});
      crane::grpc::JobInfo* job_info_ptr = nullptr;
      auto in_mem_job_it = job_info_map->find(job_id);
      bool has_in_mem_job_info = in_mem_job_it != job_info_map->end();
      if (!has_in_mem_job_info) {
        crane::grpc::JobInfo job_info;
        job_info.set_type(
            static_cast<crane::grpc::JobType>(view["type"].get_int32().value));
        job_info.set_job_id(job_id);
        RestoreRequestFields_(view, &job_info);

        job_info.set_node_num(view["nodes_alloc"].get_int32().value);

        job_info.set_account(view["account"].get_string().value.data());
        job_info.set_username(view["username"].get_string().value.data());

        auto* mutable_req_total_res_view =
            job_info.mutable_req_total_res_view();
        mutable_req_total_res_view->set_cpu_count(ConvertCpuCountForClient(
            cpu_t::from_raw_value(view["cpus_req"].get_int64().value)));
        auto mem_req = ViewGetArithmeticValue_<uint64_t>(view["mem_req"]);
        mutable_req_total_res_view->set_memory_bytes(mem_req);
        mutable_req_total_res_view->set_memory_sw_bytes(mem_req);

        auto* mutable_allocated_res_view =
            job_info.mutable_allocated_res_view();
        mutable_allocated_res_view->set_cpu_count(ConvertCpuCountForClient(
            cpu_t::from_raw_value(view["cpus_alloc"].get_int64().value)));
        auto mem_alloc = ViewGetArithmeticValue_<uint64_t>(view["mem_alloc"]);
        mutable_allocated_res_view->set_memory_bytes(mem_alloc);
        mutable_allocated_res_view->set_memory_sw_bytes(mem_alloc);
        auto* gres_map_ptr = mutable_allocated_res_view->mutable_gres_map();
        if (auto device_map_elem = view["device_map"]; device_map_elem) {
          if (device_map_elem.type() == bsoncxx::type::k_document) {
            *gres_map_ptr = ToGrpcGresMap(
                BsonToGresMap(device_map_elem.get_document().value));
          } else if (device_map_elem.type() == bsoncxx::type::k_string) {
            std::string parse_err;
            if (auto parsed = ParseLegacyDeviceMapJson(
                    device_map_elem.get_string().value, &parse_err)) {
              *gres_map_ptr = ToGrpcGresMap(*parsed);
            } else {
              CRANE_LOGGER_ERROR(
                  m_logger_,
                  "Failed to parse legacy string device_map for job_id={}: {}",
                  job_id, parse_err);
            }
          } else if (device_map_elem.type() != bsoncxx::type::k_null) {
            CRANE_LOGGER_ERROR(
                m_logger_,
                "Unexpected BSON type {} for device_map on job_id={}; "
                "treating as empty.",
                static_cast<int>(device_map_elem.type()), job_id);
          }
        }
        if (auto env_elem = view["env"]; env_elem) {
          auto env_doc =
              bsoncxx::from_json(std::string(env_elem.get_string().value));
          auto* mutable_env = job_info.mutable_env();
          for (const auto& elem : env_doc.view()) {
            if (elem.type() != bsoncxx::type::k_string) continue;
            (*mutable_env)[std::string(elem.key())] =
                std::string(elem.get_string().value);
          }
        }
        job_info.set_name(std::string(view["job_name"].get_string().value));
        job_info.set_qos(std::string(view["qos"].get_string().value));
        job_info.set_uid(view["id_user"].get_int32().value);
        job_info.set_gid(view["id_group"].get_int32().value);
        job_info.set_craned_list(view["nodelist"].get_string().value.data());
        job_info.set_partition(
            std::string(view["partition_name"].get_string().value));

        const int64_t time_start = view["time_start"].get_int64().value;
        const int64_t time_end = view["time_end"].get_int64().value;
        job_info.mutable_start_time()->set_seconds(time_start);
        job_info.mutable_end_time()->set_seconds(time_end);

        job_info.set_status(static_cast<crane::grpc::JobStatus>(
            view["state"].get_int32().value));
        if (IsFinishedStepStatus(job_info.status())) {
          if (auto elapsed = util::accounting::ElapsedSeconds(
                  absl::FromUnixSeconds(time_start),
                  absl::FromUnixSeconds(time_end))) {
            job_info.mutable_elapsed_time()->set_seconds(*elapsed);
          }
        }
        job_info.mutable_time_limit()->set_seconds(
            view["timelimit"].get_int64().value);
        job_info.mutable_submit_time()->set_seconds(
            view["time_submit"].get_int64().value);
        job_info.set_cwd(std::string(view["work_dir"].get_string().value));
        if (view["submit_line"])
          job_info.set_cmd_line(
              std::string(view["submit_line"].get_string().value));
        job_info.set_exit_code(view["exit_code"].get_int32().value);

        job_info.set_extra_attr(view["extra_attr"].get_string().value.data());

        job_info.set_priority(view["priority"].get_int64().value);

        if (view.find("reservation") != view.end()) {
          job_info.set_reservation(
              view["reservation"].get_string().value.data());
        }
        job_info.set_exclusive(view["exclusive"].get_bool().value);

        job_info.set_submit_hostname(
            view["submit_hostname"].get_string().value);

        if (auto array_spec = ViewToArraySpec_(view); array_spec.has_value()) {
          *job_info.mutable_array_spec() = *array_spec;
        }

        if (auto value = array_job_id; value >= 0) {
          job_info.mutable_array_task()->set_array_job_id(
              static_cast<uint32_t>(value));
        }
        if (auto value = array_task_id; value >= 0) {
          job_info.mutable_array_task()->set_task_id(
              static_cast<uint32_t>(value));
        }

        if (view["req_nodes"])
          for (auto& craned_id : view["req_nodes"].get_array().value) {
            job_info.add_req_nodes(craned_id.get_string().value.data());
          }
        if (view["exclude_nodes"])
          for (auto& craned_id : view["exclude_nodes"].get_array().value) {
            job_info.add_exclude_nodes(craned_id.get_string().value.data());
          }
        if (view["execution_nodes"])
          for (auto& craned_id : view["execution_nodes"].get_array().value) {
            job_info.add_execution_node(craned_id.get_string().value.data());
          }

        if (job_info.type() == crane::grpc::Container) {
          if (auto pod_elem = view["meta_pod"];
              pod_elem && pod_elem.type() == bsoncxx::type::k_document) {
            job_info.mutable_pod_meta()->CopyFrom(
                static_cast<crane::grpc::PodJobAdditionalMeta>(
                    BsonToPodMeta(view)));
          } else {
            CRANE_ERROR("Container job {} missing pod meta in db record!",
                        job_id);
          }
        }

        if (auto deadline = view["deadline"]; deadline) {
          job_info.mutable_deadline_time()->set_seconds(
              deadline.get_int64().value);
        }

        std::string wckey_info;
        bool using_default_wckey =
            ViewValueOr_(view["using_default_wckey"], false);
        if (using_default_wckey) wckey_info += "*";
        wckey_info += ViewValueOr_(view["wckey"], std::string(""));
        job_info.set_wckey(wckey_info);

        auto* mutable_licenses = job_info.mutable_licenses_count();
        for (auto&& elem :
             ViewValueOr_(view["licenses_alloc"],
                          bsoncxx::builder::basic::make_document().view())) {
          auto license_count = ViewValueOr_(elem, int64_t{0});
          if (license_count < 0) continue;
          mutable_licenses->emplace(std::string(elem.key()),
                                    static_cast<uint32_t>(license_count));
        }
        job_info.set_requeue_count(
            ViewGetArithmeticValue_<int32_t>(view["requeue_count"]));

        auto [it, present] = job_info_map->emplace(job_id, std::move(job_info));
        job_info_ptr = &it->second;
      } else {
        job_info_ptr = &in_mem_job_it->second;
      }
      if (request->omit_steps()) continue;
      // TODO: Support fetch duplicate job records
      int32_t db_requeue_count =
          ViewGetArithmeticValue_<int32_t>(view["requeue_count"]);
      if (db_requeue_count != job_info_ptr->requeue_count()) continue;
      if (has_in_mem_job_info &&
          !MatchesInMemorySubmitTime_(view, *job_info_ptr)) {
        continue;
      }
      AppendMatchingSteps_(view, job_id, array_job_id, array_task_id,
                           req_step_map, job_info_ptr,
                           [this](const bsoncxx::document::view& step_doc,
                                  crane::grpc::StepInfo* step_info) {
                             ViewToStepInfo_(step_doc, step_info);
                           });
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
    return false;
  }

  return true;
}

bool MongodbClient::FetchJobStepRecords(
    const crane::grpc::QueryJobsInfoRequest* request,
    std::unordered_map<job_id_t, crane::grpc::JobInfo>* job_info_map) {
  using bsoncxx::builder::basic::make_document;
  if (job_info_map->empty() || request->omit_steps()) return true;
  auto req_step_map = BuildRequestedStepMap_(request);

  // Group live jobs by requeue_count so each chunk executes a single indexed
  // {job_id: {$in: ...}, requeue_count: R} IXSCAN on job_id_1_requeue_count_1
  // instead of a multi-hundred-branch $or plan.
  absl::flat_hash_map<int32_t, std::vector<job_id_t>> ids_by_requeue;
  for (const auto& [job_id, job_info] : *job_info_map) {
    ids_by_requeue[job_info.requeue_count()].push_back(job_id);
  }

  mongocxx::options::find find_options;
  find_options.projection(make_document(kvp("env", 0), kvp("script", 0),
                                        kvp("steps.env", 0),
                                        kvp("steps.script", 0)));

  constexpr size_t kChunkSize = 500;
  try {
    auto collection = (*GetClient_())[m_db_name_][m_job_collection_name_];
    for (const auto& [requeue_count, job_ids] : ids_by_requeue) {
      for (size_t offset = 0; offset < job_ids.size(); offset += kChunkSize) {
        const size_t end = std::min(offset + kChunkSize, job_ids.size());
        array id_array;
        for (size_t i = offset; i < end; ++i) {
          id_array.append(static_cast<std::int32_t>(job_ids[i]));
        }
        auto filter =
            make_document(kvp("job_id", make_document(kvp("$in", id_array))),
                          kvp("requeue_count", requeue_count));

        mongocxx::cursor cursor = collection.find(filter.view(), find_options);
        for (auto view : cursor) {
          job_id_t job_id = view["job_id"].get_int32().value;
          auto in_mem_job_it = job_info_map->find(job_id);
          if (in_mem_job_it == job_info_map->end()) continue;
          auto* job_info_ptr = &in_mem_job_it->second;

          const bool has_db_job_info =
              ViewValueOr_(view["has_job_info"], false);
          if (has_db_job_info &&
              !MatchesInMemorySubmitTime_(view, *job_info_ptr)) {
            continue;
          }

          int64_t array_job_id =
              job_info_ptr->has_array_task()
                  ? static_cast<int64_t>(
                        job_info_ptr->array_task().array_job_id())
                  : ViewValueOr_(view["array_job_id"], int64_t{-1});
          int64_t array_task_id =
              job_info_ptr->has_array_task()
                  ? static_cast<int64_t>(job_info_ptr->array_task().task_id())
                  : ViewValueOr_(view["array_task_id"], int64_t{-1});

          AppendMatchingSteps_(view, job_id, array_job_id, array_task_id,
                               req_step_map, job_info_ptr,
                               [this](const bsoncxx::document::view& step_doc,
                                      crane::grpc::StepInfo* step_info) {
                                 ViewToStepInfo_(step_doc, step_info);
                               });

          if (has_db_job_info) {
            auto* mutable_licenses = job_info_ptr->mutable_licenses_count();
            for (auto&& elem : ViewValueOr_(
                     view["licenses_alloc"],
                     bsoncxx::builder::basic::make_document().view())) {
              auto license_count = ViewValueOr_(elem, int64_t{0});
              if (license_count < 0) continue;
              mutable_licenses->emplace(std::string(elem.key()),
                                        static_cast<uint32_t>(license_count));
            }

            if (view["wckey"]) {
              std::string wckey_info;
              if (ViewValueOr_(view["using_default_wckey"], false))
                wckey_info += "*";
              wckey_info += ViewValueOr_(view["wckey"], std::string(""));
              job_info_ptr->set_wckey(wckey_info);
            }
          }
        }
      }
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
    return false;
  }

  return true;
}

bool MongodbClient::CheckJobDbIdExisted(int64_t job_db_id,
                                        int32_t requeue_count) {
  document doc;
  doc.append(kvp("job_db_id", job_db_id), kvp("requeue_count", requeue_count),
             kvp("has_job_info", true));

  try {
    bsoncxx::stdx::optional<bsoncxx::document::value> result =
        (*GetClient_())[m_db_name_][m_job_collection_name_].find_one(
            doc.view());
    if (result) {
      return true;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  return false;
}

std::unordered_map<
    job_id_t, std::tuple<crane::grpc::JobStatus, uint32_t, int64_t, int64_t>>
MongodbClient::FetchJobStatus(const std::unordered_set<job_id_t>& job_ids) {
  std::unordered_map<
      job_id_t, std::tuple<crane::grpc::JobStatus, uint32_t, int64_t, int64_t>>
      result;

  if (job_ids.empty()) {
    return result;
  }

  try {
    document filter;
    filter.append(kvp("is_latest", true), kvp("has_job_info", true));
    filter.append(kvp("job_id", [&job_ids](sub_document job_id_doc) {
      array job_id_array;
      for (const auto& job_id : job_ids) {
        job_id_array.append(static_cast<std::int32_t>(job_id));
      }
      job_id_doc.append(kvp("$in", job_id_array));
    }));

    mongocxx::options::find options;
    document projection;
    projection.append(kvp("job_id", 1));
    projection.append(kvp("state", 1));
    projection.append(kvp("exit_code", 1));
    projection.append(kvp("time_end", 1));
    projection.append(kvp("time_start", 1));
    options.projection(projection.view());

    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_job_collection_name_].find(filter.view(),
                                                                 options);

    for (auto view : cursor) {
      job_id_t fetched_job_id = view["job_id"].get_int32().value;
      crane::grpc::JobStatus status =
          static_cast<crane::grpc::JobStatus>(view["state"].get_int32().value);
      uint32_t exit_code = view["exit_code"].get_int32().value;
      int64_t time_end = view["time_end"].get_int64().value;
      int64_t time_start = view["time_start"].get_int64().value;

      result.emplace(fetched_job_id,
                     std::make_tuple(status, exit_code, time_end, time_start));
    }
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to fetch job status by IDs: {}", e.what());
  }

  return result;
}

std::optional<MongodbClient::ArrayTaskAggregateInfo>
MongodbClient::FetchArrayTaskAggregateInfo(job_id_t array_job_id) {
  ArrayTaskAggregateInfo result;

  try {
    if (!GetClient_()) return std::nullopt;
    document filter;
    filter.append(kvp("is_latest", true), kvp("has_job_info", true),
                  kvp("array_job_id", static_cast<std::int32_t>(array_job_id)));

    mongocxx::options::find options;
    document projection;
    projection.append(kvp("state", 1));
    projection.append(kvp("exit_code", 1));
    options.projection(projection.view());

    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_job_collection_name_].find(filter.view(),
                                                                 options);

    for (auto view : cursor) {
      crane::grpc::JobStatus status =
          static_cast<crane::grpc::JobStatus>(view["state"].get_int32().value);
      uint32_t exit_code = view["exit_code"].get_int32().value;
      result.max_exit_code = std::max(result.max_exit_code, exit_code);

      if (status == crane::grpc::JobStatus::Completed && exit_code == 0) {
        continue;
      }

      switch (status) {
      case crane::grpc::JobStatus::Cancelled:
        result.any_cancelled = true;
        break;
      case crane::grpc::JobStatus::ExceedTimeLimit:
        result.any_exceed_time_limit = true;
        break;
      case crane::grpc::JobStatus::OutOfMemory:
        result.any_out_of_memory = true;
        break;
      default:
        result.any_failed = true;
        break;
      }
    }
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to fetch array task aggregate for job #{}: {}",
                array_job_id, e.what());
    return std::nullopt;
  }

  return result;
}

bool MongodbClient::InsertRecoveredStep(
    crane::grpc::StepInEmbeddedDb const& step_in_embedded_db) {
  const auto job_id = step_in_embedded_db.step_to_ctld().job_id();
  const auto& attr = step_in_embedded_db.runtime_attr();
  const int32_t requeue_count = attr.requeue_count();
  if (CheckStepExisted(job_id, requeue_count, attr.step_id())) return true;

  document step_doc = StepInEmbeddedDbToDocument_(step_in_embedded_db);
  document filter;
  filter.append(kvp("job_id", static_cast<int32_t>(job_id)),
                kvp("requeue_count", requeue_count));

  // Build step upsert: $setOnInsert sets is_latest only when creating a new
  // placeholder document so a delayed or replayed step write never resurrects
  // an already-demoted document.
  auto make_step_update = [&](bool is_latest) {
    document update_doc;
    update_doc.append(kvp("$push", [&step_doc](sub_document push_doc) {
      push_doc.append(kvp("steps", step_doc));
    }));
    update_doc.append(kvp("$setOnInsert", [&job_id, requeue_count, is_latest](
                                              sub_document set_on_insert) {
      set_on_insert.append(kvp("job_id", static_cast<int32_t>(job_id)),
                           kvp("requeue_count", requeue_count),
                           kvp("has_job_info", false),
                           kvp("is_latest", is_latest));
    }));
    return update_doc;
  };

  try {
    if (!GetClient_() || !GetSession_()) return false;
    mongocxx::options::bulk_write bulk_options;
    auto exec_upsert = [&](mongocxx::client_session* session) {
      const bool is_latest =
          !HasNewerRequeueRecord_(*session, job_id, requeue_count);
      document update_doc = make_step_update(is_latest);
      auto bulk =
          (*GetClient_())[m_db_name_][m_job_collection_name_].create_bulk_write(
              *session, bulk_options);
      if (is_latest) {
        AppendDemoteOlderAttemptsBulkOp_(bulk, job_id, requeue_count);
      }
      mongocxx::model::update_one upsert_op{filter.view(), update_doc.view()};
      upsert_op.upsert(true);
      bulk.append(upsert_op);
      if (!bulk.execute()) {
        throw std::runtime_error(
            "InsertRecoveredStep bulk write returned empty result");
      }
    };

    if (RunRequeueAwareWrite_(requeue_count, exec_upsert)) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory StepInCtld.");
  return false;
}

bool MongodbClient::InsertSteps(const std::unordered_set<StepInCtld*>& steps) {
  using bsoncxx::builder::basic::make_document;
  if (steps.empty()) return false;

  // Group steps by (job_id, requeue_count) composite key; requeue entries are
  // processed in ascending (job_id, requeue_count) order so any newer attempt
  // wins is_latest deterministically.
  using JobRequeueKey = std::pair<job_id_t, int32_t>;

  absl::flat_hash_map<JobRequeueKey, std::vector<StepInCtld*>> steps_by_job;
  for (const auto& step : steps) {
    steps_by_job[{step->job_id, step->RequeueCount()}].push_back(step);
  }
  std::vector<JobRequeueKey> fresh_keys;
  std::vector<JobRequeueKey> requeue_keys;
  for (const auto& [key, _] : steps_by_job) {
    if (key.second <= 0) {
      fresh_keys.push_back(key);
    } else {
      requeue_keys.push_back(key);
    }
  }
  std::sort(requeue_keys.begin(), requeue_keys.end());

  auto append_step_upsert = [](mongocxx::bulk_write& bulk, job_id_t job_id,
                               int32_t requeue_count,
                               bsoncxx::array::view steps_array,
                               bool is_latest) {
    // - $push: append steps to existing document, sorted by step_id
    // - $setOnInsert: create minimal placeholder document if it doesn't exist
    //   (setting is_latest only on insert prevents a delayed cancel-thread step
    //   write from resurrecting an already-demoted prior attempt)
    document filter;
    filter.append(kvp("job_id", static_cast<int32_t>(job_id)),
                  kvp("requeue_count", requeue_count));
    document update_doc;
    update_doc.append(kvp("$push", [steps_array](sub_document push_doc) {
      push_doc.append(kvp("steps", [steps_array](sub_document each_doc) {
        each_doc.append(kvp("$each", steps_array));
        each_doc.append(kvp("$sort", [](sub_document sort_doc) {
          sort_doc.append(kvp("step_id", 1));
        }));
      }));
    }));
    update_doc.append(kvp("$setOnInsert", [job_id, requeue_count, is_latest](
                                              sub_document set_on_insert) {
      set_on_insert.append(kvp("job_id", static_cast<int32_t>(job_id)),
                           kvp("requeue_count", requeue_count),
                           kvp("has_job_info", false),
                           kvp("is_latest", is_latest));
    }));
    mongocxx::model::update_one update_op{filter.view(), update_doc.view()};
    update_op.upsert(true);
    bulk.append(update_op);
  };

  mongocxx::options::bulk_write bulk_options;

  try {
    if (!GetClient_() || !GetSession_()) return false;
    if (!fresh_keys.empty()) {
      auto bulk =
          (*GetClient_())[m_db_name_][m_job_collection_name_].create_bulk_write(
              *GetSession_(), bulk_options);
      for (const auto& key : fresh_keys) {
        array steps_array;
        for (const auto& step : steps_by_job[key]) {
          steps_array.append(StepInCtldToDocument_(step));
        }
        append_step_upsert(bulk, key.first, key.second, steps_array.view(),
                           true);
      }
      if (!bulk.execute()) {
        CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory StepInCtld.");
        return false;
      }
    }

    // Pre-serialize requeue step arrays once so transaction retries do not
    // rebuild BSON and chunks can be bounded by both count and payload size
    // (staying well below MongoDB 4.0's 16 MiB single-transaction oplog limit).
    struct RequeueStepEntry {
      job_id_t job_id;
      int32_t requeue_count;
      bsoncxx::array::value steps_array;
    };
    std::vector<RequeueStepEntry> requeue_entries;
    requeue_entries.reserve(requeue_keys.size());
    for (const auto& key : requeue_keys) {
      array steps_array;
      for (const auto& step : steps_by_job[key]) {
        steps_array.append(StepInCtldToDocument_(step));
      }
      requeue_entries.push_back(
          RequeueStepEntry{key.first, key.second, steps_array.extract()});
    }

    // Chunk transactional requeue step writes and probe existing max
    // requeue_count once per chunk via covered index scan.
    for (size_t offset = 0; offset < requeue_entries.size();) {
      const size_t end = NextRequeueTxnChunkEnd_(
          requeue_entries, offset, [](const RequeueStepEntry& entry) {
            return entry.steps_array.view().length();
          });

      const bool txn_ok =
          CommitTransaction([&](mongocxx::client_session* session) {
            auto collection =
                (*GetClient_())[m_db_name_][m_job_collection_name_];
            array chunk_job_ids;
            for (size_t i = offset; i < end; ++i) {
              if (i == offset ||
                  requeue_entries[i].job_id != requeue_entries[i - 1].job_id) {
                chunk_job_ids.append(
                    static_cast<int32_t>(requeue_entries[i].job_id));
              }
            }

            absl::flat_hash_map<job_id_t, int32_t> latest_requeue_by_job;
            mongocxx::options::find probe_opts;
            probe_opts.projection(make_document(kvp("_id", 0), kvp("job_id", 1),
                                                kvp("requeue_count", 1)));
            auto probe_filter = make_document(
                kvp("job_id", make_document(kvp("$in", chunk_job_ids))));
            for (auto view :
                 collection.find(*session, probe_filter.view(), probe_opts)) {
              if (!view["job_id"]) continue;
              const job_id_t jid = static_cast<job_id_t>(
                  ViewGetArithmeticValue_<int32_t>(view["job_id"]));
              const int32_t rc =
                  ViewValueOr_(view["requeue_count"], int32_t{-1});
              auto [it, inserted] = latest_requeue_by_job.emplace(jid, rc);
              if (!inserted && rc > it->second) it->second = rc;
            }

            auto bulk = collection.create_bulk_write(*session, bulk_options);
            for (size_t i = offset; i < end; ++i) {
              const auto& entry = requeue_entries[i];
              auto it = latest_requeue_by_job.find(entry.job_id);
              const bool is_latest = (it == latest_requeue_by_job.end() ||
                                      it->second <= entry.requeue_count);
              if (is_latest) {
                AppendDemoteOlderAttemptsBulkOp_(bulk, entry.job_id,
                                                 entry.requeue_count);
                latest_requeue_by_job[entry.job_id] = entry.requeue_count;
              }
              append_step_upsert(bulk, entry.job_id, entry.requeue_count,
                                 entry.steps_array.view(), is_latest);
            }
            if (!bulk.execute()) {
              throw std::runtime_error(
                  "InsertSteps requeue bulk write returned empty result");
            }
          });
      if (!txn_ok) {
        CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory StepInCtld.");
        return false;
      }
      offset = end;
    }

    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  CRANE_LOGGER_ERROR(m_logger_, "Failed to insert in-memory StepInCtld.");
  return false;
}

bool MongodbClient::CheckStepExisted(job_id_t job_id, int32_t requeue_count,
                                     step_id_t step_id) {
  // Query for a job with the given job_id that contains a step with the given
  // step_id
  document filter;
  filter.append(kvp("job_id", static_cast<int32_t>(job_id)));
  filter.append(kvp("requeue_count", requeue_count),
                kvp("steps.step_id", static_cast<int32_t>(step_id)));

  try {
    bsoncxx::stdx::optional<bsoncxx::document::value> result =
        (*GetClient_())[m_db_name_][m_job_collection_name_].find_one(
            filter.view());
    if (result) {
      return true;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  return false;
}

void MongodbClient::StartJobAggregationWorker_() {
  if (!m_job_summary_enabled_) return;

  bool expected = false;
  if (!m_job_aggregation_worker_started_.compare_exchange_strong(expected,
                                                                 true)) {
    return;
  }

  m_job_aggregation_stop_.store(false, std::memory_order_release);
  m_job_aggregation_worker_ =
      std::thread(&MongodbClient::JobAggregationWorkerLoop_, this);
  CRANE_LOGGER_INFO(m_logger_,
                    "JobAggregationWorker started: batch_size={} poll_ms={} "
                    "retry_backoff_ms={} max_retry_backoff_ms={}",
                    g_config.JobAggregationWorkerBatchSize,
                    g_config.JobAggregationPollIntervalMs,
                    g_config.JobAggregationRetryBackoffMs,
                    g_config.JobAggregationMaxRetryBackoffMs);
}

void MongodbClient::StopJobAggregationWorker_() {
  if (!m_job_aggregation_worker_started_.load(std::memory_order_acquire)) {
    return;
  }

  m_job_aggregation_stop_.store(true, std::memory_order_release);
  m_job_aggregation_cv_.notify_all();
  if (m_job_aggregation_worker_.joinable()) m_job_aggregation_worker_.join();
  m_job_aggregation_worker_started_.store(false, std::memory_order_release);
}

void MongodbClient::NotifyJobAggregationWorker_(size_t job_count) {
  if (job_count == 0) return;

  m_job_aggregation_pending_jobs_.fetch_add(static_cast<int64_t>(job_count),
                                            std::memory_order_relaxed);
  m_job_aggregation_cv_.notify_one();
}

void MongodbClient::SubtractPendingJobAggregationCount_(size_t job_count) {
  int64_t old = m_job_aggregation_pending_jobs_.load(std::memory_order_relaxed);
  while (true) {
    int64_t next = old > static_cast<int64_t>(job_count)
                       ? old - static_cast<int64_t>(job_count)
                       : 0;
    if (m_job_aggregation_pending_jobs_.compare_exchange_weak(
            old, next, std::memory_order_relaxed)) {
      return;
    }
  }
}

void MongodbClient::JobAggregationWorkerLoop_() {
  uint32_t retry_backoff_ms =
      std::max<uint32_t>(1, g_config.JobAggregationRetryBackoffMs);
  const uint32_t max_retry_backoff_ms = std::max<uint32_t>(
      retry_backoff_ms, g_config.JobAggregationMaxRetryBackoffMs);

  while (!m_job_aggregation_stop_.load(std::memory_order_acquire)) {
    auto processed = ProcessJobAggregationBatch_();
    if (!processed.has_value()) {
      std::unique_lock lock(m_job_aggregation_mtx_);
      m_job_aggregation_cv_.wait_for(
          lock, std::chrono::milliseconds(retry_backoff_ms), [this] {
            return m_job_aggregation_stop_.load(std::memory_order_acquire);
          });
      retry_backoff_ms =
          std::min<uint32_t>(retry_backoff_ms * 2, max_retry_backoff_ms);
      continue;
    }

    retry_backoff_ms =
        std::max<uint32_t>(1, g_config.JobAggregationRetryBackoffMs);
    if (*processed > 0) continue;

    std::unique_lock lock(m_job_aggregation_mtx_);
    m_job_aggregation_cv_.wait_for(
        lock, std::chrono::milliseconds(g_config.JobAggregationPollIntervalMs),
        [this] {
          return m_job_aggregation_stop_.load(std::memory_order_acquire) ||
                 m_job_aggregation_pending_jobs_.load(
                     std::memory_order_relaxed) > 0;
        });
  }

  // Best-effort drain of one batch during shutdown. Unprocessed jobs remain
  // aggregated != true and will be picked up on the next ctld start.
  if (m_job_summary_enabled_) {
    (void)ProcessJobAggregationBatch_();
  }
}

std::vector<MongodbClient::PendingJobAggregationInfo>
MongodbClient::FetchPendingAggregationJobs_(size_t limit,
                                            int64_t* oldest_pending_ms) {
  using bsoncxx::builder::basic::make_document;
  using namespace std::chrono;

  std::vector<PendingJobAggregationInfo> jobs;
  if (oldest_pending_ms) *oldest_pending_ms = 0;

  try {
    auto job_coll = (*GetClient_())[m_db_name_][m_job_collection_name_];
    auto filter = MakePendingAggregationFilter_();

    mongocxx::options::find opts;
    opts.limit(static_cast<int64_t>(limit));
    opts.sort(make_document(kvp("time_end", 1), kvp("job_id", 1)));
    opts.projection(make_document(
        kvp("job_id", 1), kvp("account", 1), kvp("username", 1), kvp("qos", 1),
        kvp("wckey", 1), kvp("time_start", 1), kvp("time_end", 1),
        kvp("cpus_alloc", 1), kvp("nodes_alloc", 1)));

    auto cursor = job_coll.find(filter.view(), opts);
    int64_t oldest_end = 0;
    for (auto&& doc : cursor) {
      auto time_start = ViewValueOr_(doc["time_start"], int64_t{0});
      auto time_end = ViewValueOr_(doc["time_end"], int64_t{0});
      auto cpus_alloc =
          cpu_t::from_raw_value(ViewValueOr_(doc["cpus_alloc"], int64_t{0}));
      auto nodes_alloc = ViewValueOr_(doc["nodes_alloc"], int64_t{0});

      PendingJobAggregationInfo info;
      info.job_id =
          static_cast<job_id_t>(ViewValueOr_(doc["job_id"], int64_t{0}));
      info.time_end = time_end;
      info.has_usage = time_start > 0 && time_end > time_start &&
                       cpus_alloc.raw_value() > 0 && nodes_alloc > 0;
      info.aggregation = JobAggregationInfo{
          .account = ViewValueOr_(doc["account"], std::string{}),
          .username = ViewValueOr_(doc["username"], std::string{}),
          .qos = ViewValueOr_(doc["qos"], std::string{}),
          .wckey = ViewValueOr_(doc["wckey"], std::string{}),
          .start_time = sys_seconds{seconds{time_start}},
          .end_time = sys_seconds{seconds{time_end}},
          .total_cpus = cpus_alloc * nodes_alloc};
      jobs.emplace_back(std::move(info));

      if (time_end > 0 && (oldest_end == 0 || time_end < oldest_end)) {
        oldest_end = time_end;
      }
    }

    if (jobs.empty()) {
      m_job_aggregation_pending_jobs_.store(0, std::memory_order_relaxed);
      return jobs;
    }

    if (oldest_pending_ms && oldest_end > 0) {
      int64_t now_sec =
          duration_cast<seconds>(system_clock::now().time_since_epoch())
              .count();
      *oldest_pending_ms = std::max<int64_t>(0, now_sec - oldest_end) * 1000;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_,
                       "JobAggregationWorker failed to fetch pending jobs: {}",
                       e.what());
    throw;
  }

  return jobs;
}

void MongodbClient::AddUsageDelta_(JobAggregationUsageMap* deltas,
                                   const JobAggregationInfo& info,
                                   std::chrono::sys_seconds period_start,
                                   int64_t total_cpu_time) {
  if (total_cpu_time <= 0) return;

  JobAggregationUsageKey key{.period_start = period_start,
                             .account = info.account,
                             .username = info.username,
                             .qos = info.qos,
                             .wckey = info.wckey};
  (*deltas)[std::move(key)] += total_cpu_time;
}

void MongodbClient::BuildJobAggregationDeltas_(
    const std::vector<PendingJobAggregationInfo>& jobs,
    JobAggregationUsageMap* hour_deltas, JobAggregationUsageMap* day_deltas,
    JobAggregationUsageMap* month_deltas) {
  using namespace std::chrono;

  for (const auto& job : jobs) {
    if (!job.has_usage) continue;
    const auto& info = job.aggregation;

    auto current_hour = floor<hours>(info.start_time);
    auto end_hour = floor<hours>(info.end_time);
    while (current_hour <= end_hour) {
      auto next_hour = current_hour + hours{1};
      auto hour_start = time_point_cast<seconds>(current_hour);
      auto hour_end = time_point_cast<seconds>(next_hour);
      auto usage_start = std::max(hour_start, info.start_time);
      auto usage_end = std::min(hour_end, info.end_time);
      int64_t seconds_in_bucket =
          duration_cast<seconds>(usage_end - usage_start).count();
      AddUsageDelta_(hour_deltas, info, time_point_cast<seconds>(current_hour),
                     (info.total_cpus * seconds_in_bucket).raw_value());
      current_hour = next_hour;
    }

    auto current_day = floor<days>(info.start_time);
    auto end_day = floor<days>(info.end_time);
    while (current_day <= end_day) {
      auto next_day = current_day + days{1};
      auto day_start = time_point_cast<seconds>(current_day);
      auto day_end = time_point_cast<seconds>(next_day);
      auto usage_start = std::max(day_start, info.start_time);
      auto usage_end = std::min(day_end, info.end_time);
      int64_t seconds_in_bucket =
          duration_cast<seconds>(usage_end - usage_start).count();
      AddUsageDelta_(day_deltas, info, time_point_cast<seconds>(current_day),
                     (info.total_cpus * seconds_in_bucket).raw_value());
      current_day = next_day;
    }

    auto start_day = floor<days>(info.start_time);
    auto end_day_for_month = floor<days>(info.end_time);
    auto start_ymd = year_month_day{start_day};
    auto end_ymd = year_month_day{end_day_for_month};
    auto current_month = year_month{start_ymd.year(), start_ymd.month()};
    auto end_month = year_month{end_ymd.year(), end_ymd.month()};
    while (current_month <= end_month) {
      auto month_start = sys_days{current_month / 1};
      auto next_month = current_month + months{1};
      auto month_end = sys_days{next_month / 1};
      auto month_start_sec = time_point_cast<seconds>(month_start);
      auto month_end_sec = time_point_cast<seconds>(month_end);
      auto usage_start = std::max(month_start_sec, info.start_time);
      auto usage_end = std::min(month_end_sec, info.end_time);
      int64_t seconds_in_bucket =
          duration_cast<seconds>(usage_end - usage_start).count();
      AddUsageDelta_(month_deltas, info, month_start_sec,
                     (info.total_cpus * seconds_in_bucket).raw_value());
      current_month = next_month;
    }
  }
}

bool MongodbClient::BulkIncUsageDeltas_(mongocxx::client_session* session,
                                        const std::string& collection_name,
                                        const std::string& period_field,
                                        const JobAggregationUsageMap& deltas,
                                        int64_t* elapsed_ms) {
  using bsoncxx::builder::basic::make_document;
  using namespace std::chrono;

  auto begin = steady_clock::now();
  if (elapsed_ms) *elapsed_ms = 0;
  if (deltas.empty()) return true;

  try {
    mongocxx::options::bulk_write bulk_options;
    auto bulk = (*GetClient_())[m_db_name_][collection_name].create_bulk_write(
        *session, bulk_options);
    const auto aggregated_at = bsoncxx::types::b_date{
        time_point_cast<milliseconds>(system_clock::now())};

    for (const auto& [key, total_cpu_time] : deltas) {
      auto filter = make_document(
          kvp(period_field,
              bsoncxx::types::b_date{
                  time_point_cast<milliseconds>(key.period_start)}),
          kvp("account", key.account), kvp("username", key.username),
          kvp("qos", key.qos), kvp("wckey", key.wckey));
      auto update = make_document(
          kvp("$inc", make_document(kvp("total_cpu_time", total_cpu_time))),
          kvp("$setOnInsert",
              make_document(kvp("aggregated_at", aggregated_at))));
      mongocxx::model::update_one update_op{filter.view(), update.view()};
      update_op.upsert(true);
      bulk.append(update_op);
    }

    auto result = bulk.execute();
    if (!result) return false;
    if (elapsed_ms) {
      *elapsed_ms =
          duration_cast<milliseconds>(steady_clock::now() - begin).count();
    }
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_,
                       "JobAggregationWorker bulk inc failed: coll={} error={}",
                       collection_name, e.what());
    throw;
  }
}

bool MongodbClient::MarkJobsAggregatedBatch_(
    mongocxx::client_session* session,
    const std::vector<PendingJobAggregationInfo>& jobs, int64_t* elapsed_ms) {
  using bsoncxx::builder::basic::make_document;
  using namespace std::chrono;

  auto begin = steady_clock::now();
  if (elapsed_ms) *elapsed_ms = 0;
  if (jobs.empty()) return true;

  try {
    array job_ids;
    for (const auto& job : jobs) {
      job_ids.append(static_cast<int32_t>(job.job_id));
    }

    auto filter =
        make_document(kvp("job_id", make_document(kvp("$in", job_ids))));
    auto update = make_document(kvp(
        "$set",
        make_document(kvp("aggregated", true),
                      kvp("aggregated_at",
                          bsoncxx::types::b_date{time_point_cast<milliseconds>(
                              system_clock::now())}))));

    auto result =
        (*GetClient_())[m_db_name_][m_job_collection_name_].update_many(
            *session, filter.view(), update.view());
    if (!result) return false;
    if (elapsed_ms) {
      *elapsed_ms =
          duration_cast<milliseconds>(steady_clock::now() - begin).count();
    }
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(
        m_logger_, "JobAggregationWorker failed to mark jobs aggregated: {}",
        e.what());
    throw;
  }
}

std::optional<size_t> MongodbClient::ProcessJobAggregationBatch_() {
  using namespace std::chrono;

  CRANE_TRACE_SCOPE_NAMED(batch_span, "aggregation/batch");
  const size_t batch_limit =
      std::max<uint32_t>(1, g_config.JobAggregationWorkerBatchSize);
  batch_span.SetAttribute("batch_limit", static_cast<int64_t>(batch_limit));
  batch_span.SetAttribute("pending_jobs", PendingJobAggregationCount());

  int64_t oldest_pending_ms = 0;
  std::vector<PendingJobAggregationInfo> jobs;
  auto fetch_begin = steady_clock::now();
  try {
    CRANE_TRACE_CHILD_NAMED(fetch_span, batch_span, "aggregation/batch_fetch");
    jobs = FetchPendingAggregationJobs_(batch_limit, &oldest_pending_ms);
    fetch_span.SetAttribute("job_count", static_cast<int64_t>(jobs.size()));
    fetch_span.SetAttribute("oldest_pending_ms", oldest_pending_ms);
  } catch (const std::exception&) {
    batch_span.SetStatus(crane::StatusCode::kError, "batch_fetch_failed");
    return std::nullopt;
  }

  const int64_t fetch_ms =
      duration_cast<milliseconds>(steady_clock::now() - fetch_begin).count();
  batch_span.SetAttribute("aggregation/batch_fetch_ms", fetch_ms);
  batch_span.SetAttribute("aggregation/oldest_pending_ms", oldest_pending_ms);
  if (jobs.empty()) return size_t{0};

  JobAggregationUsageMap hour_deltas, day_deltas, month_deltas;
  auto build_begin = steady_clock::now();
  {
    CRANE_TRACE_CHILD_NAMED(build_span, batch_span, "aggregation/build_delta");
    BuildJobAggregationDeltas_(jobs, &hour_deltas, &day_deltas, &month_deltas);
    build_span.SetAttribute("hour_delta_count",
                            static_cast<int64_t>(hour_deltas.size()));
    build_span.SetAttribute("day_delta_count",
                            static_cast<int64_t>(day_deltas.size()));
    build_span.SetAttribute("month_delta_count",
                            static_cast<int64_t>(month_deltas.size()));
  }
  const int64_t build_delta_ms =
      duration_cast<milliseconds>(steady_clock::now() - build_begin).count();

  int64_t hour_bulk_ms = 0;
  int64_t day_bulk_ms = 0;
  int64_t month_bulk_ms = 0;
  int64_t mark_jobs_ms = 0;
  auto txn_begin = steady_clock::now();
  bool txn_success =
      CommitTransaction([this, &hour_deltas, &day_deltas, &month_deltas, &jobs,
                         &hour_bulk_ms, &day_bulk_ms, &month_bulk_ms,
                         &mark_jobs_ms](mongocxx::client_session* session) {
        if (!BulkIncUsageDeltas_(session, m_acc_usage_hour_collection_name_,
                                 "hour", hour_deltas, &hour_bulk_ms)) {
          throw std::runtime_error("hour usage bulk write failed");
        }
        if (!BulkIncUsageDeltas_(session, m_acc_usage_day_collection_name_,
                                 "day", day_deltas, &day_bulk_ms)) {
          throw std::runtime_error("day usage bulk write failed");
        }
        if (!BulkIncUsageDeltas_(session, m_acc_usage_month_collection_name_,
                                 "month", month_deltas, &month_bulk_ms)) {
          throw std::runtime_error("month usage bulk write failed");
        }
        if (!MarkJobsAggregatedBatch_(session, jobs, &mark_jobs_ms)) {
          throw std::runtime_error("mark jobs aggregated failed");
        }
      });

  const int64_t batch_total_ms =
      duration_cast<milliseconds>(steady_clock::now() - fetch_begin).count();
  const int64_t txn_ms =
      duration_cast<milliseconds>(steady_clock::now() - txn_begin).count();

  batch_span.SetAttribute("job_count", static_cast<int64_t>(jobs.size()));
  batch_span.SetAttribute("aggregation/build_delta_ms", build_delta_ms);
  batch_span.SetAttribute("aggregation/hour_bulk_ms", hour_bulk_ms);
  batch_span.SetAttribute("aggregation/day_bulk_ms", day_bulk_ms);
  batch_span.SetAttribute("aggregation/month_bulk_ms", month_bulk_ms);
  batch_span.SetAttribute("aggregation/mark_jobs_ms", mark_jobs_ms);
  batch_span.SetAttribute("aggregation/batch_total_ms", batch_total_ms);
  batch_span.SetAttribute("aggregation/txn_ms", txn_ms);
  batch_span.SetAttribute("hour_delta_count",
                          static_cast<int64_t>(hour_deltas.size()));
  batch_span.SetAttribute("day_delta_count",
                          static_cast<int64_t>(day_deltas.size()));
  batch_span.SetAttribute("month_delta_count",
                          static_cast<int64_t>(month_deltas.size()));

  if (!txn_success) {
    batch_span.SetStatus(crane::StatusCode::kError, "aggregation_txn_failed");
    CRANE_LOGGER_ERROR(
        m_logger_,
        "JobAggregationWorker batch failed: job_count={} fetch_ms={} "
        "build_delta_ms={} txn_ms={} batch_total_ms={} pending_jobs={}",
        jobs.size(), fetch_ms, build_delta_ms, txn_ms, batch_total_ms,
        PendingJobAggregationCount());
    return std::nullopt;
  }

  SubtractPendingJobAggregationCount_(jobs.size());
  CRANE_LOGGER_INFO(
      m_logger_,
      "JobAggregationWorkerDiag job_count={} pending_jobs={} "
      "oldest_pending_ms={} batch_fetch_ms={} build_delta_ms={} "
      "hour_bulk_ms={} day_bulk_ms={} month_bulk_ms={} mark_jobs_ms={} "
      "txn_ms={} batch_total_ms={} hour_delta_count={} day_delta_count={} "
      "month_delta_count={}",
      jobs.size(), PendingJobAggregationCount(), oldest_pending_ms, fetch_ms,
      build_delta_ms, hour_bulk_ms, day_bulk_ms, month_bulk_ms, mark_jobs_ms,
      txn_ms, batch_total_ms, hour_deltas.size(), day_deltas.size(),
      month_deltas.size());

  return jobs.size();
}

// Recovery for new cluster: batch aggregation using existing functions
bool MongodbClient::QueryJobSizeSummary(
    const crane::grpc::QueryJobSizeSummaryRequest* request,
    grpc::ServerWriter<::crane::grpc::QueryJobSizeSummaryReply>* stream) {
  using namespace std::chrono;
  using bsoncxx::builder::basic::make_array;
  using bsoncxx::builder::basic::make_document;

  // Calculate query time boundaries
  sys_seconds query_start_time;
  sys_seconds query_end_time;

  if (request->has_filter_start_time()) {
    auto start_tp = sys_time<nanoseconds>{
        seconds{request->filter_start_time().seconds()} +
        nanoseconds{request->filter_start_time().nanos()}};
    query_start_time = time_point_cast<seconds>(floor<hours>(start_tp));
  } else {
    query_start_time = sys_seconds{seconds{0}};
  }

  if (request->has_filter_end_time()) {
    auto end_tp =
        sys_time<nanoseconds>{seconds{request->filter_end_time().seconds()} +
                              nanoseconds{request->filter_end_time().nanos()}};
    query_end_time = time_point_cast<seconds>(ceil<hours>(end_tp));
  } else {
    query_end_time = time_point_cast<seconds>(ceil<hours>(system_clock::now()));
  }

  // CRITICAL: Limit end_time to current hour
  sys_seconds now_floor_hour =
      time_point_cast<seconds>(floor<hours>(system_clock::now()));
  if (query_end_time > now_floor_hour) {
    query_end_time = now_floor_hour;
  }

  // Validate time range
  if (query_end_time <= query_start_time) {
    CRANE_LOGGER_INFO(
        m_logger_, "No time ranges for job size summary to query by job ids");
    return true;
  }

  int64_t query_start_sec = query_start_time.time_since_epoch().count();
  int64_t query_end_sec = query_end_time.time_since_epoch().count();
  bsoncxx::builder::basic::document filter;
  SetJobSummaryQueryCommonFilter(request, filter);
  auto& grouping_list = request->filter_grouping_list();

  // Match jobs that overlap with the query time range
  // Overlap condition: job.time_start < query_end AND job.time_end >
  // query_start
  filter.append(kvp("time_end", make_document(kvp("$gt", query_start_sec))),
                kvp("time_start", make_document(kvp("$lt", query_end_sec))));

  auto timer_start = steady_clock::now();

  // Build aggregation pipeline
  mongocxx::pipeline pipeline;

  // Stage 1: $match - filter documents
  pipeline.match(filter.view());

  // Stage 2: compute total_cpus
  pipeline.project(make_document(
      kvp("account", 1), kvp("wckey", 1),
      kvp("total_cpus",
          make_document(
              kvp("$multiply", make_array("$cpus_alloc", "$nodes_alloc")))),
      kvp("cpu_time",
          make_document(kvp(
              "$multiply",
              make_array(
                  "$nodes_alloc", "$cpus_alloc",
                  make_document(kvp(
                      "$subtract",
                      make_array(
                          // clipped_end: min(query_end, time_end)
                          make_document(kvp(
                              "$min", make_array(query_end_sec, "$time_end"))),
                          // clipped_start: max(query_start, time_start)
                          make_document(
                              kvp("$max", make_array(query_start_sec,
                                                     "$time_start"))))))))))));

  // Stage 3: group by group_key
  document stage3;

  if (grouping_list.empty()) {
    stage3.append(kvp("group_key", "$total_cpus"));
  } else {
    // Build $switch expression for bucket grouping.
    // $total_cpus is in cpu_t raw_value format, so convert thresholds
    // and bucket labels via cpu_t to match.
    auto to_raw = [](uint32_t v) -> int64_t {
      return cpu_t(static_cast<int>(v)).raw_value();
    };
    array branches;
    branches.append(make_document(
        kvp("case",
            make_document(kvp(
                "$lt", make_array("$total_cpus", to_raw(grouping_list[0]))))),
        kvp("then", int64_t{0})));
    for (int i = 1; i < grouping_list.size(); ++i) {
      branches.append(make_document(
          kvp("case",
              make_document(kvp(
                  "$lt", make_array("$total_cpus", to_raw(grouping_list[i]))))),
          kvp("then", to_raw(grouping_list[i - 1]))));
    }
    stage3.append(
        kvp("group_key",
            make_document(kvp(
                "$switch",
                make_document(
                    kvp("branches", branches),
                    kvp("default",
                        to_raw(grouping_list[grouping_list.size() - 1])))))));
  }
  pipeline.add_fields(stage3.view());

  // Stage 4: $group - aggregate by (account, wckey, cpus_alloc/bucket)
  pipeline.group(make_document(
      kvp("_id",
          make_document(kvp("account", "$account"),
                        kvp("wckey", make_document(kvp(
                                         "$ifNull", make_array("$wckey", "")))),
                        kvp("cpus_alloc", "$group_key"))),
      kvp("total_cpu_time", make_document(kvp("$sum", "$cpu_time"))),
      kvp("total_count", make_document(kvp("$sum", 1)))));

  // Execute aggregation and process results
  crane::grpc::QueryJobSizeSummaryReply reply;
  int64_t result_count = 0;
  try {
    auto cursor =
        (*GetClient_())[m_db_name_][m_job_collection_name_].aggregate(pipeline);
    for (auto doc : cursor) {
      auto id = doc["_id"].get_document().view();
      crane::grpc::JobSizeSummaryItem item;
      item.set_cluster(g_config.CraneClusterName);
      item.set_account(std::string(id["account"].get_string().value));
      item.set_wckey(std::string(id["wckey"].get_string().value));
      item.set_cpus_alloc(
          static_cast<uint32_t>(static_cast<double>(cpu_t::from_raw_value(
              ViewGetArithmeticValue_<int64_t>(id["cpus_alloc"])))));
      item.set_total_cpu_time(static_cast<double>(cpu_t::from_raw_value(
          ViewGetArithmeticValue_<int64_t>(doc["total_cpu_time"]))));
      item.set_total_count(
          ViewGetArithmeticValue_<int64_t>(doc["total_count"]));
      reply.add_item_list()->CopyFrom(item);
      result_count++;
      if (reply.item_list_size() >= MaxJobSummaryBatchSize) {
        stream->Write(reply);
        reply.clear_item_list();
      }
    }
  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "QueryJobSizeSummary error: {}", e.what());
    return false;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "QueryJobSizeSummary error: {}", e.what());
    return false;
  }

  if (reply.item_list_size() > 0) {
    stream->Write(reply);
  }

  auto elapsed_ms =
      duration_cast<milliseconds>(steady_clock::now() - timer_start).count();
  CRANE_LOGGER_INFO(m_logger_,
                    "QueryJobSizeSummary completed: {} groups, {} ms",
                    result_count, elapsed_ms);

  return true;
}

grpc::Status MongodbClient::QueryJobSummary(
    const crane::grpc::QueryJobSummaryRequest* request,
    grpc::ServerWriter<crane::grpc::QueryJobSummaryReply>* stream) {
  using namespace std::chrono;
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  auto timer_start = steady_clock::now();
  int64_t result_count = 0;

  std::string dim1, dim2;
  switch (request->report_type()) {
  case crane::grpc::QueryJobSummaryRequest::ACCOUNT_UTILIZATION_BY_USER:
    dim1 = "account";
    dim2 = "username";
    if (!request->filter_qoss().empty() || !request->filter_wckeys().empty())
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "AccountUtilizationByUser only supports filter_accounts and "
              "filter_users"};
    break;
  case crane::grpc::QueryJobSummaryRequest::ACCOUNT_UTILIZATION_BY_QOS:
    dim1 = "account";
    dim2 = "qos";
    if (!request->filter_users().empty() || !request->filter_wckeys().empty()) {
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "AccountUtilizationByQOS only supports filter_accounts and "
              "filter_QoSs"};
    }
    break;
  case crane::grpc::QueryJobSummaryRequest::USER_UTILIZATION_BY_ACCOUNT:
    dim1 = "username";
    dim2 = "account";
    if (!request->filter_qoss().empty() || !request->filter_wckeys().empty()) {
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "UserUtilizationByAccount only supports filter_users and "
              "filter_accounts"};
    }
    break;
  case crane::grpc::QueryJobSummaryRequest::USER_UTILIZATION_BY_WCKEY:
    dim1 = "username";
    dim2 = "wckey";
    if (!request->filter_accounts().empty() ||
        !request->filter_qoss().empty()) {
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "UserUtilizationByWckey only supports filter_users and "
              "filter_wckeys"};
    }
    break;
  case crane::grpc::QueryJobSummaryRequest::WCKEY_UTILIZATION_BY_USER:
    dim1 = "wckey";
    dim2 = "username";
    if (!request->filter_accounts().empty() ||
        !request->filter_qoss().empty()) {
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "WCKeyUtilizationByUser only supports filter_wckeys and "
              "filter_users"};
    }
    break;
  case crane::grpc::QueryJobSummaryRequest::USER_TOP_USAGE:
    dim1 = "username";
    dim2 = "account";
    if (request->filter_gids_size() > 0 || !request->filter_wckeys().empty() ||
        !request->filter_qoss().empty()) {
      return {grpc::StatusCode::INVALID_ARGUMENT,
              "UserTopUsage only supports filter_users and filter_accounts"};
    }
    break;
  default:
    CRANE_LOGGER_ERROR(m_logger_, "Unknown report type: {}",
                       static_cast<int>(request->report_type()));
    return {grpc::StatusCode::INVALID_ARGUMENT, "Unknown report type"};
  }

  auto start_tp =
      sys_time<nanoseconds>{seconds{request->filter_start_time().seconds()} +
                            nanoseconds{request->filter_start_time().nanos()}};
  auto end_tp =
      sys_time<nanoseconds>{seconds{request->filter_end_time().seconds()} +
                            nanoseconds{request->filter_end_time().nanos()}};

  sys_seconds start_time = time_point_cast<seconds>(floor<hours>(start_tp));
  sys_seconds end_time = time_point_cast<seconds>(ceil<hours>(end_tp));

  sys_seconds now_floor_hour =
      time_point_cast<seconds>(floor<hours>(system_clock::now()));
  if (end_time > now_floor_hour) {
    end_time = now_floor_hour;
  }

  if (end_time <= start_time) {
    CRANE_LOGGER_INFO(m_logger_, "No time ranges to query.");
    return grpc::Status::OK;
  }

  auto hour_job_summ_table =
      (*GetClient_())[m_db_name_][m_acc_usage_hour_collection_name_];
  auto day_job_summ_table =
      (*GetClient_())[m_db_name_][m_acc_usage_day_collection_name_];
  auto month_job_summ_table =
      (*GetClient_())[m_db_name_][m_acc_usage_month_collection_name_];

  auto ranges = SplitToTimeRange(start_time, end_time);
  auto& [hour_ranges, day_ranges, month_ranges] = ranges;

  mongocxx::collection* entry_table = nullptr;
  mongocxx::pipeline pipeline;

  try {
    bsoncxx::builder::basic::document common_filter;
    SetJobSummaryQueryCommonFilter(request, common_filter);
    bool is_first_filter = true;

    if (!hour_ranges.empty()) {
      if (is_first_filter) {
        entry_table = &hour_job_summ_table;
        is_first_filter = false;
      }
      document hour_filter;
      hour_filter.append(bsoncxx::builder::concatenate(common_filter.view()));
      SetJobSummaryQueryTimeFilter("hour", hour_ranges, hour_filter);
      AppendUnionWithRanges(pipeline, m_acc_usage_hour_collection_name_,
                            hour_filter.view(),
                            entry_table == &hour_job_summ_table);
    }
    if (!day_ranges.empty()) {
      if (is_first_filter) {
        entry_table = &day_job_summ_table;
        is_first_filter = false;
      }
      document day_filter;
      day_filter.append(bsoncxx::builder::concatenate(common_filter.view()));
      SetJobSummaryQueryTimeFilter("day", day_ranges, day_filter);
      AppendUnionWithRanges(pipeline, m_acc_usage_day_collection_name_,
                            day_filter.view(),
                            entry_table == &day_job_summ_table);
    }
    if (!month_ranges.empty()) {
      if (is_first_filter) {
        entry_table = &month_job_summ_table;
        is_first_filter = false;
      }
      document month_filter;
      month_filter.append(bsoncxx::builder::concatenate(common_filter.view()));
      SetJobSummaryQueryTimeFilter("month", month_ranges, month_filter);
      AppendUnionWithRanges(pipeline, m_acc_usage_month_collection_name_,
                            month_filter.view(),
                            entry_table == &month_job_summ_table);
    }
    if (is_first_filter) {
      CRANE_LOGGER_INFO(m_logger_, "No time ranges to query.");
      return grpc::Status::OK;
    }

    auto group_doc = make_document(
        kvp("$group",
            make_document(kvp("_id", make_document(kvp(dim1, "$" + dim1),
                                                   kvp(dim2, "$" + dim2))),
                          kvp("total_cpu_time",
                              make_document(kvp("$sum", "$total_cpu_time"))))));
    pipeline.append_stage(group_doc.view());

    if (request->report_type() ==
        crane::grpc::QueryJobSummaryRequest::USER_TOP_USAGE) {
      // Stage 2: Group by username, calculate user total and preserve account
      // details
      auto group_by_user = make_document(kvp(
          "$group",
          make_document(
              kvp("_id", "$_id." + dim1),
              kvp("user_total_cpu_time",
                  make_document(kvp("$sum", "$total_cpu_time"))),
              kvp("accounts",
                  make_document(kvp(
                      "$push",
                      make_document(kvp("account", "$_id." + dim2),
                                    kvp("cpu_time", "$total_cpu_time"))))))));
      pipeline.append_stage(group_by_user.view());

      // Stage 3: Sort by user total cpu time descending
      auto sort_by_user_total = make_document(
          kvp("$sort", make_document(kvp("user_total_cpu_time", -1))));
      pipeline.append_stage(sort_by_user_total.view());

      // Stage 4: Limit to top N users
      int32_t top_n = std::min(request->num_limit(), 10u);
      auto limit_stage = make_document(kvp("$limit", top_n));
      pipeline.append_stage(limit_stage.view());

      // Stage 5: Unwind accounts array to get per-account details
      auto unwind_stage = make_document(kvp("$unwind", "$accounts"));
      pipeline.append_stage(unwind_stage.view());

      // Stage 6: Project to restore original _id structure for compatibility
      auto project_stage = make_document(
          kvp("$project",
              make_document(
                  kvp("_id", make_document(kvp(dim1, "$_id"),
                                           kvp(dim2, "$accounts.account"))),
                  kvp("total_cpu_time", "$accounts.cpu_time"),
                  kvp("user_total_cpu_time", 1))));
      pipeline.append_stage(project_stage.view());

      // Stage 7: Sort by user total (descending), then account (ascending)
      auto final_sort = make_document(
          kvp("$sort", make_document(kvp("user_total_cpu_time", -1),
                                     kvp("_id." + dim2, 1))));
      pipeline.append_stage(final_sort.view());
    } else {
      auto sort_doc =
          make_document(kvp("$sort", make_document(kvp("_id." + dim1, 1),
                                                   kvp("_id." + dim2, 1))));
      pipeline.append_stage(sort_doc.view());
    }

    mongocxx::options::aggregate agg_opts;
    agg_opts.allow_disk_use(true);
    agg_opts.max_time(milliseconds{g_config.JobAggregationTimeoutMs});
    agg_opts.batch_size(g_config.JobAggregationBatchSize);
    agg_opts.comment(
        {fmt::format("CraneSched_{}_{:%Y%m%d_%H%M%S}_to_{:%Y%m%d_%H%M%S}",
                     __func__, start_tp, end_tp)});

    auto cursor = entry_table->aggregate(pipeline, agg_opts);

    // Helper to set item field by dimension name
    auto set_item_field = [](crane::grpc::JobSummaryItem* item,
                             const std::string& dim, const std::string& value) {
      if (dim == "account")
        item->set_account(value);
      else if (dim == "username")
        item->set_username(value);
      else if (dim == "qos")
        item->set_qos(value);
      else if (dim == "wckey")
        item->set_wckey(value);
    };

    crane::grpc::QueryJobSummaryReply reply;
    for (auto&& doc : cursor) {
      auto id = doc["_id"].get_document().view();
      auto* item = reply.add_item_list();
      item->set_cluster(g_config.CraneClusterName);
      set_item_field(item, dim1, std::string(id[dim1].get_string().value));
      set_item_field(item, dim2, std::string(id[dim2].get_string().value));
      item->set_total_cpu_time(static_cast<double>(cpu_t::from_raw_value(
          ViewValueOr_(doc["total_cpu_time"], int64_t{0}))));
      result_count++;

      if (reply.item_list_size() >= MaxJobSummaryBatchSize) {
        stream->Write(reply);
        reply.clear_item_list();
      }
    }
    if (reply.item_list_size() > 0) {
      stream->Write(reply);
    }
  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  auto elapsed_ms =
      duration_cast<milliseconds>(steady_clock::now() - timer_start).count();
  CRANE_LOGGER_INFO(m_logger_, "QueryJobSummary completed: {} groups, {} ms",
                    result_count, elapsed_ms);
  return grpc::Status::OK;
}

bool MongodbClient::InsertUser(const Ctld::User& new_user) {
  document doc = UserToDocument_(new_user);
  doc.append(kvp("creation_time", ToUnixSeconds(absl::Now())));

  try {
    bsoncxx::stdx::optional<mongocxx::result::insert_one> ret =
        (*GetClient_())[m_db_name_][m_user_collection_name_].insert_one(
            *GetSession_(), doc.view());

    if (ret != bsoncxx::stdx::nullopt) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return false;
}

bool MongodbClient::InsertWckey(const Ctld::Wckey& new_wckey) {
  document doc = WckeyToDocument_(new_wckey);
  doc.append(kvp("creation_time", ToUnixSeconds(absl::Now())));
  try {
    bsoncxx::stdx::optional<mongocxx::result::insert_one> ret =
        (*GetClient_())[m_db_name_][m_wckey_collection_name_].insert_one(
            *GetSession_(), doc.view());

    if (ret != bsoncxx::stdx::nullopt) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return false;
}

bool MongodbClient::InsertAccount(const Ctld::Account& new_account) {
  document doc = AccountToDocument_(new_account);
  doc.append(kvp("creation_time", ToUnixSeconds(absl::Now())));

  try {
    bsoncxx::stdx::optional<mongocxx::result::insert_one> ret =
        (*GetClient_())[m_db_name_][m_account_collection_name_].insert_one(
            *GetSession_(), doc.view());

    if (ret != bsoncxx::stdx::nullopt) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return false;
}

bool MongodbClient::InsertQos(const Ctld::Qos& new_qos) {
  document doc = QosToDocument_(new_qos);
  doc.append(kvp("creation_time", ToUnixSeconds(absl::Now())));

  try {
    bsoncxx::stdx::optional<mongocxx::result::insert_one> ret =
        (*GetClient_())[m_db_name_][m_qos_collection_name_].insert_one(
            *GetSession_(), doc.view());

    if (ret != bsoncxx::stdx::nullopt) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return false;
}

bool MongodbClient::DeleteEntity(const MongodbClient::EntityType type,
                                 const std::string& name) {
  std::string_view coll;

  switch (type) {
  case EntityType::ACCOUNT:
    coll = m_account_collection_name_;
    break;
  case EntityType::USER:
    coll = m_user_collection_name_;
    break;
  case EntityType::QOS:
    coll = m_qos_collection_name_;
    break;
  case EntityType::WCKEY:
    coll = m_wckey_collection_name_;
    break;
  default:
    CRANE_ERROR("Invalid entity type {}.", static_cast<int>(type));
    return false;
  }
  document filter;
  filter.append(kvp("name", name));
  try {
    bsoncxx::stdx::optional<mongocxx::result::delete_result> result =
        (*GetClient_())[m_db_name_][coll].delete_one(filter.view());

    if (result && result.value().deleted_count() == 1) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return false;
}

template <typename T>
bool MongodbClient::SelectUser(const std::string& key, const T& value,
                               Ctld::User* user) {
  document doc;
  doc.append(kvp(key, value));
  try {
    bsoncxx::stdx::optional<bsoncxx::document::value> result =
        (*GetClient_())[m_db_name_][m_user_collection_name_].find_one(
            doc.view());

    if (result) {
      bsoncxx::document::view user_view = result->view();
      ViewToUser_(user_view, user);
      return true;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return false;
}

void MongodbClient::SelectAllUser(std::list<Ctld::User>* user_list) {
  try {
    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_user_collection_name_].find({});
    for (auto view : cursor) {
      Ctld::User user;
      ViewToUser_(view, &user);
      user_list->emplace_back(user);
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

void MongodbClient::SelectAllWckey(std::list<Ctld::Wckey>* wckey_list) {
  try {
    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_wckey_collection_name_].find({});
    for (auto view : cursor) {
      Ctld::Wckey wckey;
      ViewToWckey_(view, &wckey);
      wckey_list->emplace_back(wckey);
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

void MongodbClient::SelectAllAccount(std::list<Ctld::Account>* account_list) {
  try {
    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_account_collection_name_].find({});
    for (auto view : cursor) {
      Ctld::Account account;
      ViewToAccount_(view, &account);
      account_list->emplace_back(account);
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

void MongodbClient::SelectAllQos(std::list<Ctld::Qos>* qos_list) {
  try {
    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_qos_collection_name_].find({});
    for (auto view : cursor) {
      Ctld::Qos qos;
      ViewToQos_(view, &qos);
      qos_list->emplace_back(qos);
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

bool MongodbClient::UpdateUser(const Ctld::User& user) {
  document doc = UserToDocument_(user), set_document, filter;
  doc.append(kvp("mod_time", ToUnixSeconds(absl::Now())));
  set_document.append(kvp("$set", doc));
  filter.append(kvp("name", user.name));

  // Let driver exceptions reach with_transaction so transient failures can
  // retry the entire transaction. A matching, unchanged document is success.
  const auto result =
      (*GetClient_())[m_db_name_][m_user_collection_name_].update_one(
          *GetSession_(), filter.view(), set_document.view());
  return result && result->matched_count() == 1;
}

bool MongodbClient::UpdateWckey(const Wckey& wckey) {
  document doc = WckeyToDocument_(wckey), set_document, filter;

  doc.append(kvp("mod_time", ToUnixSeconds(absl::Now())));
  set_document.append(kvp("$set", doc));

  filter.append(kvp("name", wckey.name));
  filter.append(kvp("user_name", wckey.user_name));

  try {
    auto update_result =
        (*GetClient_())[m_db_name_][m_wckey_collection_name_].update_one(
            *GetSession_(), filter.view(), set_document.view());

    if (!update_result || !update_result->modified_count()) {
      return false;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return true;
}

bool MongodbClient::UpdateAccount(const Ctld::Account& account) {
  document doc = AccountToDocument_(account), set_document, filter;
  doc.append(kvp("mod_time", ToUnixSeconds(absl::Now())));
  set_document.append(kvp("$set", doc));
  filter.append(kvp("name", account.name));

  // Let driver exceptions reach with_transaction so transient failures can
  // retry the entire transaction. A matching, unchanged document is success.
  const auto result =
      (*GetClient_())[m_db_name_][m_account_collection_name_].update_one(
          *GetSession_(), filter.view(), set_document.view());
  return result && result->matched_count() == 1;
}

bool MongodbClient::UpdateQos(const Ctld::Qos& qos) {
  document doc = QosToDocument_(qos), set_document, filter;
  doc.append(kvp("mod_time", ToUnixSeconds(absl::Now())));
  set_document.append(kvp("$set", doc));

  filter.append(kvp("name", qos.name));

  try {
    bsoncxx::stdx::optional<mongocxx::result::update> update_result =
        (*GetClient_())[m_db_name_][m_qos_collection_name_].update_one(
            *GetSession_(), filter.view(), set_document.view());

    if (!update_result || update_result->modified_count() == 0) {
      return false;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return true;
}

bool MongodbClient::InsertTxn(const Txn& txn) {
  document doc = TxnToDocument_(txn);

  bsoncxx::stdx::optional<mongocxx::result::insert_one> ret =
      (*GetClient_())[m_db_name_][m_txn_collection_name_].insert_one(
          *GetSession_(), doc.view());

  return ret != bsoncxx::stdx::nullopt;
}

void MongodbClient::SelectTxns(
    const std::unordered_map<std::string, std::string>& conditions,
    int64_t start_time, int64_t end_time, std::list<Txn>* res_txn) {
  bsoncxx::builder::basic::document doc_builder;

  if (start_time != 0 || end_time != 0) {
    bsoncxx::builder::basic::document range_doc;
    if (start_time != 0) range_doc.append(kvp("$gte", start_time));
    if (end_time != 0) range_doc.append(kvp("$lte", end_time));
    doc_builder.append(kvp("creation_time", range_doc.view()));
  }

  for (const auto& [key, value] : conditions) {
    if (key == "action") {
      try {
        // TxnAction is stored as int32; match type to avoid numeric-collation
        // corner cases.
        int32_t v = static_cast<int32_t>(std::stol(value));
        doc_builder.append(kvp(key, v));
      } catch (const std::exception&) {
        CRANE_LOGGER_ERROR(
            m_logger_, "Invalid action value '{}'; ignoring filter.", value);
      }
    } else if (key == "info") {
      doc_builder.append(kvp(
          key, bsoncxx::builder::basic::make_document(kvp("$regex", value))));
    } else
      doc_builder.append(kvp(key, value));
  }

  mongocxx::options::find find_options;
  // TODO: page query?
  find_options.limit(1000);

  // Return newest-first deterministically.
  bsoncxx::builder::basic::document sort_doc;
  sort_doc.append(kvp("creation_time", -1));
  find_options.sort(sort_doc.view());
  mongocxx::cursor cursor =
      (*GetClient_())[m_db_name_][m_txn_collection_name_].find(
          doc_builder.view(), find_options);

  for (auto view : cursor) {
    Txn txn;
    ViewToTxn_(view, &txn);
    res_txn->emplace_back(txn);
  }
}

bool MongodbClient::InsertLicenseResource(const LicenseResourceInDb& resource) {
  document doc = LicenseResourceToDocument_(resource);
  doc.append(kvp("creation_time", ToUnixSeconds(absl::Now())));

  try {
    bsoncxx::stdx::optional<mongocxx::result::insert_one> ret =
        (*GetClient_())[m_db_name_][m_license_resource_collection_name_]
            .insert_one(*GetSession_(), doc.view());

    if (ret != bsoncxx::stdx::nullopt) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  return false;
}

bool MongodbClient::UpdateLicenseResource(const LicenseResourceInDb& resource) {
  document doc = LicenseResourceToDocument_(resource), set_document, filter;

  doc.append(kvp("mod_time", ToUnixSeconds(absl::Now())));
  set_document.append(kvp("$set", doc));

  filter.append(kvp("name", resource.name));
  filter.append(kvp("server", resource.server));

  try {
    bsoncxx::stdx::optional<mongocxx::result::update> update_result =
        (*GetClient_())[m_db_name_][m_license_resource_collection_name_]
            .update_one(*GetSession_(), filter.view(), set_document.view());

    if (!update_result || update_result->modified_count() == 0) {
      return false;
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
    return false;
  }

  return true;
}

bool MongodbClient::DeleteLicenseResource(const std::string& resource_name,
                                          const std::string& server) {
  document filter;
  filter.append(kvp("name", resource_name));
  filter.append(kvp("server", server));

  try {
    bsoncxx::stdx::optional<mongocxx::result::delete_result> result =
        (*GetClient_())[m_db_name_][m_license_resource_collection_name_]
            .delete_one(*GetSession_(), filter.view());

    if (result && result.value().deleted_count() == 1) return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  return false;
}

void MongodbClient::SelectAllLicenseResource(
    std::list<LicenseResourceInDb>* resource_list) {
  try {
    mongocxx::cursor cursor =
        (*GetClient_())[m_db_name_][m_license_resource_collection_name_].find(
            {});
    for (auto view : cursor) {
      LicenseResourceInDb resource;
      ViewToLicenseResource_(view, &resource);
      resource_list->emplace_back(resource);
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

bool MongodbClient::CommitTransaction(
    const mongocxx::client_session::with_transaction_cb& callback) {
  // Use with_transaction to start a transaction, execute the callback,
  // and commit (or abort on error).
  try {
    mongocxx::options::transaction opts;
    opts.write_concern(m_wc_majority_);
    opts.read_concern(m_rc_local_);
    opts.read_preference(m_rp_primary_);
    GetSession_()->with_transaction(callback, opts);
  } catch (const std::exception& e) {
    CRANE_ERROR("Database transaction failed: {}", e.what());
    return false;
  }
  return true;
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const User::AccountToAttrsMap& value) {
  doc.append(kvp(key, [&value, this](sub_document map_value_doc) {
    for (const auto& map_item : value) {
      map_value_doc.append(
          kvp(map_item.first, [&map_item, this](sub_document item_doc) {
            item_doc.append(kvp("blocked", map_item.second.blocked));
            SubDocumentAppendItem_(item_doc, "allowed_partition_qos_map",
                                   map_item.second.allowed_partition_qos_map);
            SubDocumentAppendItem_(item_doc, "partition_to_limit_map",
                                   map_item.second.partition_to_limit_map);
          }));
    }
  }));
}

void MongodbClient::SubDocumentAppendItem_(
    sub_document& doc, const std::string& key,
    const User::PartToAllowedQosMap& value) {
  doc.append(kvp(key, [&value](sub_document map_value_document) {
    for (const auto& map_item : value) {
      auto map_key = map_item.first;
      auto map_value = map_item.second;

      map_value_document.append(
          kvp(map_key, [&map_value](sub_array pair_array) {
            pair_array.append(map_value.first);  // pair->first, default qos

            array list_array;
            for (const auto& s : map_value.second) list_array.append(s);
            pair_array.append(list_array);
          }));
    }
  }));
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const GresMap& value) {
  doc.append(kvp(key, [&value](sub_document map_value_document) {
    for (const auto& map_item : value) {
      const auto& device_name = map_item.first;
      const auto& gres_count = map_item.second;
      uint64_t total = gres_count.total;
      const auto& type_count_map = gres_count.specified;

      map_value_document.append(
          kvp(device_name, [&total, &type_count_map](sub_document device_doc) {
            device_doc.append(kvp("total", static_cast<int64_t>(total)));
            device_doc.append(kvp("type_count_map", [&type_count_map](
                                                        sub_document type_doc) {
              for (const auto& type_item : type_count_map) {
                type_doc.append(kvp(type_item.first,
                                    static_cast<int64_t>(type_item.second)));
              }
            }));
          }));
    }
  }));
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const std::vector<gid_t>& value) {
  using bsoncxx::builder::basic::array;
  array arr_builder;

  for (const auto& v : value) {
    arr_builder.append(static_cast<int32_t>(v));
  }
  doc.append(kvp(key, arr_builder));
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const DedicatedResourceInNode& value) {
  doc.append(kvp(key, [&value](sub_document subDoc) {
    for (const auto& [name, type_slots_map] : value.name_type_slots_map) {
      subDoc.append(kvp(name, [&type_slots_map](sub_document typeDoc) {
        for (const auto& [type, slots] : type_slots_map.type_slots_map) {
          typeDoc.append(kvp(type, [&slots](sub_array arr) {
            for (auto dev_id : slots) arr.append(dev_id);
          }));
        }
      }));
    }
  }));
}

// Serializes ResourceInNodeV3 as counts only (no core_ids/slot_ids).
// DB format: { "cpu": <int64 raw_value>, "memory": <int64>, "gres": <GresMap> }
void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const ResourceInNodeV3& value) {
  document sub_doc{};
  sub_doc.append(kvp("cpu", value.GetCpuSet().cpu_count.raw_value()));
  sub_doc.append(
      kvp("memory", static_cast<std::int64_t>(value.GetMemoryBytes())));

  // Store gres as GresMap (counts), not DedicatedResourceInNode (slot IDs)
  DocumentAppendItem_(sub_doc, "gres", value.ToResourceView().GetGresMap());
  doc.append(kvp(key, sub_doc));
}

// Serializes ResourceV3 as per-node counts (no slot IDs).
void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const ResourceV3& value) {
  document node_res_doc{};
  for (const auto& [node, res] : value.EachNodeResMap()) {
    DocumentAppendItem_(node_res_doc, node, res);
  }
  doc.append(kvp(key, node_res_doc));
}

void MongodbClient::DocumentAppendItem_(
    document& doc, const std::string& key,
    const std::optional<ContainerMetaInJob>& value) {
  if (!value.has_value()) {
    doc.append(kvp(key, bsoncxx::types::b_null{}));
    return;
  }

  const auto& v = value.value();

  doc.append(kvp(key, [&v](sub_document container_doc) {
    // Basic fields
    container_doc.append(kvp("name", v.name));
    container_doc.append(kvp("command", v.command));
    container_doc.append(kvp("workdir", v.workdir));

    container_doc.append(kvp("detached", v.detached));
    container_doc.append(kvp("tty", v.tty));
    container_doc.append(kvp("stdin", v.stdin));
    container_doc.append(kvp("stdin_once", v.stdin_once));

    // Serialize args array
    container_doc.append(kvp("args", [&v](sub_array args_array) {
      for (const auto& arg : v.args) {
        args_array.append(arg);
      }
    }));

    // Serialize labels map
    container_doc.append(kvp("labels", [&v](sub_document labels_doc) {
      for (const auto& label : v.labels) {
        labels_doc.append(kvp(label.first, label.second));
      }
    }));

    // Serialize annotations map
    container_doc.append(kvp("annotations", [&v](sub_document annotations_doc) {
      for (const auto& annotation : v.annotations) {
        annotations_doc.append(kvp(annotation.first, annotation.second));
      }
    }));

    // Serialize env map
    container_doc.append(kvp("env", [&v](sub_document env_doc) {
      for (const auto& env_var : v.env) {
        env_doc.append(kvp(env_var.first, env_var.second));
      }
    }));

    // Serialize mounts map
    container_doc.append(kvp("mounts", [&v](sub_document mounts_doc) {
      for (const auto& mount : v.mounts) {
        mounts_doc.append(kvp(mount.first, mount.second));
      }
    }));

    // Serialize ImageInfo
    container_doc.append(kvp("image_info", [&v](sub_document image_doc) {
      image_doc.append(kvp("image", v.image_info.image));
      image_doc.append(kvp("pull_policy", v.image_info.pull_policy));
      image_doc.append(kvp("server_address", v.image_info.server_address));
      if (v.image_info.pull_timeout_sec.has_value()) {
        image_doc.append(
            kvp("pull_timeout_sec", v.image_info.pull_timeout_sec.value()));
      }
      // NOTE: We DO NOT serialize auth related fields (username/password) for
      // security, which means when a job is done, no credentials in disk.
    }));
  }));
}

void MongodbClient::DocumentAppendItem_(
    document& doc, const std::string& key,
    const std::optional<PodMetaInJob>& value) {
  if (!value.has_value()) {
    doc.append(kvp(key, bsoncxx::types::b_null{}));
    return;
  }

  const auto& v = value.value();
  doc.append(kvp(key, [&v](sub_document pod_doc) {
    pod_doc.append(kvp("name", v.name));

    pod_doc.append(kvp("labels", [&v](sub_document labels_doc) {
      for (const auto& label : v.labels) {
        labels_doc.append(kvp(label.first, label.second));
      }
    }));

    pod_doc.append(kvp("annotations", [&v](sub_document annotations_doc) {
      for (const auto& annotation : v.annotations) {
        annotations_doc.append(kvp(annotation.first, annotation.second));
      }
    }));

    pod_doc.append(kvp("namespace", [&v](sub_document ns_doc) {
      ns_doc.append(
          kvp("network", static_cast<int32_t>(v.namespace_option.network)));
      ns_doc.append(kvp("pid", static_cast<int32_t>(v.namespace_option.pid)));
      ns_doc.append(kvp("ipc", static_cast<int32_t>(v.namespace_option.ipc)));
      ns_doc.append(kvp("target_id", v.namespace_option.target_id));
    }));

    pod_doc.append(kvp("userns", v.userns));
    pod_doc.append(kvp("run_as_user", static_cast<int32_t>(v.run_as_user)));
    pod_doc.append(kvp("run_as_group", static_cast<int32_t>(v.run_as_group)));

    if (!v.port_mappings.empty()) {
      pod_doc.append(kvp("ports", [&v](sub_array ports_array) {
        for (const auto& pm : v.port_mappings) {
          ports_array.append([&pm](sub_document ports_doc) {
            ports_doc.append(
                kvp("protocol", static_cast<int32_t>(pm.protocol)));
            ports_doc.append(kvp("container_port", pm.container_port));
            ports_doc.append(kvp("host_port", pm.host_port));
            ports_doc.append(kvp("host_ip", pm.host_ip));
          });
        }
      }));
    }
    if (!v.dns_servers.empty()) {
      pod_doc.append(kvp("dns_servers", [&v](sub_array dns_servers_array) {
        for (const auto& dns_server : v.dns_servers) {
          dns_servers_array.append(dns_server);
        }
      }));
    }
  }));
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const ResourceView& value) {
  doc.append(kvp(key, [&](sub_document valueDocument) {
    valueDocument.append(kvp("cpu", value.GetCpuCount().raw_value()));
    valueDocument.append(
        kvp("mem", static_cast<int64_t>(value.GetMemoryBytes())));
    valueDocument.append(
        kvp("mem_sw", static_cast<int64_t>(value.GetMemorySwBytes())));
    SubDocumentAppendItem_(valueDocument, "gres", value.GetGresMap());
  }));
}

void MongodbClient::SubDocumentAppendItem_(sub_document& doc,
                                           const std::string& key,
                                           const GresMap& value) {
  doc.append(kvp(key, [&value](sub_document gresDoc) {
    for (const auto& [dev_name, gc] : value) {
      gresDoc.append(kvp(dev_name, [&](sub_document devDoc) {
        devDoc.append(kvp("total", static_cast<int64_t>(gc.total)));
        devDoc.append(kvp("type_count_map", [&](sub_document typeDoc) {
          for (const auto& [type, cnt] : gc.specified) {
            typeDoc.append(kvp(type, static_cast<int64_t>(cnt)));
          }
        }));
      }));
    }
  }));
}

void MongodbClient::SubDocumentAppendItem_(sub_document& doc,
                                           const std::string& key,
                                           const PartitionToLimitMap& value) {
  doc.append(kvp(key, [&value, this](sub_document mapValueDocument) {
    for (const auto& [partition, partition_resource] : value) {
      mapValueDocument.append(kvp(partition, [&](sub_document subDoc) {
        subDoc.append(
            kvp("max_jobs", static_cast<int64_t>(partition_resource.max_jobs)));
        subDoc.append(
            kvp("max_submit_jobs",
                static_cast<int64_t>(partition_resource.max_submit_jobs)));
        SubDocumentAppendItem_(subDoc, "max_tres", partition_resource.max_tres);
        SubDocumentAppendItem_(subDoc, "max_tres_per_job",
                               partition_resource.max_tres_per_job);
        subDoc.append(
            kvp("max_wall", absl::ToInt64Seconds(partition_resource.max_wall)));
        subDoc.append(kvp("max_wall_duration_per_job",
                          absl::ToInt64Seconds(
                              partition_resource.max_wall_duration_per_job)));
      }));
    }
  }));
}

void MongodbClient::SubDocumentAppendItem_(sub_document& doc,
                                           const std::string& key,
                                           const ResourceView& value) {
  doc.append(kvp(key, [&](sub_document valueDocument) {
    valueDocument.append(kvp("cpu", value.GetCpuCount().raw_value()));
    valueDocument.append(
        kvp("mem", static_cast<int64_t>(value.GetMemoryBytes())));
    valueDocument.append(
        kvp("mem_sw", static_cast<int64_t>(value.GetMemorySwBytes())));
    SubDocumentAppendItem_(valueDocument, "gres", value.GetGresMap());
  }));
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const std::optional<int64_t>& value) {
  if (value.has_value()) doc.append(kvp(key, value.value()));
}

void MongodbClient::DocumentAppendItem_(document& doc, const std::string& key,
                                        const PartitionToLimitMap& value) {
  doc.append(kvp(key, [&value, this](sub_document mapValueDocument) {
    for (const auto& [partition, partition_resource] : value) {
      mapValueDocument.append(kvp(partition, [&](sub_document subDoc) {
        subDoc.append(
            kvp("max_jobs", static_cast<int64_t>(partition_resource.max_jobs)));
        subDoc.append(
            kvp("max_submit_jobs",
                static_cast<int64_t>(partition_resource.max_submit_jobs)));
        SubDocumentAppendItem_(subDoc, "max_tres", partition_resource.max_tres);
        SubDocumentAppendItem_(subDoc, "max_tres_per_job",
                               partition_resource.max_tres_per_job);
        subDoc.append(
            kvp("max_wall", absl::ToInt64Seconds(partition_resource.max_wall)));
        subDoc.append(kvp("max_wall_duration_per_job",
                          absl::ToInt64Seconds(
                              partition_resource.max_wall_duration_per_job)));
      }));
    }
  }));
}

void MongodbClient::DocumentAppendItem_(
    document& doc, const std::string& key,
    const std::unordered_map<std::string, uint32_t>& value) {
  doc.append(kvp(key, [&value](sub_document sub_doc) {
    for (const auto& [k, v] : value) {
      sub_doc.append(kvp(k, static_cast<int64_t>(v)));
    }
  }));
}

template <typename... Ts, std::size_t... Is>
bsoncxx::builder::basic::document MongodbClient::documentConstructor_(
    const std::array<std::string, sizeof...(Ts)>& fields,
    const std::tuple<Ts...>& values, std::index_sequence<Is...>) {
  bsoncxx::builder::basic::document document;
  // Here we use the basic builder instead of stream builder
  // The efficiency of different construction methods is shown on the web
  // https://www.nuomiphp.com/eplan/2742.html
  (DocumentAppendItem_(document, std::get<Is>(fields), std::get<Is>(values)),
   ...);
  return document;
}

template <typename... Ts>
bsoncxx::builder::basic::document MongodbClient::DocumentConstructor_(
    std::array<std::string, sizeof...(Ts)> const& fields,
    std::tuple<Ts...> const& values) {
  return documentConstructor_(fields, values,
                              std::make_index_sequence<sizeof...(Ts)>{});
}

mongocxx::client* MongodbClient::GetClient_() {
  // The main thread's thread_local objects are destroyed during the global
  // destruction phase after main() returns. At that time, the MongoDB
  // connection pool (m_connect_pool_) may have already been destroyed, which
  // means the thread_local destructor will attempt to return a connection to a
  // pool that no longer exists. This results in undefined behavior and highly
  // unstable shutdown crashes.
  // FIXME: CRITICAL lifecycle issue
  if (m_connect_pool_) {
    thread_local mongocxx::pool::entry entry{m_connect_pool_->acquire()};
    return &(*entry);
  }
  return nullptr;
}

mongocxx::client_session* MongodbClient::GetSession_() {
  if (m_connect_pool_) {
    thread_local mongocxx::client_session session =
        GetClient_()->start_session();
    return &session;
  }

  return nullptr;
}

void MongodbClient::ViewToUser_(const bsoncxx::document::view& user_view,
                                Ctld::User* user) {
  try {
    user->deleted = user_view["deleted"].get_bool();
    user->uid = user_view["uid"].get_int64().value;
    user->name = user_view["name"].get_string().value;
    user->default_account = user_view["default_account"].get_string().value;
    user->admin_level =
        (Ctld::User::AdminLevel)user_view["admin_level"].get_int32().value;
    for (auto&& acc : user_view["coordinator_accounts"].get_array().value) {
      user->coordinator_accounts.emplace_back(acc.get_string().value);
    }

    for (auto&& account_to_attrs_map_item :
         user_view["account_to_attrs_map"].get_document().view()) {
      User::PartToAllowedQosMap temp;
      for (auto&& partition :
           account_to_attrs_map_item["allowed_partition_qos_map"]
               .get_document()
               .view()) {
        std::string default_qos;
        std::list<std::string> allowed_qos_list;
        auto partition_array = partition.get_array().value;
        default_qos = partition_array[0].get_string().value.data();
        for (auto&& allowed_qos : partition_array[1].get_array().value) {
          allowed_qos_list.emplace_back(allowed_qos.get_string().value);
        }
        temp[std::string(partition.key())] =
            std::pair<std::string, std::list<std::string>>{
                default_qos, std::move(allowed_qos_list)};
      }
      PartitionToLimitMap partition_to_limit_map;
      for (auto&& partition_resource_item :
           ViewValueOr_(account_to_attrs_map_item["partition_to_limit_map"],
                        bsoncxx::document::view{})) {
        auto partition_resource = partition_resource_item.get_document().value;
        PartitionResourceLimit resource_limit;
        resource_limit.max_jobs =
            partition_resource["max_jobs"].get_int64().value;
        resource_limit.max_submit_jobs =
            partition_resource["max_submit_jobs"].get_int64().value;
        BsonToResourceView(partition_resource, "max_tres",
                           &resource_limit.max_tres);
        BsonToResourceView(partition_resource, "max_tres_per_job",
                           &resource_limit.max_tres_per_job);
        resource_limit.max_wall =
            absl::Seconds(partition_resource["max_wall"].get_int64().value);
        resource_limit.max_wall_duration_per_job = absl::Seconds(
            partition_resource["max_wall_duration_per_job"].get_int64().value);
        partition_to_limit_map.emplace(partition_resource_item.key(),
                                       std::move(resource_limit));
      }
      user->account_to_attrs_map[std::string(account_to_attrs_map_item.key())] =
          User::AttrsInAccount{
              .allowed_partition_qos_map = std::move(temp),
              .partition_to_limit_map = std::move(partition_to_limit_map),
              .blocked = account_to_attrs_map_item["blocked"].get_bool()};
    }

    user->cert_number = ViewValueOr_(user_view["cert_number"], std::string{""});
    user->cert_confirmed =
        ViewValueOr_(user_view["cert_confirmed"], !user->cert_number.empty());
    if (auto pending_revokes = user_view["pending_revoke_certs"];
        pending_revokes && pending_revokes.type() == bsoncxx::type::k_array) {
      for (auto&& serial : pending_revokes.get_array().value) {
        if (serial.type() == bsoncxx::type::k_string) {
          user->pending_revoke_certs.emplace_back(serial.get_string().value);
        }
      }
    }

    user->default_wckey =
        ViewValueOr_(user_view["default_wckey"], std::string{""});
  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

bsoncxx::builder::basic::document MongodbClient::UserToDocument_(
    const Ctld::User& user) {
  std::array<std::string, 11> fields{"deleted",
                                     "uid",
                                     "default_account",
                                     "name",
                                     "admin_level",
                                     "account_to_attrs_map",
                                     "coordinator_accounts",
                                     "cert_number",
                                     "cert_confirmed",
                                     "pending_revoke_certs",
                                     "default_wckey"};
  std::tuple<bool, int64_t, std::string, std::string, int32_t,
             User::AccountToAttrsMap, std::list<std::string>, std::string, bool,
             std::list<std::string>, std::string>
      values{user.deleted,
             user.uid,
             user.default_account,
             user.name,
             user.admin_level,
             user.account_to_attrs_map,
             user.coordinator_accounts,
             user.cert_number,
             user.cert_confirmed,
             user.pending_revoke_certs,
             user.default_wckey};
  return DocumentConstructor_(fields, values);
}

bsoncxx::builder::basic::document MongodbClient::WckeyToDocument_(
    const Ctld::Wckey& wckey) {
  std::array<std::string, 4> fields{
      "deleted",
      "name",
      "user_name",
      "is_default",
  };
  std::tuple<bool, std::string, std::string, bool> values{
      wckey.deleted, wckey.name, wckey.user_name, wckey.is_default};
  return DocumentConstructor_(fields, values);
}

void MongodbClient::ViewToWckey_(const bsoncxx::document::view& wckey_view,
                                 Ctld::Wckey* wckey) {
  try {
    wckey->deleted = wckey_view["deleted"].get_bool().value;
    wckey->name = wckey_view["name"].get_string().value;
    wckey->user_name = wckey_view["user_name"].get_string().value;
    wckey->is_default = wckey_view["is_default"].get_bool().value;
  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

void MongodbClient::ViewToAccount_(const bsoncxx::document::view& account_view,
                                   Ctld::Account* account) {
  try {
    account->deleted = account_view["deleted"].get_bool().value;
    account->blocked = account_view["blocked"].get_bool().value;
    account->name = account_view["name"].get_string().value;
    account->description = account_view["description"].get_string().value;
    for (auto&& user : account_view["users"].get_array().value) {
      account->users.emplace_back(user.get_string().value);
    }
    for (auto&& acct : account_view["child_accounts"].get_array().value) {
      account->child_accounts.emplace_back(acct.get_string().value);
    }
    for (auto&& partition :
         account_view["allowed_partition"].get_array().value) {
      account->allowed_partition.emplace_back(partition.get_string().value);
    }
    account->parent_account = account_view["parent_account"].get_string().value;
    account->default_qos = account_view["default_qos"].get_string().value;
    for (auto&& allowed_qos :
         account_view["allowed_qos_list"].get_array().value) {
      account->allowed_qos_list.emplace_back(allowed_qos.get_string());
    }
    for (auto&& user : account_view["coordinators"].get_array().value) {
      account->coordinators.emplace_back(user.get_string().value);
    }
    for (const auto& partition_resource_item :
         ViewValueOr_(account_view["partition_to_limit_map"],
                      bsoncxx::document::view{})) {
      auto partition_resource = partition_resource_item.get_document().value;
      PartitionResourceLimit resource;
      resource.max_jobs = partition_resource["max_jobs"].get_int64().value;
      resource.max_submit_jobs =
          partition_resource["max_submit_jobs"].get_int64().value;
      BsonToResourceView(partition_resource, "max_tres", &resource.max_tres);
      BsonToResourceView(partition_resource, "max_tres_per_job",
                         &resource.max_tres_per_job);
      resource.max_wall =
          absl::Seconds(partition_resource["max_wall"].get_int64().value);
      resource.max_wall_duration_per_job = absl::Seconds(
          partition_resource["max_wall_duration_per_job"].get_int64().value);
      account->partition_to_limit_map.emplace(partition_resource_item.key(),
                                              std::move(resource));
    }
  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

bsoncxx::builder::basic::document MongodbClient::AccountToDocument_(
    const Ctld::Account& account) {
  std::array<std::string, 12> fields{
      "deleted",        "blocked",
      "name",           "description",
      "users",          "child_accounts",
      "parent_account", "allowed_partition",
      "default_qos",    "allowed_qos_list",
      "coordinators",   "partition_to_limit_map"};
  std::tuple<bool, bool, std::string, std::string, std::list<std::string>,
             std::list<std::string>, std::string, std::list<std::string>,
             std::string, std::list<std::string>, std::list<std::string>,
             PartitionToLimitMap>
      values{false,
             account.blocked,
             account.name,
             account.description,
             account.users,
             account.child_accounts,
             account.parent_account,
             account.allowed_partition,
             account.default_qos,
             account.allowed_qos_list,
             account.coordinators,
             account.partition_to_limit_map};

  return DocumentConstructor_(fields, values);
}

void MongodbClient::ViewToQos_(const bsoncxx::document::view& qos_view,
                               Ctld::Qos* qos) {
  try {
    qos->deleted = qos_view[Qos::FieldStringOfDeleted()].get_bool().value;
    qos->name = qos_view[Qos::FieldStringOfName()].get_string().value;
    qos->description =
        qos_view[Qos::FieldStringOfDescription()].get_string().value;
    qos->reference_count =
        qos_view[Qos::FieldStringOfReferenceCount()].get_int32().value;
    qos->priority = qos_view[Qos::FieldStringOfPriority()].get_int64().value;
    qos->max_jobs_per_user =
        qos_view[Qos::FieldStringOfMaxJobsPerUser()].get_int64().value;
    qos->max_jobs_per_account = ViewValueOr_(
        qos_view[Qos::FieldStringOfMaxJobsPerAccount()],
        int64_t(
            std::numeric_limits<decltype(qos->max_jobs_per_account)>::max()));
    qos->max_cpus_per_user = cpu_t::from_raw_value(
        ViewValueOr_(qos_view[Qos::FieldStringOfMaxCpusPerUser()],
                     kUnlimitedCpu.raw_value()));
    qos->max_submit_jobs_per_user =
        ViewValueOr_(qos_view[Qos::FieldStringOfMaxSubmitJobsPerUser()],
                     int64_t(std::numeric_limits<
                             decltype(qos->max_submit_jobs_per_user)>::max()));
    qos->max_submit_jobs_per_account = ViewValueOr_(
        qos_view[Qos::FieldStringOfMaxSubmitJobsPerAccount()],
        int64_t(std::numeric_limits<
                decltype(qos->max_submit_jobs_per_account)>::max()));
    qos->max_time_limit_per_job = absl::Seconds(
        ViewValueOr_(qos_view[Qos::FieldStringOfMaxTimeLimitPerJob()],
                     int64_t(kJobMaxTimeLimitSec)));
    qos->max_jobs = ViewValueOr_(
        qos_view[Qos::FieldStringOfMaxJobs()],
        int64_t(std::numeric_limits<decltype(qos->max_jobs)>::max()));
    qos->max_submit_jobs = ViewValueOr_(
        qos_view[Qos::FieldStringOfMaxSubmitJobs()],
        int64_t(std::numeric_limits<decltype(qos->max_submit_jobs)>::max()));
    qos->max_wall = absl::Seconds(
        ViewValueOr_(qos_view[Qos::FieldStringOfMaxWall()], int64_t(0)));
    qos->flags.FromInt64(
        ViewValueOr_(qos_view[Qos::FieldStringOfFlags()], int64_t(0)));
    BsonToResourceView(qos_view, Qos::FieldStringOfMaxTres(), &qos->max_tres);
    BsonToResourceView(qos_view, Qos::FieldStringOfMaxTresPerUser(),
                       &qos->max_tres_per_user);
    BsonToResourceView(qos_view, Qos::FieldStringOfMaxTresPerAccount(),
                       &qos->max_tres_per_account);

    qos->preempt.clear();
    if (auto preempt_it = qos_view.find(Qos::FieldStringOfPreempt());
        preempt_it != qos_view.end()) {
      for (auto&& preempt_qos : preempt_it->get_array().value) {
        qos->preempt.emplace(preempt_qos.get_string().value);
      }
    }
    qos->preempt_mode = static_cast<crane::grpc::PreemptMode>(
        ViewValueOr_(qos_view[Qos::FieldStringOfPreemptMode()],
                     int64_t(crane::grpc::PreemptMode::PREEMPT_MODE_OFF)));

  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

bsoncxx::builder::basic::document MongodbClient::QosToDocument_(
    const Ctld::Qos& qos) {
  std::array<std::string, 20> fields{
      Qos::FieldStringOfDeleted(),
      Qos::FieldStringOfName(),
      Qos::FieldStringOfDescription(),
      Qos::FieldStringOfReferenceCount(),
      Qos::FieldStringOfPriority(),
      Qos::FieldStringOfMaxJobsPerUser(),
      Qos::FieldStringOfMaxCpusPerUser(),
      Qos::FieldStringOfMaxTimeLimitPerJob(),
      Qos::FieldStringOfMaxJobsPerAccount(),
      Qos::FieldStringOfMaxSubmitJobsPerUser(),
      Qos::FieldStringOfMaxSubmitJobsPerAccount(),
      Qos::FieldStringOfMaxJobs(),
      Qos::FieldStringOfMaxSubmitJobs(),
      Qos::FieldStringOfMaxWall(),
      Qos::FieldStringOfMaxTres(),
      Qos::FieldStringOfMaxTresPerUser(),
      Qos::FieldStringOfMaxTresPerAccount(),
      Qos::FieldStringOfFlags(),
      Qos::FieldStringOfPreempt(),
      Qos::FieldStringOfPreemptMode()};
  std::tuple<bool, std::string, std::string, int, int64_t, int64_t, int64_t,
             int64_t, int64_t, int64_t, int64_t, int64_t, int64_t, int64_t,
             ResourceView, ResourceView, ResourceView, int64_t,
             absl::flat_hash_set<std::string>, int64_t>
      values{false,
             qos.name,
             qos.description,
             qos.reference_count,
             qos.priority,
             qos.max_jobs_per_user,
             qos.max_cpus_per_user.raw_value(),
             absl::ToInt64Seconds(qos.max_time_limit_per_job),
             qos.max_jobs_per_account,
             qos.max_submit_jobs_per_user,
             qos.max_submit_jobs_per_account,
             qos.max_jobs,
             qos.max_submit_jobs,
             absl::ToInt64Seconds(qos.max_wall),
             qos.max_tres,
             qos.max_tres_per_user,
             qos.max_tres_per_account,
             qos.flags.ToInt64(),
             qos.preempt,
             static_cast<int64_t>(qos.preempt_mode)};

  return DocumentConstructor_(fields, values);
}

void MongodbClient::ViewToTxn_(const bsoncxx::document::view& txn_view,
                               Txn* txn) {
  try {
    txn->actor = txn_view["actor"].get_string().value;
    txn->target = txn_view["target"].get_string().value;
    txn->action = static_cast<crane::grpc::TxnAction>(
        txn_view["action"].get_int32().value);
    txn->creation_time = txn_view["creation_time"].get_int64().value;
    txn->info = txn_view["info"].get_string().value;
  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

MongodbClient::document MongodbClient::TxnToDocument_(const Txn& txn) {
  std::array<std::string, 5> fields{
      "creation_time", "actor", "target", "action", "info",
  };
  std::tuple<int64_t, std::string, std::string, int32_t, std::string> values{
      txn.creation_time, txn.actor, txn.target, txn.action, txn.info};

  return DocumentConstructor_(fields, values);
}

void MongodbClient::ViewToLicenseResource_(
    const bsoncxx::document::view& resource_view,
    LicenseResourceInDb* resource) {
  try {
    resource->name = ViewValueOr_(resource_view["name"], std::string{});
    resource->server = ViewValueOr_(resource_view["server"], std::string{});
    resource->server_type =
        ViewValueOr_(resource_view["server_type"], std::string{});
    resource->type = static_cast<crane::grpc::LicenseResource::Type>(
        ViewValueOr_(resource_view["type"], 0));
    resource->allocated = ViewValueOr_(resource_view["allocated"], int64_t(0));
    resource->total_resource_count =
        ViewValueOr_(resource_view["count"], int64_t(0));
    resource->flags = ViewValueOr_(resource_view["flags"], 0);
    resource->last_consumed =
        ViewValueOr_(resource_view["last_consumed"], int64_t(0));
    resource->last_update = absl::FromUnixSeconds(
        ViewValueOr_(resource_view["last_update"], int64_t(0)));
    resource->description =
        ViewValueOr_(resource_view["description"], std::string{});

    for (auto&& elem :
         ViewValueOr_(resource_view["cluster_resources"],
                      bsoncxx::builder::basic::make_document().view())) {
      resource->cluster_resources.emplace(std::string(elem.key()),
                                          elem.get_int64().value);
    }

  } catch (const bsoncxx::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
}

MongodbClient::document MongodbClient::LicenseResourceToDocument_(
    const LicenseResourceInDb& resource) {
  std::array<std::string, 11> fields{
      "name",      "server",        "server_type",       "type",
      "allocated", "last_consumed", "cluster_resources", "count",
      "flags",     "last_update",   "description"};

  std::tuple<std::string, std::string, std::string, int32_t, int64_t, int64_t,
             std::unordered_map<std::string, uint32_t>, int64_t, int32_t,
             int64_t, std::string>
      values{resource.name,
             resource.server,
             resource.server_type,
             static_cast<int32_t>(resource.type),
             resource.allocated,
             resource.last_consumed,
             resource.cluster_resources,
             resource.total_resource_count,
             static_cast<int32_t>(resource.flags),
             absl::ToUnixSeconds(resource.last_update),
             resource.description};

  return DocumentConstructor_(fields, values);
}

void MongodbClient::AppendRequestFields_(document& doc, uint32_t ntasks,
                                         const GresMap* gres,
                                         const GresMap& per_node) {
  doc.append(kvp("request_schema_version", 1),
             kvp("ntasks", static_cast<int64_t>(ntasks)));
  DocumentAppendItem_(doc, "gres_per_node", per_node);
  if (gres) DocumentAppendItem_(doc, "gres_req", *gres);
}

template <typename Info>
void MongodbClient::RestoreRequestFields_(const bsoncxx::document::view& view,
                                          Info* info) {
  info->clear_ntasks();
  info->mutable_req_total_res_view()->clear_gres_map();
  if (auto elem = view["ntasks"]; elem) {
    const auto value = ViewGetArithmeticValue_<int64_t>(elem);
    if (value < 0 || value > std::numeric_limits<uint32_t>::max())
      throw std::out_of_range("Historical ntasks is out of range");
    info->set_ntasks(static_cast<uint32_t>(value));
  }
  if (auto elem = view["gres_req"];
      elem && elem.type() == bsoncxx::type::k_document) {
    *info->mutable_req_total_res_view()->mutable_gres_map() =
        ToGrpcGresMap(BsonToGresMap(elem.get_document().view()));
  }
}

std::optional<GresMap> MongodbClient::RecoverRequestedGres_(
    const crane::grpc::GresMap& per_node, uint32_t nodes,
    const crane::grpc::GresMap* snapshot) {
  if (snapshot) return FromGrpcGresMap(*snapshot);
  // Legacy embedded records cannot determine a nonempty total request when
  // the normalized node count is unknown.
  if (nodes == 0 && !per_node.name_gres_map().empty()) return std::nullopt;
  auto total = FromGrpcGresMap(per_node);
  for (auto& [name, count] : total) count *= nodes;
  return total;
}

GresMap MongodbClient::BsonToGresMap(const bsoncxx::document::view& doc) {
  GresMap gres_map;

  try {
    for (const auto& device_elem : doc) {
      std::string device_name = std::string(device_elem.key());
      if (device_elem.type() != bsoncxx::type::k_document) {
        CRANE_LOGGER_ERROR(m_logger_,
                           "device_map value: BSON type is not a document.");
        continue;
      }

      auto type_count_doc = device_elem.get_document().view();

      uint64_t total = 0;
      if (auto total_elem = type_count_doc["total"]) {
        if (total_elem.type() == bsoncxx::type::k_int64)
          total = static_cast<uint64_t>(total_elem.get_int64());
        else if (total_elem.type() == bsoncxx::type::k_int32)
          total = static_cast<uint64_t>(total_elem.get_int32());
        else
          CRANE_LOGGER_ERROR(m_logger_, "total: BSON type is not a number.");
      }

      std::unordered_map<std::string, uint64_t> type_count_map;
      if (auto type_map_elem = type_count_doc["type_count_map"];
          type_map_elem && type_map_elem.type() == bsoncxx::type::k_document) {
        auto type_map_doc = type_map_elem.get_document().view();
        for (const auto& type_elem : type_map_doc) {
          uint64_t val = 0;
          if (type_elem.type() == bsoncxx::type::k_int64)
            val = static_cast<uint64_t>(type_elem.get_int64());
          else if (type_elem.type() == bsoncxx::type::k_int32)
            val = static_cast<uint64_t>(type_elem.get_int32());
          else
            CRANE_LOGGER_ERROR(
                m_logger_, "type_count_map value: BSON type is not a number.");

          type_count_map[std::string(type_elem.key())] = val;
        }
      } else {
        CRANE_LOGGER_ERROR(m_logger_,
                           "type_count_map: BSON type is not a document.");
      }

      gres_map[device_name] = GresCount{total, type_count_map};
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  return gres_map;
}

DedicatedResourceInNode MongodbClient::BsonToDedicatedResourceInNode(
    const bsoncxx::document::view& doc) {
  DedicatedResourceInNode res;
  try {
    for (auto&& name_elem : doc) {
      std::string name = std::string(name_elem.key());
      auto type_doc = name_elem.get_document().view();
      TypeSlotsMap type_slots_map;
      for (auto&& type_elem : type_doc) {
        std::string type = std::string(type_elem.key());
        auto slots_array = type_elem.get_array().value;
        std::set<SlotId> slots;
        for (auto&& slot_elem : slots_array)
          slots.emplace(std::string(slot_elem.get_string().value));
        type_slots_map.type_slots_map[type] = std::move(slots);
      }
      res.name_type_slots_map[name] = std::move(type_slots_map);
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return res;
}

// Deserializes counts-only ResourceInNodeV3 from DB.
// core_ids/slot_ids are not stored; only cpu_count, memory, and gres counts.
ResourceInNodeV3 MongodbClient::BsonToResourceInNodeV3(
    const bsoncxx::document::view& doc) {
  ResourceInNodeV3 res;
  try {
    res.GetCpuSet().cpu_count =
        cpu_t::from_raw_value(doc["cpu"].get_int64().value);
    res.SetMemoryBytes(doc["memory"].get_int64().value);
    res.SetMemorySwBytes(doc["memory"].get_int64().value);
    if (doc["gres"] && doc["gres"].type() == bsoncxx::type::k_document) {
      GresMap gres = BsonToGresMap(doc["gres"].get_document().view());
      // Convert GresMap counts to DedicatedResourceInNode (slot IDs empty)
      for (const auto& [name, gc] : gres) {
        TypeSlotsMap tsm;
        for (const auto& [type, cnt] : gc.specified) {
          std::set<SlotId> slots;
          for (uint64_t i = 0; i < cnt; i++) slots.emplace(std::to_string(i));
          tsm.type_slots_map[type] = std::move(slots);
        }
        res.GetGres().name_type_slots_map[name] = std::move(tsm);
      }
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return res;
}

ResourceV3 MongodbClient::BsonToResourceV3(const bsoncxx::document::view& doc) {
  ResourceV3 res;
  try {
    for (auto&& node_elem : doc) {
      std::string node_name = std::string(node_elem.key());
      res.AddResourceInNode(
          node_name,
          BsonToResourceInNodeV3(node_elem.get_value().get_document().value));
    }
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return res;
}

ContainerMetaInJob MongodbClient::BsonToContainerMeta(
    const bsoncxx::document::view& doc) {
  ContainerMetaInJob result;

  try {
    auto container_elem = doc["meta_container"];
    if (!container_elem || container_elem.type() != bsoncxx::type::k_document) {
      CRANE_LOGGER_ERROR(m_logger_,
                         "Error in reading container metadata for a container "
                         "job: Unexpected document type.");
      return result;
    }

    auto container_doc = container_elem.get_document().view();

    // Parse ImageInfo
    if (auto image_info_elem = container_doc["image_info"];
        image_info_elem &&
        image_info_elem.type() == bsoncxx::type::k_document) {
      auto image_doc = image_info_elem.get_document().view();
      if (auto image_elem = image_doc["image"]) {
        result.image_info.image = image_elem.get_string().value;
      }
      if (auto pull_policy_elem = image_doc["pull_policy"]) {
        result.image_info.pull_policy = pull_policy_elem.get_string().value;
      }
      if (auto server_elem = image_doc["server_address"]) {
        result.image_info.server_address = server_elem.get_string().value;
      }
      if (auto timeout_elem = image_doc["pull_timeout_sec"]) {
        result.image_info.pull_timeout_sec = timeout_elem.get_int64().value;
      }
      // NOTE: We do not deserialize auth fields (username/password) for
      // security
    }

    // Parse basic fields
    if (auto name_elem = container_doc["name"]) {
      result.name = name_elem.get_string().value;
    }
    if (auto command_elem = container_doc["command"]) {
      result.command = command_elem.get_string().value;
    }
    if (auto workdir_elem = container_doc["workdir"]) {
      result.workdir = workdir_elem.get_string().value;
    }

    if (auto detached_elem = container_doc["detached"]) {
      result.detached = detached_elem.get_bool().value;
    }
    if (auto tty_elem = container_doc["tty"]) {
      result.tty = tty_elem.get_bool().value;
    }
    if (auto stdin_elem = container_doc["stdin"]) {
      result.stdin = stdin_elem.get_bool().value;
    }
    if (auto stdin_once_elem = container_doc["stdin_once"]) {
      result.stdin_once = stdin_once_elem.get_bool().value;
    }

    // Parse args array
    if (auto args_elem = container_doc["args"];
        args_elem && args_elem.type() == bsoncxx::type::k_array) {
      for (const auto& arg : args_elem.get_array().value) {
        result.args.emplace_back(arg.get_string().value);
      }
    }

    // Parse labels map
    if (auto labels_elem = container_doc["labels"];
        labels_elem && labels_elem.type() == bsoncxx::type::k_document) {
      for (const auto& label : labels_elem.get_document().view()) {
        result.labels[std::string(label.key())] = label.get_string().value;
      }
    }

    // Parse annotations map
    if (auto annotations_elem = container_doc["annotations"];
        annotations_elem &&
        annotations_elem.type() == bsoncxx::type::k_document) {
      for (const auto& annotation : annotations_elem.get_document().view()) {
        result.annotations[std::string(annotation.key())] =
            annotation.get_string().value;
      }
    }

    // Parse env map
    if (auto env_elem = container_doc["env"];
        env_elem && env_elem.type() == bsoncxx::type::k_document) {
      for (const auto& env_var : env_elem.get_document().view()) {
        result.env[std::string(env_var.key())] = env_var.get_string().value;
      }
    }

    // Parse mounts map
    if (auto mounts_elem = container_doc["mounts"];
        mounts_elem && mounts_elem.type() == bsoncxx::type::k_document) {
      for (const auto& mount : mounts_elem.get_document().view()) {
        result.mounts[std::string(mount.key())] = mount.get_string().value;
      }
    }

  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }

  return result;
}

PodMetaInJob MongodbClient::BsonToPodMeta(const bsoncxx::document::view& doc) {
  PodMetaInJob result;
  try {
    auto pod_elem = doc["meta_pod"];
    if (!pod_elem || pod_elem.type() != bsoncxx::type::k_document) {
      return result;
    }
    auto pod_doc = pod_elem.get_document().view();

    if (auto name_elem = pod_doc["name"]) {
      result.name = name_elem.get_string().value;
    }

    if (auto labels_elem = pod_doc["labels"];
        labels_elem && labels_elem.type() == bsoncxx::type::k_document) {
      for (const auto& label : labels_elem.get_document().view()) {
        result.labels[std::string(label.key())] = label.get_string().value;
      }
    }

    if (auto annotations_elem = pod_doc["annotations"];
        annotations_elem &&
        annotations_elem.type() == bsoncxx::type::k_document) {
      for (const auto& annotation : annotations_elem.get_document().view()) {
        result.annotations[std::string(annotation.key())] =
            annotation.get_string().value;
      }
    }

    if (auto ns_elem = pod_doc["namespace"];
        ns_elem && ns_elem.type() == bsoncxx::type::k_document) {
      auto ns_doc = ns_elem.get_document().view();
      if (auto network_elem = ns_doc["network"]) {
        result.namespace_option.network =
            static_cast<crane::grpc::PodJobAdditionalMeta::NamespaceMode>(
                network_elem.get_int32().value);
      }
      if (auto pid_elem = ns_doc["pid"]) {
        result.namespace_option.pid =
            static_cast<crane::grpc::PodJobAdditionalMeta::NamespaceMode>(
                pid_elem.get_int32().value);
      }
      if (auto ipc_elem = ns_doc["ipc"]) {
        result.namespace_option.ipc =
            static_cast<crane::grpc::PodJobAdditionalMeta::NamespaceMode>(
                ipc_elem.get_int32().value);
      }
      if (auto target_id_elem = ns_doc["target_id"]) {
        result.namespace_option.target_id = target_id_elem.get_string().value;
      }
    }

    if (auto userns_elem = pod_doc["userns"]) {
      result.userns = userns_elem.get_bool().value;
    }
    if (auto run_as_user_elem = pod_doc["run_as_user"]) {
      result.run_as_user =
          static_cast<uid_t>(run_as_user_elem.get_int32().value);
    }
    if (auto run_as_group_elem = pod_doc["run_as_group"]) {
      result.run_as_group =
          static_cast<gid_t>(run_as_group_elem.get_int32().value);
    }

    if (auto ports_elem = pod_doc["ports"];
        ports_elem && ports_elem.type() == bsoncxx::type::k_array) {
      for (const auto& port_val : ports_elem.get_array().value) {
        if (port_val.type() != bsoncxx::type::k_document) continue;
        auto ports_doc = port_val.get_document().view();
        PodMetaInJob::PortMapping mapping{};
        if (auto proto_elem = ports_doc["protocol"]) {
          mapping.protocol = static_cast<
              crane::grpc::PodJobAdditionalMeta::PortMapping::Protocol>(
              proto_elem.get_int32().value);
        }
        if (auto container_port_elem = ports_doc["container_port"]) {
          mapping.container_port = container_port_elem.get_int32().value;
        }
        if (auto host_port_elem = ports_doc["host_port"]) {
          mapping.host_port = host_port_elem.get_int32().value;
        }
        if (auto host_ip_elem = ports_doc["host_ip"]) {
          mapping.host_ip = host_ip_elem.get_string().value;
        }
        result.port_mappings.emplace_back(std::move(mapping));
      }
    } else if (ports_elem && ports_elem.type() == bsoncxx::type::k_document) {
      // Backward compatibility with single-port schema.
      PodMetaInJob::PortMapping mapping{};
      auto ports_doc = ports_elem.get_document().view();
      if (auto proto_elem = ports_doc["protocol"]) {
        mapping.protocol = static_cast<
            crane::grpc::PodJobAdditionalMeta::PortMapping::Protocol>(
            proto_elem.get_int32().value);
      }
      if (auto container_port_elem = ports_doc["container_port"]) {
        mapping.container_port = container_port_elem.get_int32().value;
      }
      if (auto host_port_elem = ports_doc["host_port"]) {
        mapping.host_port = host_port_elem.get_int32().value;
      }
      if (auto host_ip_elem = ports_doc["host_ip"]) {
        mapping.host_ip = host_ip_elem.get_string().value;
      }
      result.port_mappings.emplace_back(std::move(mapping));
    }

    if (auto dns_servers_elem = pod_doc["dns_servers"]; dns_servers_elem) {
      if (dns_servers_elem.type() == bsoncxx::type::k_array) {
        for (const auto& dns_server_val : dns_servers_elem.get_array().value) {
          if (dns_server_val.type() != bsoncxx::type::k_string) continue;
          result.dns_servers.emplace_back(dns_server_val.get_string().value);
        }
      } else if (dns_servers_elem.type() == bsoncxx::type::k_string) {
        result.dns_servers.emplace_back(dns_servers_elem.get_string().value);
      }
    }

  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, e.what());
  }
  return result;
}

MongodbClient::document MongodbClient::JobInEmbeddedDbToDocument_(
    const crane::grpc::JobInEmbeddedDb& job_in_db) {
  auto const& job_to_ctld = job_in_db.job_to_ctld();
  auto const& runtime_attr = job_in_db.runtime_attr();

  std::optional<PodMetaInJob> pod_meta{std::nullopt};
  std::optional<ContainerMetaInJob> container_meta{std::nullopt};
  if (job_to_ctld.type() == crane::grpc::JobType::Container) {
    pod_meta = static_cast<PodMetaInJob>(job_to_ctld.pod_meta());
    container_meta =
        static_cast<ContainerMetaInJob>(job_to_ctld.container_meta());
  }

  auto resources = static_cast<ResourceV3>(runtime_attr.allocated_res());
  ResourceView allocated_res_view;
  allocated_res_view.SetToZero();
  allocated_res_view += resources;

  cpu_t cpus_req{0};
  int64_t mem_req = 0;

  if (job_to_ctld.has_cpus_per_task()) {
    cpus_req = cpu_t(job_to_ctld.cpus_per_task()) * job_to_ctld.ntasks();
  }

  if (job_to_ctld.has_mem_per_node()) {
    mem_req += job_to_ctld.mem_per_node() * job_to_ctld.node_num_min();
  }
  if (job_to_ctld.has_cpus_per_task() && job_to_ctld.has_mem_per_cpu()) {
    mem_req +=
        static_cast<int64_t>(job_to_ctld.cpus_per_task() *
                             job_to_ctld.mem_per_cpu() * job_to_ctld.ntasks());
  }

  bool using_default_wckey = false;
  if (g_config.WckeyValid && job_to_ctld.wckey().empty()) {
    using_default_wckey = true;
  }

  document env_doc;
  for (const auto& entry : job_to_ctld.env()) {
    env_doc.append(kvp(entry.first, entry.second));
  }

  std::string env_str = bsoncxx::to_json(env_doc.view());

  int64_t array_job_id = -1;
  int64_t array_task_id = -1;
  if (auto array_identity = RuntimeAttrToArrayIdentity_(runtime_attr);
      array_identity.has_value()) {
    array_job_id = array_identity->first;
    array_task_id = array_identity->second;
  }
  auto array_spec_fields = JobToCtldToArraySpecFields_(job_to_ctld);

  bsoncxx::builder::basic::array nodename_list_array;
  for (const auto& nodename : runtime_attr.craned_ids()) {
    nodename_list_array.append(nodename);
  }

  std::list<std::string> req_node_list;
  util::ParseHostList(job_to_ctld.nodelist(), &req_node_list);
  std::list<std::string> exclude_node_list;
  util::ParseHostList(job_to_ctld.excludes(), &exclude_node_list);

  // Array parents (has_array_spec && !has_array_task) never run on any craned,
  // so their craned_ids list is empty. Skip per-type extraction for them.
  const bool is_array_parent =
      job_to_ctld.has_array_spec() && !runtime_attr.has_array_task();

  std::vector<CranedId> execution_nodes;
  if (is_array_parent || runtime_attr.craned_ids().empty()) {
    // Leave execution_nodes empty.
  } else if (job_to_ctld.type() == crane::grpc::JobType::Batch) {
    execution_nodes.push_back(runtime_attr.craned_ids(0));
  } else if (job_to_ctld.type() == crane::grpc::JobType::Interactive) {
    const auto& ia_meta = job_to_ctld.interactive_meta();
    if (ia_meta.interactive_type() == crane::grpc::InteractiveJobType::Calloc) {
      execution_nodes.push_back(runtime_attr.craned_ids(0));
    } else if (ia_meta.pty())
      execution_nodes.push_back(runtime_attr.craned_ids(0));
    else
      execution_nodes = std::vector(runtime_attr.craned_ids().begin(),
                                    runtime_attr.craned_ids().end());
  } else if (job_to_ctld.type() == crane::grpc::JobType::Container) {
    if (job_to_ctld.has_container_meta()) {
      execution_nodes = std::vector(runtime_attr.craned_ids().begin(),
                                    runtime_attr.craned_ids().end());
    } else {
      execution_nodes.push_back(runtime_attr.craned_ids(0));
    }
  }

  // 0  job_id        job_db_id      mod_time       deleted       account
  // 5  cpus_req      mem_req        job_name       env           id_user
  // 10 id_group      nodelist       nodes_alloc   node_inx    partition_name
  // 15 priority      time_eligible  time_start    time_end    time_suspended
  // 20 script        state          timelimit     time_submit work_dir
  // 25 submit_line   exit_code      username       qos        get_user_env
  // 30 type          extra_attr     reservation   exclusive   cpus_alloc
  // 35 mem_alloc     device_map     meta_pod      meta_container has_job_info
  // 40 licenses_alloc nodename_list wckey        using_default_wckey cluster
  // 45 submit_hostname req_nodes    exclude_nodes execution_nodes deadline
  // 50 array_job_id  array_task_id  array_start   array_end      array_stride
  // 55 array_max_concurrent requeue_count
  // clang-format off
  std::array<std::string, 57> fields{
    // 0 - 4
    "job_id",  "job_db_id", "mod_time",    "deleted",  "account",
    // 5 - 9
    "cpus_req", "mem_req",    "job_name",   "env",      "id_user",
    // 10 - 14
    "id_group", "nodelist",   "nodes_alloc", "node_inx", "partition_name",
    // 15 - 19
    "priority", "time_eligible", "time_start", "time_end", "time_suspended",
    // 20 - 24
    "script", "state", "timelimit", "time_submit", "work_dir",
    // 25 - 29
    "submit_line", "exit_code",  "username", "qos", "get_user_env",
    // 30 - 34
    "type", "extra_attr", "reservation", "exclusive", "cpus_alloc",
    // 35 - 39
    "mem_alloc", "device_map", "meta_pod","meta_container", "has_job_info",
    // 40 - 44
    "licenses_alloc", "nodename_list", "wckey", "using_default_wckey","cluster",
    "submit_hostname", "req_nodes","exclude_nodes", "execution_nodes", "deadline",
    // 50 - 54
    "array_job_id", "array_task_id", "array_start", "array_end", "array_stride",
    // 55 - 56
    "array_max_concurrent", "requeue_count"
  };
  // clang-format on

  std::tuple<int32_t, job_db_id_t, int64_t, bool, std::string,      /*0-4*/
             int64_t, int64_t, std::string, std::string, int32_t,   /*5-9*/
             int32_t, std::string, int32_t, int32_t, std::string,   /*10-14*/
             int64_t, int64_t, int64_t, int64_t, int64_t,           /*15-19*/
             std::string, int32_t, int64_t, int64_t, std::string,   /*20-24*/
             std::string, int32_t, std::string, std::string, bool,  /*25-29*/
             int32_t, std::string, std::string, bool, int64_t,      /*30-34*/
             int64_t, GresMap, std::optional<PodMetaInJob>,         /*35-37*/
             std::optional<ContainerMetaInJob>, bool,               /*38-39*/
             std::unordered_map<std::string, uint32_t>,             /*40*/
             bsoncxx::array::value, std::string, bool, std::string, /*41-44*/
             std::string, std::list<CranedId>, std::list<CranedId>, /*45-47*/
             std::vector<CranedId>, std::optional<int64_t>,         /*48-49*/
             int64_t, int64_t, int64_t, int64_t, int64_t,           /*50-54*/
             int64_t, int32_t>                                      /*55-56*/
      values{
          // 0-4
          static_cast<int32_t>(runtime_attr.job_id()), runtime_attr.job_db_id(),
          absl::ToUnixSeconds(absl::Now()), false, job_to_ctld.account(),
          // 5-9
          cpus_req.raw_value(), mem_req, job_to_ctld.name(), env_str,
          static_cast<int32_t>(job_to_ctld.uid()),
          // 10-14
          static_cast<int32_t>(job_to_ctld.gids_size() > 0 ? job_to_ctld.gids(0)
                                                           : 0),
          util::HostNameListToStr(runtime_attr.craned_ids()),
          runtime_attr.craned_ids().size(), 0, job_to_ctld.partition_name(),
          // 15-19
          runtime_attr.cached_priority(), 0,
          runtime_attr.start_time().seconds(),
          runtime_attr.end_time().seconds(), 0,
          // 20-24
          job_to_ctld.sh_script(), runtime_attr.status(),
          job_to_ctld.time_limit().seconds(),
          runtime_attr.submit_time().seconds(), job_to_ctld.cwd(),
          // 25-29
          job_to_ctld.cmd_line(), runtime_attr.exit_code(),
          runtime_attr.username(), job_to_ctld.qos(),
          job_to_ctld.get_user_env(),
          // 30-34
          job_to_ctld.type(), job_to_ctld.extra_attr(),
          runtime_attr.has_reservation() ? runtime_attr.reservation()
                                         : job_to_ctld.reservation(),
          job_to_ctld.exclusive(), allocated_res_view.GetCpuCount().raw_value(),
          // 35-39
          static_cast<int64_t>(allocated_res_view.GetMemoryBytes()),
          allocated_res_view.GetGresMap(), pod_meta, container_meta,
          true /* Mark the document having complete job info */,
          // 40-44
          std::unordered_map<std::string, uint32_t>{
              runtime_attr.actual_licenses().begin(),
              runtime_attr.actual_licenses().end()},
          bsoncxx::array::value{nodename_list_array.view()},
          job_to_ctld.wckey(), using_default_wckey, g_config.CraneClusterName,
          // 45-49
          job_to_ctld.submit_hostname(), req_node_list, exclude_node_list,
          execution_nodes,
          job_to_ctld.has_deadline_time()
              ? std::optional<int64_t>(job_to_ctld.deadline_time().seconds())
              : std::nullopt,
          // 50-54
          array_job_id, array_task_id, array_spec_fields.start,
          array_spec_fields.end, array_spec_fields.stride,
          // 55-56
          array_spec_fields.max_concurrent, runtime_attr.requeue_count()};

  auto doc = DocumentConstructor_(fields, values);
  const auto gres = RecoverRequestedGres_(
      job_to_ctld.gres_per_node(),
      job_to_ctld.node_num_min() == job_to_ctld.node_num_max()
          ? job_to_ctld.node_num_min()
          : 0,
      runtime_attr.has_requested_gres() ? &runtime_attr.requested_gres()
                                        : nullptr);
  AppendRequestFields_(doc, job_to_ctld.ntasks(), gres ? &*gres : nullptr,
                       FromGrpcGresMap(job_to_ctld.gres_per_node()));
  return doc;
}

void MongodbClient::BsonToResourceView(const bsoncxx::document::view& view,
                                       const std::string& field,
                                       ResourceView* resource) {
  auto max_tres = ViewValueOr_(view[field], bsoncxx::document::view{});
  // Read CPU as raw_value (int64) or fallback to old double format
  auto cpu_ele = max_tres["cpu"];
  if (cpu_ele) {
    resource->SetCpuCount(cpu_t::from_raw_value(
        ViewValueOr_(cpu_ele, kUnlimitedCpu.raw_value())));
  } else {
    // Legacy: old format stored as allocatable_res.cpu_count (double)
    auto allocatable_res =
        ViewValueOr_(max_tres["allocatable_res"], bsoncxx::document::view{});
    resource->SetCpuCount(static_cast<cpu_t>(ViewValueOr_(
        allocatable_res["cpu_count"], static_cast<double>(INT32_MAX / 256))));
  }

  resource->SetMemoryBytes(
      ViewValueOr_(max_tres["mem"], static_cast<int64_t>(kMaxJobMemoryBytes)));
  resource->SetMemorySwBytes(ViewValueOr_(
      max_tres["mem_sw"], static_cast<int64_t>(kMaxJobMemoryBytes)));

  // Read GRES as GresMap
  auto gres_view = ViewValueOr_(max_tres["gres"], bsoncxx::document::view{});
  for (auto&& device_item : gres_view) {
    auto device_doc = device_item.get_document().value;
    GresCount gc;
    gc.total = static_cast<uint64_t>(
        ViewValueOr_(device_doc["total"], static_cast<int64_t>(0)));
    auto type_count_ele = device_doc["type_count_map"];
    if (type_count_ele) {
      for (auto&& sub_item : type_count_ele.get_document().value) {
        gc.specified[std::string(sub_item.key())] =
            static_cast<uint64_t>(sub_item.get_int64().value);
      }
    }
    resource->GetGresMap()[std::string(device_item.key())] = gc;
  }
}

MongodbClient::document MongodbClient::JobInCtldToDocument_(JobInCtld* job) {
  std::string script = job->JobToCtld().sh_script();
  std::optional<ContainerMetaInJob> container_meta{std::nullopt};
  std::optional<PodMetaInJob> pod_meta{std::nullopt};

  if (job->type == crane::grpc::Container) {
    // All container job has pod_meta
    pod_meta = job->pod_meta;

    // Jobs from ccon has container_meta
    if (std::holds_alternative<ContainerMetaInJob>(job->meta))
      container_meta = std::get<ContainerMetaInJob>(job->meta);
  }

  // TODO: Interactive meta?

  document env_doc;
  for (const auto& entry : job->env) {
    env_doc.append(kvp(entry.first, entry.second));
  }

  std::string env_str = bsoncxx::to_json(env_doc.view());

  int64_t array_job_id = -1;
  int64_t array_task_id = -1;
  if (auto identity = job->GetArrayTaskIdentity(); identity.has_value()) {
    array_job_id = identity->array_job_id;
    array_task_id = identity->task_id;
  }
  auto array_spec_fields = JobToCtldToArraySpecFields_(job->JobToCtld());
  std::optional<int64_t> deadline =
      job->deadline_time != absl::FromUnixSeconds(kJobMaxTimeStampSec)
          ? std::optional<int64_t>(absl::ToUnixSeconds(job->deadline_time))
          : std::nullopt;

  // 0  job_id        job_db_id      mod_time       deleted       account
  // 5  cpus_req      mem_req        job_name       env           id_user
  // 10 id_group      nodelist       nodes_alloc   node_inx    partition_name
  // 15 priority      time_eligible  time_start    time_end    time_suspended
  // 20 script        state          timelimit     time_submit work_dir
  // 25 submit_line   exit_code      username       qos        get_user_env
  // 30 type          extra_attr     reservation    exclusive  cpus_alloc
  // 35 mem_alloc     device_map     meta_pod     meta_container has_job_info
  // 40 licenses_alloc nodename_list wckey  using_default_wckey cluster
  // 45 submit_hostname req_nodes    exclude_nodes execution_nodes deadline
  // 50 array_job_id  array_task_id  array_start  array_end      array_stride
  // 55 array_max_concurrent requeue_count

  // clang-format off
  std::array<std::string, 57> fields{
      // 0 - 4
      "job_id",  "job_db_id", "mod_time",    "deleted",  "account",
      // 5 - 9
      "cpus_req", "mem_req",    "job_name",   "env",      "id_user",
      // 10 - 14
      "id_group", "nodelist",   "nodes_alloc", "node_inx", "partition_name",
      // 15 - 19
      "priority", "time_eligible", "time_start", "time_end", "time_suspended",
      // 20 - 24
      "script", "state", "timelimit", "time_submit", "work_dir",
      // 25 - 29
      "submit_line", "exit_code",  "username", "qos", "get_user_env",
      // 30 - 34
      "type", "extra_attr", "reservation", "exclusive", "cpus_alloc",
      // 35 - 39
      "mem_alloc", "device_map", "meta_pod", "meta_container", "has_job_info",
      // 40 - 44
      "licenses_alloc", "nodename_list", "wckey", "using_default_wckey","cluster",
      // 45 - 49
      "submit_hostname", "req_nodes","exclude_nodes","execution_nodes", "deadline",
      // 50 - 54
      "array_job_id", "array_task_id", "array_start", "array_end", "array_stride",
      // 55 - 56
      "array_max_concurrent", "requeue_count"
  };
  // clang-format on

  std::tuple<int32_t, job_db_id_t, int64_t, bool, std::string,      /*0-4*/
             int64_t, int64_t, std::string, std::string, int32_t,   /*5-9*/
             int32_t, std::string, int32_t, int32_t, std::string,   /*10-14*/
             int64_t, int64_t, int64_t, int64_t, int64_t,           /*15-19*/
             std::string, int32_t, int64_t, int64_t, std::string,   /*20-24*/
             std::string, int32_t, std::string, std::string, bool,  /*25-29*/
             int32_t, std::string, std::string, bool, int64_t,      /*30-34*/
             int64_t, GresMap, std::optional<PodMetaInJob>,         /*35-37*/
             std::optional<ContainerMetaInJob>, bool,               /*38-39*/
             std::unordered_map<std::string, uint32_t>,             /*40*/
             std::vector<CranedId>, std::string, bool, std::string, /*41-44*/
             std::string, std::unordered_set<CranedId>,             /*45-46*/
             std::unordered_set<CranedId>, std::vector<CranedId>,   /*47-48*/
             std::optional<int64_t>,                                /*49*/
             int64_t, int64_t, int64_t, int64_t, int64_t,           /*50-54*/
             int64_t, int32_t>                                      /*55-56*/
      values{                                                       // 0-4
             static_cast<int32_t>(job->JobId()), job->JobDbId(),
             absl::ToUnixSeconds(absl::Now()), false, job->account,
             // 5-9
             job->req_total_res_view.GetCpuCount().raw_value(),
             static_cast<int64_t>(job->req_total_res_view.GetMemoryBytes()),
             job->name, env_str, static_cast<int32_t>(job->uid),
             // 10-14
             static_cast<int32_t>(job->gid), job->allocated_craneds_regex,
             static_cast<int32_t>(job->nodes_alloc), 0, job->partition_id,
             // 15-19
             static_cast<int64_t>(job->CachedPriority()), 0,
             job->StartTimeInUnixSecond(), job->EndTimeInUnixSecond(), 0,
             // 20-24
             script, job->Status(), absl::ToInt64Seconds(job->time_limit),
             job->SubmitTimeInUnixSecond(), job->cwd,
             // 25-29
             job->cmd_line, job->ExitCode(), job->Username(), job->qos,
             job->get_user_env,
             // 30-34
             job->type, job->extra_attr, job->reservation,
             job->JobToCtld().exclusive(),
             job->allocated_res_view.GetCpuCount().raw_value(),
             // 35-39
             static_cast<int64_t>(job->allocated_res_view.GetMemoryBytes()),
             job->allocated_res_view.GetGresMap(), pod_meta, container_meta,
             true /* Mark the document having complete job info */,
             // 40-44
             job->licenses_count, job->CranedIds(), job->wckey,
             job->using_default_wckey, g_config.CraneClusterName,
             // 45-49
             job->submit_hostname, job->included_nodes, job->excluded_nodes,
             job->executing_craned_ids, deadline,
             // 50-54
             array_job_id, array_task_id, array_spec_fields.start,
             array_spec_fields.end, array_spec_fields.stride,
             // 55-56
             array_spec_fields.max_concurrent,
             static_cast<int32_t>(job->RequeueCount())};

  auto doc = DocumentConstructor_(fields, values);
  // Recovery of a final requeued job can reach this writer before scheduler
  // attributes are rebuilt. Prefer the persisted normalized request in that
  // case.
  const auto& request = job->JobToCtld();
  const auto& runtime = job->RuntimeAttr();
  const auto gres = RecoverRequestedGres_(
      request.gres_per_node(),
      request.node_num_min() == request.node_num_max() ? request.node_num_min()
                                                       : 0,
      runtime.has_requested_gres() ? &runtime.requested_gres() : nullptr);
  AppendRequestFields_(doc, job->ntasks, gres ? &*gres : nullptr,
                       FromGrpcGresMap(request.gres_per_node()));
  return doc;
}

MongodbClient::document MongodbClient::StepInCtldToDocument_(StepInCtld* step) {
  std::string script = step->StepToCtld().sh_script();

  std::optional<PodMetaInJob> pod_meta{std::nullopt};
  std::optional<ContainerMetaInJob> container_meta{std::nullopt};
  if (step->pod_meta.has_value()) pod_meta = step->pod_meta;
  if (step->container_meta.has_value()) container_meta = step->container_meta;

  document env_doc;
  for (const auto& entry : step->env) {
    env_doc.append(kvp(entry.first, entry.second));
  }

  std::string env_str = bsoncxx::to_json(env_doc.view());

  // 0  step_id         mod_time      deleted         cpus_req      mem_req
  // 5  step_name       env           id_user         id_group      nodelist
  // 10 nodes_alloc     node_inx      time_eligible   time_start    time_end
  // 15 time_suspended  script        state           timelimit     time_submit
  // 20 work_dir        submit_line   exit_code       get_user_env  type
  // 25 extra_attr      res_alloc     step_type       meta_pod  meta_container
  // 30 req_nodes       exclude_nodes execution_nodes

  // clang-format off
  std::array<std::string, 33> fields{
      // 0 - 4
      "step_id", "mod_time",    "deleted","cpus_req", "mem_req",
      // 5 - 9
      "step_name",   "env",      "id_user","id_group", "nodelist",
      // 10 - 14
        "nodes_alloc", "node_inx",  "time_eligible","time_start", "time_end",
      // 15 - 19
        "time_suspended","script", "state","timelimit", "time_submit",
      // 20 - 24
        "work_dir","submit_line", "exit_code","get_user_env","type",
      // 25 - 29
         "extra_attr", "res_alloc", "step_type", "meta_pod", "meta_container",
    //30-32
      "req_nodes", "exclude_nodes", "execution_nodes"
  };

  // clang-format on
  std::tuple<int32_t, int64_t, bool, int64_t, int64_t,         /*0-4*/
             std::string, std::string, int32_t,                /*5-7*/
             std::vector<gid_t>, std::string,                  /*8-9*/
             int32_t, int32_t, int64_t, int64_t, int64_t,      /*10-14*/
             int64_t, std::string, int32_t, int64_t, int64_t,  /*15-19*/
             std::string, std::string, int32_t, bool, int32_t, /*20-24*/
             std::string, ResourceV3, int32_t,                 /*25-27*/
             std::optional<PodMetaInJob>,                      /*28*/
             std::optional<ContainerMetaInJob>,                /*29*/
             std::unordered_set<std::string>,                  /*30*/
             std::unordered_set<std::string>,                  /*31*/
             std::unordered_set<std::string>>                  /*32*/
      values{                                                  // 0-4
             static_cast<int32_t>(step->StepId()),
             absl::ToUnixSeconds(absl::Now()), false,
             step->req_total_res_view.GetCpuCount().raw_value(),
             static_cast<int64_t>(step->req_total_res_view.GetMemoryBytes()),
             // 5-9
             step->name, env_str, static_cast<int32_t>(step->uid), step->gids,
             util::HostNameListToStr(step->CranedIds()),
             // 10-14
             static_cast<int32_t>(step->CranedIds().size()), 0, 0,
             ToUnixSeconds(step->StartTime()), ToUnixSeconds(step->EndTime()),
             // 15-19
             0, script, step->Status(), absl::ToInt64Seconds(step->time_limit),
             ToUnixSeconds(step->SubmitTime()),
             // 20-24
             step->StepToCtld().cwd(), step->StepToCtld().cmd_line(),
             step->ExitCode(), step->get_user_env, step->type,
             // 25-29
             step->StepToCtld().extra_attr(), step->AllocatedRes(),
             step->StepType(), pod_meta, container_meta,
             // 30 -32
             step->included_nodes, step->excluded_nodes,
             step->ExecutionNodes()};

  auto doc = DocumentConstructor_(fields, values);
  AppendRequestFields_(doc, step->ntasks,
                       &step->req_total_res_view.GetGresMap(),
                       step->req_node_res_view.GetGresMap());
  return doc;
}

MongodbClient::document MongodbClient::StepInEmbeddedDbToDocument_(
    crane::grpc::StepInEmbeddedDb const& step) {
  const auto& step_to_ctld = step.step_to_ctld();
  const auto& runtime_attr = step.runtime_attr();

  std::string script = step_to_ctld.sh_script();

  std::optional<PodMetaInJob> pod_meta{std::nullopt};
  std::optional<ContainerMetaInJob> container_meta{std::nullopt};
  if (step_to_ctld.type() == crane::grpc::Container) {
    if (step_to_ctld.has_container_meta()) {
      container_meta =
          static_cast<ContainerMetaInJob>(step_to_ctld.container_meta());
    }
  }

  cpu_t cpus_req{0};
  int64_t mem_req = 0;

  if (step_to_ctld.has_cpus_per_task()) {
    cpus_req = cpu_t(step_to_ctld.cpus_per_task()) * step_to_ctld.ntasks();
  }

  if (step_to_ctld.has_mem_per_node()) {
    mem_req += step_to_ctld.mem_per_node() * step_to_ctld.node_num();
  }
  if (step_to_ctld.has_cpus_per_task() && step_to_ctld.has_mem_per_cpu()) {
    mem_req += static_cast<int64_t>(step_to_ctld.cpus_per_task()) *
               step_to_ctld.mem_per_cpu() * step_to_ctld.ntasks();
  }

  document env_doc;
  for (const auto& entry : step_to_ctld.env()) {
    env_doc.append(kvp(entry.first, entry.second));
  }

  std::string env_str = bsoncxx::to_json(env_doc.view());

  std::list<std::string> req_node_list;
  util::ParseHostList(step_to_ctld.nodelist(), &req_node_list);
  std::list<std::string> exclude_node_list;
  util::ParseHostList(step_to_ctld.excludes(), &exclude_node_list);

  // 0  step_id         mod_time      deleted       cpus_req      mem_req
  // 5  step_name       env           id_user       id_group      nodelist
  // 10 nodes_alloc     node_inx      time_eligible time_start    time_end
  // 15 time_suspended  script        state         timelimit     time_submit
  // 20 work_dir        submit_line   exit_code     get_user_env  type
  // 25 extra_attr      res_alloc     step_type     meta_pod     meta_container
  // 30 req_nodes       exclude_nodes   execution_nodes

  // clang-format off
  std::array<std::string, 33> fields{
      // 0 - 4
      "step_id", "mod_time",    "deleted","cpus_req", "mem_req",
      // 5 - 9
         "step_name",   "env",      "id_user","id_group", "nodelist",
      // 10 - 14
       "nodes_alloc", "node_inx",  "time_eligible","time_start", "time_end",
      // 15 - 19
       "time_suspended","script", "state","timelimit", "time_submit",
      // 20 - 24
       "work_dir","submit_line", "exit_code","get_user_env","type",
      // 25 - 29
         "extra_attr", "res_alloc", "step_type", "meta_pod", "meta_container",
    //30-32
    "req_nodes","exclude_nodes","execution_nodes"
  };

  // clang-format on
  std::tuple<int32_t, int64_t, bool, int64_t, int64_t, /*0-4*/
             std::string, std::string, int32_t, std::vector<gid_t>,
             std::string,                                      /*5-9*/
             int32_t, int32_t, int64_t, int64_t, int64_t,      /*10-14*/
             int64_t, std::string, int32_t, int64_t, int64_t,  /*15-19*/
             std::string, std::string, int32_t, bool, int32_t, /*20-24*/
             std::string, ResourceV3, int32_t,
             std::optional<PodMetaInJob>,                    /*25-28*/
             std::optional<ContainerMetaInJob>,              /*29-29*/
             std::list<std::string>, std::list<std::string>, /*30-31*/
             decltype(runtime_attr.execution_nodes())>       /*32*/

      values{
          // 0-4
          static_cast<int32_t>(runtime_attr.step_id()),
          absl::ToUnixSeconds(absl::Now()),
          false,
          cpus_req.raw_value(),
          mem_req,
          // 5-9
          step_to_ctld.name(),
          env_str,
          step_to_ctld.uid(),
          std::vector<gid_t>(step_to_ctld.gids().begin(),
                             step_to_ctld.gids().end()),
          util::HostNameListToStr(runtime_attr.craned_ids()),
          // 10-14
          runtime_attr.craned_ids_size(),
          0,
          0,
          runtime_attr.start_time().seconds(),
          runtime_attr.end_time().seconds(),
          // 15-19
          0,
          script,
          runtime_attr.status(),
          step_to_ctld.time_limit().seconds(),
          runtime_attr.submit_time().seconds(),
          // 20-24
          step_to_ctld.cwd(),
          step_to_ctld.cmd_line(),
          runtime_attr.exit_code(),
          step_to_ctld.get_user_env(),
          step_to_ctld.type(),
          // 25-29
          step_to_ctld.extra_attr(),
          ResourceV3(runtime_attr.allocated_res()),
          runtime_attr.step_type(),
          pod_meta,
          container_meta,
          // 30-32
          req_node_list,
          exclude_node_list,
          runtime_attr.execution_nodes(),
      };

  auto doc = DocumentConstructor_(fields, values);
  const auto gres = RecoverRequestedGres_(
      step_to_ctld.gres_per_node(), step_to_ctld.node_num(),
      runtime_attr.has_requested_gres() ? &runtime_attr.requested_gres()
                                        : nullptr);
  AppendRequestFields_(doc, step_to_ctld.ntasks(), gres ? &*gres : nullptr,
                       FromGrpcGresMap(step_to_ctld.gres_per_node()));
  return doc;
}

void MongodbClient::ViewToStepInfo_(const bsoncxx::document::view& view,
                                    crane::grpc::StepInfo* step_info) {
  RestoreRequestFields_(view, step_info);
  // 0  step_id         mod_time      deleted       cpus_req      mem_req
  // 5  step_name       env           id_user       id_group      nodelist
  // 10 nodes_alloc     node_inx      time_eligible time_start    time_end
  // 15 time_suspended  script        state         timelimit     time_submit
  // 20 work_dir        submit_line   exit_code     get_user_env  type
  // 25 extra_attr      res_alloc     step_type     meta_pod     meta_container
  // 30 req_nodes       exclude_nodes   execution_nodes
  step_id_t step_id = view["step_id"].get_int32().value;
  step_info->set_step_id(step_id);
  auto* mutable_req_total_res_view = step_info->mutable_req_total_res_view();
  mutable_req_total_res_view->set_cpu_count(ConvertCpuCountForClient(
      cpu_t::from_raw_value(view["cpus_req"].get_int64().value)));
  mutable_req_total_res_view->set_memory_bytes(
      view["mem_req"].get_int64().value);
  mutable_req_total_res_view->set_memory_sw_bytes(
      view["mem_req"].get_int64().value);

  step_info->set_name(view["step_name"].get_string().value);

  step_info->set_uid(view["id_user"].get_int32().value);
  auto* proto_gid = step_info->mutable_gid();
  for (auto&& gid : view["id_group"].get_array().value) {
    if (gid.type() == bsoncxx::type::k_int32)
      proto_gid->Add(gid.get_int32());
    else if (gid.type() == bsoncxx::type::k_int64)
      proto_gid->Add(gid.get_int64());
    else {
      CRANE_LOGGER_ERROR(m_logger_, "gid type error");
    }
  }

  step_info->set_craned_list(view["nodelist"].get_string().value.data());
  step_info->set_node_num(view["nodes_alloc"].get_int32().value);

  const int64_t time_start = view["time_start"].get_int64().value;
  const int64_t time_end = view["time_end"].get_int64().value;
  step_info->mutable_start_time()->set_seconds(time_start);
  step_info->mutable_end_time()->set_seconds(time_end);

  step_info->set_status(
      static_cast<crane::grpc::JobStatus>(view["state"].get_int32().value));
  if (IsFinishedStepStatus(step_info->status())) {
    if (auto elapsed =
            util::accounting::ElapsedSeconds(absl::FromUnixSeconds(time_start),
                                             absl::FromUnixSeconds(time_end))) {
      step_info->mutable_elapsed_time()->set_seconds(*elapsed);
    }
  }
  step_info->mutable_time_limit()->set_seconds(
      view["timelimit"].get_int64().value);
  step_info->mutable_submit_time()->set_seconds(
      view["time_submit"].get_int64().value);
  step_info->set_cwd(std::string(view["work_dir"].get_string().value));
  if (view["submit_line"])
    step_info->set_cmd_line(
        std::string(view["submit_line"].get_string().value));
  step_info->set_exit_code(view["exit_code"].get_int32().value);

  step_info->set_type(
      static_cast<crane::grpc::JobType>(view["type"].get_int32().value));

  step_info->set_extra_attr(view["extra_attr"].get_string().value.data());
  auto allocated_res_view =
      BsonToResourceV3(view["res_alloc"].get_document().value).View();
  *step_info->mutable_allocated_res_view() =
      static_cast<crane::grpc::ResourceView>(allocated_res_view);
  step_info->mutable_allocated_res_view()->set_cpu_count(
      ConvertCpuCountForClient(allocated_res_view.GetCpuCount()));
  step_info->set_step_type(
      static_cast<crane::grpc::StepType>(view["step_type"].get_int32().value));

  // NOTE: type == Container doesn't necessarily means it's a container!
  if (step_info->type() == crane::grpc::Container &&
      view["meta_container"].type() != bsoncxx::type::k_null) {
    auto* meta_info = step_info->mutable_container_meta();
    auto container_meta = BsonToContainerMeta(view);
    *meta_info = std::move(
        static_cast<crane::grpc::ContainerJobAdditionalMeta>(container_meta));
  }
  if (view["req_nodes"])
    for (auto&& req_node : view["req_nodes"].get_array().value) {
      step_info->add_req_nodes(req_node.get_string().value.data());
    }
  if (view["exclude_nodes"])
    for (auto&& exclude_node : view["exclude_nodes"].get_array().value) {
      step_info->add_exclude_nodes(exclude_node.get_string().value.data());
    }
  if (view["execution_nodes"])
    for (auto&& exec_node : view["execution_nodes"].get_array().value) {
      step_info->add_execution_node(exec_node.get_string().value.data());
    }
}

static void CreateCollectionIndexWithOptions_(
    mongocxx::collection& coll,
    const std::vector<std::pair<std::string, int>>& fields,
    const std::string& name, bool unique,
    std::optional<bsoncxx::document::view> partial_filter = std::nullopt) {
  bsoncxx::builder::basic::document index_builder;
  for (const auto& [field, order] : fields) {
    index_builder.append(bsoncxx::builder::basic::kvp(field, order));
  }

  mongocxx::options::index index_options;
  index_options.name(name);
  index_options.unique(unique);
  if (partial_filter.has_value()) {
    index_options.partial_filter_expression(*partial_filter);
  }
  coll.create_index(index_builder.view(), index_options);
}

void MongodbClient::CreateCollectionIndex(
    mongocxx::collection& coll, const std::vector<std::string>& fields,
    bool unique) {
  std::vector<std::pair<std::string, int>> ordered_fields;
  ordered_fields.reserve(fields.size());
  for (const auto& field : fields) {
    ordered_fields.emplace_back(field, 1);  // 1 for ascending order
  }
  auto fields_view = fields | std::views::transform([](const std::string& str) {
                       return str + "_1";
                     });
  std::string idx_name = fmt::to_string(fmt::join(fields_view, "_"));
  CreateCollectionIndexWithOptions_(coll, ordered_fields, idx_name, unique);
}

bool MongodbClient::InitTableIndexes() {
  using bsoncxx::builder::basic::make_document;
  try {
    CRANE_LOGGER_DEBUG(m_logger_, "Initializing database indexes...");

    // Create indexes for the raw job table
    CRANE_LOGGER_DEBUG(m_logger_, "Creating indexes for job_table...");
    auto client = m_connect_pool_->acquire();
    auto db = client[m_db_name_];
    auto raw_table = db[m_job_collection_name_];

    std::unordered_set<std::string> existing_indexes;
    auto coll_cursor =
        db.list_collections(make_document(kvp("name", m_job_collection_name_)));
    if (coll_cursor.begin() != coll_cursor.end()) {
      for (const auto& idx : raw_table.indexes().list()) {
        if (auto name_elem = idx["name"];
            name_elem && name_elem.type() == bsoncxx::type::k_string) {
          existing_indexes.emplace(name_elem.get_string().value);
        }
      }
    }

    // Drop redundant/superseded indexes before creating partial indexes with
    // identical key specs (MongoDB rejects duplicate key specs even when
    // partialFilterExpression differs).
    for (const char* obsolete_index :
         {"job_id_1", "job_id_1_job_db_id_1_requeue_count_1",
          "array_job_id_1_array_task_id_1_job_id_1_job_db_id_1",
          "time_start_1_time_end_1"}) {
      if (existing_indexes.contains(obsolete_index)) {
        CRANE_LOGGER_INFO(m_logger_,
                          "Dropping obsolete index '{}' on job_table.",
                          obsolete_index);
        raw_table.indexes().drop_one(obsolete_index);
      }
    }

    // Non-partial indexes for write upserts, recovery, step lookups,
    // jobsize summaries, and async usage aggregation.
    CreateCollectionIndex(raw_table, {"job_id", "requeue_count"}, false);
    CreateCollectionIndex(raw_table, {"job_db_id", "requeue_count"}, false);
    CreateCollectionIndex(
        raw_table, {"time_start", "time_end", "account", "username"}, false);
    CreateCollectionIndex(raw_table, {"time_start", "time_end", "cpus_alloc"},
                          false);
    CRANE_LOGGER_DEBUG(m_logger_,
                       "Creating aggregation recovery index on job_table...");
    CreateCollectionIndex(raw_table,
                          {"aggregated", "state", "time_end", "job_id"}, false);

    // Partial indexes covering only the latest complete record per job_id.
    const auto latest_partial_filter =
        make_document(kvp("is_latest", true), kvp("has_job_info", true));
    const std::vector<std::vector<std::pair<std::string, int>>>
        latest_partial_indexes = {
            {{"job_id", 1}},
            {{"array_job_id", 1}, {"array_task_id", 1}},
            {{"username", 1}, {"time_submit", -1}},
            {{"time_submit", -1}},
            {{"time_end", -1}},
            {{"account", 1}, {"time_submit", -1}},
            {{"partition_name", 1}},
        };
    for (const auto& fields : latest_partial_indexes) {
      std::string name = "latest";
      for (const auto& [field, order] : fields) {
        name += fmt::format("_{}_{}", field, order);
      }
      CreateCollectionIndexWithOptions_(raw_table, fields, name, false,
                                        latest_partial_filter.view());
    }

    auto acc_hour_coll = client[m_db_name_][m_acc_usage_hour_collection_name_];
    CreateCollectionIndex(acc_hour_coll,
                          {"account", "username", "qos", "wckey", "hour"},
                          true);  // unique
    CreateCollectionIndex(acc_hour_coll, {"account", "username", "hour"},
                          false);
    CreateCollectionIndex(acc_hour_coll, {"username", "wckey", "hour"}, false);
    CreateCollectionIndex(acc_hour_coll, {"account", "qos", "hour"}, false);
    CreateCollectionIndex(acc_hour_coll, {"username", "hour"}, false);
    CreateCollectionIndex(acc_hour_coll, {"hour"}, false);

    auto acc_day_coll = client[m_db_name_][m_acc_usage_day_collection_name_];
    CreateCollectionIndex(acc_day_coll,
                          {"account", "username", "qos", "wckey", "day"},
                          true);  // unique
    CreateCollectionIndex(acc_day_coll, {"account", "username", "day"}, false);
    CreateCollectionIndex(acc_day_coll, {"username", "wckey", "day"}, false);
    CreateCollectionIndex(acc_day_coll, {"account", "qos", "day"}, false);
    CreateCollectionIndex(acc_day_coll, {"username", "day"}, false);
    CreateCollectionIndex(acc_day_coll, {"day"}, false);

    auto acc_month_coll =
        client[m_db_name_][m_acc_usage_month_collection_name_];
    CreateCollectionIndex(acc_month_coll,
                          {"account", "username", "qos", "wckey", "month"},
                          true);  // unique
    CreateCollectionIndex(acc_month_coll, {"account", "username", "month"},
                          false);
    CreateCollectionIndex(acc_month_coll, {"username", "wckey", "month"},
                          false);
    CreateCollectionIndex(acc_month_coll, {"account", "qos", "month"}, false);
    CreateCollectionIndex(acc_month_coll, {"username", "month"}, false);
    CreateCollectionIndex(acc_month_coll, {"month"}, false);

    CRANE_LOGGER_DEBUG(m_logger_,
                       "All database indexes initialized successfully");
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Create index error: {}", e.what());
    return false;
  }
}

bool MongodbClient::Init() {
  // Migrate schema first — migration renames collections, so indexes
  // created beforehand would end up on the backup table.
  if (!CheckAndMigrateDbSchema_()) {
    CRANE_LOGGER_ERROR(m_logger_, "Database schema migration failed!");
    return false;
  }

  if (!InitTableIndexes()) {
    CRANE_LOGGER_ERROR(m_logger_, "Init table indexes failed!");
    return false;
  }

  try {
    if (m_job_summary_enabled_) StartJobAggregationWorker_();
  } catch (const std::exception& e) {
    CRANE_ERROR("Aggregation initialization failed: {}. Continuing startup...",
                e.what());
    return false;
  }

  return true;
}

MongodbClient::MongodbClient() {
  m_instance_ = std::make_unique<mongocxx::instance>();
  m_db_name_ = g_config.DbName;
  std::string authentication;

  if (!g_config.DbUser.empty()) {
    authentication =
        fmt::format("{}:{}@", g_config.DbUser, g_config.DbPassword);
  }

  g_runtime_status.db_logger =
      AddLogger("mongodb", StrToLogLevel(g_config.CraneCtldDebugLevel).value(),
                g_config.CtldConf.LogToConsole);

  m_logger_ = g_runtime_status.db_logger;

  m_connect_uri_ = fmt::format(
      "mongodb://{}{}:{}/?replicaSet={}&maxPoolSize=1000", authentication,
      g_config.DbHost, g_config.DbPort, g_config.DbRSName);

  CRANE_LOGGER_TRACE(
      m_logger_,
      "Mongodb connect uri: "
      "mongodb://{}:[passwd]@{}:{}/?replicaSet={}&maxPoolSize=1000",
      g_config.DbUser, g_config.DbHost, g_config.DbPort, g_config.DbRSName);

  m_wc_majority_.acknowledge_level(mongocxx::write_concern::level::k_majority);
  m_rc_local_.acknowledge_level(mongocxx::read_concern::level::k_local);
  m_rp_primary_.mode(mongocxx::read_preference::read_mode::k_primary);
}

MongodbClient::~MongodbClient() {
  m_thread_stop_ = true;
  StopJobAggregationWorker_();
}

// ======================== Database Schema Migration ========================

std::optional<int> MongodbClient::GetDbSchemaVersion_() {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  try {
    auto client = GetClient_();
    auto result = (*client)[m_db_name_][m_metadata_collection_name_].find_one(
        make_document(kvp("_id", "db_schema_version")));

    if (result) {
      auto view = result->view();
      return ViewGetArithmeticValue_<int32_t>(view["version"]);
    }
    return 0;  // No document exists — genuine fresh install (v0)
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Failed to read db schema version: {}",
                       e.what());
    return std::nullopt;
  }
}

bool MongodbClient::SetDbSchemaVersion_(int version) {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  try {
    auto client = GetClient_();
    (*client)[m_db_name_][m_metadata_collection_name_].update_one(
        make_document(kvp("_id", "db_schema_version")),
        make_document(kvp(
            "$set", make_document(kvp("version", version),
                                  kvp("updated_at",
                                      bsoncxx::types::b_date{
                                          std::chrono::system_clock::now()})))),
        mongocxx::options::update{}.upsert(true));
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Failed to set db schema version: {}",
                       e.what());
    return false;
  }
}

bool MongodbClient::CopyJobTableForMigration_(
    const std::string& source_collection) {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  try {
    auto client = GetClient_();

    // Drop existing temp collection to ensure clean state
    auto cursor = (*client)[m_db_name_].list_collections(
        make_document(kvp("name", m_migration_temp_collection_name_)));
    if (cursor.begin() != cursor.end()) {
      CRANE_LOGGER_WARN(m_logger_,
                        "Temp collection '{}' already exists, "
                        "dropping it first.",
                        m_migration_temp_collection_name_);
      (*client)[m_db_name_][m_migration_temp_collection_name_].drop();
    }

    // Use aggregation $out to copy source collection to temp collection.
    // The cursor must be iterated to ensure the pipeline executes.
    mongocxx::pipeline pipeline;
    pipeline.out(m_migration_temp_collection_name_);

    auto agg_cursor =
        (*client)[m_db_name_][source_collection].aggregate(pipeline);
    for (auto&& doc : agg_cursor) {}

    CRANE_LOGGER_INFO(m_logger_, "Copied '{}' to '{}' for migration.",
                      source_collection, m_migration_temp_collection_name_);
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Failed to copy '{}' for migration: {}",
                       source_collection, e.what());
    return false;
  }
}

bool MongodbClient::SwapMigratedJobTable_(const std::string& source_collection,
                                          int from_version, int to_version) {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  std::string backup_name =
      fmt::format("{}_backup_v{}", source_collection, from_version);

  try {
    auto client = GetClient_();
    auto admin_db = (*client)["admin"];

    auto cursor = (*client)[m_db_name_].list_collections(
        make_document(kvp("name", backup_name)));
    bool backup_exists = cursor.begin() != cursor.end();

    if (backup_exists) {
      CRANE_LOGGER_WARN(
          m_logger_, "Backup collection '{}' already exists. Skipping renames.",
          backup_name);
      CleanupMigrationTemp_();
    } else {
      std::string src_ns = fmt::format("{}.{}", m_db_name_, source_collection);
      std::string backup_ns = fmt::format("{}.{}", m_db_name_, backup_name);
      std::string temp_ns =
          fmt::format("{}.{}", m_db_name_, m_migration_temp_collection_name_);
      std::string target_ns =
          fmt::format("{}.{}", m_db_name_, m_job_collection_name_);

      // Check if a different target collection already exists (e.g. a previous
      // cranectld version already created job_table while migrating from
      // task_table).
      bool target_exists = false;
      if (source_collection != m_job_collection_name_) {
        auto target_cursor = (*client)[m_db_name_].list_collections(
            make_document(kvp("name", m_job_collection_name_)));
        target_exists = target_cursor.begin() != target_cursor.end();
      }

      admin_db.run_command(
          make_document(kvp("renameCollection", src_ns), kvp("to", backup_ns)));
      CRANE_LOGGER_INFO(m_logger_, "Renamed '{}' to '{}'.", source_collection,
                        backup_name);

      if (target_exists) {
        // Target collection already has data — merge migrated records by
        // inserting any records whose job_id does not already exist.
        CRANE_LOGGER_WARN(m_logger_,
                          "Target collection '{}' already exists with data. "
                          "Merging migrated records from '{}'.",
                          m_job_collection_name_,
                          m_migration_temp_collection_name_);
        try {
          auto temp_coll =
              (*client)[m_db_name_][m_migration_temp_collection_name_];
          auto target_coll = (*client)[m_db_name_][m_job_collection_name_];

          auto cursor = temp_coll.find({});
          int merged = 0, skipped = 0;
          for (auto&& doc : cursor) {
            auto job_id_it = doc.find("job_id");
            if (job_id_it == doc.end()) {
              ++skipped;
              continue;
            }
            auto filter =
                make_document(kvp("job_id", (*job_id_it).get_value()));
            if (!target_coll.find_one(filter.view())) {
              target_coll.insert_one(doc);
              ++merged;
            } else {
              ++skipped;
            }
          }
          CRANE_LOGGER_INFO(m_logger_,
                            "Merged {} records into '{}', skipped {} "
                            "duplicates.",
                            merged, m_job_collection_name_, skipped);
          CleanupMigrationTemp_();
        } catch (const std::exception& e) {
          CRANE_LOGGER_ERROR(m_logger_,
                             "Failed to merge migrated records: {}. "
                             "Rolling back...",
                             e.what());
          admin_db.run_command(make_document(kvp("renameCollection", backup_ns),
                                             kvp("to", src_ns)));
          return false;
        }
      } else {
        try {
          admin_db.run_command(make_document(kvp("renameCollection", temp_ns),
                                             kvp("to", target_ns)));
        } catch (const std::exception& e) {
          CRANE_LOGGER_ERROR(m_logger_,
                             "Failed to rename '{}' to '{}': {}. "
                             "Rolling back...",
                             m_migration_temp_collection_name_,
                             m_job_collection_name_, e.what());
          admin_db.run_command(make_document(kvp("renameCollection", backup_ns),
                                             kvp("to", src_ns)));
          return false;
        }
      }

      CRANE_LOGGER_INFO(m_logger_,
                        "Swapped migrated data into '{}'. "
                        "Backup is in '{}'.",
                        m_job_collection_name_, backup_name);
    }

    if (!SetDbSchemaVersion_(to_version)) {
      CRANE_LOGGER_ERROR(m_logger_,
                         "Failed to persist schema version {} after swap.",
                         to_version);
      return false;
    }
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Failed to swap migrated job table: {}",
                       e.what());
    return false;
  }
}

void MongodbClient::CleanupMigrationTemp_() {
  try {
    auto client = GetClient_();
    (*client)[m_db_name_][m_migration_temp_collection_name_].drop();
    CRANE_LOGGER_DEBUG(m_logger_, "Cleaned up temp collection '{}'.",
                       m_migration_temp_collection_name_);
  } catch (const std::exception& e) {
    CRANE_LOGGER_WARN(m_logger_, "Failed to clean up temp collection '{}': {}",
                      m_migration_temp_collection_name_, e.what());
  }
}

bool MongodbClient::MigrateV0ToV1_() {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_array;
  using bsoncxx::builder::basic::make_document;

  CRANE_LOGGER_INFO(
      m_logger_,
      "Migrating schema v0 -> v1: "
      "renaming fields [task_id->job_id, task_name->job_name, "
      "task_db_id->job_db_id], "
      "normalizing legacy job and step resources, "
      "backfilling fields [has_job_info(=job_db_id exists), exclusive(=false), "
      "cpus_alloc(=cpus_req), mem_alloc(=mem_req), device_map(={{}}), "
      "nodename_list(=[]), wckey(=\"\"), using_default_wckey(=false), "
      "licenses_alloc(={{}}), cluster(=\"\"), req_nodes(=[]), "
      "exclude_nodes(=[]), submit_hostname(=\"\"), "
      "execution_nodes(=[]), requeue_count(=0), "
      "aggregated(=false), steps(=[])]...");

  try {
    auto client = GetClient_();
    auto collection = (*client)[m_db_name_][m_migration_temp_collection_name_];

    // Step A: Rename fields from old task_* names to job_* names.
    collection.update_many(
        {}, make_document(
                kvp("$rename", make_document(kvp("task_id", "job_id"),
                                             kvp("task_name", "job_name"),
                                             kvp("task_db_id", "job_db_id")))));

    // Step B: Normalize CPU fields written as doubles by v1.1.3. The current
    // schema stores fixed-point cpu_t values as int64 raw values (scale 256).
    // Keep already-normalized integer values unchanged.
    auto normalize_cpu = [](std::string field_ref) {
      return make_document(kvp(
          "$cond",
          make_array(
              make_document(
                  kvp("$eq", make_array(make_document(kvp("$type", field_ref)),
                                        "double"))),
              make_document(
                  kvp("$toLong",
                      make_document(kvp(
                          "$round",
                          make_array(make_document(kvp(
                                         "$multiply",
                                         make_array(field_ref, int64_t{256}))),
                                     0))))),
              field_ref)));
    };

    mongocxx::pipeline req_cpu_pipeline;
    req_cpu_pipeline.add_fields(make_document(kvp(
        "cpus_req",
        make_document(kvp(
            "$ifNull", make_array(normalize_cpu("$cpus_req"), int64_t{0}))))));
    collection.update_many({}, req_cpu_pipeline);

    // cpus_alloc was not present in v1.1.3. Normalize an existing value, or
    // copy the already-normalized cpus_req value when it is absent.
    mongocxx::pipeline alloc_cpu_pipeline;
    alloc_cpu_pipeline.add_fields(make_document(kvp(
        "cpus_alloc",
        make_document(kvp("$ifNull", make_array(normalize_cpu("$cpus_alloc"),
                                                "$cpus_req"))))));
    collection.update_many({}, alloc_cpu_pipeline);

    // Step C: Convert embedded steps from ResourceV2 to ResourceV3. Legacy
    // per-node GRES values are slot arrays; ResourceV3 stores only counts.
    auto legacy_slot_count = [](std::string field_ref) {
      return make_document(kvp(
          "$cond",
          make_array(make_document(kvp("$isArray", field_ref)),
                     make_document(kvp("$toLong",
                                       make_document(kvp("$size", field_ref)))),
                     int64_t{0})));
    };

    auto legacy_gres_to_counts = [&](std::string field_ref) {
      auto type_array = make_document(kvp("$objectToArray", "$$device.v"));

      auto total_type_map = make_document(
          kvp("$map",
              make_document(kvp("input", type_array.view()), kvp("as", "type"),
                            kvp("in", legacy_slot_count("$$type.v")))));
      auto total = make_document(kvp("$sum", total_type_map.view()));

      auto type_count_entry = make_document(
          kvp("k", "$$type.k"), kvp("v", legacy_slot_count("$$type.v")));
      auto type_count_entries = make_document(
          kvp("$map",
              make_document(kvp("input", type_array.view()), kvp("as", "type"),
                            kvp("in", type_count_entry.view()))));
      auto type_count_map =
          make_document(kvp("$arrayToObject", type_count_entries.view()));

      auto device_value =
          make_document(kvp("total", total.view()),
                        kvp("type_count_map", type_count_map.view()));
      auto device_entry =
          make_document(kvp("k", "$$device.k"), kvp("v", device_value.view()));

      auto gres_or_empty =
          make_document(kvp("$ifNull", make_array(field_ref, make_document())));
      auto device_array =
          make_document(kvp("$objectToArray", gres_or_empty.view()));
      auto device_entries = make_document(kvp(
          "$map",
          make_document(kvp("input", device_array.view()), kvp("as", "device"),
                        kvp("in", device_entry.view()))));
      return make_document(kvp("$arrayToObject", device_entries.view()));
    };

    auto normalize_res_alloc = [&](std::string field_ref) {
      auto legacy_cpu = make_document(kvp(
          "$eq",
          make_array(make_document(kvp("$type", "$$node.v.cpu")), "double")));
      auto normalized_cpu = normalize_cpu("$$node.v.cpu");
      auto normalized_gres = legacy_gres_to_counts("$$node.v.gres");
      auto normalized_fields =
          make_document(kvp("cpu", normalized_cpu.view()),
                        kvp("gres", normalized_gres.view()));
      auto normalized_node = make_document(kvp(
          "$mergeObjects", make_array("$$node.v", normalized_fields.view())));
      auto node_value = make_document(kvp(
          "$cond",
          make_array(legacy_cpu.view(), normalized_node.view(), "$$node.v")));
      auto node_entry =
          make_document(kvp("k", "$$node.k"), kvp("v", node_value.view()));

      auto node_array = make_document(kvp("$objectToArray", field_ref));
      auto node_entries = make_document(
          kvp("$map",
              make_document(kvp("input", node_array.view()), kvp("as", "node"),
                            kvp("in", node_entry.view()))));
      auto normalized_res =
          make_document(kvp("$arrayToObject", node_entries.view()));
      auto is_object = make_document(kvp(
          "$eq", make_array(make_document(kvp("$type", field_ref)), "object")));
      return make_document(
          kvp("$cond",
              make_array(is_object.view(), normalized_res.view(), field_ref)));
    };

    auto normalized_step_cpu = normalize_cpu("$$step.cpus_req");
    auto normalized_step_res = normalize_res_alloc("$$step.res_alloc");
    auto normalized_step_fields =
        make_document(kvp("cpus_req", normalized_step_cpu.view()),
                      kvp("res_alloc", normalized_step_res.view()));
    auto normalized_step = make_document(kvp(
        "$mergeObjects", make_array("$$step", normalized_step_fields.view())));
    auto normalized_steps = make_document(
        kvp("$map", make_document(kvp("input", "$steps"), kvp("as", "step"),
                                  kvp("in", normalized_step.view()))));
    auto steps_is_array = make_document(kvp("$isArray", "$steps"));
    auto steps_value = make_document(kvp(
        "$cond",
        make_array(steps_is_array.view(), normalized_steps.view(), "$steps")));

    mongocxx::pipeline step_pipeline;
    step_pipeline.add_fields(make_document(kvp("steps", steps_value.view())));
    collection.update_many({}, step_pipeline);

    // Step D: Backfill missing fields using pipeline-style update_many.
    // $ifNull preserves existing values, only setting defaults for missing
    // fields, making this operation idempotent.
    auto inferred_has_job_info = make_document(
        kvp("$ne",
            make_array(make_document(kvp("$type", "$job_db_id")), "missing")));

    mongocxx::pipeline update_pipeline;
    update_pipeline.add_fields(make_document(
        kvp("has_job_info",
            make_document(kvp(
                "$ifNull",
                make_array("$has_job_info", inferred_has_job_info.view())))),
        kvp("exclusive",
            make_document(kvp("$ifNull", make_array("$exclusive", false)))),
        kvp("cpus_alloc",
            make_document(
                kvp("$ifNull", make_array("$cpus_alloc", "$cpus_req")))),
        kvp("mem_alloc", make_document(kvp(
                             "$ifNull", make_array("$mem_alloc", "$mem_req")))),
        kvp("device_map",
            make_document(
                kvp("$ifNull", make_array("$device_map", make_document())))),
        kvp("nodename_list",
            make_document(
                kvp("$ifNull", make_array("$nodename_list", make_array())))),
        kvp("wckey", make_document(kvp("$ifNull", make_array("$wckey", "")))),
        kvp("using_default_wckey",
            make_document(
                kvp("$ifNull", make_array("$using_default_wckey", false)))),
        kvp("licenses_alloc",
            make_document(kvp("$ifNull",
                              make_array("$licenses_alloc", make_document())))),
        kvp("cluster",
            make_document(kvp(
                "$ifNull", make_array("$cluster", g_config.CraneClusterName)))),
        kvp("req_nodes",
            make_document(
                kvp("$ifNull", make_array("$req_nodes", make_array())))),
        kvp("exclude_nodes",
            make_document(
                kvp("$ifNull", make_array("$exclude_nodes", make_array())))),
        kvp("submit_hostname",
            make_document(kvp("$ifNull", make_array("$submit_hostname", "")))),
        kvp("execution_nodes",
            make_document(
                kvp("$ifNull", make_array("$execution_nodes", make_array())))),
        kvp("requeue_count",
            make_document(
                kvp("$ifNull", make_array("$requeue_count", int32_t{0})))),
        kvp("aggregated",
            make_document(kvp("$ifNull", make_array("$aggregated", false)))),
        kvp("steps", make_document(
                         kvp("$ifNull", make_array("$steps", make_array()))))));
    collection.update_many({}, update_pipeline);

    // Step E: Convert legacy JSON-string device_map entries to BSON documents
    // and backfill empty nodename_list from nodelist for allocated jobs.
    constexpr int64_t kBatchSize = 1000;
    constexpr size_t kMaxWarnSamples = 20;

    size_t device_map_migrated = 0;
    size_t device_map_skipped = 0;
    {
      std::optional<bsoncxx::types::bson_value::value> last_id;
      mongocxx::options::find find_opts;
      find_opts.projection(
          make_document(kvp("_id", 1), kvp("job_id", 1), kvp("device_map", 1)));
      find_opts.sort(make_document(kvp("_id", 1)));
      find_opts.limit(kBatchSize);

      while (true) {
        document batch_filter;
        batch_filter.append(
            kvp("device_map", make_document(kvp("$type", "string"))));
        if (last_id.has_value()) {
          batch_filter.append(
              kvp("_id", make_document(kvp("$gt", last_id->view()))));
        }

        mongocxx::options::bulk_write bulk_opts;
        bulk_opts.ordered(false);
        auto bulk = collection.create_bulk_write(bulk_opts);
        size_t batch_count = 0;
        size_t pending_ops = 0;

        for (const auto& doc :
             collection.find(batch_filter.view(), find_opts)) {
          auto id_elem = doc["_id"];
          auto dm_elem = doc["device_map"];
          if (!id_elem) continue;
          last_id.emplace(id_elem.get_value());
          ++batch_count;
          if (!dm_elem || dm_elem.type() != bsoncxx::type::k_string) continue;

          std::string raw_str{dm_elem.get_string().value};
          std::string parse_err;
          auto parsed = ParseLegacyDeviceMapJson(raw_str, &parse_err);
          if (!parsed) {
            ++device_map_skipped;
            if (device_map_skipped <= kMaxWarnSamples) {
              const int32_t jid = ViewValueOr_(doc["job_id"], int32_t{-1});
              CRANE_LOGGER_WARN(
                  m_logger_,
                  "Schema migration v0 -> v1 skipped invalid string device_map "
                  "for job_id={}: {}",
                  jid, parse_err);
            }
            continue;
          }

          document set_fields;
          DocumentAppendItem_(set_fields, "device_map", *parsed);
          auto update_filter = make_document(kvp("_id", id_elem.get_value()),
                                             kvp("device_map", raw_str));
          auto update_doc = make_document(kvp("$set", set_fields.view()));
          bulk.append(mongocxx::model::update_one{update_filter.view(),
                                                  update_doc.view()});
          ++pending_ops;
        }

        if (pending_ops > 0) {
          auto res = bulk.execute();
          if (res) {
            device_map_migrated += static_cast<size_t>(res->modified_count());
          }
        }
        if (batch_count < static_cast<size_t>(kBatchSize)) break;
      }
    }

    size_t nodename_list_backfilled = 0;
    size_t nodename_list_skipped = 0;
    {
      auto empty_nodename_or = []() {
        return make_array(
            make_document(
                kvp("nodename_list", make_document(kvp("$exists", false)))),
            make_document(kvp("nodename_list", bsoncxx::types::b_null{})),
            make_document(
                kvp("nodename_list", make_document(kvp("$size", 0)))));
      };

      std::optional<bsoncxx::types::bson_value::value> last_id;
      mongocxx::options::find find_opts;
      find_opts.projection(make_document(kvp("_id", 1), kvp("job_id", 1),
                                         kvp("nodes_alloc", 1),
                                         kvp("nodelist", 1)));
      find_opts.sort(make_document(kvp("_id", 1)));
      find_opts.limit(kBatchSize);

      while (true) {
        document batch_filter;
        batch_filter.append(
            kvp("nodes_alloc", make_document(kvp("$gt", 0))),
            kvp("nodelist",
                make_document(kvp("$type", "string"), kvp("$ne", ""))),
            kvp("$or", empty_nodename_or()));
        if (last_id.has_value()) {
          batch_filter.append(
              kvp("_id", make_document(kvp("$gt", last_id->view()))));
        }

        mongocxx::options::bulk_write bulk_opts;
        bulk_opts.ordered(false);
        auto bulk = collection.create_bulk_write(bulk_opts);
        size_t batch_count = 0;
        size_t pending_ops = 0;

        for (const auto& doc :
             collection.find(batch_filter.view(), find_opts)) {
          auto id_elem = doc["_id"];
          auto nl_elem = doc["nodelist"];
          auto na_elem = doc["nodes_alloc"];
          if (!id_elem) continue;
          last_id.emplace(id_elem.get_value());
          ++batch_count;
          if (!nl_elem || nl_elem.type() != bsoncxx::type::k_string ||
              !na_elem ||
              (na_elem.type() != bsoncxx::type::k_int32 &&
               na_elem.type() != bsoncxx::type::k_int64)) {
            ++nodename_list_skipped;
            if (nodename_list_skipped <= kMaxWarnSamples) {
              const int32_t jid = ViewValueOr_(doc["job_id"], int32_t{-1});
              CRANE_LOGGER_WARN(
                  m_logger_,
                  "Schema migration v0 -> v1 skipped nodename_list backfill "
                  "for job_id={}: non-integer nodes_alloc or non-string "
                  "nodelist.",
                  jid);
            }
            continue;
          }

          const int64_t nodes_alloc_raw =
              ViewGetArithmeticValue_<int64_t>(na_elem);
          if (nodes_alloc_raw <= 0 ||
              nodes_alloc_raw > std::numeric_limits<int32_t>::max()) {
            ++nodename_list_skipped;
            if (nodename_list_skipped <= kMaxWarnSamples) {
              const int32_t jid = ViewValueOr_(doc["job_id"], int32_t{-1});
              CRANE_LOGGER_WARN(
                  m_logger_,
                  "Schema migration v0 -> v1 skipped nodename_list backfill "
                  "for job_id={}: nodes_alloc={} out of int32 range.",
                  jid, nodes_alloc_raw);
            }
            continue;
          }

          std::string nodelist_str{nl_elem.get_string().value};
          const int32_t nodes_alloc = static_cast<int32_t>(nodes_alloc_raw);
          std::string infer_err;
          auto inferred = InferNodenameListFromNodelist(
              nodelist_str, nodes_alloc, &infer_err);
          if (!inferred) {
            ++nodename_list_skipped;
            if (nodename_list_skipped <= kMaxWarnSamples) {
              const int32_t jid = ViewValueOr_(doc["job_id"], int32_t{-1});
              CRANE_LOGGER_WARN(
                  m_logger_,
                  "Schema migration v0 -> v1 skipped nodename_list backfill "
                  "for job_id={} (nodelist='{}', nodes_alloc={}): {}",
                  jid, nodelist_str, nodes_alloc, infer_err);
            }
            continue;
          }

          array nodename_arr;
          for (const auto& host : *inferred) {
            nodename_arr.append(host);
          }

          auto update_filter = make_document(
              kvp("_id", id_elem.get_value()),
              kvp("nodes_alloc", na_elem.get_value()),
              kvp("nodelist", nodelist_str), kvp("$or", empty_nodename_or()));
          auto update_doc = make_document(
              kvp("$set", make_document(kvp("nodename_list", nodename_arr))));
          bulk.append(mongocxx::model::update_one{update_filter.view(),
                                                  update_doc.view()});
          ++pending_ops;
        }

        if (pending_ops > 0) {
          auto res = bulk.execute();
          if (res) {
            nodename_list_backfilled +=
                static_cast<size_t>(res->modified_count());
          }
        }
        if (batch_count < static_cast<size_t>(kBatchSize)) break;
      }
    }

    CRANE_LOGGER_INFO(
        m_logger_,
        "Schema migration v0 -> v1 completed: device_map_migrated={}, "
        "device_map_skipped={}, nodename_list_backfilled={}, "
        "nodename_list_skipped={}.",
        device_map_migrated, device_map_skipped, nodename_list_backfilled,
        nodename_list_skipped);
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Schema migration v0 -> v1 failed: {}",
                       e.what());
    return false;
  }
}

bool MongodbClient::MigrateV1ToV2_() {
  using bsoncxx::builder::basic::make_array;
  using bsoncxx::builder::basic::make_document;

  CRANE_LOGGER_INFO(
      m_logger_,
      "Migrating schema v1 -> v2 on '{}': backfilling is_latest flags...",
      m_job_collection_name_);

  try {
    auto client = GetClient_();
    auto collection = (*client)[m_db_name_][m_job_collection_name_];

    // Step 1: Find integer job_ids that have multiple documents (requeues or
    // active step placeholders alongside prior attempts). Filter non-integer /
    // missing job_ids so malformed documents do not crash migration or merge
    // heterogeneous BSON types in $group.
    mongocxx::pipeline dup_pipeline;
    dup_pipeline.match(make_document(
        kvp("job_id", make_document(kvp("$type", make_array("int", "long"))))));
    dup_pipeline.group(make_document(
        kvp("_id", "$job_id"), kvp("count", make_document(kvp("$sum", 1)))));
    dup_pipeline.match(
        make_document(kvp("count", make_document(kvp("$gt", 1)))));

    mongocxx::options::aggregate agg_opts;
    agg_opts.allow_disk_use(true);
    std::vector<int32_t> duplicate_job_ids;
    for (const auto& doc : collection.aggregate(dup_pipeline, agg_opts)) {
      auto id_elem = doc["_id"];
      if (!id_elem || (id_elem.type() != bsoncxx::type::k_int32 &&
                       id_elem.type() != bsoncxx::type::k_int64)) {
        continue;
      }
      duplicate_job_ids.push_back(ViewGetArithmeticValue_<int32_t>(id_elem));
    }

    // Step 2: Validate and compute stale documents BEFORE mutating is_latest.
    // Duplicate (job_id, requeue_count) rows violate the composite key
    // invariant and abort migration cleanly before any documents are modified.
    std::vector<bsoncxx::types::bson_value::value> stale_object_ids;
    if (!duplicate_job_ids.empty()) {
      // Ensure {job_id: 1, requeue_count: 1} exists so chunked lookups stay
      // indexed even on v0 -> v1 -> v2 upgrades where InitTableIndexes has not
      // run yet (no-op on existing v1 databases).
      CreateCollectionIndex(collection, {"job_id", "requeue_count"}, false);

      constexpr size_t kJobIdChunkSize = 500;
      mongocxx::options::find find_opts;
      find_opts.projection(
          make_document(kvp("_id", 1), kvp("job_id", 1), kvp("job_db_id", 1),
                        kvp("requeue_count", 1), kvp("has_job_info", 1)));

      for (size_t offset = 0; offset < duplicate_job_ids.size();
           offset += kJobIdChunkSize) {
        const size_t end =
            std::min(offset + kJobIdChunkSize, duplicate_job_ids.size());
        array chunk_ids;
        for (size_t i = offset; i < end; ++i) {
          chunk_ids.append(duplicate_job_ids[i]);
        }

        struct CandidateDoc {
          bsoncxx::types::bson_value::value id;
          int64_t job_db_id;
          int32_t requeue_count;
          bool has_job_info;
        };
        std::unordered_map<int32_t, std::vector<CandidateDoc>> grouped;
        for (const auto& doc : collection.find(
                 make_document(
                     kvp("job_id", make_document(kvp("$in", chunk_ids)))),
                 find_opts)) {
          auto id_elem = doc["_id"];
          auto job_id_elem = doc["job_id"];
          if (!id_elem || !job_id_elem ||
              (job_id_elem.type() != bsoncxx::type::k_int32 &&
               job_id_elem.type() != bsoncxx::type::k_int64)) {
            continue;
          }
          const int32_t jid = ViewGetArithmeticValue_<int32_t>(job_id_elem);
          grouped[jid].push_back(CandidateDoc{
              bsoncxx::types::bson_value::value{id_elem.get_value()},
              ViewValueOr_(doc["job_db_id"], int64_t{-1}),
              ViewValueOr_(doc["requeue_count"], int32_t{-1}),
              ViewValueOr_(doc["has_job_info"], false)});
        }

        for (auto& [jid, candidates] : grouped) {
          if (candidates.size() <= 1) continue;
          std::unordered_set<int32_t> seen_requeue_counts;
          seen_requeue_counts.reserve(candidates.size());
          auto best_complete_it = candidates.end();
          auto best_placeholder_it = candidates.end();
          for (auto it = candidates.begin(); it != candidates.end(); ++it) {
            if (!seen_requeue_counts.insert(it->requeue_count).second) {
              CRANE_LOGGER_ERROR(
                  m_logger_,
                  "Schema migration v1 -> v2 aborted: duplicate "
                  "(job_id={}, requeue_count={}) documents detected in '{}'. "
                  "Deduplicate the collection before restarting CraneCtld.",
                  jid, it->requeue_count, m_job_collection_name_);
              return false;
            }
            if (it->has_job_info) {
              if (best_complete_it == candidates.end() ||
                  std::tie(best_complete_it->job_db_id,
                           best_complete_it->requeue_count) <
                      std::tie(it->job_db_id, it->requeue_count)) {
                best_complete_it = it;
              }
            } else {
              if (best_placeholder_it == candidates.end() ||
                  best_placeholder_it->requeue_count < it->requeue_count) {
                best_placeholder_it = it;
              }
            }
          }

          auto best_it = best_complete_it;
          if (best_placeholder_it != candidates.end() &&
              (best_complete_it == candidates.end() ||
               best_placeholder_it->requeue_count >
                   best_complete_it->requeue_count)) {
            best_it = best_placeholder_it;
          }

          for (auto it = candidates.begin(); it != candidates.end(); ++it) {
            if (it == best_it) continue;
            stale_object_ids.push_back(std::move(it->id));
          }
        }
      }
    }

    // Step 3: Optimistically mark remaining documents as is_latest = true in
    // _id-ordered batches so large collections avoid client socket timeouts
    // and oversized oplog bursts (covers single-document job_ids, including
    // standalone step placeholders).
    constexpr int64_t kMarkLatestBatchSize = 5000;
    std::optional<bsoncxx::types::bson_value::value> last_id;
    mongocxx::options::find mark_find_opts;
    mark_find_opts.projection(make_document(kvp("_id", 1)));
    mark_find_opts.sort(make_document(kvp("_id", 1)));
    mark_find_opts.limit(kMarkLatestBatchSize);
    while (true) {
      document batch_filter;
      batch_filter.append(kvp("is_latest", make_document(kvp("$ne", true))));
      if (last_id.has_value()) {
        batch_filter.append(
            kvp("_id", make_document(kvp("$gt", last_id->view()))));
      }
      array batch_ids;
      size_t batch_count = 0;
      for (const auto& doc :
           collection.find(batch_filter.view(), mark_find_opts)) {
        auto id_elem = doc["_id"];
        if (!id_elem) continue;
        batch_ids.append(id_elem.get_value());
        last_id.emplace(id_elem.get_value());
        ++batch_count;
      }
      if (batch_count == 0) break;
      collection.update_many(
          make_document(kvp("_id", make_document(kvp("$in", batch_ids)))),
          make_document(kvp("$set", make_document(kvp("is_latest", true)))));
      if (batch_count < static_cast<size_t>(kMarkLatestBatchSize)) break;
    }

    // Step 4: Demote all non-winning documents of duplicate job_ids to
    // is_latest = false in batches.
    constexpr size_t kUpdateBatchSize = 1000;
    size_t demoted_docs = 0;
    for (size_t offset = 0; offset < stale_object_ids.size();
         offset += kUpdateBatchSize) {
      const size_t end =
          std::min(offset + kUpdateBatchSize, stale_object_ids.size());
      array id_array;
      for (size_t i = offset; i < end; ++i) {
        id_array.append(stale_object_ids[i].view());
      }
      collection.update_many(
          make_document(kvp("_id", make_document(kvp("$in", id_array)))),
          make_document(kvp("$set", make_document(kvp("is_latest", false)))));
      demoted_docs += (end - offset);
    }

    CRANE_LOGGER_INFO(
        m_logger_,
        "Schema migration v1 -> v2 completed: duplicate_job_ids={}, "
        "demoted_docs={}.",
        duplicate_job_ids.size(), demoted_docs);
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Schema migration v1 -> v2 failed: {}",
                       e.what());
    return false;
  }
}

std::optional<GresMap> MongodbClient::ParseLegacyDeviceMapJson(
    std::string_view json_str, std::string* error) {
  auto set_error = [&](std::string msg) -> std::optional<GresMap> {
    if (error) *error = std::move(msg);
    return std::nullopt;
  };

  auto read_non_negative_int64 = [&](const bsoncxx::document::element& elem,
                                     std::string_view field_name,
                                     int64_t* out) -> bool {
    if (elem.type() == bsoncxx::type::k_int32) {
      int64_t val = elem.get_int32().value;
      if (val < 0) {
        if (error) {
          *error =
              fmt::format("{} must be non-negative, got {}", field_name, val);
        }
        return false;
      }
      *out = val;
      return true;
    }
    if (elem.type() == bsoncxx::type::k_int64) {
      int64_t val = elem.get_int64().value;
      if (val < 0) {
        if (error) {
          *error =
              fmt::format("{} must be non-negative, got {}", field_name, val);
        }
        return false;
      }
      *out = val;
      return true;
    }
    if (error) {
      *error = fmt::format("{} must be an integer", field_name);
    }
    return false;
  };

  std::string_view trimmed = absl::StripAsciiWhitespace(json_str);
  if (trimmed.empty()) {
    return GresMap{};
  }
  if (trimmed.front() != '{' || trimmed.back() != '}') {
    return set_error("device_map JSON must be an object");
  }

  bsoncxx::document::value bson_doc = bsoncxx::builder::basic::make_document();
  try {
    bson_doc = bsoncxx::from_json(std::string(trimmed));
  } catch (const std::exception& e) {
    return set_error(fmt::format("invalid JSON: {}", e.what()));
  }

  GresMap gres_map;
  for (const auto& device_elem : bson_doc.view()) {
    std::string device_name{device_elem.key()};
    if (device_name.empty()) {
      return set_error("device_map contains an empty device name");
    }
    if (gres_map.contains(device_name)) {
      return set_error(fmt::format("device_map contains duplicate device '{}'",
                                   device_name));
    }
    if (device_elem.type() != bsoncxx::type::k_document) {
      return set_error(
          fmt::format("device_map['{}'] must be an object", device_name));
    }

    auto device_doc = device_elem.get_document().view();
    bool has_legacy = false;
    bool has_modern = false;
    for (const auto& field : device_doc) {
      std::string_view key = field.key();
      if (key == "untyped_req_count" || key == "type_map") {
        has_legacy = true;
      } else if (key == "total" || key == "type_count_map") {
        has_modern = true;
      } else {
        return set_error(fmt::format(
            "device_map['{}'] has unexpected field '{}'", device_name, key));
      }
    }
    if (has_legacy && has_modern) {
      return set_error(fmt::format(
          "device_map['{}'] mixes legacy and modern fields", device_name));
    }
    if (!has_legacy && !has_modern) {
      return set_error(
          fmt::format("device_map['{}'] is an empty object", device_name));
    }

    constexpr int64_t kMaxInt64 = std::numeric_limits<int64_t>::max();
    if (has_legacy) {
      int64_t untyped = 0;
      if (auto elem = device_doc["untyped_req_count"]; elem) {
        if (!read_non_negative_int64(elem, "untyped_req_count", &untyped)) {
          return std::nullopt;
        }
      }

      std::unordered_map<std::string, uint64_t> type_count_map;
      int64_t typed_sum = 0;
      if (auto elem = device_doc["type_map"]; elem) {
        if (elem.type() != bsoncxx::type::k_document) {
          return set_error(fmt::format(
              "device_map['{}'].type_map must be an object", device_name));
        }
        for (const auto& type_elem : elem.get_document().view()) {
          std::string type_name{type_elem.key()};
          if (type_name.empty()) {
            return set_error(fmt::format(
                "device_map['{}'].type_map contains an empty type name",
                device_name));
          }
          int64_t count = 0;
          if (!read_non_negative_int64(type_elem, "type_map value", &count)) {
            return std::nullopt;
          }
          if (typed_sum > kMaxInt64 - count) {
            return set_error(fmt::format(
                "device_map['{}'] type_map sum overflow", device_name));
          }
          if (!type_count_map
                   .emplace(std::move(type_name), static_cast<uint64_t>(count))
                   .second) {
            return set_error(
                fmt::format("device_map['{}'].type_map contains duplicate type",
                            device_name));
          }
          typed_sum += count;
        }
      }

      if (untyped > kMaxInt64 - typed_sum) {
        return set_error(
            fmt::format("device_map['{}'] total count overflow", device_name));
      }
      const uint64_t total = static_cast<uint64_t>(untyped + typed_sum);
      gres_map[std::move(device_name)] =
          GresCount{total, std::move(type_count_map)};
    } else {
      auto total_elem = device_doc["total"];
      if (!total_elem) {
        return set_error(fmt::format(
            "device_map['{}'] missing required field 'total'", device_name));
      }
      int64_t total = 0;
      if (!read_non_negative_int64(total_elem, "total", &total)) {
        return std::nullopt;
      }

      std::unordered_map<std::string, uint64_t> type_count_map;
      int64_t typed_sum = 0;
      if (auto elem = device_doc["type_count_map"]; elem) {
        if (elem.type() != bsoncxx::type::k_document) {
          return set_error(
              fmt::format("device_map['{}'].type_count_map must be an object",
                          device_name));
        }
        for (const auto& type_elem : elem.get_document().view()) {
          std::string type_name{type_elem.key()};
          if (type_name.empty()) {
            return set_error(fmt::format(
                "device_map['{}'].type_count_map contains an empty type name",
                device_name));
          }
          int64_t count = 0;
          if (!read_non_negative_int64(type_elem, "type_count_map value",
                                       &count)) {
            return std::nullopt;
          }
          if (typed_sum > kMaxInt64 - count) {
            return set_error(fmt::format(
                "device_map['{}'] type_count_map sum overflow", device_name));
          }
          if (!type_count_map
                   .emplace(std::move(type_name), static_cast<uint64_t>(count))
                   .second) {
            return set_error(fmt::format(
                "device_map['{}'].type_count_map contains duplicate type",
                device_name));
          }
          typed_sum += count;
        }
      }

      if (typed_sum > total) {
        return set_error(fmt::format(
            "device_map['{}'] sum(type_count_map)={} exceeds total={}",
            device_name, typed_sum, total));
      }
      gres_map[std::move(device_name)] =
          GresCount{static_cast<uint64_t>(total), std::move(type_count_map)};
    }
  }

  return gres_map;
}

std::optional<std::vector<std::string>>
MongodbClient::InferNodenameListFromNodelist(std::string_view nodelist,
                                             int32_t nodes_alloc,
                                             std::string* error) {
  auto set_error =
      [&](std::string msg) -> std::optional<std::vector<std::string>> {
    if (error) *error = std::move(msg);
    return std::nullopt;
  };

  if (nodes_alloc <= 0) {
    return set_error(
        fmt::format("nodes_alloc must be positive, got {}", nodes_alloc));
  }
  std::string_view trimmed = absl::StripAsciiWhitespace(nodelist);
  if (trimmed.empty()) {
    return set_error("nodelist is empty");
  }

  std::list<std::string> parsed_hosts;
  if (!util::ParseHostList(std::string(trimmed), &parsed_hosts)) {
    return set_error(fmt::format("failed to parse nodelist '{}'", trimmed));
  }
  if (parsed_hosts.size() != static_cast<size_t>(nodes_alloc)) {
    return set_error(
        fmt::format("expanded host count {} does not match nodes_alloc {}",
                    parsed_hosts.size(), nodes_alloc));
  }

  std::vector<std::string> result;
  result.reserve(parsed_hosts.size());
  std::unordered_set<std::string> seen;
  seen.reserve(parsed_hosts.size());
  for (auto& host : parsed_hosts) {
    if (host.empty()) {
      return set_error("expanded nodelist contains empty hostname");
    }
    if (!seen.insert(host).second) {
      return set_error(
          fmt::format("expanded nodelist contains duplicate host '{}'", host));
    }
    result.push_back(std::move(host));
  }

  return result;
}

// Detect and recover from interrupted copy-migrate-swap migration on startup.
//
// SwapMigratedJobTable_ performs two non-atomic renameCollection calls:
//   Step 1: source_collection -> source_collection_backup_v{N}
//   Step 2: job_table_migrating -> job_table
//
// Two failure scenarios can leave the database in an inconsistent state when
// recorded schema_version <= latest_backup_version:
//
//   Scenario A (swap interrupted): Step 1 succeeded but step 2 failed
//   and rollback also failed (or the process crashed between the two
//   renames). Result: the source collection is gone, only backup_v{N} remains.
//   Recovery: rename backup back to the source collection, then let the caller
//   re-run migration from scratch.
//
//   Scenario B (version not persisted): Both renames succeeded but
//   SetDbSchemaVersion_ failed. Result: job_table has migrated data,
//   backup_v{N} still exists, version is stale.
//   Recovery: advance version to min(latest_backup_version + 1,
//   kCurrentDbSchemaVersion) so any subsequent migrations still run.
//
// Historical backups from already-persisted migrations
// (current_version > latest_backup_version) are ignored.
bool MongodbClient::RecoverInterruptedMigration_() {
  using bsoncxx::builder::basic::kvp;
  using bsoncxx::builder::basic::make_document;

  try {
    auto version_opt = GetDbSchemaVersion_();
    if (!version_opt) {
      CRANE_LOGGER_ERROR(
          m_logger_,
          "Cannot read database schema version during migration recovery.");
      return false;
    }
    const int current_version = *version_opt;

    auto client = GetClient_();
    auto db = (*client)[m_db_name_];

    // Check if job_table (the current target name) exists
    auto job_cursor =
        db.list_collections(make_document(kvp("name", m_job_collection_name_)));
    bool job_table_exists = job_cursor.begin() != job_cursor.end();

    // Find all backup collections from either old or new naming scheme.
    auto backup_cursor = db.list_collections(make_document(
        kvp("name", make_document(kvp(
                        "$regex", "^(task_table|job_table)_backup_v\\d+$")))));
    std::string latest_backup_name;
    int latest_backup_version = -1;
    for (const auto& coll_doc : backup_cursor) {
      std::string name{coll_doc["name"].get_string().value};
      auto pos = name.find("_backup_v");
      if (pos == std::string::npos) continue;
      int backup_ver = -1;
      try {
        backup_ver = std::stoi(name.substr(pos + 9));
      } catch (const std::exception&) {
        continue;
      }
      if (backup_ver >= latest_backup_version) {
        latest_backup_version = backup_ver;
        latest_backup_name = std::move(name);
      }
    }

    // No backup collection found — clean state. Nothing to recover.
    if (latest_backup_name.empty()) return true;

    // Historical backups from already-persisted migrations (e.g.
    // task_table_backup_v0 on a v1/v2 database) must neither advance the
    // schema version nor trigger a restore over a newer schema.
    if (current_version > latest_backup_version) {
      return true;
    }

    if (job_table_exists) {
      // Scenario B: swap completed for latest_backup_version -> next version,
      // but version was not persisted. Advance only to latest_backup_version +
      // 1 so any later migrations still run.
      const int recovered_version =
          std::min(latest_backup_version + 1, kCurrentDbSchemaVersion);
      CRANE_LOGGER_WARN(
          m_logger_,
          "Detected completed migration with unpersisted version. "
          "Backup '{}' exists alongside '{}' (recorded version={}). "
          "Setting schema version to {}.",
          latest_backup_name, m_job_collection_name_, current_version,
          recovered_version);
      CleanupMigrationTemp_();
      return SetDbSchemaVersion_(recovered_version);
    }

    // Scenario A: swap was interrupted. Derive restore target from
    // backup name prefix (e.g. "task_table_backup_v0" -> "task_table").
    auto pos = latest_backup_name.find("_backup_v");
    std::string restore_target = (pos != std::string::npos)
                                     ? latest_backup_name.substr(0, pos)
                                     : std::string(m_job_collection_name_);

    CRANE_LOGGER_WARN(m_logger_,
                      "Detected interrupted migration: restoring "
                      "'{}' from '{}'.",
                      restore_target, latest_backup_name);
    auto admin_db = (*client)["admin"];
    std::string backup_ns =
        fmt::format("{}.{}", m_db_name_, latest_backup_name);
    std::string target_ns = fmt::format("{}.{}", m_db_name_, restore_target);
    admin_db.run_command(make_document(kvp("renameCollection", backup_ns),
                                       kvp("to", target_ns)));
    CRANE_LOGGER_INFO(m_logger_, "Restored '{}' from '{}'.", restore_target,
                      latest_backup_name);
    CleanupMigrationTemp_();
    return true;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_,
                       "Failed to recover from interrupted migration: {}",
                       e.what());
    return false;
  }
}

bool MongodbClient::CheckAndMigrateDbSchema_() {
  try {
    // Recover from any interrupted migration before reading the version,
    // because the version may be stale if a previous swap completed but
    // the version was not persisted.
    if (!RecoverInterruptedMigration_()) {
      CRANE_LOGGER_ERROR(m_logger_,
                         "Failed to recover from interrupted migration.");
      return false;
    }

    auto version_opt = GetDbSchemaVersion_();
    if (!version_opt) {
      CRANE_LOGGER_ERROR(
          m_logger_,
          "Cannot read database schema version. Aborting initialization.");
      return false;
    }
    int current = *version_opt;

    if (current == kCurrentDbSchemaVersion) {
      CRANE_LOGGER_DEBUG(m_logger_, "Database schema version {} is up to date.",
                         current);
      return true;
    }

    if (current > kCurrentDbSchemaVersion) {
      CRANE_LOGGER_ERROR(
          m_logger_,
          "Database schema version {} is newer than the supported "
          "version {}. Please upgrade CraneCtld.",
          current, kCurrentDbSchemaVersion);
      return false;
    }

    if (current < 0) {
      CRANE_LOGGER_ERROR(
          m_logger_,
          "Database schema version {} is too old. Earliest supported version "
          "is 0. Please migrate manually.",
          current);
      return false;
    }

    CRANE_LOGGER_INFO(m_logger_,
                      "Database schema version {} detected, "
                      "migrating to version {}...",
                      current, kCurrentDbSchemaVersion);

    // Step 1: v0 -> v1 uses copy-migrate-swap from legacy "task_table" to
    // "job_table".
    if (current == 0) {
      auto client = GetClient_();
      const bool has_v0_data = static_cast<bool>(
          (*client)[m_db_name_][kV0CollectionName].find_one({}));
      if (!has_v0_data) {
        const bool has_job_table_data = static_cast<bool>(
            (*client)[m_db_name_][m_job_collection_name_].find_one({}));
        if (!has_job_table_data) {
          CRANE_LOGGER_INFO(m_logger_,
                            "'{}' and '{}' are empty, skipping migration and "
                            "setting schema version to {}.",
                            kV0CollectionName, m_job_collection_name_,
                            kCurrentDbSchemaVersion);
          return SetDbSchemaVersion_(kCurrentDbSchemaVersion);
        }
        CRANE_LOGGER_INFO(m_logger_,
                          "'{}' is empty while '{}' already contains data; "
                          "continuing from schema v1.",
                          kV0CollectionName, m_job_collection_name_);
        current = 1;
      } else {
        if (!CopyJobTableForMigration_(kV0CollectionName)) {
          CRANE_LOGGER_ERROR(m_logger_,
                             "Failed to copy '{}' for migration. Aborting.",
                             kV0CollectionName);
          return false;
        }
        if (!MigrateV0ToV1_()) {
          CRANE_LOGGER_ERROR(m_logger_,
                             "Migration v0 -> v1 failed. "
                             "Original data is unchanged.");
          CleanupMigrationTemp_();
          return false;
        }
        if (!SwapMigratedJobTable_(kV0CollectionName, 0, 1)) {
          CRANE_LOGGER_ERROR(m_logger_,
                             "Failed to swap migrated data for v0 -> v1. "
                             "Original data is unchanged.");
          CleanupMigrationTemp_();
          return false;
        }
        CRANE_LOGGER_INFO(m_logger_, "Migrated db schema v0 -> v1.");
        current = 1;
      }
    }

    // Step 2: v1 -> v2 runs an additive, idempotent in-place backfill of
    // is_latest directly on job_table (avoids full collection duplication and
    // preserves existing indexes during migration).
    if (current == 1) {
      auto client = GetClient_();
      if ((*client)[m_db_name_][m_job_collection_name_].find_one({})) {
        if (!MigrateV1ToV2_()) {
          CRANE_LOGGER_ERROR(m_logger_, "Migration v1 -> v2 failed.");
          return false;
        }
      } else {
        CRANE_LOGGER_INFO(m_logger_,
                          "'{}' is empty, skipping v1 -> v2 backfill.",
                          m_job_collection_name_);
      }
      if (!SetDbSchemaVersion_(2)) {
        CRANE_LOGGER_ERROR(m_logger_, "Failed to persist schema version 2.");
        return false;
      }
      CRANE_LOGGER_INFO(m_logger_, "Migrated db schema v1 -> v2.");
      current = 2;
    }

    return current == kCurrentDbSchemaVersion;
  } catch (const std::exception& e) {
    CRANE_LOGGER_ERROR(m_logger_, "Database schema migration check failed: {}",
                       e.what());
    return false;
  }
}

}  // namespace Ctld
