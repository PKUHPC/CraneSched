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

#include "CtldPreCompiledHeader.h"
// Precompiled header come first!

#include <limits>
#include <memory>

#include "Node/NodeDefs.h"
#include "crane/AffinityManager.h"
#include "crane/Lock.h"
#include "crane/TracerManager.h"
#include "crane/Tracing.h"
#include "protos/PublicDefs.pb.h"

namespace Ctld {

using moodycamel::ConcurrentQueue;
using RegToken = google::protobuf::Timestamp;

using job_db_id_t = int64_t;
using step_db_id_t = int64_t;

// *****************************************************
// JobScheduler Constants

constexpr step_id_t kPrimaryStepId = 1;

constexpr uint32_t kJobScheduleIntervalMs = 1000;
constexpr uint32_t kNodePerRpcWorker = 100;
constexpr std::size_t kMinRpcWorkerNum = 4;

// Clean JobHoldTimerQueue when timeout or exceeding batch num
constexpr uint32_t kJobHoldTimerTimeoutMs = 500;
constexpr uint32_t kJobHoldTimerBatchNum = 1000;

// Clean CancelJobQueue when timeout or exceeding batch num
constexpr uint32_t kCancelJobTimeoutMs = 500;
constexpr uint32_t kCancelJobBatchNum = 1000;

// Clean SubmitJobQueue when timeout or exceeding batch num
constexpr uint32_t kSubmitJobTimeoutMs = 500;
constexpr uint32_t kSubmitJobBatchNum = 1000;

// Clean JobStatusChangeQueue when timeout or exceeding batch num
constexpr uint32_t kJobStatusChangeTimeoutMS = 100;
constexpr uint32_t kJobStatusChangeBatchNum = 1000;
constexpr uint32_t kJobStatusChangeMaxDrainPerTick = 200;
constexpr uint32_t kJobStatusChangeDbCommitChunkSize = 200;
constexpr uint32_t kCompletingStepRetryIntervalSec = 60;
constexpr uint32_t kJobAggregationWorkerBatchSize = 500;
constexpr uint32_t kJobAggregationPollIntervalMs = 200;
constexpr uint32_t kJobAggregationRetryBackoffMs = 500;
constexpr uint32_t kJobAggregationMaxRetryBackoffMs = 10000;

//*********************************************************

// CranedKeeper Constants
constexpr uint32_t kConcurrentStreamQuota = 3000;
constexpr uint32_t kCompletionQueueCapacity = 5000;
constexpr uint16_t kCompletionQueueConnectingTimeoutSeconds = 3;
constexpr uint16_t kCompletionQueueEstablishedTimeoutSeconds = 45;

constexpr uint16_t kProxiedCriReqTimeoutSeconds = 180;

// Maximum number of pending jobs accepted in one dequeue.
constexpr uint32_t kPendingQueueMaxSize = 900000;
// TODO: temporary cap; revisit once array submission limits are settled.
constexpr uint32_t kMaxArrayTaskCount = 10000;
constexpr uint32_t kMaxScheduledBatchSize = 200000;
constexpr uint32_t kDefaultScheduledBatchSize = 100000;

constexpr int64_t kCtldRpcTimeoutSeconds = 5;
constexpr bool kDefaultRejectJobsBeyondCapacity = false;
constexpr bool kDefaultJobFileOpenModeAppend = false;
constexpr bool kDefaultTrackWCKey = false;
constexpr bool kDefaultJobRequeue = true;
constexpr int32_t kDefaultMaxRequeueCount = 5;

struct JobInfoDisplayOrder {
  bool operator()(const crane::grpc::JobInfo& lhs,
                  const crane::grpc::JobInfo& rhs) const {
    if (lhs.status() != rhs.status()) return lhs.status() < rhs.status();
    if (lhs.priority() != rhs.priority())
      return lhs.priority() > rhs.priority();
    return lhs.job_id() > rhs.job_id();
  }
};

struct Config {
  struct CraneCtldConf {
    uint32_t CranedTimeout;
    uint64_t MaxLogFileSize;
    uint64_t MaxLogFileNum;
    uint32_t AsyncLogQueueSize{kDefaultAsyncLogQueueSize};
    uint32_t AsyncLogThreadCount{kDefaultAsyncLogThreadCount};
    bool AsyncLogBlockWhenFull{kDefaultAsyncLogBlockWhenFull};
    bool LogToConsole{kDefaultLogToConsole};
    uint32_t ThreadPoolSize{0};
    uint32_t SchedulerRpcThreadPoolSize{0};
    uint32_t SchedulerAllocJobsRpcTimeoutSeconds{kCtldRpcTimeoutSeconds};
    uint32_t StatusChangeFlushTimeoutMs{kJobStatusChangeTimeoutMS};
    uint32_t StatusChangeBatchNum{kJobStatusChangeBatchNum};
    uint32_t StatusChangeMaxDrainPerTick{kJobStatusChangeMaxDrainPerTick};
    uint32_t StatusChangeDbCommitChunkSize{kJobStatusChangeDbCommitChunkSize};
    uint32_t CompletingStepRetryIntervalSec{kCompletingStepRetryIntervalSec};
    bool JobRequeue{kDefaultJobRequeue};
    int32_t MaxRequeueCount{kDefaultMaxRequeueCount};
  };
  CraneCtldConf CtldConf;

  struct Node {
    static constexpr std::size_t kUnranked =
        std::numeric_limits<std::size_t>::max();

    std::string node_hostname;
    std::string node_addr;
    // Derived from NodeOrder before startup; read-only during operation.
    std::size_t node_order_rank{kUnranked};
    uint32_t cpu;
    uint64_t memory_bytes;
    DedicatedResourceInNode dedicated_resource;
    struct GresResource {
      std::string name;
      std::string type;
      std::vector<std::string> devices;
    };
    std::vector<GresResource> gres_order;

    NodeTopoInfo node_topo_info;

    FlagSet<NodeFlags> flags;
    std::vector<std::string> features;
  };

  struct Partition {
    std::string nodelist_str;
    uint32_t priority{0};
    // default_mem_per_cpu and default_mem_per_node are mutually exclusive
    uint64_t default_mem_per_cpu{0};
    uint64_t default_mem_per_node{0};
    // optional, 0 indicates no limit; both can be set
    uint64_t max_mem_per_cpu{0};
    uint64_t max_mem_per_node{0};
    std::unordered_set<std::string> nodes;
    std::unordered_set<std::string> allowed_accounts;
    std::unordered_set<std::string> denied_accounts;
  };

  struct CraneCtldListenConf {
    std::string CraneCtldListenAddr;
    std::string CraneCtldListenPort;
    std::string CraneCtldForInternalListenPort;

    struct TlsCertsConfig {
      bool Enabled{false};
      TlsCertificates InternalCerts;
      TlsCertificates ExternalCerts;
      std::unordered_set<std::string> AllowedNodes;
      std::string CaFilePath;
      std::string CaContent;
      std::string DomainSuffix;
    };
    TlsCertsConfig TlsConfig;
  };
  CraneCtldListenConf ListenConf;

  struct CranedListenConf {
    std::string CranedListenPort;
  };
  CranedListenConf CranedListenConf;

  struct VaultConfig {
    bool Enabled{false};
    std::string Addr;
    std::string Port;
    std::string Username;
    std::string Password;
    bool Tls;
    uint64_t ExpirationMinutes;
  };
  VaultConfig VaultConf;

  struct Priority {
    enum TypeEnum { Basic, MultiFactor };
    TypeEnum Type;

    // Config of multifactorial job priority sorting.
    bool FavorSmall{true};
    uint64_t MaxAge;
    uint32_t WeightAge;
    uint32_t WeightFairShare;
    uint32_t WeightJobSize;
    uint32_t WeightPartition;
    uint32_t WeightQoS;
  };

  struct PluginConfig {
    bool Enabled{false};
    std::string PlugindSockPath;
    size_t TraceHookMaxRequestBytes{kDefaultTraceHookMaxRequestBytes};
  };
  PluginConfig Plugin;

  struct TracingConfig {
    bool Enabled{false};
    crane::TraceLevel Level{crane::TraceLevel::Debug};
  };
  TracingConfig Tracing;

  struct ContainerConfig {
    bool Enabled{false};
  };
  ContainerConfig Container;

  struct PreemptConfig {
    crane::grpc::PreemptType PreemptType{
        crane::grpc::PreemptType::PREEMPT_NONE};
    crane::grpc::PreemptMode PreemptMode{
        crane::grpc::PreemptMode::PREEMPT_MODE_OFF};
  };
  PreemptConfig Preempt;

  struct JobLifecycleHookConfig {
    std::vector<std::string> CranectldPrologs;  // ctld prologs
    std::vector<std::string> CranectldEpilogs;  // ctld epilogs
    uint32_t PrologTimeout{0};
    uint32_t EpilogTimeout{0};
    uint32_t PrologEpilogTimeout{0};
    uint64_t MaxOutputSize{0};
  };

  JobLifecycleHookConfig JobLifecycleHook;

  bool CompressedRpc{};
  bool EnableSlurmCompatibleEnv{false};

  std::string CraneClusterName;
  uint32_t ConfigCrcVal;
  std::string CraneCtldDebugLevel;
  std::filesystem::path CraneCtldLogFile;

  std::filesystem::path CraneCtldDbPath;

  struct RocksDbConfig {
    bool SyncWrites{true};
    uint32_t ManualWalSyncIntervalMs{1000};
    uint32_t WriteBufferSizeMB{64};
    uint32_t MaxWriteBufferNumber{4};
    uint32_t TargetFileSizeBaseMB{64};
    uint32_t MaxBackgroundJobs{4};
    std::string Compression{"lz4"};
  };
  RocksDbConfig RocksDb;

  std::filesystem::path CraneBaseDir;
  std::filesystem::path CraneCtldMutexFilePath;

  bool CraneCtldForeground{};

  std::string Hostname;
  std::unordered_map<std::string, std::shared_ptr<Node>> Nodes;
  std::vector<std::string> NodeOrder;

  // Rebuild before scheduler startup/recovery, including after node overrides.
  void BuildNodeOrderRanks() {
    for (const auto& [_, node] : Nodes) node->node_order_rank = Node::kUnranked;
    for (std::size_t rank = 0; rank < NodeOrder.size(); ++rank)
      Nodes.at(NodeOrder[rank])->node_order_rank = rank;
  }

  std::vector<std::string> GresOrder;
  // Maps NodeName and NodeHostname to the canonical CranedId used by the
  // scheduler. NodeHostnames of FUTURE nodes are added when mapped, so
  // accesses after startup must hold g_craned_id_by_alias_mtx.
  std::unordered_map<std::string, CranedId> CranedIdByAlias;
  std::unordered_map<std::string, Partition> Partitions;
  std::vector<std::string> PartitionOrder;
  std::string DefaultPartition;

  Priority PriorityConfig;

  std::string JobSubmitLuaScript;

  // Database config
  std::string DbUser;
  std::string DbPassword;
  std::string DbHost;
  std::string DbPort;
  std::string DbRSName;
  std::string DbName;
  uint32_t JobAggregationTimeoutMs{
      600000};  // Job aggregation timeout (ms, default 10 minutes)
  uint32_t JobAggregationBatchSize{100};  // Job aggregation batch size
  uint32_t JobAggregationWorkerBatchSize{kJobAggregationWorkerBatchSize};
  uint32_t JobAggregationPollIntervalMs{kJobAggregationPollIntervalMs};
  uint32_t JobAggregationRetryBackoffMs{kJobAggregationRetryBackoffMs};
  uint32_t JobAggregationMaxRetryBackoffMs{kJobAggregationMaxRetryBackoffMs};

  uint32_t PendingQueueMaxSize;
  uint32_t ScheduledBatchSize;

  std::unordered_map<LicenseId, uint32_t> lic_id_to_count_map;

  bool RejectJobsBeyondCapacity{false};
  bool JobFileOpenModeAppend{false};
  bool IgnoreConfigInconsistency{false};
  bool WckeyValid{false};

  struct KeepalivedConfig {
    std::filesystem::path CraneSharedBaseDir;
    std::filesystem::path CraneCtldAliveFile;
  };
  KeepalivedConfig KeepalivedConfig;

  bool AllLicenseResourcesAbsolute{false};
};

struct RunTimeStatus {
  std::atomic_bool srv_ready{false};
  std::shared_ptr<spdlog::async_logger> conn_logger;
  std::shared_ptr<spdlog::async_logger> db_logger;
};

using array_task_id_t = uint32_t;  // Task index within a job array

// Sentinel value meaning "no array_task_id" (i.e. a plain non-array selector
// or the array parent itself). Matches Slurm's NO_VAL convention so it can be
// reused across ctld and craned layers without translation.
inline constexpr array_task_id_t kNoArrayTaskId =
    std::numeric_limits<array_task_id_t>::max() - 1;

}  // namespace Ctld

inline Ctld::Config g_config{};

// Kept out of Config so that Config stays movable.
inline util::rw_mutex g_craned_id_by_alias_mtx;

inline Ctld::RunTimeStatus g_runtime_status{};

namespace Ctld {

inline CranedId ResolveCranedIdAlias(const std::string& node) {
  util::read_lock_guard lock(g_craned_id_by_alias_mtx);
  auto it = g_config.CranedIdByAlias.find(node);
  return it == g_config.CranedIdByAlias.end() ? node : it->second;
}

inline void CanonicalizeCranedIdSet(
    std::unordered_set<std::string>* craned_ids) {
  std::unordered_set<std::string> canonical_ids;
  canonical_ids.reserve(craned_ids->size());
  for (const auto& craned_id : *craned_ids)
    canonical_ids.emplace(ResolveCranedIdAlias(craned_id));
  *craned_ids = std::move(canonical_ids);
}

inline void CanonicalizeCranedIdList(std::list<CranedId>* craned_ids) {
  std::unordered_set<CranedId> seen_ids;
  seen_ids.reserve(craned_ids->size());
  for (auto it = craned_ids->begin(); it != craned_ids->end();) {
    *it = ResolveCranedIdAlias(*it);
    if (!seen_ids.emplace(*it).second) {
      it = craned_ids->erase(it);
    } else {
      ++it;
    }
  }
}

// Every multi-node operation must acquire CranedMeta mutexes in this order.
// The source lists may come from unordered partition metadata or from a
// caller-supplied hostlist, so their iteration order is not a lock-order
// contract. NodeOrder is populated from the Nodes configuration declaration;
// IDs outside that declaration sort after configured IDs lexicographically.
inline void OrderCranedIdListByNodeOrder(std::list<CranedId>* craned_ids) {
  if (craned_ids->size() < 2) return;

  const auto& nodes = g_config.Nodes;
  const auto rank = [&nodes](const CranedId& craned_id) {
    auto it = nodes.find(craned_id);
    return it == nodes.end() ? Config::Node::kUnranked
                             : it->second->node_order_rank;
  };

  craned_ids->sort([&rank](const CranedId& left, const CranedId& right) {
    const auto left_rank = rank(left);
    const auto right_rank = rank(right);
    if (left_rank != right_rank) return left_rank < right_rank;
    return left < right;
  });
}

struct InteractiveMeta {
  InteractiveMeta() = default;

  InteractiveMeta& operator=(InteractiveMeta&& other) noexcept {
    if (this == &other) return *this;
    interactive_type = other.interactive_type;
    cb_step_res_allocated = std::move(other.cb_step_res_allocated);
    cb_step_completed = std::move(other.cb_step_completed);
    cb_step_cancel = std::move(other.cb_step_cancel);
    has_been_cancelled_on_front_end =
        other.has_been_cancelled_on_front_end.load();
    has_been_terminated_on_craned = other.has_been_terminated_on_craned.load();
    cfored_name = std::move(other.cfored_name);

    other.cb_step_res_allocated = nullptr;
    other.cb_step_completed = nullptr;
    other.cb_step_cancel = nullptr;
    return *this;
  }

  InteractiveMeta(InteractiveMeta&& other) noexcept {
    *this = std::move(other);
  }

  InteractiveMeta& operator=(const InteractiveMeta& other) {
    interactive_type = other.interactive_type;
    cb_step_res_allocated = other.cb_step_res_allocated;
    cb_step_completed = other.cb_step_completed;
    cb_step_cancel = other.cb_step_cancel;
    has_been_cancelled_on_front_end =
        other.has_been_cancelled_on_front_end.load();
    has_been_terminated_on_craned = other.has_been_terminated_on_craned.load();
    cfored_name = other.cfored_name;
    return *this;
  }

  InteractiveMeta(const InteractiveMeta& other) {
    interactive_type = other.interactive_type;
    cb_step_res_allocated = other.cb_step_res_allocated;
    cb_step_completed = other.cb_step_completed;
    cb_step_cancel = other.cb_step_cancel;
    has_been_cancelled_on_front_end =
        other.has_been_cancelled_on_front_end.load();
    has_been_terminated_on_craned = other.has_been_terminated_on_craned.load();
    cfored_name = other.cfored_name;
  }
  crane::grpc::InteractiveJobType interactive_type;

  struct StepResAllocArgs {
    job_id_t job_id;
    step_id_t step_id;
    struct ResAllocInfo {
      std::string allocated_craned_regex;
      std::vector<CranedId> allocated_craned_ids;
      std::unordered_map<CranedId, std::set<task_id_t>> craned_task_map;
      uint32_t ntasks_total;
    };
    std::expected<ResAllocInfo, std::string> res_allocate_expt;
  };
  std::function<void(StepResAllocArgs const&)> cb_step_res_allocated;

  struct StepCompeteArgs {
    job_id_t job_id;
    step_id_t step_id;
    bool send_completion_ack;
    std::string cfored_name;
    std::optional<crane::grpc::JobStatus> final_status{std::nullopt};
    uint32_t final_exit_code{0};
  };
  std::function<void(StepCompeteArgs)> cb_step_completed;

  struct StepCancelArgs {
    job_id_t job_id;
    step_id_t step_id;
    std::optional<crane::grpc::JobStatus> final_status{std::nullopt};
    uint32_t final_exit_code{0};
  };
  // This will ask front end like crun/calloc to exit
  std::function<void(StepCancelArgs)> cb_step_cancel;

  // ccancel for an interactive CALLOC job should call the front end to kill
  // the user's shell, let Cfored to inform CraneCtld of job completion rather
  // than directly sending TerminateStep to its craned node.
  //
  // However, when TIMEOUT event on its craned node happens, Cranectld should
  // also send JobCancelRequest to the front end. So we need a flag
  // ` has_been_cancelled_on_front_end` to record whether the front end for the
  // job has been sent a JobCancelRequest and a flag
  // `has_been_terminated_on_craned` to record whether the job resource
  // (cgroup) has been destroyed on its craned node.
  //
  // If `has_been_cancelled` is true, no more JobCancelRequest should be sent
  // to the front end. It is set when the user runs ccancel command or the
  // timeout event has been triggered on the craned node.
  //
  // If `has_been_terminated_on_craned` is true, no more StepTerminate RPC
  // should be sent to its craned node. It is set when the timeout event is
  // triggered on the craned node or a StepTerminate RPC has been sent
  // (triggered by either normal shell exit or ccancel).
  std::atomic<bool> has_been_cancelled_on_front_end{false};
  std::atomic<bool> has_been_terminated_on_craned{false};
  std::string cfored_name;
};

struct PodMetaInJob {
  struct NamespaceOption {
    crane::grpc::PodJobAdditionalMeta::NamespaceMode network{
        crane::grpc::PodJobAdditionalMeta::POD};
    crane::grpc::PodJobAdditionalMeta::NamespaceMode pid{
        crane::grpc::PodJobAdditionalMeta::POD};
    crane::grpc::PodJobAdditionalMeta::NamespaceMode ipc{
        crane::grpc::PodJobAdditionalMeta::POD};
    std::string target_id;
  };

  struct PortMapping {
    crane::grpc::PodJobAdditionalMeta::PortMapping::Protocol protocol{
        crane::grpc::PodJobAdditionalMeta::PortMapping::TCP};
    int32_t container_port{0};
    int32_t host_port{0};
    std::string host_ip;
  };

  std::string name;  // for hostname generation
  std::unordered_map<std::string, std::string> labels;
  std::unordered_map<std::string, std::string> annotations;
  NamespaceOption namespace_option{};

  bool userns{true};
  uid_t run_as_user{0};
  gid_t run_as_group{0};

  std::vector<PortMapping> port_mappings;
  std::vector<std::string> dns_servers;

  PodMetaInJob() = default;
  explicit PodMetaInJob(const crane::grpc::PodJobAdditionalMeta& rhs);
  explicit operator crane::grpc::PodJobAdditionalMeta() const;
};

struct ContainerMetaInJob {
  struct ImageInfo {
    std::string image;
    std::string username;
    std::string password;
    std::string server_address;
    std::string pull_policy;
    std::optional<int64_t> pull_timeout_sec;
  };

  std::string name;
  std::unordered_map<std::string, std::string> labels;
  std::unordered_map<std::string, std::string> annotations;

  ImageInfo image_info{};
  std::string command;
  std::vector<std::string> args;
  std::string workdir;
  std::unordered_map<std::string, std::string> env;

  bool detached{true};
  bool tty{false};
  bool stdin{false};
  bool stdin_once{false};

  std::unordered_map<std::string, std::string> mounts;
  // CDI device is only meaningful in craned/supervisor.
  // No need to define it here.

 public:
  ContainerMetaInJob() = default;

  explicit ContainerMetaInJob(
      const crane::grpc::ContainerJobAdditionalMeta& rhs);
  explicit operator crane::grpc::ContainerJobAdditionalMeta() const;
};

// Shared by live completion and recovery of dependencies on archived jobs.
absl::Time TerminalDependencyEventTime(crane::grpc::DependencyType type,
                                       crane::grpc::JobStatus status,
                                       uint32_t exit_code, absl::Time end_time);

struct DependenciesInJob {
  std::unordered_map<job_id_t, std::pair<crane::grpc::DependencyType, uint64_t>>
      deps;
  bool is_or{false};
  absl::Time ready_time{absl::InfinitePast()};

  bool is_met(absl::Time now) const {
    return (is_or || deps.empty()) && ready_time <= now;
  }

  bool is_failed() const {
    return ready_time >= absl::InfiniteFuture() && (!is_or || deps.empty());
  }

  void update(job_id_t job_id, absl::Time event_time);
};

struct JobInCtld;
struct StepInCtld;

using StepInteractiveMeta = InteractiveMeta;

struct StepStatusChangeContext {
  // The scheduler publishes external effects after the RocksDB checkpoint.
  std::vector<std::function<void()>>* deferred_effects{nullptr};
  void AfterCommit(std::function<void()> fn) {
    if (deferred_effects)
      deferred_effects->push_back(std::move(fn));
    else
      fn();
  }
  template <typename F, typename Arg>
  void Notify(F fn, Arg arg) {
    AfterCommit([fn = std::move(fn), arg = std::move(arg)] { fn(arg); });
  }
  /* ------------------------------ steps ------------------------------ */

  // Step to alloc
  std::unordered_map<CranedId, std::vector<crane::grpc::StepToD>>
      craned_step_alloc_map;

  // Steps will execute on craned
  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      craned_step_free_map;
  // Steps will execute on craned
  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      craned_step_exec_map;
  // Common steps to cancel on Craned.
  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      craned_cancel_steps{};
  // MPI failures terminate the whole step with an explicit failure cause.
  std::unordered_map<CranedId,
                     std::unordered_map<job_id_t, std::set<step_id_t>>>
      craned_mpi_failure_steps{};
  // Steps will update in embeddedDb
  std::unordered_set<StepInCtld*> rn_step_raw_ptrs;
  std::unordered_set<StepInCtld*> step_raw_ptrs;
  // Carry the ownership of StepInCtld for completed step automatic
  // destruction.
  std::unordered_set<std::unique_ptr<StepInCtld>> step_ptrs;

  /* ------------------------------ jobs ------------------------------ */

  std::unordered_map<CranedId, std::vector<job_id_t>> craned_jobs_to_free;
  // Jobs will update in embedded db
  std::unordered_set<JobInCtld*> rn_job_raw_ptrs{};
  // Carry the ownership of JobInCtld for automatic destruction.
  std::unordered_set<std::unique_ptr<JobInCtld>> job_ptrs;
  // Ended jobs will transfer from embedded db to mongodb
  std::unordered_set<JobInCtld*> job_raw_ptrs;

  // Trace context lookup for RPC worker threads (job_id -> traceparent)
  std::unordered_map<job_id_t, std::string> job_traceparents;

  std::unordered_set<StepInCtld*> new_primaries;
  std::unordered_map<CranedId, std::string> node_launch_fault_drains;
};

// Abstract interface of all the steps in Ctld.
struct StepInCtld {
 public:
  crane::grpc::JobType type;

  JobInCtld* job;
  job_id_t job_id;

  uid_t uid;
  std::vector<gid_t> gids;
  std::string name;

  std::string cwd;

  uint32_t ntasks_per_node_min{1};
  uint32_t ntasks_per_node_max{0};
  uint32_t ntasks{0};

  bool requeue_if_failed{false};

  bool get_user_env{false};
  std::unordered_map<std::string, std::string> env;
  std::string extra_attr;

  absl::Duration time_limit;

  ResourceView req_node_res_view;
  ResourceView req_task_res_view;
  ResourceView req_total_res_view;

  uint32_t node_num{0};
  std::unordered_set<std::string> included_nodes;
  std::unordered_set<std::string> excluded_nodes;
  absl::Time deadline_time{absl::FromUnixSeconds(kJobMaxTimeStampSec)};

  // In daemon step of container job, only use pod_meta.
  // In common step of container job, both are provided.
  std::optional<PodMetaInJob> pod_meta;
  std::optional<ContainerMetaInJob> container_meta;

  std::string task_prolog;
  std::string task_epilog;

 protected:
  /* ------------- [2] -------------
   * Fields that won't change after this job is accepted.
   * Also, these fields are persisted on the disk.
   * ------------------------------- */
  step_db_id_t m_step_db_id_{0};
  step_id_t m_step_id_{0};
  crane::grpc::StepType step_type{crane::grpc::StepType::INVALID};

  /* Fields that may change at run time.*/
  std::int32_t m_requeue_count_{0};
  ResourceV3 m_allocated_res_;

  // craned_id must be ordered;
  std::vector<CranedId> m_craned_ids_;
  std::unordered_set<CranedId> m_execute_nodes_;

  std::unordered_set<CranedId> m_configuring_nodes_;
  std::unordered_set<CranedId> m_running_nodes_;
  std::unordered_set<CranedId> m_completing_nodes_;

  // If this job is PENDING, start_time is either not set (default constructed)
  // or an estimated start time.
  // If this job is RUNNING, start_time is the actual starting time.
  absl::Time m_submit_time_;
  absl::Time m_start_time_;
  absl::Time m_end_time_;

  // Final result received before every node has finished cleanup.
  crane::grpc::JobStatus m_pending_final_status_{
      crane::grpc::JobStatus::Invalid};
  uint32_t m_pending_final_exit_code_{0u};
  crane::grpc::JobStatus m_status_{crane::grpc::JobStatus::Invalid};
  uint32_t m_exit_code_{};

  bool m_held_{false};

  void FinalizeEndTime_(const google::protobuf::Timestamp& timestamp,
                        StepStatusChangeContext* context);

 private:
  /* ------ duplicate of the fields [1] above just for convenience ----- */
  crane::grpc::StepToCtld m_step_to_ctld_;

  /* ------ duplicate of the fields [2][3] above just for convenience ----- */
  crane::grpc::RuntimeAttrOfStep m_runtime_attr_;

 public:
  virtual ~StepInCtld() = default;
  bool IsBatch() const { return type == crane::grpc::Batch; }
  bool IsCalloc() const {
    return type == crane::grpc::JobType::Interactive &&
           m_step_to_ctld_.interactive_meta().interactive_type() ==
               crane::grpc::InteractiveJobType::Calloc;
  }
  bool IsCrun() const {
    return type == crane::grpc::JobType::Interactive &&
           m_step_to_ctld_.interactive_meta().interactive_type() ==
               crane::grpc::InteractiveJobType::Crun;
  }
  bool IsPmix() const {
    return type == crane::grpc::JobType::Interactive &&
           m_step_to_ctld_.interactive_meta().interactive_type() ==
               crane::grpc::InteractiveJobType::Crun &&
           m_step_to_ctld_.interactive_meta().mpi() == kMpiTypePmix;
  }
  bool IsPmi2() const {
    return type == crane::grpc::JobType::Interactive &&
           m_step_to_ctld_.interactive_meta().interactive_type() ==
               crane::grpc::InteractiveJobType::Crun &&
           m_step_to_ctld_.interactive_meta().mpi() == kMpiTypePmi2;
  }

  void SetStepType(crane::grpc::StepType type);
  crane::grpc::StepType StepType() const;

  void SetStepToCtld(const crane::grpc::StepToCtld& step_to_ctld) {
    m_step_to_ctld_ = step_to_ctld;
  }
  const crane::grpc::StepToCtld& StepToCtld() const;
  crane::grpc::StepToCtld* MutableStepToCtld();

  void SetStepId(step_id_t id);
  step_id_t StepId() const { return m_step_id_; }

  void SetStepDbId(step_db_id_t id);
  step_db_id_t StepDbId() const { return m_step_db_id_; }

  void SetJobDbId(job_db_id_t id) { m_runtime_attr_.set_job_db_id(id); }
  void SetRequeueCount(std::int32_t count);
  void ApplyConfigurationReport(const crane::grpc::RuntimeAttrOfStep& next);
  void RestoreStatusChange(const crane::grpc::RuntimeAttrOfStep& saved);
  std::int32_t RequeueCount() const { return m_requeue_count_; }

  void SetAllocatedRes(const ResourceV3& res);
  const ResourceV3& AllocatedRes() const { return m_allocated_res_; }

  void SetCranedIds(const std::vector<CranedId>& craned_list);
  const std::vector<CranedId>& CranedIds() const { return m_craned_ids_; }

  void SetExecutionNodes(const std::unordered_set<CranedId>& nodes);
  std::unordered_set<CranedId> ExecutionNodes() const {
    return m_execute_nodes_;
  }

  void SetConfiguringNodes(const std::unordered_set<CranedId>& nodes);
  void NodeConfigured(const CranedId& node);
  void NodeConfiguredWithCleanupIntent(const CranedId& node);
  bool NodeConfiguredWithTerminal(const CranedId& node,
                                  const google::protobuf::Timestamp& timestamp,
                                  bool is_synthetic);
  bool AllNodesConfigured() const { return m_configuring_nodes_.empty(); }

  void SetRunningNodes(const std::unordered_set<CranedId>& nodes);
  const std::unordered_set<CranedId>& RunningNodes() const {
    return m_running_nodes_;
  }
  bool StepOnNodeFinish(const CranedId& node);
  bool StepOnNodeFinish(const CranedId& node,
                        const google::protobuf::Timestamp& timestamp,
                        bool is_synthetic);
  bool AllNodesFinished() const { return m_running_nodes_.empty(); }

  void StepOnNodeCompleting(const CranedId& node);
  bool AllNodesCompleting() const;
  bool HasCompletingNodes() const { return !m_completing_nodes_.empty(); }

  void SetSubmitTime(absl::Time submit_time);
  absl::Time SubmitTime() const { return m_submit_time_; }

  void SetStartTime(absl::Time start_time);
  absl::Time StartTime() const { return m_start_time_; }

  void SetEndTime(absl::Time end_time);
  absl::Time EndTime() const { return m_end_time_; }

  void SetPendingFinalStatus(crane::grpc::JobStatus pending_final_status);
  std::optional<crane::grpc::JobStatus> PendingFinalStatus() const {
    if (m_pending_final_status_ == crane::grpc::JobStatus::Invalid) {
      return std::nullopt;
    }
    return m_pending_final_status_;
  }
  void SetPendingFinalExitCode(uint32_t exit_code);
  uint32_t PendingFinalExitCode() const { return m_pending_final_exit_code_; }
  bool SetPendingFinalResultIfUnset(crane::grpc::JobStatus status,
                                    uint32_t exit_code);
  void SetStatus(crane::grpc::JobStatus new_status);
  crane::grpc::JobStatus Status() const { return m_status_; }

  void SetExitCode(uint32_t exit_code);
  uint32_t ExitCode() const { return m_exit_code_; }

  void SetHeld(bool held);
  bool Held() const { return m_held_; }

  void SetReqTotalResView(ResourceView value) {
    req_total_res_view = std::move(value);
    *m_runtime_attr_.mutable_requested_gres() =
        ToGrpcGresMap(req_total_res_view.GetGresMap());
    m_runtime_attr_.set_requested_cpu_raw(
        req_total_res_view.GetCpuCount().raw_value());
    m_runtime_attr_.set_requested_memory_bytes(
        req_total_res_view.GetMemoryBytes());
  }

  void RestorePersistedRequestFields(
      const crane::grpc::RuntimeAttrOfStep& persisted) {
    if (persisted.has_requested_cpu_raw()) {
      req_total_res_view.SetCpuCount(
          cpu_t::from_raw_value(persisted.requested_cpu_raw()));
      m_runtime_attr_.set_requested_cpu_raw(persisted.requested_cpu_raw());
    }
    if (persisted.has_requested_memory_bytes()) {
      req_total_res_view.SetMemoryBytes(persisted.requested_memory_bytes());
      req_total_res_view.SetMemorySwBytes(persisted.requested_memory_bytes());
      m_runtime_attr_.set_requested_memory_bytes(
          persisted.requested_memory_bytes());
    }
    if (persisted.has_requested_gres()) {
      req_total_res_view.GetGresMap() =
          FromGrpcGresMap(persisted.requested_gres());
      *m_runtime_attr_.mutable_requested_gres() = persisted.requested_gres();
    }
  }

  crane::grpc::RuntimeAttrOfStep const& RuntimeAttr() const {
    return m_runtime_attr_;
  }

  // Interface methods
  [[nodiscard]] virtual crane::grpc::StepToD GetStepToD(
      const CranedId& craned_id) const = 0;

  virtual void RecoverFromDb(const JobInCtld& job,
                             crane::grpc::StepInEmbeddedDb const& step_in_db);

  // Helper function to set the fields of StepInfo using info in
  // StepInCtld. Note that mutable_elapsed_time() is not set here for
  // performance reason. The caller should set it manually.
  virtual void SetFieldsOfStepInfo(
      crane::grpc::StepInfo* step_info) const noexcept;
};

struct DaemonStepInCtld : StepInCtld {
  std::string partition;
  std::string account;
  std::string qos;

  ~DaemonStepInCtld() override = default;

  void SetCtldPrologPending(bool pending) { m_ctld_prolog_pending_ = pending; }
  bool PrologComplete() const {
    if (g_config.JobLifecycleHook.CranectldPrologs.empty()) return true;
    return !m_ctld_prolog_pending_;
  }

  void InitFromJob(const JobInCtld& job);
  [[nodiscard]] crane::grpc::JobToD GetJobToD(const CranedId& craned_id) const;

  // Interface methods
  [[nodiscard]] crane::grpc::StepToD GetStepToD(
      const CranedId& craned_id) const override;

  std::optional<std::pair<crane::grpc::JobStatus, uint32_t /*exit code*/>>
  StepStatusChange(crane::grpc::JobStatus new_status, uint32_t exit_code,
                   const std::string& reason, const CranedId& craned_id,
                   const google::protobuf::Timestamp& timestamp,
                   StepStatusChangeContext* context, bool is_synthetic = false,
                   bool node_launch_fault = false,
                   const std::string& node_drain_reason = {});
  void RequestCleanupFromPrimaryFinish(StepStatusChangeContext* context);

  void RecoverFromDb(const JobInCtld& job,
                     const crane::grpc::StepInEmbeddedDb& step_in_db) override;
  void SetFieldsOfStepInfo(
      crane::grpc::StepInfo* step_info) const noexcept override;

 private:
  bool m_ctld_prolog_pending_{false};
};

struct CommonStepInCtld : StepInCtld {
  bool RecordMpiCancellation();

  /* -------- [1] Fields that are set at the submission time. ------- */
  std::string cmd_line;
  std::optional<StepInteractiveMeta> ia_meta;
  bool external_launcher{false};

  /* -----------
   * Fields that may change at run time.
   * However, these fields are NOT persisted on the disk.
   * ----------- */

  std::string allocated_craneds_regex;
  // A failed frontend completion write must not be ACKed by a later status
  // callback. The frontend retries until its cleanup intent is durable.
  bool completion_persistence_pending{false};
  // TODO: Schedule thread should fill in following job map
  std::unordered_map<task_id_t, ResourceInNodeV3> task_res_map;
  std::unordered_map<CranedId, std::set<task_id_t>> craned_task_map;

  ~CommonStepInCtld() override = default;

  void InitPrimaryStepFromJob(JobInCtld& job);
  void PreparePrimaryLaunch(StepStatusChangeContext& context) const;
  bool IsPrimaryStep() const noexcept;
  void SetFieldsByStepToCtld(const crane::grpc::StepToCtld& step_to_ctld);
  [[nodiscard]] crane::grpc::StepToD GetStepToD(
      const CranedId& craned_id) const override;

  std::optional<std::pair<crane::grpc::JobStatus, uint32_t>> StepStatusChange(
      crane::grpc::JobStatus new_status, uint32_t exit_code,
      const std::string& reason, const CranedId& craned_id,
      const google::protobuf::Timestamp& timestamp,
      StepStatusChangeContext* context,
      std::optional<crane::grpc::JobStatus> final_status = std::nullopt,
      bool mpi_failure = false, bool is_synthetic = false,
      bool node_launch_fault = false,
      const std::string& node_drain_reason = {});
  void RecoverFromDb(const JobInCtld& job,
                     const crane::grpc::StepInEmbeddedDb& step_in_db) override;
  void SetFieldsOfStepInfo(
      crane::grpc::StepInfo* step_info) const noexcept override;
};

struct JobInCtld {
  using NodeAffinityMap =
      absl::flat_hash_map<CranedId, std::unique_ptr<AffinityManager>>;
  /* -------- [1] Fields that are set at the submission time. ------- */
  absl::Duration time_limit;

  PartitionId partition_id;

  std::optional<uint64_t> effective_memory_per_cpu;
  ResourceView req_node_res_view;
  ResourceView req_task_res_view;
  ResourceView req_total_res_view;

  crane::grpc::JobType type;

  uid_t uid;
  // Ordered groups from the submission request; element zero is the
  // effective/primary execution GID.
  std::vector<gid_t> gids;
  gid_t gid;
  std::string account;
  std::string name;
  std::string qos;

  uint32_t node_num_min{0};
  uint32_t node_num_max{0};
  uint32_t node_num{0};
  uint32_t ntasks{0};
  uint32_t ntasks_per_node_min{1};
  uint32_t ntasks_per_node_max{0};

  std::unordered_set<std::string> included_nodes;
  std::unordered_set<std::string> excluded_nodes;

  bool requeue_if_failed{false};
  bool get_user_env{false};

  std::string cmd_line;
  std::unordered_map<std::string, std::string> env;
  std::string cwd;

  std::string extra_attr;

  // used to construct a primary step.
  std::variant<std::monostate, InteractiveMeta, ContainerMetaInJob> meta;

  // used to construct daemon step for container enabled job.
  std::optional<PodMetaInJob> pod_meta;

  std::string reservation;
  absl::Time begin_time{absl::InfinitePast()};
  absl::Time deadline_time{absl::FromUnixSeconds(kJobMaxTimeStampSec)};

  bool exclusive{false};

  std::unordered_map<std::string, uint32_t> licenses_count;

  bool using_default_wckey{false};
  std::string wckey;

  std::list<std::string> account_chain;

  std::string submit_hostname;

  // Array job model:
  //
  //   JobToCtld.array_spec carries only submission-time array spec.
  //   RuntimeAttrOfJob.array_task carries only materialized child identity.
  //   The array parent has array_spec but no array_task identity.
  [[nodiscard]] bool HasArraySpec() const {
    return job_to_ctld.has_array_spec();
  }
  [[nodiscard]] const crane::grpc::ArraySpec* GetArraySpec() const {
    return job_to_ctld.has_array_spec() ? &job_to_ctld.array_spec() : nullptr;
  }
  crane::grpc::ArraySpec* MutableArraySpec() {
    return job_to_ctld.has_array_spec() ? job_to_ctld.mutable_array_spec()
                                        : nullptr;
  }

  [[nodiscard]] bool IsArrayParent() const {
    return HasArraySpec() && !runtime_attr.has_array_task();
  }

  // Returns true if this is a materialized array child.
  bool IsArrayChild() const { return runtime_attr.has_array_task(); }

  struct ArrayTaskIdentity {
    job_id_t array_job_id;
    uint32_t task_id;
  };

  std::optional<ArrayTaskIdentity> GetArrayTaskIdentity() const;

  // Controller hooks run as the service user with job metadata only.
  RunPrologEpilogArgs GetControllerHookArgs(bool is_epilog) const;

 private:
  /* ------------- [2] -------------
   * Fields that won't change after this job is accepted.
   * Also, these fields are persisted on the disk.
   * ------------------------------- */
  job_id_t job_id{0};
  job_db_id_t job_db_id{0};
  std::string username;
  std::vector<job_id_t> dependents[crane::grpc::DependencyType_ARRAYSIZE];

  /* ----------- [3] ----------------
   * Fields that may change at run time.
   * Also, these fields are persisted on the disk.
   * -------------------------------- */
  int32_t requeue_count{0};
  std::vector<CranedId> craned_ids;
  crane::grpc::JobStatus primary_status{};
  crane::grpc::JobStatus status{};
  uint32_t primary_exit_code{};
  uint32_t exit_code{};
  bool held{false};
  bool cancel_requested{false};
  bool requeue_requested{false};
  DependenciesInJob dependencies;
  // DAEMON step
  std::unique_ptr<DaemonStepInCtld> m_daemon_step_;
  // BATCH or INTERACTIVE or CONTAINER step
  std::unique_ptr<CommonStepInCtld> m_primary_step_;
  // COMMON steps
  std::unordered_map<step_id_t, std::unique_ptr<CommonStepInCtld>> m_steps_;

  std::queue<step_id_t> pending_step_ids_;
  ResourceV3 step_res_avail_;
  NodeAffinityMap m_node_affinities_;

  // If this job is PENDING, start_time is either not set (default constructed)
  // or an estimated start time.
  // If this job is RUNNING, start_time is the actual starting time.
  absl::Time submit_time;
  absl::Time start_time;
  absl::Time end_time;

  // persisted for querying priority of running jobs
  double cached_priority{0.0};

  // Might change at each scheduling cycle.
  ResourceV3 allocated_res;

  // W3C traceparent for distributed tracing. Set at Alloc time, read-only
  // thereafter. Propagated to Craned via JobToD and to Supervisor via
  // InitSupervisorRequest.
  std::string traceparent_;

  // D1 submission trace context. Set at gRPC entry, used for submit/validate
  // child span. In-memory only (not propagated via proto).
  std::string submit_traceparent_;
  // Hex trace_id from D1 root span, used to correlate D1↔D3 dimensions.
  std::string submit_id_;

  // Non-RAII lifecycle span covering the entire job execution.
  // Created at alloc time, End() called when job completes.
  crane::ManualSpan lifecycle_span_;

  // Non-RAII pending span covering scheduling wait time.
  // Created at submit, End() called when scheduler allocates the job.
  crane::ManualSpan pending_span_;

  /* ------ duplicate of the fields [1] above just for convenience ----- */
  crane::grpc::JobToCtld job_to_ctld;

  /* ------ duplicate of the fields [2][3] above just for convenience ----- */
  crane::grpc::RuntimeAttrOfJob runtime_attr;

  // Recomputed total request from AcquireJobAttributes when a recovered active
  // attempt preserves its persisted request. Applied at the requeue boundary so
  // the successor schedules and persists the same request.
  std::optional<ResourceView> next_attempt_req_total_res_view_;

 public:
  /* -----------
   * Fields that will not change at run time.
   * However, these fields are NOT persisted on the disk.
   * These fields are cached for performance purpose.
   * ----------- */
  // set in SetFieldsByJobToCtld from uid
  std::unique_ptr<PasswordEntry> password_entry;

  // Set in JobScheduler->AcquireAttributes()
  uint32_t partition_priority{0};
  uint32_t qos_priority{0};

  /* -----------
   * Fields that may change at run time.
   * However, these fields are NOT persisted on the disk.
   * ----------- */

  // Aggregated from resources of all nodes.
  // Might change at each scheduling cycle.
  ResourceView allocated_res_view;

  uint32_t nodes_alloc;
  std::vector<CranedId> executing_craned_ids;
  std::string allocated_craneds_regex;
  std::string pending_reason;
  std::vector<CranedId> scheduled_nodes;

  double mandated_priority{0.0};

  // Wall-clock time when the job was suspended.
  // Used to extend end_time upon resume so that suspended time
  // does not count toward the execution timeout (matching Slurm behavior).
  // Persisted to the database via RuntimeAttr.
  absl::Time suspend_time{absl::InfinitePast()};
  absl::Time last_step_end_time{absl::InfinitePast()};
  // Cumulative duration spent suspended across prior resume cycles, preserved
  // independently of any deadline-clipped end_time.
  absl::Duration accumulated_suspended_duration{absl::ZeroDuration()};
  // True when a running/suspended job may have diverged from node-side time
  // constraints (e.g., after an unacknowledged time-constraint RPC failure,
  // controller restart recovery, or recovery from a legacy pre-upgrade
  // RuntimeAttr where node-side time_limit may have been clipped). Forces the
  // next edit to resend both authoritative constraints until acknowledged.
  bool legacy_time_constraints_need_resync{false};

  // Helper function
 public:
  // =================== Get Attr ==================
  bool IsBatch() const { return type == crane::grpc::Batch; }
  bool IsInteractive() const { return type == crane::grpc::Interactive; }
  bool IsCrun() const {
    return type == crane::grpc::JobType::Interactive &&
           job_to_ctld.interactive_meta().interactive_type() ==
               crane::grpc::InteractiveJobType::Crun;
  }
  bool IsCalloc() const {
    return type == crane::grpc::JobType::Interactive &&
           job_to_ctld.interactive_meta().interactive_type() ==
               crane::grpc::InteractiveJobType::Calloc;
  }

  bool IsContainer() const { return type == crane::grpc::Container; }
  bool IsX11() const;
  bool IsX11WithPty() const;
  bool ShouldLaunchOnAllNodes() const;

  crane::grpc::JobToCtld const& JobToCtld() const { return job_to_ctld; }
  crane::grpc::JobToCtld* MutableJobToCtld() { return &job_to_ctld; }

  void SetAccountingWckey() {
    runtime_attr.set_resolved_wckey(wckey);
    runtime_attr.set_using_default_wckey(using_default_wckey);
  }

  void SetReqTotalResView(ResourceView value) {
    next_attempt_req_total_res_view_.reset();
    req_total_res_view = std::move(value);
    *runtime_attr.mutable_requested_gres() =
        ToGrpcGresMap(req_total_res_view.GetGresMap());
    runtime_attr.set_requested_cpu_raw(
        req_total_res_view.GetCpuCount().raw_value());
    runtime_attr.set_requested_memory_bytes(
        req_total_res_view.GetMemoryBytes());
  }

  void RestorePersistedRequestFields(
      const crane::grpc::RuntimeAttrOfJob& persisted) {
    const bool has_persisted = persisted.has_requested_cpu_raw() ||
                               persisted.has_requested_memory_bytes() ||
                               persisted.has_requested_gres();
    if (!has_persisted) return;
    if (node_num != 0) {
      next_attempt_req_total_res_view_ = req_total_res_view;
    }
    if (persisted.has_requested_cpu_raw()) {
      req_total_res_view.SetCpuCount(
          cpu_t::from_raw_value(persisted.requested_cpu_raw()));
      runtime_attr.set_requested_cpu_raw(persisted.requested_cpu_raw());
    }
    if (persisted.has_requested_memory_bytes()) {
      req_total_res_view.SetMemoryBytes(persisted.requested_memory_bytes());
      req_total_res_view.SetMemorySwBytes(persisted.requested_memory_bytes());
      runtime_attr.set_requested_memory_bytes(
          persisted.requested_memory_bytes());
    }
    if (persisted.has_requested_gres()) {
      req_total_res_view.GetGresMap() =
          FromGrpcGresMap(persisted.requested_gres());
      *runtime_attr.mutable_requested_gres() = persisted.requested_gres();
    }
  }

  crane::grpc::RuntimeAttrOfJob const& RuntimeAttr() const {
    return runtime_attr;
  }

  // =================== Setter/Getter ===================

  uint64_t ReservationCreationOrder() const {
    return runtime_attr.reservation_creation_order();
  }
  void SetReservationCreationOrder(uint64_t value) {
    runtime_attr.set_reservation_creation_order(value);
  }

  void SetJobId(job_id_t id);
  job_id_t JobId() const { return job_id; }

  void SetJobDbId(job_db_id_t id);
  job_db_id_t JobDbId() const { return job_db_id; }

  void SetUsername(std::string const& val);
  std::string const& Username() const { return username; }

  void SetTimeLimit(absl::Duration val) {
    time_limit = val;
    job_to_ctld.mutable_time_limit()->set_seconds(ToInt64Seconds(val));
  }

  void SetQos(std::string val) {
    qos = std::move(val);
    job_to_ctld.set_qos(qos);
  }

  void SetCranedIds(std::vector<CranedId>&& val);
  std::vector<CranedId> const& CranedIds() const { return craned_ids; }
  void CranedIdsClear();
  void CranedIdsAdd(CranedId const& i);
  void SetTaskNodeList(
      const std::unordered_map<CranedId, uint32_t>& task_num_by_craned);

  void SetPrimaryStepStatus(crane::grpc::JobStatus val);
  crane::grpc::JobStatus PrimaryStepStatus() const { return primary_status; }

  void SetStatus(crane::grpc::JobStatus val);
  crane::grpc::JobStatus Status() const { return status; }
  crane::grpc::JobStatus QueryState(absl::Time now) const;

  void SetPrimaryStepExitCode(uint32_t val);
  uint32_t PrimaryStepExitCode() const { return primary_exit_code; }

  void SetExitCode(uint32_t val);
  uint32_t ExitCode() const { return exit_code; }

  void SetSubmitTime(absl::Time const& val);
  void SetSubmitTimeByUnixSecond(uint64_t val);
  absl::Time const& SubmitTime() const { return submit_time; }
  int64_t SubmitTimeInUnixSecond() const { return ToUnixSeconds(submit_time); }

  void SetStartTime(absl::Time const& val);
  void SetStartTimeByUnixSecond(uint64_t val);
  absl::Time const& StartTime() const { return start_time; }
  int64_t StartTimeInUnixSecond() const { return ToUnixSeconds(start_time); }

  void SetEndTime(absl::Time const& val);
  void SetEndTimeByUnixSecond(uint64_t val);
  absl::Time const& EndTime() const { return end_time; }
  int64_t EndTimeInUnixSecond() const { return ToUnixSeconds(end_time); }
  bool RecordStepEndTime(absl::Time end_time);
  [[nodiscard]] absl::Time LastStepEndTime() const {
    return last_step_end_time;
  }

  void SetSuspendTime(absl::Time const& val);
  absl::Time const& SuspendTime() const { return suspend_time; }

  void SetAccumulatedSuspendedDuration(absl::Duration val);
  absl::Duration AccumulatedSuspendedDuration() const {
    return accumulated_suspended_duration;
  }
  bool NeedsLegacyTimeConstraintResync() const {
    return legacy_time_constraints_need_resync;
  }
  void MarkLegacyTimeConstraintResync() {
    legacy_time_constraints_need_resync = true;
  }
  void ClearLegacyTimeConstraintResync() {
    legacy_time_constraints_need_resync = false;
  }

  void SetActualLicenses(
      std::unordered_map<LicenseId, uint32_t>&& actual_licenses);

  void SetHeld(bool val, bool by_admin = false, std::string_view reason = {});
  void HoldForDeletedReservation();
  std::string_view HoldReason() const;
  bool const& Held() const { return held; }

  void SetCancelRequested(bool val) { cancel_requested = val; }
  bool CancelRequested() const { return cancel_requested; }

  void SetRequeueRequested(bool val) {
    requeue_requested = val;
    runtime_attr.set_requeue_requested(val);
  }
  bool RequeueRequested() const { return requeue_requested; }

  int32_t RequeueCount() const { return requeue_count; }

  bool RecordStepExitStatus(crane::grpc::JobStatus step_status, uint32_t code);
  bool RecoverTerminalStepOutcomes(
      const std::vector<crane::grpc::StepInEmbeddedDb>& steps);
  bool RequeueEligible() const;
  bool ShouldRequeue() const;
  void ResetForRequeue(absl::Time submitted = absl::Now());
  crane::grpc::RuntimeAttrOfJob RequeueSuccessor(
      absl::Time submitted, bool hold_deleted_reservation = false) const;
  std::function<void()> SaveStatusChange();
  void ReturnDetachedStep(std::unique_ptr<StepInCtld> step);

  // Array job tracking accessors
  bool ArrayMaterializationComplete() const;
  void SetArrayMaterializationComplete(bool complete);
  void SetArrayParentStarted(bool started) {
    runtime_attr.set_array_parent_started(started);
  }
  void SetArrayParentDbId(job_db_id_t id) {
    runtime_attr.set_array_parent_db_id(id);
  }
  bool IsArrayParentStarted() const {
    return runtime_attr.array_parent_started();
  }

  void SetArrayTaskIdentity(job_id_t array_job_id, array_task_id_t task_id);
  [[nodiscard]] std::optional<job_id_t> ArrayJobId() const {
    if (!runtime_attr.has_array_task()) {
      return std::nullopt;
    }
    return runtime_attr.array_task().array_job_id();
  }
  [[nodiscard]] std::optional<array_task_id_t> ArrayTaskId() const {
    if (!runtime_attr.has_array_task()) {
      return std::nullopt;
    }
    return runtime_attr.array_task().task_id();
  }

  void SetDaemonStep(std::unique_ptr<DaemonStepInCtld>&& step) {
    CRANE_ASSERT(!m_daemon_step_);
    m_daemon_step_ = std::move(step);
  }
  DaemonStepInCtld* DaemonStep() const { return m_daemon_step_.get(); }
  DaemonStepInCtld* ReleaseDaemonStep() { return m_daemon_step_.release(); }

  void SetPrimaryStep(std::unique_ptr<CommonStepInCtld>&& step) {
    m_primary_step_ = std::move(step);
  }
  CommonStepInCtld* PrimaryStep() const { return m_primary_step_.get(); }
  CommonStepInCtld* ReleasePrimaryStep() { return m_primary_step_.release(); }

  // True once allocation teardown has started (PRIMARY or DAEMON completing,
  // or PRIMARY already terminal). Caller must hold the running-job lock.
  bool IsAllocationCleaningUp() const;
  // False once allocation teardown or any DAEMON node completion/exit has
  // started. Caller must hold the running-job lock.
  bool IsAcceptingNewSteps() const;

  // Absent while the allocation is active; otherwise nodes still owning
  // unfinished cleanup work. Caller must hold the running-job lock.
  std::optional<std::unordered_set<CranedId>> AllocationCleanupNodes() const;

  bool AllStepsFinished() const {
    return m_steps_.empty() && !m_primary_step_ &&
           (!m_daemon_step_ || IsFinishedStepStatus(m_daemon_step_->Status()));
  }

  void AddStep(std::unique_ptr<CommonStepInCtld>&& step) {
    CRANE_ASSERT(step->type != crane::grpc::JobType::Batch);
    step->job = this;
    if (step->Status() == crane::grpc::Pending)
      pending_step_ids_.push(step->StepId());
    m_steps_.emplace(step->StepId(), std::move(step));
  }

  CommonStepInCtld* GetStep(step_id_t step) const {
    if (m_primary_step_ && m_primary_step_->StepId() == step) {
      return m_primary_step_.get();
    }
    if (m_steps_.contains(step)) {
      return m_steps_.at(step).get();
    }
    return nullptr;
  }
  std::unique_ptr<CommonStepInCtld> EraseStep(step_id_t step_id);
  std::unordered_map<step_id_t, std::unique_ptr<CommonStepInCtld>> const&
  Steps() {
    return m_steps_;
  }

  const ResourceV3& StepResAvail() const { return step_res_avail_; }
  void SetStepResAvail(const ResourceV3& val) {
    step_res_avail_ = val;
    m_node_affinities_.clear();
  }

  void InitAffinityManager(
      const CranedId& craned_id,
      const std::shared_ptr<const CpuNumaMap>& cpu_numa_map);
  void SetAffinityManagers(NodeAffinityMap&& affinities) {
    m_node_affinities_ = std::move(affinities);
  }
  const AffinityManager* GetAffinityManager(const CranedId& craned_id) const;
  void AllocateStepResource(const CranedId& craned_id,
                            const ResourceInNodeV3& res);

  uint32_t SchedulePendingSteps(
      std::vector<CommonStepInCtld*>* scheduled_steps);
  void SetCachedPriority(double val);
  double CachedPriority() const { return cached_priority; }

  void SetAllocatedRes(ResourceV3&& val);
  ResourceV3 const& AllocatedRes() const { return allocated_res; }

  void SetTraceparent(std::string tp) { traceparent_ = std::move(tp); }
  const std::string& Traceparent() const { return traceparent_; }

  void SetSubmitTraceparent(std::string tp) {
    submit_traceparent_ = std::move(tp);
  }
  const std::string& SubmitTraceparent() const { return submit_traceparent_; }
  void SetSubmitId(std::string id) { submit_id_ = std::move(id); }
  const std::string& SubmitId() const { return submit_id_; }

  crane::ManualSpan& LifecycleSpan() { return lifecycle_span_; }
  crane::ManualSpan& PendingSpan() { return pending_span_; }

  void SetDependency(const crane::grpc::Dependencies& grpc_deps);
  void UpdateDependency(job_id_t dep_job_id, absl::Time event_time);
  DependenciesInJob const& Dependencies() const { return dependencies; }
  void AddDependent(crane::grpc::DependencyType dep_type, job_id_t dep_job_id);
  void TriggerDependencyEvents(const crane::grpc::DependencyType& dep_type,
                               absl::Time event_time);
  void TriggerTerminalDependencyEvents(absl::Time end_time);

  void SetMemoryPerCpu(uint64_t bytes, uint64_t partition_max = 0);
  void SetFieldsByJobToCtld(crane::grpc::JobToCtld const& val);

  // Must be called after SetFieldsByJobToCtld!
  void SetFieldsByRuntimeAttrOfJob(crane::grpc::RuntimeAttrOfJob const& val);

  // Helper function to set the fields of JobInfo using info in
  // JobInCtld. Note that mutable_elapsed_time() is not set here for
  // performance reason. The caller should set it manually.
  void SetFieldsOfJobInfo(crane::grpc::JobInfo* job_info) const;
};

// A running job always has a daemon step. The daemon owns the job cgroup and
// is the anchor used to configure a craned after Ctld recovery.
inline bool HasDaemonStep(const JobInCtld& job) noexcept {
  return job.DaemonStep() != nullptr;
}

inline bool CheckIfTimeLimitSecIsValid(int64_t sec) {
  return sec >= kJobMinTimeLimitSec && sec <= kJobMaxTimeLimitSec;
}

inline bool CheckIfTimeLimitIsValid(absl::Duration d) {
  int64_t sec = ToInt64Seconds(d);
  return CheckIfTimeLimitSecIsValid(sec);
}

}  // namespace Ctld

inline std::unique_ptr<BS::thread_pool> g_thread_pool;
