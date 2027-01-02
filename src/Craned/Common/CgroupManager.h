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

/*
 * Utility functions for dealing with libcgroup.
 *
 * This is not meant to replace direct interaction with libcgroup, however
 * it provides some simple initialization and RAII wrappers.
 *
 */
#pragma once
#include "CommonPublicDefs.h"
// Precompiled header comes first.

#include <libcgroup.h>
#include <semaphore.h>

#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>

#ifdef CRANE_ENABLE_BPF
#  include "BpfRuntime.h"
#endif

namespace Craned::Common {

namespace CgConstant {

enum class CgroupVersion : uint8_t {
  CGROUP_V1 = 0,
  CGROUP_V2,
  UNDEFINED,
};

enum class Controller : uint8_t {
  MEMORY_CONTROLLER = 0,
  CPUACCT_CONTROLLER,
  FREEZE_CONTROLLER,
  BLOCK_CONTROLLER,
  CPU_CONTROLLER,
  DEVICES_CONTROLLER,
  CPUSET_CONTROLLER,
  PIDS_CONTROLLER,

  MEMORY_CONTROLLER_V2,
  CPU_CONTROLLER_V2,
  IO_CONTROLLER_V2,
  CPUSET_CONTROLLER_V2,
  PIDS_CONTROLLER_V2,

  CONTROLLER_COUNT,
};

enum class ControllerFile : uint8_t {
  CPU_SHARES = 0,
  CPU_CFS_PERIOD_US,
  CPU_CFS_QUOTA_US,

  MEMORY_LIMIT_BYTES,
  MEMORY_MEMSW_LIMIT_IN_BYTES,
  MEMORY_SOFT_LIMIT_BYTES,

  BLOCKIO_WEIGHT,

  DEVICES_DENY,
  DEVICES_ALLOW,

  CPUSET_CPUS,
  CPUSET_MEMS,
  PIDS_MAX,

  // V2
  CPU_WEIGHT_V2,
  CPU_MAX_V2,

  MEMORY_MAX_V2,
  MEMORY_SWAP_MAX_V2,
  MEMORY_HIGH_V2,

  IO_WEIGHT_V2,

  CPUSET_CPUS_V2,
  CPUSET_MEMS_V2,
  PIDS_MAX_V2,
  // root cgroup controller can't be change or created

  CONTROLLER_FILE_COUNT,
};

inline constexpr bool kCgLimitDeviceRead = true;
inline constexpr bool kCgLimitDeviceWrite = true;
inline constexpr bool kCgLimitDeviceMknod = true;

constexpr std::uint64_t kCgMinMem = 1024U * 1024 * 50;
constexpr std::uint64_t kCgMinPidsMax = 512;

// NOTE: cgroup_name != cgroup_path.
// For manual cgroup operation, use kSystemCgPathPrefix / cgroup_name
inline const std::filesystem::path kSystemCgPathPrefix = "/sys/fs/cgroup";

// For libcgroup, use kRootCgNamePrefix / cgroup_name_str
inline constexpr std::string kRootCgNamePrefix = "crane";
inline constexpr std::string kJobCgNamePrefix = "job_";
inline constexpr std::string kStepCgNamePrefix = "step_";
inline constexpr std::string kTaskCgNamePrefix = "task_";
inline constexpr std::string kOverflowCgName = "overflow";

constexpr int kParsedJobIdIdx = 0;

namespace Internal {

constexpr std::array<std::string_view,
                     static_cast<size_t>(Controller::CONTROLLER_COUNT)>
    kControllerStringView{
        "memory",
        "cpuacct",
        "freezer",
        "blkio",
        "cpu",
        "devices",
        "cpuset",
        "pids",
        // V2
        "memory",
        "cpu",
        "io",
        "cpuset",
        "pids",
    };

constexpr std::array<std::string_view,
                     static_cast<size_t>(ControllerFile::CONTROLLER_FILE_COUNT)>
    kControllerFileStringView{
        "cpu.shares",
        "cpu.cfs_period_us",
        "cpu.cfs_quota_us",

        "memory.limit_in_bytes",
        "memory.memsw.limit_in_bytes",
        "memory.soft_limit_in_bytes",

        "blkio.weight",

        "devices.deny",
        "devices.allow",

        "cpuset.cpus",
        "cpuset.mems",
        "pids.max",

        // V2
        "cpu.weight",
        "cpu.max",

        "memory.max",
        "memory.swap.max",
        "memory.high",

        "io.weight",

        "cpuset.cpus",
        "cpuset.mems",
        "pids.max",
    };

}  // namespace Internal

constexpr std::string_view GetControllerStringView(Controller controller) {
  return Internal::kControllerStringView[static_cast<uint64_t>(controller)];
}

constexpr std::string_view GetControllerFileStringView(
    ControllerFile controller_file) {
  return Internal::kControllerFileStringView[static_cast<uint64_t>(
      controller_file)];
}

}  // namespace CgConstant

class ControllerFlags {
 public:
  constexpr ControllerFlags() noexcept : m_flags_(0U) {}

  constexpr explicit ControllerFlags(CgConstant::Controller controller) noexcept
      : m_flags_(1U << static_cast<uint64_t>(controller)) {}

  ControllerFlags(const ControllerFlags& val) noexcept = default;

  constexpr ControllerFlags operator|=(const ControllerFlags& rhs) noexcept {
    m_flags_ |= rhs.m_flags_;
    return *this;
  }

  constexpr ControllerFlags operator&=(const ControllerFlags& rhs) noexcept {
    m_flags_ &= rhs.m_flags_;
    return *this;
  }

  constexpr ControllerFlags operator~() const noexcept {
    ControllerFlags cf;
    cf.m_flags_ = ~m_flags_;
    return cf;
  }

  // NOLINTNEXTLINE(google-explicit-constructor, hicpp-explicit-conversions)
  operator bool() const noexcept { return static_cast<bool>(m_flags_); }

  constexpr uint64_t Raw() const noexcept { return m_flags_; }

 private:
  friend constexpr ControllerFlags operator|(
      const ControllerFlags& lhs, const ControllerFlags& rhs) noexcept;
  friend constexpr ControllerFlags operator&(
      const ControllerFlags& lhs, const ControllerFlags& rhs) noexcept;
  friend constexpr ControllerFlags operator|(
      const ControllerFlags& lhs, const CgConstant::Controller& rhs) noexcept;
  friend constexpr ControllerFlags operator&(
      const ControllerFlags& lhs, const CgConstant::Controller& rhs) noexcept;
  friend constexpr ControllerFlags operator|(
      const CgConstant::Controller& lhs,
      const CgConstant::Controller& rhs) noexcept;
  uint64_t m_flags_;
};

constexpr ControllerFlags operator|(const ControllerFlags& lhs,
                                    const ControllerFlags& rhs) noexcept {
  ControllerFlags flags;
  flags.m_flags_ = lhs.m_flags_ | rhs.m_flags_;
  return flags;
}

constexpr ControllerFlags operator&(const ControllerFlags& lhs,
                                    const ControllerFlags& rhs) noexcept {
  ControllerFlags flags;
  flags.m_flags_ = lhs.m_flags_ & rhs.m_flags_;
  return flags;
}

constexpr ControllerFlags operator|(
    const ControllerFlags& lhs, const CgConstant::Controller& rhs) noexcept {
  ControllerFlags flags;
  flags.m_flags_ = lhs.m_flags_ | (1U << static_cast<uint64_t>(rhs));
  return flags;
}

constexpr ControllerFlags operator&(
    const ControllerFlags& lhs, const CgConstant::Controller& rhs) noexcept {
  ControllerFlags flags;
  flags.m_flags_ = lhs.m_flags_ & (1U << static_cast<uint64_t>(rhs));
  return flags;
}

constexpr ControllerFlags operator|(
    const CgConstant::Controller& lhs,
    const CgConstant::Controller& rhs) noexcept {
  ControllerFlags flags;
  flags.m_flags_ =
      (1U << static_cast<uint64_t>(lhs)) | (1U << static_cast<uint64_t>(rhs));
  return flags;
}

// NOLINTBEGIN(readability-identifier-naming)
constexpr ControllerFlags NO_CONTROLLER_FLAG{};

// In many distributions, 'cpu' and 'cpuacct' are mounted together. 'cpu'
// and 'cpuacct' both point to a single 'cpu,cpuacct' account. libcgroup
// handles this for us and no additional care needs to be taken.
constexpr ControllerFlags ALL_CONTROLLER_FLAG = (~NO_CONTROLLER_FLAG);

// CPUSET is NOT included here for cgroupv1. In v1 each controller has its own
// hierarchy and overflow uses a flat cpuset structure (no per-job children).
// CPUSET cgroups are managed separately by CpuPoolManager.
constexpr ControllerFlags CG_V1_BASE_CONTROLLERS =
    NO_CONTROLLER_FLAG | CgConstant::Controller::CPU_CONTROLLER |
    CgConstant::Controller::MEMORY_CONTROLLER |
    CgConstant::Controller::FREEZE_CONTROLLER |
    CgConstant::Controller::DEVICES_CONTROLLER |
    CgConstant::Controller::BLOCK_CONTROLLER |
    CgConstant::Controller::PIDS_CONTROLLER;

constexpr ControllerFlags CG_V1_INT_JOB_CONTROLLERS =
    CG_V1_BASE_CONTROLLERS | CgConstant::Controller::CPUSET_CONTROLLER;

constexpr ControllerFlags CG_V2_REQUIRED_CONTROLLERS =
    NO_CONTROLLER_FLAG | CgConstant::Controller::CPU_CONTROLLER_V2 |
    CgConstant::Controller::MEMORY_CONTROLLER_V2 |
    CgConstant::Controller::IO_CONTROLLER_V2 |
    CgConstant::Controller::CPUSET_CONTROLLER_V2 |
    CgConstant::Controller::PIDS_CONTROLLER_V2;
// NOLINTEND(readability-identifier-naming)

enum class CgroupV2CleanupMode : uint8_t {
  SYNC_RMDIR = 0,
  ASYNC_RMDIR,
};

// Computes the effective pids.max limit for a job cgroup given its allocated
// CPU count on this node and per-CPU limit. Returns std::nullopt when
// pids_max_per_cpu is 0 (unlimited).
std::optional<uint64_t> ComputeCgroupPidsMax(double cpu_count,
                                             uint64_t pids_max_per_cpu);

struct CgroupSwapPolicy {
  bool constrain_swap_space{true};
  double allowed_swap_space_percent{0.0};
};

// Computes the effective swap allowance in bytes (beyond memory_bytes) for a
// cgroup. Returns std::nullopt when swap should remain unconstrained or when
// memory_bytes is 0.
std::optional<uint64_t> ComputeCgroupSwapLimitBytes(
    uint64_t memory_bytes, uint64_t memory_sw_bytes,
    const CgroupSwapPolicy& policy);

class CgroupV2FsBackend;

class Cgroup {
 public:
  Cgroup(const std::string& name, struct cgroup* handle, uint64_t id = 0)
      : m_cgroup_name_(name), m_cgroup_(handle), m_cgroup_id_(id) {}
  ~Cgroup();
  Cgroup(const Cgroup&) = delete;
  Cgroup& operator=(const Cgroup&) = delete;
  Cgroup(Cgroup&&) = delete;
  Cgroup& operator=(Cgroup&&) = delete;

  void ReleaseHandle();
  struct cgroup* NativeHandle() { return m_cgroup_; }

  // Using the zombie object pattern as exceptions are not available.
  bool Valid() const { return m_cgroup_ != nullptr; }

  bool SetControllerValue(CgConstant::Controller controller,
                          CgConstant::ControllerFile controller_file,
                          uint64_t value);
  bool SetControllerStr(CgConstant::Controller controller,
                        CgConstant::ControllerFile controller_file,
                        const std::string& str);
  bool SetControllerStrs(CgConstant::Controller controller,
                         CgConstant::ControllerFile controller_file,
                         const std::vector<std::string>& strs);

  void Destroy();

  // CgConstant::CgroupVersion cg_version; // maybe for hybrid mode
  bool ModifyCgroup_(CgConstant::ControllerFile controller_file);

  const std::string& GetCgroupName() const { return m_cgroup_name_; }

  uint64_t GetCgroupId() const { return m_cgroup_id_; }

  struct cgroup* RawCgHandle() const { return m_cgroup_; }

 private:
  std::string m_cgroup_name_;
  mutable struct cgroup* m_cgroup_;
  uint64_t m_cgroup_id_;
};

class CgroupInterface {
 public:
  CgroupInterface(const std::string& name, struct cgroup* handle,
                  uint64_t id = 0)
      : m_cgroup_info_(name, handle, id) {};
  virtual ~CgroupInterface() = default;
  virtual bool SetCpuCoreLimit(double core_num) = 0;
  virtual bool SetCpuShares(uint64_t share) = 0;
  virtual bool SetCpuSet(const std::unordered_set<uint32_t>& cpu_set) = 0;
  virtual bool SetCpusetMems(const std::string& mems) = 0;
  virtual bool SetMemoryLimitBytes(uint64_t memory_bytes) = 0;
  // Sets the swap limit for a cgroup whose RAM limit is memory_bytes.
  // Cgroup v1 writes memory.memsw.limit_in_bytes = memory_bytes + swap_bytes.
  // Cgroup v2 writes memory.swap.max = swap_bytes.
  virtual bool SetMemorySwLimitBytes(uint64_t memory_bytes,
                                     uint64_t swap_bytes) = 0;
  virtual bool SetMemorySoftLimitBytes(uint64_t memory_bytes) = 0;
  virtual bool SetBlockioWeight(uint64_t weight) = 0;
  virtual bool SetPidsMax(uint64_t pids_max) = 0;
  virtual bool SetDeviceAccess(const std::unordered_set<SlotId>& devices,
                               bool set_read, bool set_write,
                               bool set_mknod) = 0;

  virtual bool KillAllProcesses(int signum) = 0;
  virtual bool KillSubtree() { return false; }

  virtual bool Empty() = 0;

  virtual void Destroy();

  virtual bool MigrateProcIn(pid_t pid);

  std::string CgroupName() const { return m_cgroup_info_.GetCgroupName(); }
  std::filesystem::path CgroupPath() const {
    return CgConstant::kSystemCgPathPrefix / CgroupName();
  }

 protected:
  Cgroup m_cgroup_info_;
};

class CgroupV1 : public CgroupInterface {
 public:
  CgroupV1(const std::string& name, struct cgroup* handle)
      : CgroupInterface(name, handle) {}
  ~CgroupV1() override = default;

  bool SetCpuCoreLimit(double core_num) override;
  bool SetCpuShares(uint64_t share) override;
  bool SetCpuSet(const std::unordered_set<uint32_t>& cpu_set) override;
  bool SetCpusetMems(const std::string& mems) override;
  bool SetMemoryLimitBytes(uint64_t memory_bytes) override;
  bool SetMemorySwLimitBytes(uint64_t memory_bytes,
                             uint64_t swap_bytes) override;
  bool SetMemorySoftLimitBytes(uint64_t memory_bytes) override;
  bool SetBlockioWeight(uint64_t weight) override;
  bool SetPidsMax(uint64_t pids_max) override;

  bool SetDeviceAccess(const std::unordered_set<SlotId>& devices, bool set_read,
                       bool set_write, bool set_mknod) override;

  bool KillAllProcesses(int signum) override;
  bool Empty() override;

  void Destroy() override;
};

class CgroupV2 : public CgroupInterface {
 public:
  CgroupV2(const std::string& name, struct cgroup* handle, uint64_t id);
  CgroupV2(const std::string& name, struct cgroup* handle, uint64_t id,
           std::shared_ptr<CgroupV2FsBackend> fs_backend);

  ~CgroupV2() override = default;
  bool SetCpuCoreLimit(double core_num) override;
  bool SetCpuShares(uint64_t share) override;
  bool SetCpuSet(const std::unordered_set<uint32_t>& cpu_set) override;
  bool SetCpusetMems(const std::string& mems) override;
  bool SetMemoryLimitBytes(uint64_t memory_bytes) override;
  bool SetMemorySwLimitBytes(uint64_t memory_bytes,
                             uint64_t swap_bytes) override;
  bool SetMemorySoftLimitBytes(uint64_t memory_bytes) override;
  bool SetBlockioWeight(uint64_t weight) override;
  bool SetPidsMax(uint64_t pids_max) override;

  // use BPF
  /**
  * Device controller manages access to device files.
  It includes both creation of new device files (using mknod),
  and access to the existing device files.

  Cgroup v2 device controller has no interface files and
  is implemented on top of cgroup BPF. To control access
  to device files, a user may create bpf programs of the
  BPF_CGROUP_DEVICE type and attach them to cgroups.
  On an attempt to access a device file, corresponding BPF
  programs will be executed, and depending on the return
  value the attempt will succeed or fail with -EPERM.

  A BPF_CGROUP_DEVICE program takes a pointer to the
  bpf_cgroup_dev_ctx structure, which describes the device
  access attempt: access type (mknod/read/write) and device
  (type, major and minor numbers).
  If the program returns 0, the attempt fails with -EPERM, otherwise it
  succeeds.

  An example of BPF_CGROUP_DEVICE program may be found
  in the kernel source tree in the tools/testing/selftests/bpf/dev_cgroup.c
  file. reference from:
  https://www.kernel.org/doc/html/v5.10/admin-guide/cgroup-v2.html#device-controller
  */
  bool SetDeviceAccess(const std::unordered_set<SlotId>& devices, bool set_read,
                       bool set_write, bool set_mknod) override;

  bool KillAllProcesses(int signum) override;
  bool KillSubtree() override;
  bool Empty() override;

  void Destroy() override;
  bool MigrateProcIn(pid_t pid) override;

 private:
  bool WriteControllerFile_(CgConstant::ControllerFile controller_file,
                            std::string_view value);

  std::shared_ptr<CgroupV2FsBackend> m_v2_fs_backend_;
};

CraneErrCode SetCpuAffinity(pid_t pid, std::vector<int> cpu_ids);

class DedicatedResourceAllocator {
 public:
  static bool Allocate(const DedicatedResourceInNode& request_resource,
                       CgroupInterface* cg);
  static bool Allocate(
      const crane::grpc::DedicatedResourceInNode& request_resource,
      CgroupInterface* cg);
};

class ResourceInNodeV3Allocator {
 public:
  static bool Allocate(const ResourceInNodeV3& resource, CgroupInterface* cg,
                       bool apply_device_policy = true,
                       bool write_cpuset = true);
};

enum class StepSubgroup { None, System, User };

using CgroupStrParsedIds =
    std::tuple<std::optional<job_id_t>, std::optional<step_id_t>, StepSubgroup,
               std::optional<task_id_t>,
               bool /*true if overflow (fractional CPU pool)*/>;

// Encapsulates cgroup path knowledge for a job.
// In cgroupv1, cpu/memory and cpuset are in separate hierarchies.
// In cgroupv2, everything is in a unified hierarchy.
struct CgroupPathInfo {
  // Cgroup name for cpu/memory/devices (w/o "crane/" prefix).
  //   v1: "job_1" (no overflow layer)
  //   v2: "overflow/job_1" or "job_1"
  std::string cg_str;

  // Cpuset cgroup name for process migration (v1 only, w/o "crane/" prefix).
  //   overflow job: "overflow"  →  /sys/fs/cgroup/cpuset/crane/overflow
  //   INT job: "" (cpuset is self-managed within the job's own cgroup)
  //   v2: always "" (cpuset is in unified hierarchy, no separate migration)
  std::string cpuset_cg_str;
};

enum class CgroupLevel : uint8_t { JOB, STEP, TASK };

class CgroupManager {
 public:
  CgroupManager() = default;
  ~CgroupManager() = default;

  CgroupManager(const CgroupManager&) = delete;
  CgroupManager(CgroupManager&&) = delete;
  CgroupManager& operator=(const CgroupManager&) = delete;
  CgroupManager& operator=(CgroupManager&&) = delete;

  static CraneErrCode Init(spdlog::level::level_enum debug_level);

  // NOTE: These methods produce cgroup str w/o proper prefix.
  // Use CreateOrOpen_() to generate cgroup name with prefix.
  static std::string CgroupStrByJobId(job_id_t job_id);
  static std::string CgroupStrByStepId(
      const std::string& job_cg_name, step_id_t step_id,
      StepSubgroup subgroup = StepSubgroup::User);
  static std::string CgroupStrByTaskId(const std::string& job_cg_name,
                                       step_id_t step_id, task_id_t task_id);
  static std::string CgroupStrByParsedIds(const CgroupStrParsedIds& ids);

  /**
   * @brief Destroy cgroups which CraneCtld doesn't have records of
   * corresponding running jobs and set `recovered` field for jobs with their
   * cgroup created.
   */

  [[nodiscard]] static bool IsMounted(CgConstant::Controller controller) {
    return static_cast<bool>(m_mounted_controllers_ &
                             ControllerFlags{controller});
  }

  static void ControllersMounted();

  /**
   * \brief Allocate and return cgroup handle for job/step/task, should only be
   * called once per job/step/task. This function may cause cgroup leak!
   * Manually create cgroup and set resource.
   * \param cgroup_str cgroup_str for job/step/task.
   * \param resource resource constrains
   * \param recover recover cgroup instead creating new one.
   * \param min_mem minimum memory size for cgroup, default none, for job cgroup
   * \return CraneExpected<std::unique_ptr<CgroupInterface>> created cgroup
   */
  static CraneExpected<std::unique_ptr<CgroupInterface>> AllocateAndGetCgroup(
      const std::string& cgroup_str,
      const crane::grpc::ResourceInNodeV3& resource, bool recover,
      std::uint64_t min_mem = 0U, CgroupLevel level = CgroupLevel::STEP);
  static CraneExpected<std::unique_ptr<CgroupInterface>> CreateOrOpenCgroup(
      const std::string& cgroup_str, bool retrieve);
  static CraneErrCode SetCgroupResource(
      CgroupInterface* cg, const crane::grpc::ResourceInNodeV3& resource,
      std::uint64_t min_mem = 0U);

  // Configured only by Craned; supervisors validate the trusted snapshot and
  // pre-created limits. The local latch closes before attempting a drain RPC.
  inline static std::atomic_bool shard_launch_blocked{false};
  inline static std::atomic_bool shard_drain_pending{false};
  inline static std::filesystem::path shard_failure_marker;
  inline static std::mutex shard_quarantine_mutex;
  inline static std::string shard_quarantine_reason;
  static bool ShardLaunchBlocked();
  static std::string ShardQuarantineReason();
  static void SetShardLaunchBlockedFromController();
  static bool RetryPersistShardQuarantine();
  inline static std::function<bool(const std::string&)> shard_failure_handler;
  inline static std::function<bool(const crane::grpc::ResourceInNodeV3&)>
      shard_snapshot_validator;
  static void BlockShardLaunches(const std::string& reason);
  static bool VerifySharedCgroup(CgroupInterface* cg,
                                 const crane::grpc::ResourceInNodeV3& resource);
  static bool SharedCgroupSnapshot(
      CgroupInterface* cg, const crane::grpc::ResourceInNodeV3& resource,
      bool recover);
  static void RemoveSharedCgroupSnapshot(const std::string& cgroup_name);

  /**
   * \brief Job-level cgroup allocation with INT/overflow CPU pool routing.
   * INT jobs → crane/job_<id> (cpuset bound), overflow →
   * crane/overflow/job_<id>.
   */
  static CraneExpected<std::unique_ptr<CgroupInterface>>
  AllocateAndGetCgroupForJob(job_id_t job_id,
                             const crane::grpc::ResourceInNodeV3& resource,
                             bool recover, std::uint64_t min_mem = 0U);

  static void ConfigureCgroupOpConcurrency(uint32_t concurrency);
  static void ConfigureCgroupV2FastPath(bool enabled);
  static void ConfigureCgroupV2CleanupMode(std::string_view mode);
  static void ConfigurePidsMaxPerCpu(uint64_t pids_max_per_cpu);
  static void ConfigureSwapPolicy(const CgroupSwapPolicy& policy);
  static CgroupSwapPolicy SwapPolicy() { return m_swap_policy_; }
  static void ShutdownCgroupV2FastPath();
  static sem_t* CgroupOpSemaphore();

  static Common::EnvMap GetResourceEnvMapByResInNode(
      const crane::grpc::ResourceInNodeV3& res_in_node);

  // Returns false when processes remain after the bounded kill loop. Deferred
  // cgroup-v2 directory removal is reported separately by CleanupMayBeDeferred.
  static bool KillAndDestroyCgroup(std::unique_ptr<CgroupInterface> cgroup);
  static bool CleanupMayBeDeferred();

  // --- CPU Pool Management ---
  // All state modifications below must be called from event loop only.
  static bool InitCpuPool(const std::set<uint32_t>& node_cpus);
  static void ShutdownCpuPool();
  static void ReleaseJobCpuPool(job_id_t job_id,
                                const crane::grpc::ResourceInNodeV3& resource);

  static void ClaimCoresForIntJob(const std::set<uint32_t>& core_ids);
  static void ReleaseCoresForIntJob(const std::set<uint32_t>& core_ids);
  static void WriteOverflowCpuset();

  // Format a sorted CPU set as a compressed Linux cpuset list (e.g., "0-2,5").
  static std::string FormatCpusetString(const std::set<uint32_t>& cpus);

  // Collect all PIDs from cgroup.procs across a cgroup directory subtree.
  // Returns false on read/traversal error; missing root is treated as empty.
  static bool CollectCgroupTreeProcs(const std::filesystem::path& root,
                                     std::set<pid_t>* pids);

  // Parse a /proc/<pid>/cgroup line into job/step/task IDs, falling back to
  // job-level ownership for runtime-created container subtrees under
  // /crane/[overflow/]job_<id>/<container_id>.
  static CgroupStrParsedIds ParseIdsFromProcCgroupLine(const std::string& line);

  // Construct cgroup path info for a job based on its CPU allocation and
  // the active cgroup version. See CgroupPathInfo struct for semantics.
  static CgroupPathInfo MakeCgroupPathInfo(job_id_t job_id,
                                           const CpuSet& cpu_set);

  // Migrate a process into the specified cpuset cgroup (v1 only).
  // If cpuset_cg_str is empty or running v2, this is a no-op.
  static bool MigrateToCpuset(pid_t pid, const std::string& cpuset_cg_str);

  static void SetCgroupVersion(CgConstant::CgroupVersion v) {
    m_cg_version_ = v;
  }
  [[nodiscard]] static CgConstant::CgroupVersion GetCgroupVersion() {
    return m_cg_version_;
  }

  [[nodiscard]] static bool IsCgV2() {
    return m_cg_version_ == CgConstant::CgroupVersion::CGROUP_V2;
  }

  static CraneExpected<CgroupStrParsedIds> GetIdsByPid(pid_t pid);

  // Absolute path in the memory controller (v1 has separate mounts).
  static std::filesystem::path MemoryCgroupPath(const std::string& cgroup_name);

  // Absolute path in the freezer controller (v2 uses the unified path).
  static std::filesystem::path FreezerCgroupPath(const std::string& cg_path);

  // Returns true if the node supports cgroup freezing (v2 cgroup.freeze or
  // v1 freezer controller mounted).
  [[nodiscard]] static bool IsFreezerSupported();

  // Freeze/Thaw cgroup by absolute cgroup path.
  // For cgroup v1: writes "FROZEN"/"THAWED" to freezer.state
  // For cgroup v2: writes "1"/"0" to cgroup.freeze
  static bool FreezeCgroupByPath(const std::string& cg_path);
  static bool ThawCgroupByPath(const std::string& cg_path);

  // Thaw all descendant cgroups under the given path.
  static bool ThawChildCgroupsByPath(const std::string& cg_path);

  // Best-effort recursive thaw of a cgroup root and its descendants before
  // teardown/cleanup. No-op when freezer is unavailable or path is gone.
  static void ThawCgroupTreeBestEffort(const std::filesystem::path& cg_path);

  // Make these functions public for use in Craned.cpp
  static std::unique_ptr<CgroupInterface> CreateOrOpen_(
      const std::string& cgroup_str, ControllerFlags preferred_controllers,
      ControllerFlags required_controllers, bool retrieve);

  // Craned owns job cgroups and step subgroups. Supervisors own task cgroups.
  static bool IsCranedRecoveryCandidate(const CgroupStrParsedIds& ids);

  // Scan all cgroups (jobs, steps, tasks). Returns set of parsed IDs.
  // overflow flag is set based on whether the cgroup is under the overflow
  // path.
  static std::set<CgroupStrParsedIds> GetIdsFromCgroupV1_(
      CgConstant::Controller controller);

  static std::set<CgroupStrParsedIds> GetIdsFromCgroupV2_(
      const std::filesystem::path& root_cgroup_path);

#ifdef CRANE_ENABLE_BPF
  static bool InitializeDeviceControl();
  inline static BpfRuntimeInfo bpf_runtime_info;
#endif

  inline static spdlog::level::level_enum log_level;

 private:
  static CgroupStrParsedIds ParseIdsFromCgroupStr_(
      const std::string& cgroup_str);

  static int InitializeController_(struct cgroup& cgroup,
                                   CgConstant::Controller controller,
                                   bool required, bool has_cgroup,
                                   bool& changed_cgroup);
  static std::unique_ptr<CgroupInterface> CreateOrOpenV2Fast_(
      const std::string& cgroup_str, ControllerFlags preferred_controllers,
      ControllerFlags required_controllers, bool retrieve);

  // --- CPU Pool internals ---
  static std::string FormatOverflowCpusetString_();

  // cgroupv1 only: write a value to a cpuset hierarchy file directly.
  // path is relative to /sys/fs/cgroup/cpuset/ (e.g.
  // "crane/overflow/cpuset.cpus")
  static bool WriteCpusetFile_(const std::filesystem::path& rel_path,
                               std::string_view value);

  // cgroupv1 only: get the cpuset hierarchy path for a cgroup name.
  // e.g. "overflow" -> "/sys/fs/cgroup/cpuset/crane/overflow"
  static std::filesystem::path CpusetHierarchyPath_(
      const std::string& cg_name = "");

  // cgroupv1 only: ensure a cpuset cgroup directory exists and has
  // cpuset.mems and cpuset.cpus initialized.
  static bool InitCpusetCgroup_(const std::string& cg_name,
                                const std::string& cpus);

  inline static ControllerFlags m_mounted_controllers_ = NO_CONTROLLER_FLAG;

  inline static CgConstant::CgroupVersion m_cg_version_;
  inline static uint32_t m_cgroup_op_concurrency_{0};
  inline static std::string m_cgroup_op_sem_name_;
  inline static sem_t* m_cgroup_op_sem_{SEM_FAILED};
  inline static bool m_cgroup_v2_fast_path_enabled_{true};
  inline static CgroupV2CleanupMode m_cgroup_v2_cleanup_mode_{
      CgroupV2CleanupMode::SYNC_RMDIR};
  inline static uint64_t m_pids_max_per_cpu_{1024};
  inline static CgroupSwapPolicy m_swap_policy_{};
  inline static std::shared_ptr<CgroupV2FsBackend> m_v2_fs_backend_;

  // Overflow pool — modified only from event loop (single-threaded).
  inline static std::vector<bool> m_overflow_bits_;
  inline static uint32_t m_core_count_{0};
  inline static std::unique_ptr<CgroupInterface> m_overflow_cg_;
};

}  // namespace Craned::Common
