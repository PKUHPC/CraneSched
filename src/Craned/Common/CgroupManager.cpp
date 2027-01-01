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
 * Utility library for libcgroup initialization routines.
 *
 */

#include "CgroupManager.h"

#include <absl/cleanup/cleanup.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <bit>
#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <sstream>

#include "CgroupV2Fs.h"

#ifdef CRANE_ENABLE_BPF
#  include <bpf/bpf.h>
#  include <bpf/libbpf.h>
#  include <linux/bpf.h>

#  include <cstdarg>
#  include <string_view>
#endif

#include "DeviceManager.h"
#include "crane/OS.h"
#include "crane/PluginClient.h"
#include "crane/String.h"
#include "crane/Tracing.h"

namespace Craned::Common {
#ifdef CRANE_ENABLE_BPF
static int LibbpfPrintCallback(enum libbpf_print_level level,
                               const char* format, va_list args);
#endif
namespace {

constexpr char kCgroupOpConcurrencyEnv[] = "CRANE_CGROUP_OP_CONCURRENCY";
constexpr char kCgroupOpSemaphoreEnv[] = "CRANE_CGROUP_OP_SEM_NAME";
constexpr char kCgroupV2FastPathEnv[] = "CRANE_CGROUP_V2_FAST_PATH";
constexpr char kCgroupV2CleanupModeEnv[] = "CRANE_CGROUP_V2_CLEANUP_MODE";
constexpr char kCgroupConstrainSwapSpaceEnv[] =
    "CRANE_CGROUP_CONSTRAIN_SWAP_SPACE";
constexpr char kCgroupAllowedSwapSpaceEnv[] = "CRANE_CGROUP_ALLOWED_SWAP_SPACE";

std::optional<std::string> ReadParentCpusetMems(
    const std::filesystem::path& cgroup_path) {
  auto path = cgroup_path.parent_path() / "cpuset.effective_mems";
  std::error_code ec;
  bool has_effective_mems = std::filesystem::exists(path, ec);
  if (ec) {
    CRANE_ERROR("Cannot inspect {}: {}", path.string(), ec.message());
    return std::nullopt;
  }
  if (!has_effective_mems) path = cgroup_path.parent_path() / "cpuset.mems";

  std::ifstream input(path);
  std::string mems;
  if (!std::getline(input, mems) || mems.empty()) {
    CRANE_ERROR("Cannot read non-empty memory node set from {}", path.string());
    return std::nullopt;
  }
  return mems;
}

int64_t MsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now() - start)
      .count();
}

int64_t CgroupVersionInt() {
  return static_cast<int64_t>(CgroupManager::GetCgroupVersion());
}

int64_t CountControllers(ControllerFlags flags) {
  return static_cast<int64_t>(std::popcount(flags.Raw()));
}

bool ParseBoolEnv(std::string_view value, bool default_value) {
  if (value == "1" || value == "true" || value == "TRUE" || value == "yes" ||
      value == "on")
    return true;
  if (value == "0" || value == "false" || value == "FALSE" || value == "no" ||
      value == "off")
    return false;
  return default_value;
}

CgroupV2CleanupMode ParseCleanupMode(std::string_view mode) {
  if (mode == "async_rmdir") return CgroupV2CleanupMode::ASYNC_RMDIR;
  return CgroupV2CleanupMode::SYNC_RMDIR;
}

std::string_view CleanupModeString(CgroupV2CleanupMode mode) {
  return mode == CgroupV2CleanupMode::ASYNC_RMDIR ? "async_rmdir"
                                                  : "sync_rmdir";
}

double SanitizeAllowedSwapPercent(double percent) {
  if (!std::isfinite(percent) || percent <= 0.0) return 0.0;
  if (percent >= 100.0) return 100.0;
  return percent;
}

double ParseAllowedSwapPercentEnv(const char* value, double default_value) {
  if (value == nullptr || value[0] == '\0') return default_value;
  char* end = nullptr;
  errno = 0;
  const double parsed = std::strtod(value, &end);
  if (errno != 0 || end == value || *end != '\0' || !std::isfinite(parsed) ||
      parsed < 0.0 || parsed > 100.0) {
    CRANE_WARN("Invalid {} value '{}'; falling back to {:.6g}%",
               kCgroupAllowedSwapSpaceEnv, value, default_value);
    return default_value;
  }
  return parsed;
}

bool CgroupNameHasPart(const std::string& cgroup_name, std::string_view part) {
  return cgroup_name.find(part) != std::string::npos;
}

std::optional<int64_t> ParseIdAfterPrefix(const std::string& value,
                                          std::string_view prefix) {
  size_t pos = value.find(prefix);
  if (pos == std::string::npos) return std::nullopt;
  pos += prefix.size();
  if (pos >= value.size() || !std::isdigit(value[pos])) return std::nullopt;
  char* end = nullptr;
  long long parsed = std::strtoll(value.c_str() + pos, &end, 10);
  if (end == value.c_str() + pos) return std::nullopt;
  return parsed;
}

template <typename SpanT>
void SetCgroupSpanAttrs(SpanT& span, const std::string& cgroup_name,
                        ControllerFlags controllers = NO_CONTROLLER_FLAG) {
  span.SetAttribute("cgroup_name", cgroup_name);
  span.SetAttribute("cgroup_version", CgroupVersionInt());
  span.SetAttribute("controller_count", CountControllers(controllers));
  span.SetAttribute(
      "is_job_cgroup",
      CgroupNameHasPart(cgroup_name, CgConstant::kJobCgNamePrefix));
  span.SetAttribute(
      "is_step_cgroup",
      CgroupNameHasPart(cgroup_name, CgConstant::kStepCgNamePrefix));
  span.SetAttribute(
      "is_task_cgroup",
      CgroupNameHasPart(cgroup_name, CgConstant::kTaskCgNamePrefix));
  if (auto job_id =
          ParseIdAfterPrefix(cgroup_name, CgConstant::kJobCgNamePrefix))
    span.SetAttribute("job_id", *job_id);
  if (auto step_id =
          ParseIdAfterPrefix(cgroup_name, CgConstant::kStepCgNamePrefix))
    span.SetAttribute("step_id", *step_id);
  if (auto task_id =
          ParseIdAfterPrefix(cgroup_name, CgConstant::kTaskCgNamePrefix))
    span.SetAttribute("task_id", *task_id);
}

class CgroupOpGate {
 public:
  CgroupOpGate() {
    sem_t* sem = CgroupManager::CgroupOpSemaphore();
    if (sem == SEM_FAILED) return;
    sem_ = sem;
    auto wait_begin = std::chrono::steady_clock::now();
    while (sem_wait(sem_) == -1) {
      if (errno == EINTR) continue;
      CRANE_WARN("Failed to wait cgroup op semaphore: {}", strerror(errno));
      sem_ = SEM_FAILED;
      return;
    }
    wait_ms_ = MsSince(wait_begin);
  }

  ~CgroupOpGate() {
    if (sem_ != SEM_FAILED && sem_post(sem_) == -1) {
      CRANE_WARN("Failed to post cgroup op semaphore: {}", strerror(errno));
    }
  }

  int64_t WaitMs() const { return wait_ms_; }

 private:
  sem_t* sem_{SEM_FAILED};
  int64_t wait_ms_{0};
};

bool SignalCgroupPids(const std::set<pid_t>& pids, int signum,
                      const std::string& cg_name) {
  bool success = true;
  for (pid_t pid : pids) {
    if (pid <= 0) continue;
    if (kill(pid, signum) != 0 && errno != ESRCH) {
      CRANE_ERROR("Failed to signal process {} in cgroup {}: {}", pid, cg_name,
                  strerror(errno));
      success = false;
    }
  }
  return success;
}

std::optional<std::filesystem::path> ResolveControllerMountPath(
    const char* controller_str, const std::string& cg_name) {
  char* mount_point = nullptr;
  const int rc = cgroup_get_subsys_mount_point(controller_str, &mount_point);
  if (rc != 0 || mount_point == nullptr) {
    free(mount_point);
    CRANE_ERROR(
        "Failed to resolve mount point for controller '{}' (cgroup '{}'): {}",
        controller_str, cg_name, cgroup_strerror(rc));
    return std::nullopt;
  }
  std::filesystem::path path = std::filesystem::path(mount_point) / cg_name;
  free(mount_point);
  return path;
}

std::optional<std::set<std::filesystem::path>> V1ControllerPaths(
    Cgroup& cg_info) {
  const std::string& cg_name = cg_info.GetCgroupName();
  auto controller_count = cgroup_get_controller_count(cg_info.NativeHandle());
  if (controller_count == -1) {
    CRANE_ERROR("Failed to get controller count for cgroup \"{}\"", cg_name);
    return std::nullopt;
  }

  std::set<std::filesystem::path> paths;
  if (controller_count == 0) {
    auto resolved =
        ResolveControllerMountPath(CgConstant::GetControllerStringView(
                                       CgConstant::Controller::CPU_CONTROLLER)
                                       .data(),
                                   cg_name);
    if (!resolved.has_value()) return std::nullopt;
    paths.insert(std::move(*resolved));
    return paths;
  }

  for (int i = 0; i < controller_count; ++i) {
    struct cgroup_controller* controller =
        cgroup_get_controller_by_index(cg_info.NativeHandle(), i);
    if (controller == nullptr) {
      CRANE_ERROR("Failed to get controller by index {} for cgroup \"{}\"", i,
                  cg_name);
      return std::nullopt;
    }
    const char* controller_str = cgroup_get_controller_name(controller);
    auto resolved = ResolveControllerMountPath(controller_str, cg_name);
    if (!resolved.has_value()) return std::nullopt;
    paths.insert(std::move(*resolved));
  }
  return paths;
}

}  // namespace

CraneErrCode CgroupManager::Init(spdlog::level::level_enum debug_level) {
  // Initialize library and data structures
  CRANE_DEBUG("Initializing cgroup library.");
  cgroup_init();

  // cgroup_set_loglevel(CGROUP_LOG_DEBUG);

  log_level = debug_level;
  if (const char* fast_path_env = getenv(kCgroupV2FastPathEnv);
      fast_path_env != nullptr) {
    m_cgroup_v2_fast_path_enabled_ =
        ParseBoolEnv(fast_path_env, m_cgroup_v2_fast_path_enabled_);
  }
  if (const char* cleanup_mode_env = getenv(kCgroupV2CleanupModeEnv);
      cleanup_mode_env != nullptr) {
    m_cgroup_v2_cleanup_mode_ = ParseCleanupMode(cleanup_mode_env);
  }
  if (const char* constrain_swap_env = getenv(kCgroupConstrainSwapSpaceEnv);
      constrain_swap_env != nullptr) {
    m_swap_policy_.constrain_swap_space =
        ParseBoolEnv(constrain_swap_env, m_swap_policy_.constrain_swap_space);
  }
  if (const char* allowed_swap_env = getenv(kCgroupAllowedSwapSpaceEnv);
      allowed_swap_env != nullptr) {
    m_swap_policy_.allowed_swap_space_percent = ParseAllowedSwapPercentEnv(
        allowed_swap_env, m_swap_policy_.allowed_swap_space_percent);
  }
  if (const char* concurrency_env = getenv(kCgroupOpConcurrencyEnv);
      concurrency_env != nullptr) {
    m_cgroup_op_concurrency_ =
        static_cast<uint32_t>(std::strtoul(concurrency_env, nullptr, 10));
  }
  if (m_cgroup_op_concurrency_ > 0) {
    if (const char* sem_name_env = getenv(kCgroupOpSemaphoreEnv);
        sem_name_env != nullptr && sem_name_env[0] != '\0') {
      m_cgroup_op_sem_name_ = sem_name_env;
      m_cgroup_op_sem_ = sem_open(m_cgroup_op_sem_name_.c_str(), 0);
      if (m_cgroup_op_sem_ == SEM_FAILED) {
        CRANE_WARN("Failed to open cgroup semaphore {}: {}",
                   m_cgroup_op_sem_name_, strerror(errno));
        m_cgroup_op_concurrency_ = 0;
      }
    }
  }
#ifdef CRANE_ENABLE_CGROUP_V2
  enum cg_setup_mode_t setup_mode;
  setup_mode = cgroup_setup_mode();
  switch (setup_mode) {
  case CGROUP_MODE_LEGACY:
    m_cg_version_ = CgConstant::CgroupVersion::CGROUP_V1;
    break;
  case CGROUP_MODE_HYBRID:
    m_cg_version_ = CgConstant::CgroupVersion::UNDEFINED;
    break;
  case CGROUP_MODE_UNIFIED:
    m_cg_version_ = CgConstant::CgroupVersion::CGROUP_V2;
    break;
  default:  // Cgroup Mode: Unknown
    break;
  }
#else
  m_cg_version_ = CgConstant::CgroupVersion::CGROUP_V1;
#endif

  using CgConstant::Controller;
  using CgConstant::GetControllerStringView;

  // TODO: Add cpuset controller when enabling cgroup cpuset management.
  if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V1) {
    void* handle = nullptr;
    controller_data info{};

    int ret = cgroup_get_all_controller_begin(&handle, &info);
    while (ret == 0) {
      if (info.name == GetControllerStringView(Controller::MEMORY_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0)
                ? ControllerFlags{Controller::MEMORY_CONTROLLER}
                : NO_CONTROLLER_FLAG;

      } else if (info.name ==
                 GetControllerStringView(Controller::CPUACCT_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0)
                ? ControllerFlags{Controller::CPUACCT_CONTROLLER}
                : NO_CONTROLLER_FLAG;

      } else if (info.name ==
                 GetControllerStringView(Controller::FREEZE_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0)
                ? ControllerFlags{Controller::FREEZE_CONTROLLER}
                : NO_CONTROLLER_FLAG;

      } else if (info.name ==
                 GetControllerStringView(Controller::BLOCK_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0)
                ? ControllerFlags{Controller::BLOCK_CONTROLLER}
                : NO_CONTROLLER_FLAG;

      } else if (info.name ==
                 GetControllerStringView(Controller::CPU_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0) ? ControllerFlags{Controller::CPU_CONTROLLER}
                                  : NO_CONTROLLER_FLAG;
      } else if (info.name ==
                 GetControllerStringView(Controller::DEVICES_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0)
                ? ControllerFlags{Controller::DEVICES_CONTROLLER}
                : NO_CONTROLLER_FLAG;
      } else if (info.name ==
                 GetControllerStringView(Controller::CPUSET_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0)
                ? ControllerFlags{Controller::CPUSET_CONTROLLER}
                : NO_CONTROLLER_FLAG;
      } else if (info.name ==
                 GetControllerStringView(Controller::PIDS_CONTROLLER)) {
        m_mounted_controllers_ |=
            (info.hierarchy != 0) ? ControllerFlags{Controller::PIDS_CONTROLLER}
                                  : NO_CONTROLLER_FLAG;
      }
      ret = cgroup_get_all_controller_next(&handle, &info);
    }

    if (handle != nullptr) {
      cgroup_get_all_controller_end(&handle);
    }

    ControllersMounted();

    if (ret != ECGEOF) {
      CRANE_WARN("Error iterating through cgroups mount information: {}\n",
                 cgroup_strerror(ret));
      return CraneErrCode::ERR_CGROUP;
    }
  } else if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V2) {
    // cgroup v2 don't use /proc/cgroups to manage controller.
    // Instead, we use root cgroup ("/") to check mounted controllers.
    cgroup* root = cgroup_new_cgroup("/");
    if (root == nullptr) {
      CRANE_WARN("Unable to construct new root cgroup object.");
      return CraneErrCode::ERR_CGROUP;
    }

    int ret = cgroup_get_cgroup(root);
    if (ret != 0) {
      CRANE_WARN("Error: root cgroup not exist.");
      return CraneErrCode::ERR_CGROUP;
    }

    // NOLINTBEGIN(bugprone-suspicious-stringview-data-usage)
    if ((cgroup_get_controller(
            root,
            GetControllerStringView(Controller::CPU_CONTROLLER_V2).data())) !=
        nullptr) {
      m_mounted_controllers_ |= ControllerFlags{Controller::CPU_CONTROLLER_V2};
    }
    if ((cgroup_get_controller(
            root, GetControllerStringView(Controller::MEMORY_CONTROLLER_V2)
                      .data())) != nullptr) {
      m_mounted_controllers_ |=
          ControllerFlags{Controller::MEMORY_CONTROLLER_V2};
    }
    if ((cgroup_get_controller(
            root, GetControllerStringView(Controller::CPUSET_CONTROLLER_V2)
                      .data())) != nullptr) {
      m_mounted_controllers_ |=
          ControllerFlags{Controller::CPUSET_CONTROLLER_V2};
    }
    if ((cgroup_get_controller(
            root,
            GetControllerStringView(Controller::IO_CONTROLLER_V2).data())) !=
        nullptr) {
      m_mounted_controllers_ |= ControllerFlags{Controller::IO_CONTROLLER_V2};
    }
    if ((cgroup_get_controller(
            root,
            GetControllerStringView(Controller::PIDS_CONTROLLER_V2).data())) !=
        nullptr) {
      m_mounted_controllers_ |= ControllerFlags{Controller::PIDS_CONTROLLER_V2};
    }
    // NOLINTEND(bugprone-suspicious-stringview-data-usage)

    ControllersMounted();

#ifdef CRANE_ENABLE_BPF
    libbpf_set_print(LibbpfPrintCallback);
#endif

    if (m_cgroup_v2_fast_path_enabled_) {
      auto backend =
          std::make_shared<CgroupV2FsBackend>(m_cgroup_v2_cleanup_mode_);
      if (backend->Probe(m_mounted_controllers_)) {
        m_v2_fs_backend_ = std::move(backend);
      } else {
        m_v2_fs_backend_.reset();
        CRANE_WARN(
            "Cgroup v2 fast path probe failed, falling back to libcgroup");
      }
    } else {
      m_v2_fs_backend_.reset();
      CRANE_INFO("Cgroup v2 fast path disabled by configuration");
    }

    // Pre-create standing pure-leaf /sys/fs/cgroup/crane/system (no
    // subtree_control) so exiting non-daemon supervisors can migrate out before
    // removing their own step_<id> tree.
    {
      std::error_code ec;
      const auto sys_leaf = CgConstant::kSystemCgPathPrefix /
                            CgConstant::kRootCgNamePrefix / "system";
      std::filesystem::create_directories(sys_leaf, ec);
      if (ec) {
        CRANE_WARN("Failed to pre-create standing cgroup leaf '{}': {}",
                   sys_leaf.string(), ec.message());
      }
    }

  } else {
    CRANE_WARN("Error Cgroup version is not supported");
    return CraneErrCode::ERR_CGROUP;
  }

  return CraneErrCode::SUCCESS;
}

void CgroupManager::ConfigureCgroupOpConcurrency(uint32_t concurrency) {
  m_cgroup_op_concurrency_ = concurrency;
  if (concurrency == 0) {
    unsetenv(kCgroupOpConcurrencyEnv);
    unsetenv(kCgroupOpSemaphoreEnv);
    return;
  }

  auto hostname_expt = util::os::GetHostname();
  std::string host_key = hostname_expt.has_value() ? hostname_expt.value()
                                                   : std::to_string(getpid());
  std::ranges::replace(host_key, '/', '_');
  m_cgroup_op_sem_name_ =
      fmt::format("/crane_cgroup_ops_{}_{}", host_key, getuid());
  m_cgroup_op_sem_ =
      sem_open(m_cgroup_op_sem_name_.c_str(), O_CREAT, 0600, concurrency);
  if (m_cgroup_op_sem_ == SEM_FAILED) {
    CRANE_WARN("Failed to create cgroup semaphore {} concurrency={}: {}",
               m_cgroup_op_sem_name_, concurrency, strerror(errno));
    m_cgroup_op_concurrency_ = 0;
    unsetenv(kCgroupOpConcurrencyEnv);
    unsetenv(kCgroupOpSemaphoreEnv);
    return;
  }

  setenv(kCgroupOpConcurrencyEnv, std::to_string(concurrency).c_str(), 1);
  setenv(kCgroupOpSemaphoreEnv, m_cgroup_op_sem_name_.c_str(), 1);
  CRANE_INFO(
      "Cgroup operation concurrency limit enabled: concurrency={} sem={}",
      concurrency, m_cgroup_op_sem_name_);
}

void CgroupManager::ConfigureCgroupV2FastPath(bool enabled) {
  m_cgroup_v2_fast_path_enabled_ = enabled;
  setenv(kCgroupV2FastPathEnv, enabled ? "1" : "0", 1);
}

void CgroupManager::ConfigureCgroupV2CleanupMode(std::string_view mode) {
  m_cgroup_v2_cleanup_mode_ = ParseCleanupMode(mode);
  setenv(kCgroupV2CleanupModeEnv,
         std::string(CleanupModeString(m_cgroup_v2_cleanup_mode_)).c_str(), 1);
}

void CgroupManager::ConfigurePidsMaxPerCpu(uint64_t pids_max_per_cpu) {
  m_pids_max_per_cpu_ = pids_max_per_cpu;
}

std::optional<uint64_t> ComputeCgroupPidsMax(double cpu_count,
                                             uint64_t pids_max_per_cpu) {
  // Linux kernel cgroup pids.max rejects values above PID_MAX_LIMIT (2^22 on
  // 64-bit systems) with -EINVAL.
  constexpr uint64_t kCgroupPidsMaxKernelLimit = 4194304;

  if (pids_max_per_cpu == 0) return std::nullopt;
  uint64_t limit = CgConstant::kCgMinPidsMax;
  if (std::isfinite(cpu_count) && cpu_count > 0.0) {
    const long double scaled =
        std::ceil(static_cast<long double>(cpu_count) *
                  static_cast<long double>(pids_max_per_cpu));
    if (scaled >= static_cast<long double>(kCgroupPidsMaxKernelLimit)) {
      return kCgroupPidsMaxKernelLimit;
    }
    limit = std::max(CgConstant::kCgMinPidsMax, static_cast<uint64_t>(scaled));
  }
  return limit;
}

void CgroupManager::ConfigureSwapPolicy(const CgroupSwapPolicy& policy) {
  m_swap_policy_.constrain_swap_space = policy.constrain_swap_space;
  m_swap_policy_.allowed_swap_space_percent =
      SanitizeAllowedSwapPercent(policy.allowed_swap_space_percent);
  setenv(kCgroupConstrainSwapSpaceEnv,
         m_swap_policy_.constrain_swap_space ? "1" : "0", 1);
  setenv(
      kCgroupAllowedSwapSpaceEnv,
      fmt::format("{:.17g}", m_swap_policy_.allowed_swap_space_percent).c_str(),
      1);
}

std::optional<uint64_t> ComputeCgroupSwapLimitBytes(
    uint64_t memory_bytes, uint64_t memory_sw_bytes,
    const CgroupSwapPolicy& policy) {
  if (!policy.constrain_swap_space || memory_bytes == 0) {
    return std::nullopt;
  }
  const uint64_t resource_swap =
      memory_sw_bytes > memory_bytes ? memory_sw_bytes - memory_bytes : 0;
  const double pct =
      SanitizeAllowedSwapPercent(policy.allowed_swap_space_percent);
  uint64_t config_swap = 0;
  if (pct >= 100.0) {
    config_swap = memory_bytes;
  } else if (pct > 0.0) {
    const long double scaled =
        std::floor((static_cast<long double>(memory_bytes) *
                    static_cast<long double>(pct)) /
                   100.0L);
    config_swap = static_cast<uint64_t>(scaled);
  }
  const uint64_t swap_bytes = std::max(resource_swap, config_swap);
  return std::min(swap_bytes,
                  std::numeric_limits<uint64_t>::max() - memory_bytes);
}

void CgroupManager::ShutdownCgroupV2FastPath() {
  if (!m_v2_fs_backend_) return;
  if (!m_v2_fs_backend_->DrainJanitor(std::chrono::seconds{5})) {
    CRANE_WARN("Cgroup v2 janitor did not drain during cgroup shutdown");
  }
  m_v2_fs_backend_.reset();
}

sem_t* CgroupManager::CgroupOpSemaphore() {
  if (m_cgroup_op_concurrency_ == 0) return SEM_FAILED;
  return m_cgroup_op_sem_;
}

void CgroupManager::ControllersMounted() {
  using namespace CgConstant;
  if (m_cg_version_ == CgroupVersion::CGROUP_V1) {
    if (!IsMounted(Controller::BLOCK_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for I/O statistics is not available.");
    }
    if (!IsMounted(Controller::FREEZE_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for process management is not available.");
    }
    if (!IsMounted(Controller::CPUACCT_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for CPU accounting is not available.");
    }
    if (!IsMounted(Controller::MEMORY_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for memory accounting is not available.");
    }
    if (!IsMounted(Controller::CPU_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for CPU is not available.");
    }
    if (!IsMounted(Controller::DEVICES_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for DEVICES is not available.");
    }
    if (!IsMounted(Controller::PIDS_CONTROLLER)) {
      CRANE_WARN("Cgroup controller for pids is not available.");
    }
  } else if (m_cg_version_ == CgroupVersion::CGROUP_V2) {
    if (!IsMounted(Controller::CPU_CONTROLLER_V2)) {
      CRANE_WARN("Cgroup controller for CPU is not available.");
    }
    if (!IsMounted(Controller::MEMORY_CONTROLLER_V2)) {
      CRANE_WARN("Cgroup controller for memory is not available.");
    }
    if (!IsMounted(Controller::CPUSET_CONTROLLER_V2)) {
      CRANE_WARN("Cgroup controller for cpuset is not available.");
    }
    if (!IsMounted(Controller::IO_CONTROLLER_V2)) {
      CRANE_WARN("Cgroup controller for I/O statistics is not available.");
    }
    if (!IsMounted(Controller::PIDS_CONTROLLER_V2)) {
      CRANE_WARN("Cgroup controller for pids is not available.");
    }
  }
}

/*
 * Initialize a controller for a given cgroup.
 *
 * Not designed for external users - extracted from CgroupManager::CreateOrOpen_
 * to reduce code duplication. return 0 on success, 1 on failure
 */
int CgroupManager::InitializeController_(struct cgroup& cgroup,
                                         CgConstant::Controller controller,
                                         bool required, bool has_cgroup,
                                         bool& changed_cgroup) {
  std::string_view controller_str =
      CgConstant::GetControllerStringView(controller);

  int err;

  if (!IsMounted(controller)) {
    if (required) {
      CRANE_WARN("Error - cgroup controller {} not mounted, but required.\n",
                 CgConstant::GetControllerStringView(controller));
      return 1;
    } else {
      CRANE_WARN("cgroup controller {} is not mounted but not required.",
                 CgConstant::GetControllerStringView(controller));
      return 0;
    }
  }

  struct cgroup_controller* p_raw_controller;
  if (!has_cgroup ||
      cgroup_get_controller(&cgroup, controller_str.data()) == nullptr) {
    changed_cgroup = true;
    if ((p_raw_controller = cgroup_add_controller(
             &cgroup, controller_str.data())) == nullptr) {
      CRANE_WARN("Unable to initialize cgroup {} controller.\n",
                 controller_str);
      return required ? 1 : 0;
    }

    // Try to turn on hierarchical memory accounting in V1.
    if (controller == CgConstant::Controller::MEMORY_CONTROLLER) {
      if ((err = cgroup_add_value_bool(p_raw_controller, "memory.use_hierarchy",
                                       true))) {
        CRANE_WARN("Unable to set hierarchical memory settings: {} {}\n", err,
                   cgroup_strerror(err));
      }
    }
  }

  return 0;
}

std::string CgroupManager::CgroupStrByJobId(job_id_t job_id) {
  return std::format("{}{}", CgConstant::kJobCgNamePrefix, job_id);
}

std::string CgroupManager::CgroupStrByStepId(const std::string& job_cg_name,
                                             step_id_t step_id,
                                             StepSubgroup subgroup) {
  std::string path = std::format("{}/{}{}", job_cg_name,
                                 CgConstant::kStepCgNamePrefix, step_id);
  switch (subgroup) {
  case StepSubgroup::None:
    break;
  case StepSubgroup::System:
    path += "/system";
    break;
  case StepSubgroup::User:
    path += "/user";
    break;
  }
  return path;
}

std::string CgroupManager::CgroupStrByTaskId(const std::string& job_cg_name,
                                             step_id_t step_id,
                                             task_id_t task_id) {
  return std::format("{}/{}{}", CgroupStrByStepId(job_cg_name, step_id),
                     CgConstant::kTaskCgNamePrefix, task_id);
}

std::string CgroupManager::CgroupStrByParsedIds(const CgroupStrParsedIds& ids) {
  const auto& [job_id_opt, step_id_opt, subgroup, task_id_opt, is_overflow] =
      ids;
  CRANE_ASSERT(job_id_opt.has_value());
  std::string job_cg_name = is_overflow
                                ? std::string(CgConstant::kOverflowCgName) +
                                      "/" + CgroupStrByJobId(job_id_opt.value())
                                : CgroupStrByJobId(job_id_opt.value());
  if (!step_id_opt) return job_cg_name;
  auto path = CgroupStrByStepId(job_cg_name, *step_id_opt, subgroup);
  if (task_id_opt)
    path += std::format("/{}{}", CgConstant::kTaskCgNamePrefix, *task_id_opt);
  return path;
}

CgroupStrParsedIds CgroupManager::ParseIdsFromCgroupStr_(
    const std::string& cgroup_str) {
  // Pattern now includes optional system/user suffix for step:
  // [overflow/]job_{job_id}[/step_{step_id}[/system|user[/task_{task_id}]]]
  static const auto cg_pattern_str = std::format(
      R"(.*{}(\d+)(?:\/{}(\d+)(?:\/(system|user)(?:\/{}(\d+))?)?)?)",
      CgConstant::kJobCgNamePrefix, CgConstant::kStepCgNamePrefix,
      CgConstant::kTaskCgNamePrefix);
  static const LazyRE2 cg_pattern(cg_pattern_str.c_str());
  std::optional<job_id_t> job_id;
  std::optional<step_id_t> step_id;
  std::optional<task_id_t> task_id;
  std::optional<std::string> system_or_user;
  if (!RE2::FullMatch(cgroup_str, *cg_pattern, &job_id, &step_id,
                      &system_or_user, &task_id))
    return {};

  StepSubgroup subgroup = StepSubgroup::None;
  if (system_or_user) {
    subgroup =
        *system_or_user == "system" ? StepSubgroup::System : StepSubgroup::User;
  }
  const bool is_overflow =
      cgroup_str.find(std::string(CgConstant::kOverflowCgName) + "/") !=
      std::string::npos;
  return {job_id, step_id, subgroup, task_id, is_overflow};
}

CgroupStrParsedIds CgroupManager::ParseIdsFromProcCgroupLine(
    const std::string& line) {
  // /proc/<pid>/cgroup lines have the format "<id>:<controllers>:<path>".
  // Anchor on the procfs header and the /crane/ root prefix so unrelated paths
  // (e.g. /system.slice/job_42 or paths containing ':') cannot match and nested
  // container subpaths like /crane/job_42/<cid>/job_99 always resolve to 42.
  static const LazyRE2 proc_header_pattern(R"(\d+:[^:]*:(/.*))");
  std::string cg_path;
  if (!RE2::FullMatch(line, *proc_header_pattern, &cg_path)) {
    return {};
  }

  static const std::string root_prefix =
      std::format("/{}/", CgConstant::kRootCgNamePrefix);
  if (!cg_path.starts_with(root_prefix)) {
    return {};
  }
  const std::string rel_path = cg_path.substr(root_prefix.size());

  static const auto native_pattern_str = std::format(
      R"((?:({})\/)?{}(\d+)(?:\/{}(\d+)(?:\/(system|user)(?:\/{}(\d+))?)?)?)",
      CgConstant::kOverflowCgName, CgConstant::kJobCgNamePrefix,
      CgConstant::kStepCgNamePrefix, CgConstant::kTaskCgNamePrefix);
  static const LazyRE2 native_pattern(native_pattern_str.c_str());
  std::optional<std::string> overflow;
  std::optional<job_id_t> job_id;
  std::optional<step_id_t> step_id;
  std::optional<std::string> system_or_user;
  std::optional<task_id_t> task_id;
  if (RE2::FullMatch(rel_path, *native_pattern, &overflow, &job_id, &step_id,
                     &system_or_user, &task_id)) {
    StepSubgroup subgroup = StepSubgroup::None;
    if (system_or_user) {
      subgroup = *system_or_user == "system" ? StepSubgroup::System
                                             : StepSubgroup::User;
    }
    return {job_id, step_id, subgroup, task_id, overflow.has_value()};
  }

  // Container processes run in runtime-created child cgroups under
  // /crane/[overflow/]job_<id>/<container_id>[/...] rather than step/task dirs.
  static const auto container_pattern_str =
      std::format(R"((?:({})\/)?{}(\d+)\/[^/\s]+(?:\/.*)?)",
                  CgConstant::kOverflowCgName, CgConstant::kJobCgNamePrefix);
  static const LazyRE2 container_pattern(container_pattern_str.c_str());
  overflow.reset();
  job_id.reset();
  if (!RE2::FullMatch(rel_path, *container_pattern, &overflow, &job_id) ||
      !job_id.has_value()) {
    return {};
  }
  return {job_id, std::nullopt, StepSubgroup::None, std::nullopt,
          overflow.has_value()};
}

bool CgroupManager::CollectCgroupTreeProcs(const std::filesystem::path& root,
                                           std::set<pid_t>* pids) {
  std::error_code ec;
  if (!std::filesystem::exists(root, ec)) {
    return !ec;
  }

  std::vector<std::filesystem::path> stack{root};
  while (!stack.empty()) {
    auto dir = std::move(stack.back());
    stack.pop_back();

    const auto procs_path = dir / "cgroup.procs";
    const int fd =
        ::open(procs_path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) {
      const int err = errno;
      if (err == ENOENT || err == ENODEV) {
        if (dir != root) continue;
        std::error_code exists_ec;
        if (!std::filesystem::exists(root, exists_ec) && !exists_ec) {
          continue;
        }
      }
      CRANE_ERROR("Failed to open {}: {}", procs_path.string(), strerror(err));
      return false;
    }

    std::string content;
    char buf[4096];
    int read_err = 0;
    while (true) {
      const ssize_t n = ::read(fd, buf, sizeof(buf));
      if (n > 0) {
        content.append(buf, static_cast<size_t>(n));
        continue;
      }
      if (n == 0) break;
      if (errno == EINTR) continue;
      read_err = errno;
      break;
    }
    ::close(fd);

    if (read_err != 0) {
      if (read_err == ENOENT || read_err == ENODEV) {
        if (dir != root) continue;
        std::error_code exists_ec;
        if (!std::filesystem::exists(root, exists_ec) && !exists_ec) {
          continue;
        }
      }
      CRANE_ERROR("Failed to read {}: {}", procs_path.string(),
                  strerror(read_err));
      return false;
    }

    std::istringstream iss(content);
    pid_t pid = 0;
    while (iss >> pid) {
      if (pids != nullptr) pids->insert(pid);
    }

    std::error_code iter_ec;
    std::filesystem::directory_iterator it(dir, iter_ec);
    if (iter_ec) {
      if (iter_ec == std::errc::no_such_file_or_directory) {
        continue;
      }
      CRANE_ERROR("Failed to iterate cgroup directory {}: {}", dir.string(),
                  iter_ec.message());
      return false;
    }

    const std::filesystem::directory_iterator end;
    while (it != end) {
      std::error_code entry_ec;
      const auto st = it->symlink_status(entry_ec);
      if (entry_ec) {
        if (entry_ec != std::errc::no_such_file_or_directory) {
          CRANE_ERROR("Failed to stat cgroup entry {}: {}", it->path().string(),
                      entry_ec.message());
          return false;
        }
      } else if (std::filesystem::is_directory(st)) {
        stack.push_back(it->path());
      }
      it.increment(iter_ec);
      if (iter_ec) {
        if (iter_ec == std::errc::no_such_file_or_directory) {
          break;
        }
        CRANE_ERROR("Failed to traverse cgroup directory {}: {}", dir.string(),
                    iter_ec.message());
        return false;
      }
    }
  }
  return true;
}

/**
 * @brief Create or open cgroup for task, not guarantee cg spec exists.
 * @param cgroup_str cgroup path string to create or open.
 * @param preferred_controllers bitset of the controllers we would prefer.
 * @param required_controllers bitset of the controllers which are required.
 * @param retrieve retrieve existing cgroup instead creating new one.
 * @return unique_ptr to CgroupInterface, null if failed.
 */
std::unique_ptr<CgroupInterface> CgroupManager::CreateOrOpen_(
    const std::string& cgroup_str, ControllerFlags preferred_controllers,
    ControllerFlags required_controllers, bool retrieve) {
  using CgConstant::Controller;
  using CgConstant::GetControllerStringView;

  auto op_begin = std::chrono::steady_clock::now();
  CgroupOpGate gate;
  CRANE_TRACE_SCOPE_NAMED(create_span, "cgroup/create_or_open");
  SetCgroupSpanAttrs(create_span, cgroup_str,
                     preferred_controllers | required_controllers);
  create_span.SetAttribute("retrieve", retrieve);
  create_span.SetAttribute("gate_wait_ms", gate.WaitMs());

  // Full cgroup name = RootCgNamePrefix / cgroup_str;
  std::string full_cg_name = CgConstant::kRootCgNamePrefix + "/" + cgroup_str;

  bool changed_cgroup = false;
  struct cgroup* native_cgroup = cgroup_new_cgroup(full_cg_name.c_str());
  if (native_cgroup == nullptr) {
    CRANE_WARN("Unable to construct new cgroup object.\n");
    create_span.SetStatus(crane::StatusCode::kError, "new_cgroup_failed");
    return nullptr;
  }
  absl::Cleanup free_native_on_err = [&] {
    if (native_cgroup != nullptr) {
      cgroup_free(&native_cgroup);
    }
  };

  // Make sure all required controllers are in preferred controllers:
  preferred_controllers |= required_controllers;

  // Try to fill in the struct cgroup from /proc, if it exists.
  bool has_cgroup = retrieve;
  // FIXME: Might have problem here for remaining cgroups.
  if (retrieve && ECGROUPNOTEXIST == cgroup_get_cgroup(native_cgroup)) {
    return nullptr;
  }
  // Work through the various controllers.

  if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V1) {
    //  if ((preferred_controllers & Controller::CPUACCT_CONTROLLER) &&
    //      initialize_controller(
    //          *native_cgroup, Controller::CPUACCT_CONTROLLER,
    //          required_controllers & Controller::CPUACCT_CONTROLLER,
    //          has_cgroup, changed_cgroup)) {
    //    return nullptr;
    //  }
    if ((preferred_controllers & Controller::MEMORY_CONTROLLER) &&
        InitializeController_(
            *native_cgroup, Controller::MEMORY_CONTROLLER,
            required_controllers & Controller::MEMORY_CONTROLLER, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::FREEZE_CONTROLLER) &&
        InitializeController_(
            *native_cgroup, Controller::FREEZE_CONTROLLER,
            required_controllers & Controller::FREEZE_CONTROLLER, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::BLOCK_CONTROLLER) &&
        InitializeController_(
            *native_cgroup, Controller::BLOCK_CONTROLLER,
            required_controllers & Controller::BLOCK_CONTROLLER, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::CPU_CONTROLLER) &&
        InitializeController_(*native_cgroup, Controller::CPU_CONTROLLER,
                              required_controllers & Controller::CPU_CONTROLLER,
                              has_cgroup, changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::DEVICES_CONTROLLER) &&
        InitializeController_(
            *native_cgroup, Controller::DEVICES_CONTROLLER,
            required_controllers & Controller::DEVICES_CONTROLLER, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::CPUSET_CONTROLLER) &&
        InitializeController_(
            *native_cgroup, Controller::CPUSET_CONTROLLER,
            required_controllers & Controller::CPUSET_CONTROLLER, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::PIDS_CONTROLLER) &&
        InitializeController_(
            *native_cgroup, Controller::PIDS_CONTROLLER,
            required_controllers & Controller::PIDS_CONTROLLER, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
  } else if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V2) {
    if ((preferred_controllers & Controller::CPU_CONTROLLER_V2) &&
        InitializeController_(
            *native_cgroup, Controller::CPU_CONTROLLER_V2,
            required_controllers & Controller::CPU_CONTROLLER_V2, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::MEMORY_CONTROLLER_V2) &&
        InitializeController_(
            *native_cgroup, Controller::MEMORY_CONTROLLER_V2,
            required_controllers & Controller::MEMORY_CONTROLLER_V2, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::IO_CONTROLLER_V2) &&
        InitializeController_(
            *native_cgroup, Controller::IO_CONTROLLER_V2,
            required_controllers & Controller::IO_CONTROLLER_V2, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::CPUSET_CONTROLLER_V2) &&
        InitializeController_(
            *native_cgroup, Controller::CPUSET_CONTROLLER_V2,
            required_controllers & Controller::CPUSET_CONTROLLER_V2, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
    if ((preferred_controllers & Controller::PIDS_CONTROLLER_V2) &&
        InitializeController_(
            *native_cgroup, Controller::PIDS_CONTROLLER_V2,
            required_controllers & Controller::PIDS_CONTROLLER_V2, has_cgroup,
            changed_cgroup)) {
      return nullptr;
    }
  }

  int err;
  if (!has_cgroup) {
    auto create_native_begin = std::chrono::steady_clock::now();
    CRANE_TRACE_CHILD_NAMED(native_span, create_span, "cgroup/create_native");
    SetCgroupSpanAttrs(native_span, cgroup_str,
                       preferred_controllers | required_controllers);
    if ((err = cgroup_create_cgroup(native_cgroup, 0))) {
      // Only record at D_ALWAYS if any cgroup mounts are available.
      CRANE_WARN(
          "Unable to create cgroup {}. Cgroup functionality will not work:"
          "{} {}",
          full_cg_name.c_str(), err, cgroup_strerror(err));
      native_span.SetAttribute("libcgroup_errno", err);
      native_span.SetAttribute("elapsed_ms", MsSince(create_native_begin));
      native_span.SetStatus(crane::StatusCode::kError, "create_native_failed");
      create_span.SetAttribute("libcgroup_errno", err);
      create_span.SetAttribute("elapsed_ms", MsSince(op_begin));
      create_span.SetStatus(crane::StatusCode::kError, "create_failed");
      return nullptr;
    }
    native_span.SetAttribute("libcgroup_errno", 0);
    native_span.SetAttribute("elapsed_ms", MsSince(create_native_begin));
  } else if (changed_cgroup && (err = cgroup_modify_cgroup(native_cgroup))) {
    CRANE_WARN(
        "Unable to modify cgroup {}. Some cgroup functionality may not work: "
        "{} {}",
        full_cg_name.c_str(), err, cgroup_strerror(err));
    create_span.SetAttribute("libcgroup_errno", err);
  }

  if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V1) {
    create_span.SetAttribute("elapsed_ms", MsSince(op_begin));
    return std::make_unique<CgroupV1>(full_cg_name,
                                      std::exchange(native_cgroup, nullptr));
  }

  if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V2) {
    // For cgroup v2, we need save the inode. Full path is generated for stat().
    struct stat cgroup_stat{};
    std::filesystem::path full_cg_path =
        CgConstant::kSystemCgPathPrefix / full_cg_name;
    if (stat(full_cg_path.c_str(), &cgroup_stat) != 0) {
      CRANE_ERROR("Cgroup {} created but stat failed: {}", full_cg_name,
                  std::strerror(errno));
      create_span.SetAttribute("errno", errno);
      create_span.SetAttribute("elapsed_ms", MsSince(op_begin));
      create_span.SetStatus(crane::StatusCode::kError, "stat_failed");
      return nullptr;
    }

    create_span.SetAttribute("elapsed_ms", MsSince(op_begin));
    return std::make_unique<CgroupV2>(full_cg_name,
                                      std::exchange(native_cgroup, nullptr),
                                      cgroup_stat.st_ino);
  }

  CRANE_WARN("Unable to create cgroup {}. Cgroup version is not supported",
             full_cg_name);
  create_span.SetAttribute("elapsed_ms", MsSince(op_begin));
  create_span.SetStatus(crane::StatusCode::kError,
                        "unsupported_cgroup_version");
  return nullptr;
}

std::unique_ptr<CgroupInterface> CgroupManager::CreateOrOpenV2Fast_(
    const std::string& cgroup_str, ControllerFlags preferred_controllers,
    ControllerFlags required_controllers, bool retrieve) {
  if (!m_v2_fs_backend_) return nullptr;

  auto op_begin = std::chrono::steady_clock::now();
  CgroupOpGate gate;
  ControllerFlags controllers = preferred_controllers | required_controllers;
  CRANE_TRACE_SCOPE_NAMED(create_span, "cgroup/create_or_open");
  SetCgroupSpanAttrs(create_span, cgroup_str, controllers);
  create_span.SetAttribute("retrieve", retrieve);
  create_span.SetAttribute("fast_path", true);
  create_span.SetAttribute("gate_wait_ms", gate.WaitMs());

  std::string full_cg_name = CgConstant::kRootCgNamePrefix + "/" + cgroup_str;
  auto result =
      m_v2_fs_backend_->CreateOrOpen(full_cg_name, controllers, retrieve);
  create_span.SetAttribute("elapsed_ms", MsSince(op_begin));
  if (!result.has_value()) {
    create_span.SetStatus(crane::StatusCode::kError, "v2_fast_create_failed");
    return nullptr;
  }

  create_span.SetAttribute("created", result->created);
  create_span.SetAttribute("inode", static_cast<int64_t>(result->inode));
  return std::make_unique<CgroupV2>(full_cg_name, nullptr, result->inode,
                                    m_v2_fs_backend_);
}

CraneExpected<std::unique_ptr<CgroupInterface>>
CgroupManager::AllocateAndGetCgroup(
    const std::string& cgroup_str,
    const crane::grpc::ResourceInNodeV3& resource, bool recover,
    std::uint64_t min_mem, CgroupLevel level) {
  // NOLINTBEGIN(readability-suspicious-call-argument)
  std::unique_ptr<CgroupInterface> cg_unique_ptr{nullptr};
  if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V1) {
    const bool is_int_job =
        level == CgroupLevel::JOB && !resource.cpu_ids().empty();
    cg_unique_ptr = CreateOrOpen_(
        cgroup_str,
        is_int_job ? CG_V1_INT_JOB_CONTROLLERS : CG_V1_BASE_CONTROLLERS,
        NO_CONTROLLER_FLAG, recover);
  } else if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V2) {
    if (m_v2_fs_backend_) {
      cg_unique_ptr = CreateOrOpenV2Fast_(
          cgroup_str, CG_V2_REQUIRED_CONTROLLERS, NO_CONTROLLER_FLAG, recover);
    } else {
      cg_unique_ptr = CreateOrOpen_(cgroup_str, CG_V2_REQUIRED_CONTROLLERS,
                                    NO_CONTROLLER_FLAG, recover);
    }
  } else {
    CRANE_WARN("cgroup version is not supported.");
  }
  // NOLINTEND(readability-suspicious-call-argument)

  // If cgroup create/open is failed, fail fast.
  if (cg_unique_ptr == nullptr)
    return std::unexpected(CraneErrCode::ERR_CGROUP);

  // Recovery only reopens the cgroup. Existing resource limits and BPF
  // attachments/storage survive the daemon and need no per-cgroup replay.
  if (recover) return cg_unique_ptr;

  ResourceInNodeV3 res_v3(resource);
  if (min_mem != 0) {
    if (res_v3.GetMemoryBytes() < min_mem) {
      CRANE_WARN(
          "Cgroup {} memory limit is smaller than min_mem, set to min_mem",
          cgroup_str);
      res_v3.SetMemoryBytes(min_mem);
      res_v3.SetMemorySwBytes(std::max(res_v3.GetMemorySwBytes(), min_mem));
    }
  }

  CRANE_TRACE("Setting cgroup {}. CPU: {:.2f}, Mem: {:.2f} MB, Gres: {}.",
              cgroup_str, static_cast<double>(res_v3.GetCpuSet().cpu_count),
              res_v3.GetMemoryBytes() / (1024.0 * 1024.0),
              util::ReadableDresInNode(res_v3.GetGres()));

  auto set_resource_begin = std::chrono::steady_clock::now();
  CRANE_TRACE_SCOPE_NAMED(resource_span, "cgroup/set_resource");
  SetCgroupSpanAttrs(resource_span, cgroup_str);
  resource_span.SetAttribute("cpu_count",
                             static_cast<double>(res_v3.GetCpuSet().cpu_count));
  resource_span.SetAttribute("mem_bytes",
                             static_cast<int64_t>(res_v3.GetMemoryBytes()));
  const bool apply_device_policy = level != CgroupLevel::TASK;
  const bool write_cpuset = level != CgroupLevel::TASK || !IsCgV2();
  bool ok = ResourceInNodeV3Allocator::Allocate(
      res_v3, cg_unique_ptr.get(), apply_device_policy, write_cpuset);
  if (ok && level == CgroupLevel::JOB) {
    if (auto pids_max = ComputeCgroupPidsMax(
            static_cast<double>(res_v3.GetCpuSet().cpu_count),
            m_pids_max_per_cpu_)) {
      ok &= cg_unique_ptr->SetPidsMax(*pids_max);
    }
  }
  resource_span.SetAttribute("elapsed_ms", MsSince(set_resource_begin));
  if (!ok)
    resource_span.SetStatus(crane::StatusCode::kError, "set_resource_failed");

  if (ok) return std::move(cg_unique_ptr);
  return std::unexpected(CraneErrCode::ERR_CGROUP);
}

CraneExpected<std::unique_ptr<CgroupInterface>>
CgroupManager::CreateOrOpenCgroup(const std::string& cgroup_str,
                                  bool retrieve) {
  std::unique_ptr<CgroupInterface> cg_unique_ptr{nullptr};
  if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V1) {
    cg_unique_ptr = CreateOrOpen_(cgroup_str, CG_V1_BASE_CONTROLLERS,
                                  NO_CONTROLLER_FLAG, retrieve);
  } else if (GetCgroupVersion() == CgConstant::CgroupVersion::CGROUP_V2) {
    if (m_v2_fs_backend_) {
      cg_unique_ptr = CreateOrOpenV2Fast_(
          cgroup_str, CG_V2_REQUIRED_CONTROLLERS, NO_CONTROLLER_FLAG, retrieve);
    } else {
      cg_unique_ptr = CreateOrOpen_(cgroup_str, CG_V2_REQUIRED_CONTROLLERS,
                                    NO_CONTROLLER_FLAG, retrieve);
    }
  } else {
    CRANE_WARN("cgroup version is not supported.");
  }
  if (cg_unique_ptr == nullptr) {
    return std::unexpected(CraneErrCode::ERR_CGROUP);
  }
  return cg_unique_ptr;
}

CraneErrCode CgroupManager::SetCgroupResource(
    CgroupInterface* cg, const crane::grpc::ResourceInNodeV3& resource,
    std::uint64_t min_mem) {
  auto begin_time = std::chrono::steady_clock::now();
  CRANE_TRACE_SCOPE_NAMED(resource_span, "cgroup/set_resource");
  if (cg != nullptr) SetCgroupSpanAttrs(resource_span, cg->CgroupName());
  ResourceInNodeV3 res_v3(resource);
  if (min_mem != 0) {
    if (res_v3.GetMemoryBytes() < min_mem) {
      CRANE_WARN(
          "Cgroup {} memory limit is smaller than min_mem, set to min_mem",
          cg->CgroupName());
      res_v3.SetMemoryBytes(min_mem);
      res_v3.SetMemorySwBytes(std::max(res_v3.GetMemorySwBytes(), min_mem));
    }
  }

  CRANE_TRACE("Setting cgroup {}. CPU: {:.2f}, Mem: {:.2f} MB, Gres: {}.",
              cg->CgroupName(),
              static_cast<double>(res_v3.GetCpuSet().cpu_count),
              res_v3.GetMemoryBytes() / (1024.0 * 1024.0),
              util::ReadableDresInNode(res_v3.GetGres()));

  bool ok = ResourceInNodeV3Allocator::Allocate(res_v3, cg);

  resource_span.SetAttribute("cpu_count",
                             static_cast<double>(res_v3.GetCpuSet().cpu_count));
  resource_span.SetAttribute("mem_bytes",
                             static_cast<int64_t>(res_v3.GetMemoryBytes()));
  resource_span.SetAttribute("elapsed_ms", MsSince(begin_time));
  if (ok) return CraneErrCode::SUCCESS;
  resource_span.SetStatus(crane::StatusCode::kError, "set_resource_failed");
  return CraneErrCode::ERR_CGROUP;
}

CgroupPathInfo CgroupManager::MakeCgroupPathInfo(job_id_t job_id,
                                                 const CpuSet& cpu_set) {
  CgroupPathInfo info;
  auto job_name = CgroupStrByJobId(job_id);

  if (IsCgV2()) {
    // v2 unified hierarchy: overflow layer needed for cpuset inheritance
    info.cg_str =
        cpu_set.IsInteger()
            ? job_name
            : std::string(CgConstant::kOverflowCgName) + "/" + job_name;
    // v2 doesn't need separate cpuset migration
    info.cpuset_cg_str = "";
  } else {
    // v1 separated hierarchies: no overflow layer in cpu/mem/devices
    info.cg_str = job_name;
    // cpuset is managed separately; overflow jobs migrate to crane/overflow
    info.cpuset_cg_str = cpu_set.IsInteger()
                             ? job_name
                             : std::string(CgConstant::kOverflowCgName);
  }

  return info;
}

CraneExpected<std::unique_ptr<CgroupInterface>>
CgroupManager::AllocateAndGetCgroupForJob(
    job_id_t job_id, const crane::grpc::ResourceInNodeV3& resource,
    bool recover, std::uint64_t min_mem) {
  ResourceInNodeV3 res_v3(resource);
  const auto& cpu_set = res_v3.GetCpuSet();

  auto path_info = MakeCgroupPathInfo(job_id, cpu_set);

  auto result = AllocateAndGetCgroup(path_info.cg_str, resource, recover,
                                     min_mem, CgroupLevel::JOB);

  return result;
}

bool CgroupManager::IsCranedRecoveryCandidate(const CgroupStrParsedIds& ids) {
  const auto& [job, step, subgroup, task, overflow] = ids;
  return job.has_value() && !task.has_value() &&
         (!step.has_value() || subgroup != StepSubgroup::None);
}

// Scan all cgroups (jobs, steps, tasks) with overflow detection via path.
// ParseIdsFromCgroupStr_ sets the overflow flag based on path content.
std::set<CgroupStrParsedIds> CgroupManager::GetIdsFromCgroupV1_(
    CgConstant::Controller controller) {
  void* handle = nullptr;
  cgroup_file_info info{};
  std::set<CgroupStrParsedIds> ids;

  const char* controller_str =
      CgConstant::GetControllerStringView(controller).data();

  // First pass: scan crane/ at depth 1
  int base_level;
  int ret = cgroup_walk_tree_begin(controller_str,
                                   CgConstant::kRootCgNamePrefix.c_str(), 0,
                                   &handle, &info, &base_level);
  while (ret == 0) {
    if (info.type == cgroup_file_type::CGROUP_FILE_TYPE_DIR) {
      // ParseIdsFromCgroupStr_ detects overflow from path automatically
      auto parsed_ids = ParseIdsFromCgroupStr_(info.path);
      auto job_id_opt = std::get<CgConstant::kParsedJobIdIdx>(parsed_ids);
      if (job_id_opt.has_value()) ids.emplace(parsed_ids);
    }
    ret = cgroup_walk_tree_next(0, &handle, &info, base_level);
  }
  if (handle != nullptr) cgroup_walk_tree_end(&handle);
  return ids;
}

std::set<CgroupStrParsedIds> CgroupManager::GetIdsFromCgroupV2_(
    const std::filesystem::path& root_cgroup_path) {
  std::set<CgroupStrParsedIds> ids;

  // If the directory not existed, return an empty set.
  if (!std::filesystem::exists(root_cgroup_path)) return ids;

  std::vector<std::filesystem::path> subdirs;

  // First pass: scan root for INT jobs, collect unrecognized subdirs
  try {
    for (const auto& it :
         std::filesystem::recursive_directory_iterator(root_cgroup_path)) {
      if (it.is_directory()) {
        // Use relative path so ParseIdsFromCgroupStr_ can detect overflow/
        auto rel_path =
            std::filesystem::relative(it.path(), root_cgroup_path).string();
        auto parsed_ids = ParseIdsFromCgroupStr_(rel_path);
        auto job_id_opt = std::get<CgConstant::kParsedJobIdIdx>(parsed_ids);
        if (job_id_opt.has_value()) ids.emplace(parsed_ids);
      }
    }
  } catch (const std::filesystem::filesystem_error& e) {
    CRANE_ERROR("Error: {}", e.what());
  }
  return ids;
}

Common::EnvMap CgroupManager::GetResourceEnvMapByResInNode(
    const crane::grpc::ResourceInNodeV3& res_in_node) {
  std::unordered_map env_map =
      DeviceManager::GetDevEnvMapByResInNode(res_in_node.gres());

  env_map.emplace(
      "CRANE_MEM_PER_NODE",
      std::format("{}M", res_in_node.memory_bytes() / (1024ULL * 1024ULL)));

  return env_map;
}

void CgroupManager::KillAndDestroyCgroup(
    std::unique_ptr<CgroupInterface> cgroup) {
  if (cgroup == nullptr) return;

  const auto cgroup_name = cgroup->CgroupName();
  const auto cgroup_path = cgroup->CgroupPath().string();
  CRANE_TRACE("Destroying cgroup {}.", cgroup_path);

  // Queue fatal SIGKILL first, then unconditionally thaw root and descendants
  // so frozen processes can never survive unkillable or wedge node cleanup.
  (void)cgroup->KillAllProcesses(SIGKILL);
  ThawCgroupTreeBestEffort(cgroup->CgroupPath());

  int cnt = 0;
  while (true) {
    if (cgroup->Empty()) break;
    if (cnt >= 5) {
      CRANE_ERROR(
          "Couldn't kill the processes in cgroup {} after {} times. "
          "Skipping it.",
          cgroup_name, cnt);
      break;
    }

    cgroup->KillAllProcesses(SIGKILL);
    ++cnt;
    std::this_thread::sleep_for(std::chrono::milliseconds{100});
  }

  cgroup->Destroy();
  CRANE_DEBUG("Cgroup {} destroyed.", cgroup_path);
}

namespace {

bool WriteProcsFile_(const std::filesystem::path& procs_path,
                     std::string_view pid_str) {
  int fd = -1;
  while (true) {
    fd = ::open(procs_path.c_str(), O_WRONLY | O_CLOEXEC);
    if (fd >= 0) break;
    if (errno == EINTR) continue;
    CRANE_WARN("Failed to open cgroup.procs '{}': {}", procs_path.string(),
               std::strerror(errno));
    return false;
  }
  size_t written = 0;
  while (written < pid_str.size()) {
    const ssize_t n =
        ::write(fd, pid_str.data() + written, pid_str.size() - written);
    if (n > 0) {
      written += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    CRANE_WARN("Failed to write '{}' to '{}': {}", pid_str, procs_path.string(),
               std::strerror(n < 0 ? errno : EIO));
    ::close(fd);
    return false;
  }
  ::close(fd);
  return true;
}

std::vector<std::filesystem::path> CollectV1BaseMountPoints_() {
  using CgConstant::Controller;
  constexpr Controller kBaseControllers[] = {
      Controller::CPU_CONTROLLER,    Controller::CPUACCT_CONTROLLER,
      Controller::MEMORY_CONTROLLER, Controller::FREEZE_CONTROLLER,
      Controller::BLOCK_CONTROLLER,  Controller::DEVICES_CONTROLLER,
      Controller::PIDS_CONTROLLER,
  };
  std::vector<std::filesystem::path> mounts;
  std::set<std::string> seen;
  for (Controller ctrl : kBaseControllers) {
    if (!CgroupManager::IsMounted(ctrl)) continue;
    char* mount_point = nullptr;
    if (cgroup_get_subsys_mount_point(
            CgConstant::GetControllerStringView(ctrl).data(), &mount_point) ==
            0 &&
        mount_point != nullptr) {
      std::string mp{mount_point};
      std::free(mount_point);
      if (seen.insert(mp).second) {
        mounts.emplace_back(std::move(mp));
      }
    }
  }
  return mounts;
}

void KillPidsInCgroupTree_(const std::filesystem::path& root, int sig) {
  std::set<pid_t> pids;
  if (!CgroupManager::CollectCgroupTreeProcs(root, &pids)) return;
  const pid_t self = getpid();
  for (pid_t pid : pids) {
    if (pid > 0 && pid != self) {
      (void)::kill(pid, sig);
    }
  }
}

void RemoveCgroupSubtreeBottomUp_(const std::filesystem::path& root) {
  std::error_code ec;
  if (!std::filesystem::exists(root, ec) || ec) return;
  std::vector<std::filesystem::path> dirs;
  for (std::filesystem::recursive_directory_iterator
           it(root, std::filesystem::directory_options::skip_permission_denied,
              ec),
       end;
       it != end && !ec; it.increment(ec)) {
    std::error_code dir_ec;
    if (it->is_directory(dir_ec) && !dir_ec) {
      dirs.push_back(it->path());
    }
  }
  std::sort(dirs.begin(), dirs.end(), [](const auto& a, const auto& b) {
    return a.native().size() > b.native().size();
  });
  for (const auto& dir : dirs) {
    std::error_code rm_ec;
    std::filesystem::remove(dir, rm_ec);
  }
  std::error_code rm_ec;
  std::filesystem::remove(root, rm_ec);
}

void CleanSingleSubgroupDir_(const std::filesystem::path& dir_path,
                             bool kill_before_thaw,
                             const std::filesystem::path& thaw_path = {}) {
  std::error_code ec;
  if (!std::filesystem::exists(dir_path, ec) || ec) return;

  if (kill_before_thaw) {
    const auto& effective_thaw = thaw_path.empty() ? dir_path : thaw_path;
    KillPidsInCgroupTree_(dir_path, SIGKILL);
    CgroupManager::ThawCgroupTreeBestEffort(effective_thaw);
    for (int attempt = 0; attempt < 25; ++attempt) {
      std::set<pid_t> pids;
      if (CgroupManager::CollectCgroupTreeProcs(dir_path, &pids) &&
          pids.empty()) {
        break;
      }
      if (attempt > 0 && attempt % 5 == 0) {
        KillPidsInCgroupTree_(dir_path, SIGKILL);
        CgroupManager::ThawCgroupTreeBestEffort(effective_thaw);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds{20});
    }
  } else {
    // Unfrozen system subgroup: briefly poll for natural exit (e.g. bindfs
    // FUSE daemons exiting after fusermount3 -u), then fallback SIGKILL.
    bool empty = false;
    for (int attempt = 0; attempt < 25; ++attempt) {
      std::set<pid_t> pids;
      if (CgroupManager::CollectCgroupTreeProcs(dir_path, &pids) &&
          pids.empty()) {
        empty = true;
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds{20});
    }
    if (!empty) {
      KillPidsInCgroupTree_(dir_path, SIGKILL);
      for (int attempt = 0; attempt < 15; ++attempt) {
        std::set<pid_t> pids;
        if (CgroupManager::CollectCgroupTreeProcs(dir_path, &pids) &&
            pids.empty()) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds{20});
      }
    }
  }

  RemoveCgroupSubtreeBottomUp_(dir_path);
}

}  // namespace

bool CgroupManager::MigrateCurrentProcessToCgroup(const std::string& cg_str) {
  const std::string pid_str = std::to_string(getpid());
  if (IsCgV2()) {
    const auto procs_path = CgConstant::kSystemCgPathPrefix /
                            CgConstant::kRootCgNamePrefix / cg_str /
                            "cgroup.procs";
    return WriteProcsFile_(procs_path, pid_str);
  }
  const auto mounts = CollectV1BaseMountPoints_();
  bool all_ok = true;
  for (const auto& mp : mounts) {
    const auto procs_path =
        mp / CgConstant::kRootCgNamePrefix / cg_str / "cgroup.procs";
    std::error_code ec;
    if (!std::filesystem::exists(procs_path, ec) || ec) continue;
    if (!WriteProcsFile_(procs_path, pid_str)) {
      all_ok = false;
    }
  }
  return all_ok;
}

bool CgroupManager::MigrateCurrentProcessOutToSystemLeaf() {
  const std::string pid_str = std::to_string(getpid());
  if (IsCgV2()) {
    const auto sys_leaf = CgConstant::kSystemCgPathPrefix /
                          CgConstant::kRootCgNamePrefix / "system";
    std::error_code ec;
    std::filesystem::create_directories(sys_leaf, ec);
    return WriteProcsFile_(sys_leaf / "cgroup.procs", pid_str);
  }
  bool all_ok = true;
  for (const auto& mp : CollectV1BaseMountPoints_()) {
    const auto procs_path = mp / CgConstant::kRootCgNamePrefix / "cgroup.procs";
    std::error_code ec;
    if (!std::filesystem::exists(procs_path, ec) || ec) continue;
    if (!WriteProcsFile_(procs_path, pid_str)) {
      all_ok = false;
    }
  }
  if (IsMounted(CgConstant::Controller::CPUSET_CONTROLLER)) {
    const auto cpuset_procs = CpusetHierarchyPath_("") / "cgroup.procs";
    std::error_code ec;
    if (std::filesystem::exists(cpuset_procs, ec) && !ec) {
      if (!WriteProcsFile_(cpuset_procs, pid_str)) {
        all_ok = false;
      }
    }
  }
  return all_ok;
}

void CgroupManager::CleanupStepTree(const std::string& job_cg_str,
                                    step_id_t step_id) {
  if (job_cg_str.empty()) return;
  const std::string step_rel =
      CgroupStrByStepId(job_cg_str, step_id, StepSubgroup::None);

  const auto user_thaw_path = CgConstant::kSystemCgPathPrefix /
                              CgConstant::kRootCgNamePrefix / step_rel / "user";

  auto clean_root = [&](const std::filesystem::path& step_root) {
    std::error_code ec;
    if (!std::filesystem::exists(step_root, ec) || ec) return;
    CleanSingleSubgroupDir_(step_root / "user", /*kill_before_thaw=*/true,
                            user_thaw_path);
    CleanSingleSubgroupDir_(step_root / "system", /*kill_before_thaw=*/false);
    RemoveCgroupSubtreeBottomUp_(step_root);
  };

  if (IsCgV2()) {
    clean_root(CgConstant::kSystemCgPathPrefix / CgConstant::kRootCgNamePrefix /
               step_rel);
    return;
  }

  for (const auto& mp : CollectV1BaseMountPoints_()) {
    clean_root(mp / CgConstant::kRootCgNamePrefix / step_rel);
  }
}

CraneExpected<CgroupStrParsedIds> CgroupManager::GetIdsByPid(pid_t pid) {
  std::string cgroup_file = fmt::format("/proc/{}/cgroup", pid);
  std::ifstream infile(cgroup_file);

  if (!infile.is_open()) {
    CRANE_ERROR("Failed to open cgroup file for pid {}", pid);
    return std::unexpected(CraneErrCode::ERR_CGROUP);
  }

  if (m_cg_version_ == CgConstant::CgroupVersion::CGROUP_V1) {
    // TODO: Add examples in comments below.
    std::string line;
    while (std::getline(infile, line)) {
      auto parsed_ids = ParseIdsFromProcCgroupLine(line);
      auto job_id_opt = std::get<CgConstant::kParsedJobIdIdx>(parsed_ids);

      // if job_id found, entry is valid.
      if (job_id_opt.has_value()) return parsed_ids;
    }

  } else if (m_cg_version_ == CgConstant::CgroupVersion::CGROUP_V2) {
    std::string line;
    if (!std::getline(infile, line)) {
      CRANE_ERROR("Failed to read cgroup file");
      return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
    }

    auto parsed_ids = ParseIdsFromProcCgroupLine(line);
    auto job_id_opt = std::get<CgConstant::kParsedJobIdIdx>(parsed_ids);

    // If job_id found, entry is valid.
    if (job_id_opt.has_value()) return parsed_ids;

  } else {
    std::unreachable();
  }

  return std::unexpected(CraneErrCode::ERR_NON_EXISTENT);
}

std::filesystem::path CgroupManager::MemoryCgroupPath(
    const std::string& cgroup_name) {
  auto root = CgConstant::kSystemCgPathPrefix;
  if (!IsCgV2()) root /= "memory";
  return root / cgroup_name;
}

std::filesystem::path CgroupManager::FreezerCgroupPath(
    const std::string& cg_path) {
  if (IsCgV2()) return std::filesystem::path(cg_path);
  std::error_code ec;
  auto rel =
      std::filesystem::relative(cg_path, CgConstant::kSystemCgPathPrefix, ec);
  if (ec || rel.empty() || rel.native().starts_with("..")) {
    return std::filesystem::path(cg_path);
  }
  return CgConstant::kSystemCgPathPrefix /
         CgConstant::GetControllerStringView(
             CgConstant::Controller::FREEZE_CONTROLLER) /
         rel;
}

bool CgroupManager::IsFreezerSupported() {
  if (!IsCgV2()) {
    return IsMounted(CgConstant::Controller::FREEZE_CONTROLLER);
  }
  std::error_code ec;
  const auto crane_root =
      CgConstant::kSystemCgPathPrefix / CgConstant::kRootCgNamePrefix;
  if (std::filesystem::exists(crane_root, ec) && !ec) {
    return std::filesystem::exists(crane_root / "cgroup.freeze", ec) && !ec;
  }
  return std::filesystem::exists(
             CgConstant::kSystemCgPathPrefix / "cgroup.controllers", ec) &&
         !ec;
}

namespace {
bool WriteFreezerValue(const std::filesystem::path& file_path,
                       std::string_view value, int* out_errno) {
  int fd = -1;
  while (true) {
    fd = ::open(file_path.c_str(), O_WRONLY | O_CLOEXEC);
    if (fd >= 0) break;
    if (errno == EINTR) continue;
    const int saved_errno = errno;
    if (out_errno) *out_errno = saved_errno;
    CRANE_ERROR("Failed to open freezer file '{}': {}", file_path.string(),
                std::strerror(saved_errno));
    return false;
  }

  size_t written = 0;
  while (written < value.size()) {
    const ssize_t n =
        ::write(fd, value.data() + written, value.size() - written);
    if (n > 0) {
      written += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    const int saved_errno = (n < 0) ? errno : EIO;
    if (out_errno) *out_errno = saved_errno;
    ::close(fd);
    CRANE_ERROR("Failed to write '{}' to freezer file '{}': {}", value,
                file_path.string(), std::strerror(saved_errno));
    return false;
  }

  ::close(fd);
  if (out_errno) *out_errno = 0;
  return true;
}

bool IsFreezerInTargetState(const std::filesystem::path& freezer_dir,
                            bool freeze) {
  if (CgroupManager::IsCgV2()) {
    std::ifstream ifs(freezer_dir / "cgroup.events");
    if (!ifs.is_open()) return false;
    std::string line;
    const std::string target = freeze ? "frozen 1" : "frozen 0";
    while (std::getline(ifs, line)) {
      if (line == target) return true;
    }
    return false;
  }
  std::ifstream ifs(freezer_dir / "freezer.state");
  if (!ifs.is_open()) return false;
  std::string state;
  if (!std::getline(ifs, state)) return false;
  return state == (freeze ? "FROZEN" : "THAWED");
}

bool IsFreezerLatchConfirmed(const std::filesystem::path& freezer_dir) {
  if (CgroupManager::IsCgV2()) {
    std::ifstream ifs(freezer_dir / "cgroup.freeze");
    if (!ifs.is_open()) return false;
    std::string val;
    if (!std::getline(ifs, val)) return false;
    return val == "1";
  }
  std::ifstream ifs(freezer_dir / "freezer.state");
  if (!ifs.is_open()) return false;
  std::string state;
  if (!std::getline(ifs, state)) return false;
  return state == "FROZEN" || state == "FREEZING";
}

bool WaitFreezerStateBounded(const std::filesystem::path& freezer_dir,
                             bool freeze) {
  constexpr int kMaxAttempts = 15;
  for (int i = 0; i < kMaxAttempts; ++i) {
    if (IsFreezerInTargetState(freezer_dir, freeze)) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(i < 5 ? 1 : 5));
  }
  if (IsFreezerInTargetState(freezer_dir, freeze)) return true;
  if (freeze && IsFreezerLatchConfirmed(freezer_dir)) {
    // Tasks blocked in uninterruptible kernel I/O (e.g. NFS/Lustre D-state)
    // keep the cgroup in FREEZING / frozen=0 until I/O returns, while the
    // kernel has already latched the freeze request. Treat latched freeze as
    // accepted so supervisor timers pause consistently with kernel state.
    CRANE_DEBUG(
        "Freezer '{}' latched freeze request (still transitioning due to "
        "in-kernel wait)",
        freezer_dir.string());
    return true;
  }
  CRANE_WARN("Freezer '{}' did not reach {} within bounded poll",
             freezer_dir.string(), freeze ? "FROZEN" : "THAWED");
  return false;
}

bool ChangeFreezerStateByPath(const std::string& cg_path, bool freeze,
                              bool ignore_vanished_dir = false) {
  const auto freezer_path = CgroupManager::FreezerCgroupPath(cg_path);
  std::error_code ec;
  if (!std::filesystem::exists(freezer_path, ec)) {
    if (ignore_vanished_dir && !ec) return true;
    CRANE_ERROR("Freezer cgroup path '{}' does not exist: {}",
                freezer_path.string(), ec.message());
    return false;
  }

  const auto control_file = CgroupManager::IsCgV2()
                                ? (freezer_path / "cgroup.freeze")
                                : (freezer_path / "freezer.state");
  const std::string_view value = CgroupManager::IsCgV2()
                                     ? (freeze ? "1" : "0")
                                     : (freeze ? "FROZEN" : "THAWED");

  int saved_errno = 0;
  if (!WriteFreezerValue(control_file, value, &saved_errno)) {
    if (ignore_vanished_dir && saved_errno == ENOENT) {
      std::error_code check_ec;
      if (!std::filesystem::exists(freezer_path, check_ec) && !check_ec) {
        return true;
      }
    }
    return false;
  }

  if (WaitFreezerStateBounded(freezer_path, freeze)) return true;
  if (ignore_vanished_dir) {
    std::error_code check_ec;
    if (!std::filesystem::exists(freezer_path, check_ec) && !check_ec) {
      return true;
    }
  }
  return false;
}

bool ThawChildCgroupsFreezerState(const std::string& cg_path) {
  const auto cg_iter_path = CgroupManager::FreezerCgroupPath(cg_path);
  std::error_code ec;
  if (!std::filesystem::exists(cg_iter_path, ec)) {
    if (!ec) return true;
    CRANE_ERROR("Cgroup path '{}' stat failed: {}", cg_iter_path.string(),
                ec.message());
    return false;
  }

  const std::string_view control_name =
      CgroupManager::IsCgV2() ? "cgroup.freeze" : "freezer.state";
  const std::string_view thaw_value = CgroupManager::IsCgV2() ? "0" : "THAWED";
  bool all_ok = true;
  std::deque<std::filesystem::path> dir_queue{cg_iter_path};
  while (!dir_queue.empty()) {
    auto current_dir = std::move(dir_queue.front());
    dir_queue.pop_front();

    std::error_code iter_ec;
    std::filesystem::directory_iterator dir_it(current_dir, iter_ec);
    if (iter_ec) {
      if (iter_ec != std::errc::no_such_file_or_directory) {
        CRANE_ERROR("Failed to iterate cgroup directory '{}': {}",
                    current_dir.string(), iter_ec.message());
        all_ok = false;
      }
      continue;
    }

    const std::filesystem::directory_iterator end_it;
    while (dir_it != end_it) {
      std::error_code entry_ec;
      const auto st = dir_it->symlink_status(entry_ec);
      if (entry_ec) {
        if (entry_ec != std::errc::no_such_file_or_directory) {
          CRANE_WARN("Failed to inspect directory entry '{}': {}",
                     dir_it->path().string(), entry_ec.message());
          all_ok = false;
        }
      } else if (std::filesystem::is_directory(st)) {
        const auto subdir = dir_it->path();
        dir_queue.push_back(subdir);
        int saved_errno = 0;
        if (!WriteFreezerValue(subdir / control_name, thaw_value,
                               &saved_errno)) {
          std::error_code check_ec;
          if (!(saved_errno == ENOENT &&
                !std::filesystem::exists(subdir, check_ec) && !check_ec)) {
            CRANE_ERROR("Failed to thaw descendant cgroup: {}",
                        subdir.string());
            all_ok = false;
          }
        }
      }
      std::error_code inc_ec;
      dir_it.increment(inc_ec);
      if (inc_ec) {
        if (inc_ec != std::errc::no_such_file_or_directory) {
          CRANE_WARN("Directory iteration error under '{}': {}",
                     current_dir.string(), inc_ec.message());
          all_ok = false;
        }
        break;
      }
    }
  }
  return all_ok;
}

}  // namespace

bool CgroupManager::FreezeCgroupByPath(const std::string& cg_path) {
  CRANE_DEBUG("Freezing cgroup: {}", cg_path);
  return ChangeFreezerStateByPath(cg_path, /*freeze=*/true);
}

bool CgroupManager::ThawCgroupByPath(const std::string& cg_path) {
  CRANE_DEBUG("Thawing cgroup: {}", cg_path);
  return ChangeFreezerStateByPath(cg_path, /*freeze=*/false);
}

bool CgroupManager::ThawChildCgroupsByPath(const std::string& cg_path) {
  CRANE_DEBUG("Thawing child cgroups under: {}", cg_path);
  return ThawChildCgroupsFreezerState(cg_path);
}

void CgroupManager::ThawCgroupTreeBestEffort(
    const std::filesystem::path& cg_path) {
  if (cg_path.empty()) return;
  if (!IsCgV2() && !IsMounted(CgConstant::Controller::FREEZE_CONTROLLER)) {
    return;
  }
  const auto freezer_path = FreezerCgroupPath(cg_path.string());
  std::error_code ec;
  if (!std::filesystem::exists(freezer_path, ec) || ec) return;
  (void)ChangeFreezerStateByPath(cg_path.string(), /*freeze=*/false,
                                 /*ignore_vanished_dir=*/true);
  (void)ThawChildCgroupsFreezerState(cg_path.string());
}

bool Cgroup::SetControllerValue(CgConstant::Controller controller,
                                CgConstant::ControllerFile controller_file,
                                uint64_t value) {
  if (!CgroupManager::IsMounted(controller)) {
    CRANE_ERROR("Unable to set {} because cgroup {} is not mounted.",
                CgConstant::GetControllerFileStringView(controller_file),
                CgConstant::GetControllerStringView(controller));
    return false;
  }

  int err;

  struct cgroup_controller* cg_controller;

  if ((cg_controller = cgroup_get_controller(
           m_cgroup_,
           CgConstant::GetControllerStringView(controller).data())) ==
      nullptr) {
    CRANE_ERROR("Unable to get cgroup {} controller for {}.",
                CgConstant::GetControllerStringView(controller),
                m_cgroup_name_);
    return false;
  }

  if ((err = cgroup_set_value_uint64(
           cg_controller,
           CgConstant::GetControllerFileStringView(controller_file).data(),
           value))) {
    CRANE_ERROR("Unable to set uint64 value for {} in cgroup {}. Code {}, {}",
                CgConstant::GetControllerFileStringView(controller_file),
                m_cgroup_name_, err, cgroup_strerror(err));
    return false;
  }

  return ModifyCgroup_(controller_file);
}

bool Cgroup::SetControllerStr(CgConstant::Controller controller,
                              CgConstant::ControllerFile controller_file,
                              const std::string& str) {
  if (!CgroupManager::IsMounted(controller)) {
    CRANE_ERROR("Unable to set {} because cgroup {} is not mounted.\n",
                CgConstant::GetControllerFileStringView(controller_file),
                CgConstant::GetControllerStringView(controller));
    return false;
  }

  int err;

  struct cgroup_controller* cg_controller;

  if ((cg_controller = cgroup_get_controller(
           m_cgroup_,
           CgConstant::GetControllerStringView(controller).data())) ==
      nullptr) {
    CRANE_ERROR("Unable to get cgroup {} controller for {}.\n",
                CgConstant::GetControllerStringView(controller),
                m_cgroup_name_);
    return false;
  }

  if ((err = cgroup_set_value_string(
           cg_controller,
           CgConstant::GetControllerFileStringView(controller_file).data(),
           str.c_str()))) {
    CRANE_ERROR("Unable to set string for {}: {} {}\n", m_cgroup_name_, err,
                cgroup_strerror(err));
    return false;
  }

  return ModifyCgroup_(controller_file);
}

bool Cgroup::ModifyCgroup_(CgConstant::ControllerFile controller_file) {
  int err;
  int retry_time = 0;
  while (true) {
    err = cgroup_modify_cgroup(m_cgroup_);
    if (err == 0) return true;
    if (err != ECGOTHER) {
      CRANE_ERROR("Unable to modify_cgroup for {} in cgroup {}. Code {}, {}",
                  CgConstant::GetControllerFileStringView(controller_file),
                  m_cgroup_name_, err, std::strerror(err));
      return false;
    }

    int errno_code = cgroup_get_last_errno();
    if (errno_code != EINTR) {
      CRANE_ERROR(
          "Unable to modify_cgroup for {} in cgroup {} "
          "due to system error. Code {}, {}",
          CgConstant::GetControllerFileStringView(controller_file),
          m_cgroup_name_, errno_code, cgroup_strerror(errno_code));
      return false;
    }

    CRANE_DEBUG(
        "Unable to modify_cgroup for {} in cgroup {} due to EINTR. "
        "Retrying...",
        CgConstant::GetControllerFileStringView(controller_file),
        m_cgroup_name_);
    retry_time++;
    if (retry_time > 3) {
      CRANE_ERROR("Unable to modify_cgroup for cgroup {} after 3 times.",
                  m_cgroup_name_);
      return false;
    }
  }

  return true;
}

bool Cgroup::SetControllerStrs(CgConstant::Controller controller,
                               CgConstant::ControllerFile controller_file,
                               const std::vector<std::string>& strs) {
  if (!CgroupManager::IsMounted(controller)) {
    CRANE_ERROR("Unable to set {} because cgroup {} is not mounted.\n",
                CgConstant::GetControllerFileStringView(controller_file),
                CgConstant::GetControllerStringView(controller));
    return false;
  }

  int err;

  struct cgroup_controller* cg_controller;

  if ((cg_controller = cgroup_get_controller(
           m_cgroup_,
           CgConstant::GetControllerStringView(controller).data())) ==
      nullptr) {
    CRANE_WARN("Unable to get cgroup {} controller for {}.\n",
               CgConstant::GetControllerStringView(controller), m_cgroup_name_);
    return false;
  }
  for (const auto& str : strs) {
    if ((err = cgroup_set_value_string(
             cg_controller,
             CgConstant::GetControllerFileStringView(controller_file).data(),
             str.c_str()))) {
      CRANE_WARN("Unable to add string for {}: {} {}\n", m_cgroup_name_, err,
                 cgroup_strerror(err));
      return false;
    }
    // Commit cgroup modifications.
    if ((err = cgroup_modify_cgroup(m_cgroup_))) {
      CRANE_WARN("Unable to commit {} for cgroup {}: {} {}\n",
                 CgConstant::GetControllerFileStringView(controller_file),
                 m_cgroup_name_, err, cgroup_strerror(err));
      return false;
    }
  }
  return true;
}

Cgroup::~Cgroup() { ReleaseHandle(); }

void Cgroup::ReleaseHandle() {
  if (m_cgroup_ != nullptr) {
    cgroup_free(&m_cgroup_);
    m_cgroup_ = nullptr;
  }
}

void Cgroup::Destroy() {
  if (m_cgroup_ != nullptr) {
    auto begin_time = std::chrono::steady_clock::now();
    CgroupOpGate gate;
    CRANE_TRACE_SCOPE_NAMED(remove_span, "cgroup/remove");
    SetCgroupSpanAttrs(remove_span, m_cgroup_name_);
    remove_span.SetAttribute("gate_wait_ms", gate.WaitMs());
    CRANE_DEBUG("Destroying cgroup {}.", m_cgroup_name_);
    int err = cgroup_delete_cgroup_ext(
        m_cgroup_, CGFLAG_DELETE_RECURSIVE | CGFLAG_DELETE_IGNORE_MIGRATION);
    if (err != 0) {
      CRANE_ERROR("Unable to completely remove cgroup {}: {} {}\n",
                  m_cgroup_name_.c_str(), err, cgroup_strerror(err));
      remove_span.SetAttribute("libcgroup_errno", err);
      remove_span.SetStatus(crane::StatusCode::kError, "remove_failed");
    }
    remove_span.SetAttribute("elapsed_ms", MsSince(begin_time));

    ReleaseHandle();
  }
}

void CgroupInterface::Destroy() { m_cgroup_info_.Destroy(); }

bool CgroupInterface::MigrateProcIn(pid_t pid) {
  using CgConstant::Controller;
  using CgConstant::GetControllerStringView;

  // We want to make sure task migration is turned on for the
  // associated memory controller.  So, we get to look up the original
  // cgroup.
  //
  // If there is no memory controller present, we skip all this and just
  // attempt a migrate
  int err;
  // TODO: handle memory.move_charge_at_immigrate
  // https://github.com/PKUHPC/CraneSched/pull/327/files/eaa0d04dcc4c12a1773ac9a3fd42aa9f898741aa..9dc93a50528c1b22dbf50d0bf40a11a98bbed36d#r1838007422
  err = cgroup_attach_task_pid(m_cgroup_info_.RawCgHandle(), pid);
  if (err != 0) {
    CRANE_WARN("Cannot attach pid {} to cgroup {}: {} {}", pid,
               m_cgroup_info_.GetCgroupName().c_str(), err,
               cgroup_strerror(err));
  }
  return err == 0;
}

bool CgroupV1::SetMemorySoftLimitBytes(uint64_t memory_bytes) {
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::MEMORY_CONTROLLER,
      CgConstant::ControllerFile::MEMORY_SOFT_LIMIT_BYTES, memory_bytes);
}

bool CgroupV1::SetMemorySwLimitBytes(uint64_t memory_bytes,
                                     uint64_t swap_bytes) {
  const uint64_t memsw_bytes =
      swap_bytes > std::numeric_limits<uint64_t>::max() - memory_bytes
          ? std::numeric_limits<uint64_t>::max()
          : memory_bytes + swap_bytes;
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::MEMORY_CONTROLLER,
      CgConstant::ControllerFile::MEMORY_MEMSW_LIMIT_IN_BYTES, memsw_bytes);
}

bool CgroupV1::SetMemoryLimitBytes(uint64_t memory_bytes) {
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::MEMORY_CONTROLLER,
      CgConstant::ControllerFile::MEMORY_LIMIT_BYTES, memory_bytes);
}

bool CgroupV1::SetCpuShares(uint64_t share) {
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::CPU_CONTROLLER,
      CgConstant::ControllerFile::CPU_SHARES, share);
}

bool CgroupV1::SetCpuSet(const std::unordered_set<uint32_t>& cpu_set) {
  // For cgroup v1, cpuset controller is separate
  if (!CgroupManager::IsMounted(CgConstant::Controller::CPUSET_CONTROLLER)) {
    CRANE_WARN(
        "CPUSET controller is not mounted, cannot set CPU binding for v1");
    return false;
  }

  if (cpu_set.empty()) {
    CRANE_WARN("Empty CPU set provided for CPU binding");
    return false;
  }

  // Skip if this cgroup was not created with cpuset controller.
  if (cgroup_get_controller(m_cgroup_info_.RawCgHandle(),
                            CgConstant::GetControllerStringView(
                                CgConstant::Controller::CPUSET_CONTROLLER)
                                .data()) == nullptr) {
    return true;
  }

  auto path = CgConstant::kSystemCgPathPrefix /
              std::filesystem::path(CgConstant::GetControllerStringView(
                  CgConstant::Controller::CPUSET_CONTROLLER)) /
              m_cgroup_info_.GetCgroupName();
  auto mems = ReadParentCpusetMems(path);
  if (!mems || !SetCpusetMems(*mems)) return false;

  // Convert cpu_set to comma-separated string (e.g., "0,1,2,5")
  std::string cpu_list = absl::StrJoin(cpu_set, ",");

  return m_cgroup_info_.SetControllerStr(
      CgConstant::Controller::CPUSET_CONTROLLER,
      CgConstant::ControllerFile::CPUSET_CPUS, cpu_list);
}

bool CgroupV1::SetCpusetMems(const std::string& mems) {
  if (!CgroupManager::IsMounted(CgConstant::Controller::CPUSET_CONTROLLER)) {
    return false;
  }
  return m_cgroup_info_.SetControllerStr(
      CgConstant::Controller::CPUSET_CONTROLLER,
      CgConstant::ControllerFile::CPUSET_MEMS, mems);
}

/*
 * CPU_CFS_PERIOD_US is the period of time in microseconds for how long a
 * cgroup's access to CPU resources is measured.
 * CPU_CFS_QUOTA_US is the maximum amount of time in microseconds for which
 * a cgroup's tasks are allowed to run during one period. CPU_CFS_PERIOD_US
 * should be set to between 1ms(1000) and 1s(1000'000). CPU_CFS_QUOTA_US
 * should be set to -1 for unlimited, or larger than 1ms(1000). See
 * https://access.redhat.com/documentation/en-us/red_hat_enterprise_linux/6/html/resource_management_guide/sec-cpu
 */
bool CgroupV1::SetCpuCoreLimit(double core_num) {
  constexpr uint32_t base = 1 << 16;

  bool ret;
  ret = m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::CPU_CONTROLLER,
      CgConstant::ControllerFile::CPU_CFS_QUOTA_US,
      uint64_t(std::round(base * core_num)));
  ret &= m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::CPU_CONTROLLER,
      CgConstant::ControllerFile::CPU_CFS_PERIOD_US, base);

  return ret;
}

bool CgroupV1::SetBlockioWeight(uint64_t weight) {
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::BLOCK_CONTROLLER,
      CgConstant::ControllerFile::BLOCKIO_WEIGHT, weight);
}

bool CgroupV1::SetPidsMax(uint64_t pids_max) {
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::PIDS_CONTROLLER,
      CgConstant::ControllerFile::PIDS_MAX, pids_max);
}

bool CgroupV1::SetDeviceAccess(const std::unordered_set<SlotId>& devices,
                               bool set_read, bool set_write, bool set_mknod) {
  std::string op;
  if (set_read) op += "r";
  if (set_write) op += "w";
  if (set_mknod) op += "m";
  std::vector<std::string> deny_limits;
  for (const auto& this_device : g_this_node_device | std::views::values) {
    if (!devices.contains(this_device->slot_id)) {
      for (const auto& dev_meta : this_device->device_file_metas) {
        deny_limits.emplace_back(fmt::format("{} {}:{} {}", dev_meta.op_type,
                                             dev_meta.major, dev_meta.minor,
                                             op));
      }
    }
  }
  auto ok = true;
  if (!deny_limits.empty())
    ok &= m_cgroup_info_.SetControllerStrs(
        CgConstant::Controller::DEVICES_CONTROLLER,
        CgConstant::ControllerFile::DEVICES_DENY, deny_limits);
  return ok;
}

// FIXME: Potential risk
// We need to freeze the cgroup before killing processes to avoid new processes
// being created during the kill operation or some processes dead before we kill
// them.
bool CgroupV1::KillAllProcesses(int signum) {
  auto paths = V1ControllerPaths(m_cgroup_info_);
  if (!paths.has_value()) return false;

  bool success = true;
  std::set<pid_t> pids;
  for (const auto& cg_path : *paths) {
    if (!CgroupManager::CollectCgroupTreeProcs(cg_path, &pids)) {
      success = false;
    }
  }
  return SignalCgroupPids(pids, signum, m_cgroup_info_.GetCgroupName()) &&
         success;
}

bool CgroupV1::Empty() {
  auto paths = V1ControllerPaths(m_cgroup_info_);
  if (!paths.has_value()) return false;

  for (const auto& cg_path : *paths) {
    std::set<pid_t> pids;
    if (!CgroupManager::CollectCgroupTreeProcs(cg_path, &pids) ||
        !pids.empty()) {
      return false;
    }
  }
  return true;
}

void CgroupV1::Destroy() { CgroupInterface::Destroy(); }

#ifdef CRANE_ENABLE_BPF

// Custom libbpf print callback that forwards logs to Crane's logging system
static int LibbpfPrintCallback(enum libbpf_print_level level,
                               const char* format, va_list args) {
  static auto logger = AddLogger("libbpf", CgroupManager::log_level, true);
  // Create a buffer for the formatted message - 4KB should be sufficient for
  // most messages
  constexpr size_t kBufferSize = 4096;
  char buf[kBufferSize];
  int written = std::vsnprintf(buf, kBufferSize, format, args);

  // Check for encoding errors or truncation
  if (written < 0) {
    CRANE_LOGGER_ERROR(logger, "Failed to format log message: encoding error");
    return 0;
  }
  if (written >= static_cast<int>(kBufferSize)) {
    CRANE_LOGGER_WARN(
        logger, "Log message truncated (needed {} bytes, buffer is {} bytes)",
        written + 1, kBufferSize);
  }

  // Use the length from vsnprintf (capped at buffer size) to avoid strlen
  // When truncated, vsnprintf returns the would-be length (>= kBufferSize),
  // but actually writes kBufferSize-1 characters plus null terminator
  size_t len = static_cast<size_t>(
      written < static_cast<int>(kBufferSize) ? written : kBufferSize - 1);

  // Create string_view with explicit length to avoid unnecessary copying
  // Safe because buffer is always null-terminated by vsnprintf
  std::string_view message(buf, len);

  // Remove trailing newline if present using string_view's remove_suffix
  if (!message.empty() && message.back() == '\n') {
    message.remove_suffix(1);
  }

  // Forward to appropriate Crane log level
  switch (level) {
  case LIBBPF_WARN:
    CRANE_LOGGER_WARN(logger, " {}", message);
    break;
  case LIBBPF_INFO:
    CRANE_LOGGER_INFO(logger, " {}", message);
    break;
  case LIBBPF_DEBUG:
    CRANE_LOGGER_DEBUG(logger, " {}", message);
    break;
  default:
    // Unknown log level - use DEBUG as fallback
    CRANE_LOGGER_DEBUG(logger, " (unknown level) {}", message);
    break;
  }

  return 0;
}

bool CgroupManager::InitializeDeviceControl() {
  if (!IsCgV2()) return true;
  ManagedDeviceKeysBySlot device_keys_by_slot;
  for (const auto& [slot, device] : g_this_node_device) {
    auto& keys = device_keys_by_slot[slot];
    for (const auto& meta : device->device_file_metas) {
      uint32_t type;
      if (meta.op_type == 'c')
        type = BPF_DEVCG_DEV_CHAR;
      else if (meta.op_type == 'b')
        type = BPF_DEVCG_DEV_BLOCK;
      else {
        CRANE_ERROR("Invalid device type for {}", meta.path);
        return false;
      }
      keys.push_back({type, meta.major, meta.minor});
    }
  }
  auto result = bpf_runtime_info.Initialize(device_keys_by_slot);
  if (!result) CRANE_ERROR("Initialize device control: {}", result.error());
  return result.has_value();
}
#endif

CgroupV2::CgroupV2(const std::string& name, struct cgroup* handle, uint64_t id)
    : CgroupInterface(name, handle, id) {}

CgroupV2::CgroupV2(const std::string& name, struct cgroup* handle, uint64_t id,
                   std::shared_ptr<CgroupV2FsBackend> fs_backend)
    : CgroupV2(name, handle, id) {
  m_v2_fs_backend_ = std::move(fs_backend);
}

/**
 *If a controller implements an absolute resource guarantee and/or limit,
 * the interface files should be named “min” and “max” respectively.
 * If a controller implements best effort resource guarantee and/or limit,
 * the interface files should be named “low” and “high” respectively.
 */
bool CgroupV2::WriteControllerFile_(CgConstant::ControllerFile controller_file,
                                    std::string_view value) {
  return m_v2_fs_backend_->WriteControllerFile(m_cgroup_info_.GetCgroupName(),
                                               controller_file, value);
}

bool CgroupV2::SetCpuCoreLimit(double core_num) {
  constexpr uint32_t period = 1 << 16;
  auto quota = static_cast<uint64_t>(period * core_num);
  std::string cpu_max_value =
      std::to_string(quota) + " " + std::to_string(period);
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::CPU_MAX_V2,
                                cpu_max_value);
  return m_cgroup_info_.SetControllerStr(
      CgConstant::Controller::CPU_CONTROLLER_V2,
      CgConstant::ControllerFile::CPU_MAX_V2, cpu_max_value);
}

bool CgroupV2::SetCpuShares(uint64_t share) {
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::CPU_WEIGHT_V2,
                                std::to_string(share));
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::CPU_CONTROLLER_V2,
      CgConstant::ControllerFile::CPU_WEIGHT_V2, share);
}

bool CgroupV2::SetCpuSet(const std::unordered_set<uint32_t>& cpu_set) {
  // For cgroup v2, cpuset.cpus is under the cpuset controller
  if (!CgroupManager::IsMounted(CgConstant::Controller::CPUSET_CONTROLLER_V2)) {
    CRANE_WARN(
        "CPUSET controller is not mounted, cannot set CPU binding for v2");
    return false;
  }

  if (cpu_set.empty()) {
    CRANE_WARN("Empty CPU set provided for CPU binding");
    return false;
  }

  std::string cpu_list = absl::StrJoin(cpu_set, ",");

  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::CPUSET_CPUS_V2,
                                cpu_list);
  return m_cgroup_info_.SetControllerStr(
      CgConstant::Controller::CPUSET_CONTROLLER_V2,
      CgConstant::ControllerFile::CPUSET_CPUS_V2, cpu_list);
}

bool CgroupV2::SetCpusetMems(const std::string& mems) {
  if (!CgroupManager::IsMounted(CgConstant::Controller::CPUSET_CONTROLLER_V2)) {
    return false;
  }
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::CPUSET_MEMS_V2,
                                mems);
  return m_cgroup_info_.SetControllerStr(
      CgConstant::Controller::CPUSET_CONTROLLER_V2,
      CgConstant::ControllerFile::CPUSET_MEMS_V2, mems);
}

bool CgroupV2::SetMemoryLimitBytes(uint64_t memory_bytes) {
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::MEMORY_MAX_V2,
                                std::to_string(memory_bytes));
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::MEMORY_CONTROLLER_V2,
      CgConstant::ControllerFile::MEMORY_MAX_V2, memory_bytes);
}

bool CgroupV2::SetMemorySoftLimitBytes(uint64_t memory_bytes) {
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::MEMORY_HIGH_V2,
                                std::to_string(memory_bytes));
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::MEMORY_CONTROLLER_V2,
      CgConstant::ControllerFile::MEMORY_HIGH_V2, memory_bytes);
}

bool CgroupV2::SetMemorySwLimitBytes(uint64_t /*memory_bytes*/,
                                     uint64_t swap_bytes) {
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::MEMORY_SWAP_MAX_V2,
                                std::to_string(swap_bytes));
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::MEMORY_CONTROLLER_V2,
      CgConstant::ControllerFile::MEMORY_SWAP_MAX_V2, swap_bytes);
}

bool CgroupV2::SetBlockioWeight(uint64_t weight) {
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::IO_WEIGHT_V2,
                                std::to_string(weight));
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::IO_CONTROLLER_V2,
      CgConstant::ControllerFile::IO_WEIGHT_V2, weight);
}

bool CgroupV2::SetPidsMax(uint64_t pids_max) {
  if (m_v2_fs_backend_)
    return WriteControllerFile_(CgConstant::ControllerFile::PIDS_MAX_V2,
                                std::to_string(pids_max));
  return m_cgroup_info_.SetControllerValue(
      CgConstant::Controller::PIDS_CONTROLLER_V2,
      CgConstant::ControllerFile::PIDS_MAX_V2, pids_max);
}

bool CgroupV2::SetDeviceAccess(const std::unordered_set<SlotId>& devices,
                               bool set_read, bool set_write, bool set_mknod) {
#ifdef CRANE_ENABLE_BPF
  auto result = CgroupManager::bpf_runtime_info.SetDeviceAccess(
      CgroupPath(), devices, set_read, set_write, set_mknod);
  if (!result)
    CRANE_ERROR("Set device policy for {}: {}", CgroupName(), result.error());
  return result.has_value();
#else
  CRANE_WARN("BPF is disabled; Cgroup V2 device isolation is unavailable.");
  return false;
#endif
}

bool CgroupV2::KillSubtree() {
  return m_v2_fs_backend_ && m_v2_fs_backend_->KillAllProcesses(
                                 m_cgroup_info_.GetCgroupName(), SIGKILL);
}

bool CgroupV2::KillAllProcesses(int signum) {
  if (m_v2_fs_backend_) {
    return m_v2_fs_backend_->KillAllProcesses(m_cgroup_info_.GetCgroupName(),
                                              signum);
  }

  const std::string& cg_name = m_cgroup_info_.GetCgroupName();
  CRANE_TRACE("Killing process with signal {} in cgroup: {}", signum, cg_name);
  auto cg_path =
      ResolveControllerMountPath(CgConstant::GetControllerStringView(
                                     CgConstant::Controller::CPU_CONTROLLER_V2)
                                     .data(),
                                 cg_name);
  if (!cg_path.has_value()) return false;

  std::set<pid_t> pids;
  if (!CgroupManager::CollectCgroupTreeProcs(*cg_path, &pids)) {
    return false;
  }

  return SignalCgroupPids(pids, signum, cg_name);
}

bool CgroupV2::Empty() {
  if (m_v2_fs_backend_) {
    return m_v2_fs_backend_->Empty(m_cgroup_info_.GetCgroupName());
  }

  auto cg_path =
      ResolveControllerMountPath(CgConstant::GetControllerStringView(
                                     CgConstant::Controller::CPU_CONTROLLER_V2)
                                     .data(),
                                 m_cgroup_info_.GetCgroupName());
  if (!cg_path.has_value()) return false;

  std::set<pid_t> pids;
  return CgroupManager::CollectCgroupTreeProcs(*cg_path, &pids) && pids.empty();
}

void CgroupV2::Destroy() {
  // The kernel releases attachments and policy storage with the cgroup.
  // Failed removal must leave running processes protected.
  if (m_v2_fs_backend_) {
    m_v2_fs_backend_->Destroy(m_cgroup_info_.GetCgroupName());
    return;
  }
  CgroupInterface::Destroy();
}

bool CgroupV2::MigrateProcIn(pid_t pid) {
  if (m_v2_fs_backend_) {
    return m_v2_fs_backend_->MigrateProcIn(m_cgroup_info_.GetCgroupName(), pid);
  }
  return CgroupInterface::MigrateProcIn(pid);
}

CraneErrCode SetCpuAffinity(pid_t pid, std::vector<int> cpu_ids) {
  if (cpu_ids.empty()) return CraneErrCode::SUCCESS;
  int cpu_size = std::ranges::max(cpu_ids) + 1;

  size_t cpu_set_size = CPU_ALLOC_SIZE(cpu_size);
  cpu_set_t* cpu_mask = CPU_ALLOC(cpu_size);
  if (cpu_mask == nullptr) {
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  CPU_ZERO_S(cpu_set_size, cpu_mask);
  for (int cpu_id : cpu_ids) {
    CPU_SET_S(cpu_id, cpu_set_size, cpu_mask);
  }
  if (sched_setaffinity(pid, cpu_set_size, cpu_mask) == -1) {
    CRANE_ERROR("Failed to set cpu affinity for pid {}: {}", pid,
                std::strerror(errno));
    CPU_FREE(cpu_mask);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  CPU_FREE(cpu_mask);
  return CraneErrCode::SUCCESS;
}

bool DedicatedResourceAllocator::Allocate(
    const DedicatedResourceInNode& request_resource, CgroupInterface* cg) {
  std::unordered_set<std::string> all_request_slots;
  for (const auto& type_slots_map :
       request_resource.name_type_slots_map | std::ranges::views::values) {
    for (const auto& slots :
         type_slots_map.type_slots_map | std::ranges::views::values)
      all_request_slots.insert(slots.cbegin(), slots.cend());
  };

  // No devices registered on this node — nothing to restrict
  if (g_this_node_device.empty()) return true;

  if (!cg->SetDeviceAccess(all_request_slots, CgConstant::kCgLimitDeviceRead,
                           CgConstant::kCgLimitDeviceWrite,
                           CgConstant::kCgLimitDeviceMknod)) {
    // On cgroup v2 without BPF, device isolation is unavailable.
    // If job doesn't request devices, warn and continue.
    // If job requests devices, fail — can't guarantee isolation.
#ifndef CRANE_ENABLE_BPF
    if (CgroupManager::GetCgroupVersion() ==
        CgConstant::CgroupVersion::CGROUP_V2) {
      if (all_request_slots.empty()) {
        CRANE_WARN(
            "Device access control unavailable on Cgroup V2 (BPF disabled). "
            "Skipping for job with no device request.");
        return true;
      }
      CRANE_ERROR(
          "Allocate devices access failed in Cgroup V2. "
          "Job requests devices but BPF is not available.");
      return false;
    }
#endif
    CRANE_WARN("Allocate device access failed.");
    return false;
  }

  return true;
}

bool DedicatedResourceAllocator::Allocate(
    const crane::grpc::DedicatedResourceInNode& request_resource,
    CgroupInterface* cg) {
  std::unordered_set<std::string> all_request_slots;
  for (const auto& type_slots_map :
       request_resource.name_type_map() | std::ranges::views::values) {
    for (const auto& slots :
         type_slots_map.type_slots_map() | std::ranges::views::values)
      all_request_slots.insert(slots.slots().cbegin(), slots.slots().cend());
  };

  // No devices registered on this node — nothing to restrict
  if (g_this_node_device.empty()) return true;

  if (!cg->SetDeviceAccess(all_request_slots, CgConstant::kCgLimitDeviceRead,
                           CgConstant::kCgLimitDeviceWrite,
                           CgConstant::kCgLimitDeviceMknod)) {
#ifndef CRANE_ENABLE_BPF
    if (CgroupManager::GetCgroupVersion() ==
        CgConstant::CgroupVersion::CGROUP_V2) {
      if (all_request_slots.empty()) {
        CRANE_WARN(
            "Device access control unavailable on Cgroup V2 (BPF disabled). "
            "Skipping for job with no device request.");
        return true;
      }
      CRANE_ERROR(
          "Allocate devices access failed in Cgroup V2. "
          "Job requests devices but BPF is not available.");
      return false;
    }
#endif
    CRANE_WARN("Allocate device access failed.");
    return false;
  }

  return true;
}

// --- CPU Pool: cpuset filesystem helpers (cgroupv1 only) ---

std::filesystem::path CgroupManager::CpusetHierarchyPath_(
    const std::string& cg_name) {
  auto base = CgConstant::kSystemCgPathPrefix /
              std::filesystem::path(CgConstant::GetControllerStringView(
                  CgConstant::Controller::CPUSET_CONTROLLER)) /
              CgConstant::kRootCgNamePrefix;
  if (cg_name.empty()) return base;
  return base / cg_name;
}

bool CgroupManager::WriteCpusetFile_(const std::filesystem::path& rel_path,
                                     std::string_view value) {
  std::ofstream ofs(rel_path);
  if (!ofs) {
    CRANE_WARN("Cannot open {} for writing", rel_path.string());
    return false;
  }
  ofs << value;
  ofs.flush();
  if (!ofs.good()) {
    CRANE_WARN("Failed to write '{}' to {}", value, rel_path.string());
    return false;
  }
  return true;
}

bool CgroupManager::InitCpusetCgroup_(const std::string& cg_name,
                                      const std::string& cpus) {
  auto path = CpusetHierarchyPath_(cg_name);

  // Create directory if it doesn't exist
  std::error_code ec;
  std::filesystem::create_directories(path, ec);
  if (ec) {
    CRANE_ERROR("Failed to create cpuset cgroup dir {}: {}", path.string(),
                ec.message());
    return false;
  }

  auto mems = ReadParentCpusetMems(path);
  if (!mems || !WriteCpusetFile_(path / "cpuset.mems", *mems)) return false;
  if (!WriteCpusetFile_(path / "cpuset.cpus", cpus)) return false;
  return true;
}

bool CgroupManager::MigrateToCpuset(pid_t pid,
                                    const std::string& cpuset_cg_str) {
  if (cpuset_cg_str.empty()) return true;  // INT job or not needed
  if (IsCgV2()) return true;  // v2: cpuset is in unified hierarchy, no-op
  if (!IsMounted(CgConstant::Controller::CPUSET_CONTROLLER)) return true;

  auto procs_path = CpusetHierarchyPath_(cpuset_cg_str) / "cgroup.procs";
  return WriteCpusetFile_(procs_path, std::to_string(pid));
}

// --- CPU Pool Management ---

bool CgroupManager::InitCpuPool(const std::set<uint32_t>& node_cpus) {
  std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
  m_core_count_ = node_cpus.empty() ? 0 : *node_cpus.rbegin() + 1;
  m_overflow_bits_.assign(m_core_count_, false);
  for (uint32_t c : node_cpus) m_overflow_bits_[c] = true;

  auto all_cpus_str = FormatCpusetString(node_cpus);

  // cgroupv1 cpuset: initialize crane/ and overflow/ in the cpuset hierarchy.
  // In v1, cpuset is a separate hierarchy. Empty cpuset.cpus means "nothing
  // allowed", so parent cgroups must be initialized before children.
  // Overflow processes will be migrated directly into crane/overflow (flat),
  // not into per-job children.
  if (!IsCgV2() && IsMounted(CgConstant::Controller::CPUSET_CONTROLLER)) {
    if (!InitCpusetCgroup_("", all_cpus_str)) {
      CRANE_ERROR("Failed to init root crane cpuset");
      return false;
    }
    if (!InitCpusetCgroup_(CgConstant::kOverflowCgName, all_cpus_str)) {
      CRANE_ERROR("Failed to init overflow cpuset");
      return false;
    }
  }

  // Create persistent overflow cgroup in cpu/memory/devices hierarchy
  auto cg = CreateOrOpenCgroup(CgConstant::kOverflowCgName, false);
  if (!cg.has_value()) {
    CRANE_ERROR("Failed to create overflow cgroup");
    return false;
  }

  m_overflow_cg_ = std::move(cg.value());

  // For v2, set overflow cpuset via the unified cgroup object
  if (IsCgV2()) {
    WriteOverflowCpusetLocked_();
  }

  CRANE_INFO("CPU pool initialized. node_cpus=[{}]", all_cpus_str);
  return true;
}

void CgroupManager::ShutdownCpuPool() {
  std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
  if (m_overflow_cg_) {
    m_overflow_cg_->Destroy();
    m_overflow_cg_.reset();
  }
  m_overflow_bits_.clear();
  m_core_count_ = 0;
}

void CgroupManager::ReleaseJobCpuPool(
    job_id_t job_id, const crane::grpc::ResourceInNodeV3& resource) {
  ResourceInNodeV3 res_v3(resource);
  const auto& cpu_set = res_v3.GetCpuSet();

  if (cpu_set.IsInteger()) {
    std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
    for (uint32_t id : cpu_set.core_ids) {
      if (id < m_overflow_bits_.size()) m_overflow_bits_[id] = true;
    }
    WriteOverflowCpusetLocked_();
    CRANE_DEBUG("Released INT job #{} cpus=[{}]", job_id,
                FormatCpusetString(cpu_set.core_ids));
  } else {
    CRANE_DEBUG("Released overflow job #{}", job_id);
  }
}

void CgroupManager::ClaimCoresForIntJob(const std::set<uint32_t>& core_ids) {
  std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
  for (uint32_t id : core_ids) {
    if (id < m_overflow_bits_.size()) m_overflow_bits_[id] = false;
  }
}

void CgroupManager::ReleaseCoresForIntJob(const std::set<uint32_t>& core_ids) {
  std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
  for (uint32_t id : core_ids) {
    if (id < m_overflow_bits_.size()) m_overflow_bits_[id] = true;
  }
}

void CgroupManager::WriteOverflowCpuset() {
  std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
  WriteOverflowCpusetLocked_();
}

void CgroupManager::WriteOverflowCpusetLocked_() {
  auto cpus_str = FormatOverflowCpusetStringLocked_();
  if (cpus_str.empty()) {
    CRANE_TRACE("Overflow cpuset is empty — all CPUs are in INT pool");
    return;
  }

  if (IsCgV2()) {
    if (m_overflow_cg_) {
      std::unordered_set<uint32_t> cpu_set;
      for (uint32_t i = 0; i < m_core_count_; ++i)
        if (m_overflow_bits_[i]) cpu_set.insert(i);
      m_overflow_cg_->SetCpuSet(cpu_set);
    }
  } else {
    WriteCpusetFile_(
        CpusetHierarchyPath_(CgConstant::kOverflowCgName) / "cpuset.cpus",
        cpus_str);
  }

  CRANE_TRACE("Overflow cpuset=[{}]", cpus_str);
}

std::string CgroupManager::FormatOverflowCpusetString_() {
  std::lock_guard<std::mutex> lock(m_cpu_pool_mtx_);
  return FormatOverflowCpusetStringLocked_();
}

std::string CgroupManager::FormatOverflowCpusetStringLocked_() {
  std::string result;
  uint32_t i = 0;
  while (i < m_core_count_) {
    if (!m_overflow_bits_[i]) {
      ++i;
      continue;
    }
    uint32_t start = i;
    while (i < m_core_count_ && m_overflow_bits_[i]) ++i;
    uint32_t end = i - 1;
    if (!result.empty()) result += ",";
    result += (start == end) ? std::to_string(start)
                             : fmt::format("{}-{}", start, end);
  }
  return result;
}

std::string CgroupManager::FormatCpusetString(const std::set<uint32_t>& cpus) {
  if (cpus.empty()) return "";

  std::string result;
  auto it = cpus.begin();
  uint32_t start = *it, end = *it;
  ++it;

  for (; it != cpus.end(); ++it) {
    if (*it == end + 1) {
      end = *it;
    } else {
      if (!result.empty()) result += ",";
      result += (start == end) ? std::to_string(start)
                               : fmt::format("{}-{}", start, end);
      start = end = *it;
    }
  }

  if (!result.empty()) result += ",";
  result +=
      (start == end) ? std::to_string(start) : fmt::format("{}-{}", start, end);
  return result;
}

bool ResourceInNodeV3Allocator::Allocate(const ResourceInNodeV3& resource,
                                         CgroupInterface* cg,
                                         bool apply_device_policy,
                                         bool write_cpuset) {
  bool ok = true;

  const auto& cpu_set = resource.GetCpuSet();
  if (write_cpuset && cpu_set.IsInteger()) {
    std::unordered_set<uint32_t> cpu_ids(cpu_set.core_ids.begin(),
                                         cpu_set.core_ids.end());
    ok = cg->SetCpuSet(cpu_ids);
    if (!ok && CgroupManager::IsCgV2()) return false;
  }
  if (cpu_set.cpu_count > cpu_t{0}) {
    ok &= cg->SetCpuCoreLimit(static_cast<double>(cpu_set.cpu_count));
  }

  // Memory (skip if 0 — e.g. task cgroup with no per-task memory limit).
  // Leave memory.high (v2) unset ("max"): unlike v1 memory.soft_limit_in_bytes,
  // v2 memory.high throttles processes without invoking the OOM killer.
  const uint64_t memory_bytes = resource.GetMemoryBytes();
  if (memory_bytes != 0) {
    ok &= cg->SetMemoryLimitBytes(memory_bytes);
    if (const auto swap_bytes = ComputeCgroupSwapLimitBytes(
            memory_bytes, resource.GetMemorySwBytes(),
            CgroupManager::SwapPolicy());
        swap_bytes.has_value()) {
      if (!cg->SetMemorySwLimitBytes(memory_bytes, *swap_bytes)) {
        CRANE_WARN("Failed to set swap limit for cgroup {}", cg->CgroupName());
      }
    }
  }

  // GRES: collect all slot IDs and set device access
  const auto& gres = resource.GetGres();
  std::unordered_set<std::string> all_request_slots;
  for (const auto& type_slots_map :
       gres.name_type_slots_map | std::ranges::views::values) {
    for (const auto& slots :
         type_slots_map.type_slots_map | std::ranges::views::values)
      all_request_slots.insert(slots.cbegin(), slots.cend());
  }

  if (!apply_device_policy) return ok;
#ifdef CRANE_ENABLE_BPF
  // Supervisors receive BPF indices, not Craned's device discovery table.
  if (!CgroupManager::IsCgV2() && g_this_node_device.empty()) return ok;
#else
  if (g_this_node_device.empty()) return ok;
#endif

  if (!cg->SetDeviceAccess(all_request_slots, CgConstant::kCgLimitDeviceRead,
                           CgConstant::kCgLimitDeviceWrite,
                           CgConstant::kCgLimitDeviceMknod)) {
    CRANE_WARN("Allocate device access failed.");
    return false;
  }

  return ok;
}
}  // namespace Craned::Common
