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

#include "TaskManager.h"

#include <absl/cleanup/cleanup.h>
#include <dirent.h>
#include <fcntl.h>
#include <google/protobuf/util/delimited_message_util.h>
#include <grp.h>
#include <poll.h>
#include <pty.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <limits>
#include <set>
#include <variant>

#include "CforedClient.h"
#include "CgroupManager.h"
#include "CranedClient.h"
#include "CrashLogHandler.h"
#include "SupervisorPublicDefs.h"
#include "SupervisorServer.h"
#include "crane/CriClient.h"
#include "crane/Logger.h"
#include "crane/OS.h"
#include "crane/PasswordEntry.h"
#include "crane/PublicHeader.h"
#include "crane/String.h"
#include "crane/Tracing.h"

namespace Craned::Supervisor {
namespace {

constexpr size_t kMaxPodConfigBytes = 16 * 1024 * 1024;
constexpr size_t kMaxPodIdBytes = 4096;
constexpr const char* kPodConfigFileName = "pod.bin";
constexpr const char* kPodIdLockFileName = "pod.lock";

std::filesystem::path PodStateRootDir_(
    const std::filesystem::path& crane_base_dir) {
  if (crane_base_dir.empty()) return {};
  return (crane_base_dir / kDefaultPodStateDir).lexically_normal();
}

std::filesystem::path PodJobStateDir_(
    const std::filesystem::path& crane_base_dir, job_id_t job_id) {
  auto root = PodStateRootDir_(crane_base_dir);
  if (root.empty()) return {};
  return root / std::to_string(job_id);
}

std::expected<int, std::error_code> OpenPodJobStateDir_(
    const std::filesystem::path& crane_base_dir, job_id_t job_id) {
  const auto root_dir = PodStateRootDir_(crane_base_dir);
  if (root_dir.empty()) {
    return std::unexpected(std::make_error_code(std::errc::invalid_argument));
  }
  auto root_fd_res =
      util::os::OpenServiceDirectoryFd(AT_FDCWD, root_dir.c_str());
  if (!root_fd_res) return std::unexpected(root_fd_res.error());
  const int root_fd = *root_fd_res;
  absl::Cleanup close_root = [root_fd] { close(root_fd); };
  const std::string job_name = std::to_string(job_id);
  return util::os::OpenServiceDirectoryFd(root_fd, job_name.c_str());
}

bool IsPodStateTempFileName_(std::string_view name) {
  auto matches_prefix = [](std::string_view entry, std::string_view base) {
    return entry.size() > base.size() + 1 && entry.starts_with(base) &&
           entry[base.size()] == '.';
  };
  return matches_prefix(name, kPodConfigFileName) ||
         matches_prefix(name, kPodIdLockFileName);
}

std::expected<std::string, std::string> ParsePodIdLockContent_(
    std::string_view content) {
  const std::string_view trimmed = absl::StripAsciiWhitespace(content);
  if (trimmed.empty()) return std::string{};
  if (trimmed.find_first_of(" \t\r\n\v\f") != std::string_view::npos) {
    return std::unexpected("pod id file contains invalid whitespace");
  }
  return std::string(trimmed);
}

std::expected<void, std::string> ValidatePodSandboxStatus_(
    const cri::api::PodSandboxStatus& status, job_id_t job_id, uid_t uid) {
  if (status.state() != cri::api::PodSandboxState::SANDBOX_READY) {
    return std::unexpected(
        std::format("state is {} (expected READY)",
                    cri::api::PodSandboxState_Name(status.state())));
  }
  if (status.metadata().namespace_() != cri::kCriDefaultPodNamespace) {
    return std::unexpected(std::format(
        "namespace '{}' does not match expected namespace '{}'",
        status.metadata().namespace_(), cri::kCriDefaultPodNamespace));
  }
  if (!cri::CriClient::ParseAndCompareLabel(
          status.labels(), std::string(cri::kCriDefaultLabel), "true") ||
      !cri::CriClient::ParseAndCompareLabel(
          status.labels(), std::string(cri::kCriJobIdKey), job_id) ||
      !cri::CriClient::ParseAndCompareLabel(
          status.labels(), std::string(cri::kCriUidKey), uid)) {
    return std::unexpected(
        std::format("ownership labels do not match expected job #{} / uid {}",
                    job_id, uid));
  }
  return {};
}

bool UsesKillWait_(TaskFinalizeCause cause) {
  return cause == TaskFinalizeCause::NORMAL ||
         cause == TaskFinalizeCause::CANCELLED_BY_USER ||
         cause == TaskFinalizeCause::TIMEOUT ||
         cause == TaskFinalizeCause::DEADLINE ||
         cause == TaskFinalizeCause::MPI_FAILURE ||
         cause == TaskFinalizeCause::CFORED_DISCONNECTED;
}

StepInstance::TerminationStatus TerminationBeforeLaunch_(
    const StepInstance& step, TaskFinalizeCause cause) {
  if (cause == TaskFinalizeCause::NORMAL) return {0, StepStatus::Completed, {}};
  if (cause == TaskFinalizeCause::TASK_SPAWN_FAILED)
    return {ExitCode::EC_SPAWN_FAILED, StepStatus::Failed,
            "Failed to spawn step task"};
  if (cause == TaskFinalizeCause::TIMEOUT)
    return {ExitCode::EC_EXCEED_TIME_LIMIT, StepStatus::ExceedTimeLimit,
            "Step time limit expired before launch"};
  if (cause == TaskFinalizeCause::DEADLINE)
    return {ExitCode::EC_REACHED_DEADLINE, StepStatus::Deadline,
            "Step deadline expired before launch"};
  if (cause == TaskFinalizeCause::MPI_FAILURE)
    return {ExitCode::EC_MPI_ERR, StepStatus::Failed, "MPI runtime failure"};
  if (cause == TaskFinalizeCause::CFORED_DISCONNECTED)
    return {ExitCode::EC_TERMINATED, StepStatus::Failed,
            "Cfored connection failure"};

  // The MPI runtime is created only during Prepare. Use the step spec here
  // so an unlaunched node cannot mask a running peer's process exit status.
  if (cause == TaskFinalizeCause::CANCELLED_BY_USER &&
      !step.GetStep().interactive_meta().mpi().empty())
    return {ExitCode::EC_TERMINATED, StepStatus::Cancelled, {}};
  return {0, StepStatus::Cancelled, {}};
}

std::chrono::seconds KillWaitDuration_(uint32_t seconds) {
  // Match Slurm's job/step termination path, including its minimum delay.
  return std::chrono::seconds{std::max(seconds, 5U)};
}

std::expected<std::string, std::string> BuildCriCgroupParent_(
    std::string_view job_cg_str) {
  if (job_cg_str.empty() || job_cg_str.front() == '/' ||
      job_cg_str.back() == '/') {
    return std::unexpected("job cgroup path must be non-empty and relative");
  }
  size_t pos = 0;
  while (pos < job_cg_str.size()) {
    const size_t slash = job_cg_str.find('/', pos);
    const std::string_view part = slash == std::string_view::npos
                                      ? job_cg_str.substr(pos)
                                      : job_cg_str.substr(pos, slash - pos);
    if (part.empty() || part == "." || part == "..") {
      return std::unexpected("job cgroup path contains invalid segment");
    }
    if (slash == std::string_view::npos) break;
    pos = slash + 1;
  }
  return std::format("/{}/{}", Common::CgConstant::kRootCgNamePrefix,
                     job_cg_str);
}

std::expected<void, std::string> SetContainerResources_(
    const crane::grpc::ResourceInNodeV3& step_res,
    cri::api::LinuxContainerResources* resources) {
  resources->set_cpu_period(0);
  resources->set_cpu_quota(0);
  resources->clear_cpuset_cpus();
  resources->set_memory_limit_in_bytes(0);

  const double cpu_count = step_res.cpu_count();
  if (!std::isfinite(cpu_count) || cpu_count < 0.0) {
    return std::unexpected("container CPU limit is invalid");
  }
  if (cpu_count > 0.0) {
    constexpr int64_t kCpuCfsPeriodUs = 1LL << 16;
    const double scaled =
        std::round(static_cast<double>(kCpuCfsPeriodUs) * cpu_count);
    if (!std::isfinite(scaled) || scaled <= 0.0 ||
        scaled > static_cast<double>(std::numeric_limits<int64_t>::max() / 2)) {
      return std::unexpected("container CPU limit is out of CFS quota range");
    }
    resources->set_cpu_period(kCpuCfsPeriodUs);
    resources->set_cpu_quota(static_cast<int64_t>(scaled));
  }

  if (!step_res.cpu_ids().empty()) {
    std::set<uint32_t> core_ids(step_res.cpu_ids().begin(),
                                step_res.cpu_ids().end());
    resources->set_cpuset_cpus(
        Common::CgroupManager::FormatCpusetString(core_ids));
  }

  uint64_t mem_bytes = step_res.memory_bytes();
  if (mem_bytes < Common::CgConstant::kCgMinMem) {
    CRANE_WARN("Container memory limit {} < min_mem {}, clamping to min_mem.",
               mem_bytes, Common::CgConstant::kCgMinMem);
    mem_bytes = Common::CgConstant::kCgMinMem;
  }
  if (mem_bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    return std::unexpected("container memory limit exceeds int64 range");
  }
  resources->set_memory_limit_in_bytes(static_cast<int64_t>(mem_bytes));
  return {};
}

template <typename SecurityContext>
std::expected<void, std::string> SetContainerIdentity_(
    uid_t host_uid, std::span<const gid_t> host_gids,
    const crane::grpc::PodJobAdditionalMeta& pod_meta, SecurityContext* ctx) {
  auto valid = util::os::ValidateContainerIdentity(
      host_uid, host_gids, pod_meta.userns(), pod_meta.run_as_user(),
      pod_meta.run_as_group());
  if (!valid) return valid;

  if (pod_meta.userns()) {
    const auto& mappings = ctx->namespace_options().userns_options();
    auto mapped = [](uint32_t id, const auto& ranges) {
      return std::ranges::any_of(ranges, [id](const auto& range) {
        return id >= range.container_id() &&
               uint64_t{id} - range.container_id() < range.length();
      });
    };
    if (!mapped(pod_meta.run_as_user(), mappings.uids()))
      return std::unexpected(
          "container UID is outside the user namespace mapping");
    if (!mapped(pod_meta.run_as_group(), mappings.gids()))
      return std::unexpected(
          "container GID is outside the user namespace mapping");
  }

  ctx->mutable_run_as_user()->set_value(pod_meta.run_as_user());
  ctx->mutable_run_as_group()->set_value(pod_meta.run_as_group());
  ctx->clear_supplemental_groups();
  // Do not add image-defined groups to the validated submission identity.
  ctx->set_supplemental_groups_policy(runtime::v1::Strict);
  if (!pod_meta.userns()) {
    for (gid_t gid : host_gids.subspan(1)) {
      if (gid != host_gids.front()) ctx->add_supplemental_groups(gid);
    }
  }
  return {};
}

constexpr uint32_t kInitialTerminalSizeDiagnosticLimit = 8;

bool ShouldLogInitialTerminalSizeDiagnostic() {
  static std::atomic_uint32_t count{0};
  return count.fetch_add(1, std::memory_order_relaxed) <
         kInitialTerminalSizeDiagnosticLimit;
}

std::vector<uint32_t> GetTaskCounts_(const StepToSupv& step) {
  std::vector<uint32_t> counts(step.nodelist_size(), 0);
  for (uint32_t node_index : step.task_node_list()) ++counts[node_index];
  return counts;
}

uint32_t GetCurrentStepNodeId_(const StepToSupv& step) {
  auto it = std::ranges::find(step.nodelist(), g_config.CranedIdOfThisNode);
  return static_cast<uint32_t>(it - step.nodelist().begin());
}

uint32_t GetLocalTaskId_(const StepToSupv& step, task_id_t task_id) {
  const auto& task_node_list = step.task_node_list();
  const uint32_t node_id = task_node_list.Get(task_id);
  uint32_t local_task_id = 0;
  for (task_id_t preceding_task_id = 0; preceding_task_id < task_id;
       ++preceding_task_id) {
    if (task_node_list.Get(preceding_task_id) == node_id) ++local_task_id;
  }
  return local_task_id;
}

std::string FormatTaskIds_(const StepToSupv& step) {
  std::vector<task_id_t> task_ids;
  task_ids.reserve(step.task_res_map_size());
  for (const auto& entry : step.task_res_map())
    task_ids.emplace_back(entry.first);
  std::ranges::sort(task_ids);
  return fmt::format("{}", fmt::join(task_ids, ","));
}

CraneErrCode ApplyUserNsMountMappings_(const PasswordEntry& pwd, gid_t egid,
                                       cri::api::ContainerConfig* config) {
  using cri::CriClient;

  const auto& sec_ctx = config->mutable_linux()->mutable_security_context();
  uid_t run_as_user = sec_ctx->run_as_user().value();
  gid_t run_as_group = sec_ctx->run_as_group().value();

  const auto& uid_mapping =
      sec_ctx->mutable_namespace_options()->mutable_userns_options()->uids(0);
  const auto& gid_mapping =
      sec_ctx->mutable_namespace_options()->mutable_userns_options()->gids(0);

  // Use idmapped mounts for user ns.
  // Code below could be unintuitive. Check vfsuid for details.
  auto kuid = run_as_user + uid_mapping.host_id();
  auto kgid = run_as_group + gid_mapping.host_id();

  auto mount_uid_mapping = CriClient::MakeIdMapping(kuid, pwd.Uid(), 1);
  auto mount_gid_mapping = CriClient::MakeIdMapping(kgid, egid, 1);

  // modify mounts, see comments regarding *mapping members
  for (auto& mount : *config->mutable_mounts()) {
    mount.mutable_uidmappings()->Add()->CopyFrom(mount_uid_mapping);
    mount.mutable_gidmappings()->Add()->CopyFrom(mount_gid_mapping);
  }

  return CraneErrCode::SUCCESS;
}

struct BindFsMountOffsets {
  int64_t uid_offset{0};
  int64_t gid_offset{0};
};

std::expected<BindFsMountOffsets, std::string> ComputeBindFsMountOffsets_(
    uid_t kuid, gid_t kgid,
    const runtime::v1::LinuxContainerSecurityContext& sec_ctx) {
  if (!sec_ctx.has_run_as_user() || !sec_ctx.has_run_as_group()) {
    return std::unexpected(
        "missing run_as_user/run_as_group in container config");
  }
  const int64_t raw_run_as_user = sec_ctx.run_as_user().value();
  const int64_t raw_run_as_group = sec_ctx.run_as_group().value();
  if (raw_run_as_user < 0 ||
      raw_run_as_user > std::numeric_limits<uint32_t>::max() ||
      raw_run_as_group < 0 ||
      raw_run_as_group > std::numeric_limits<uint32_t>::max()) {
    return std::unexpected(
        std::format("invalid run_as identity: uid={}, gid={}", raw_run_as_user,
                    raw_run_as_group));
  }
  const uint32_t run_as_user = static_cast<uint32_t>(raw_run_as_user);
  const uint32_t run_as_group = static_cast<uint32_t>(raw_run_as_group);

  const auto& userns_opts = sec_ctx.namespace_options().userns_options();
  auto find_mapping = [](uint32_t id,
                         const auto& ranges) -> const runtime::v1::IDMapping* {
    for (const auto& range : ranges) {
      if (id >= range.container_id() &&
          static_cast<uint64_t>(id) -
                  static_cast<uint64_t>(range.container_id()) <
              static_cast<uint64_t>(range.length())) {
        return &range;
      }
    }
    return nullptr;
  };

  const auto* uid_mapping = find_mapping(run_as_user, userns_opts.uids());
  if (uid_mapping == nullptr) {
    return std::unexpected(std::format(
        "no userns UID mapping covers run_as_user {}", run_as_user));
  }
  const auto* gid_mapping = find_mapping(run_as_group, userns_opts.gids());
  if (gid_mapping == nullptr) {
    return std::unexpected(std::format(
        "no userns GID mapping covers run_as_group {}", run_as_group));
  }

  auto uid_offset = bindfs::IdMappedBindFs::ComputeOffset(
      uid_mapping->host_id(), uid_mapping->container_id(),
      uid_mapping->length(), run_as_user, kuid);
  if (!uid_offset) {
    return std::unexpected(std::format("UID mapping: {}", uid_offset.error()));
  }
  auto gid_offset = bindfs::IdMappedBindFs::ComputeOffset(
      gid_mapping->host_id(), gid_mapping->container_id(),
      gid_mapping->length(), run_as_group, kgid);
  if (!gid_offset) {
    return std::unexpected(std::format("GID mapping: {}", gid_offset.error()));
  }
  return BindFsMountOffsets{*uid_offset, *gid_offset};
}

std::expected<std::filesystem::path, std::string> ResolveContainerLogFile_(
    const cri::api::PodSandboxConfig& pod_config, step_id_t step_id,
    std::string_view craned_id) {
  if (pod_config.log_directory().empty()) {
    return std::unexpected("pod config is missing log_directory");
  }
  return std::filesystem::path(pod_config.log_directory()) /
         std::format(ContainerInstance::kContainerLogFilePattern, step_id,
                     craned_id);
}
}  // namespace

using namespace std::chrono_literals;
using Common::CgroupManager;
using Common::kStepRequestCheckIntervalMs;

CraneErrCode StepInstance::Prepare() {
  if (!(IsCalloc() || IsContainer() || IsPod())) {
    auto sh_path =
        g_config.CraneScriptDir /
        fmt::format("Crane-{}.{}.sh", g_config.JobId, g_config.StepId);

    // Write privately, then publish the completed script atomically. In
    // particular, never truncate a leftover user-owned script in place.
    auto tmp_path = sh_path.string() + ".XXXXXX";
    int fd = mkostemp(tmp_path.data(), O_CLOEXEC);
    if (fd == -1) {
      CRANE_ERROR("Failed to create script {}: {}", sh_path, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    absl::Cleanup cleanup = [&] {
      if (fd != -1) close(fd);
      unlink(tmp_path.c_str());
    };

    std::string_view remaining = m_step_to_supv_.sh_script();
    while (!remaining.empty()) {
      ssize_t written = write(fd, remaining.data(), remaining.size());
      if (written < 0 && errno == EINTR) continue;
      if (written <= 0) {
        CRANE_ERROR("Failed to write script {}: {}", sh_path, strerror(errno));
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
      remaining.remove_prefix(written);
    }
    if (gids.empty() || fchown(fd, m_step_to_supv_.uid(), gids[0]) != 0 ||
        fchmod(fd, 0700) != 0) {
      CRANE_ERROR("Failed to set script ownership/permissions for {}", sh_path);
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    int close_result = close(fd);
    fd = -1;
    if (close_result != 0 || rename(tmp_path.c_str(), sh_path.c_str()) != 0) {
      CRANE_ERROR("Failed to publish script {}: {}", sh_path, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    script_path = sh_path;
  }

  // Init CriClient before preparation
  if ((IsPod() || IsContainer()) && InitCriClient() != CraneErrCode::SUCCESS) {
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  // Init cfored
  if (IsCrun()) {
    InitCforedClient();

    auto* cfored_client = GetCforedClient();
    if (x11) {
      X11Meta x11_meta{};
      if (x11_fwd)
        x11_meta.x11_port = cfored_client->InitUvX11FwdHandler();
      else
        x11_meta.x11_port = GetStep().interactive_meta().x11_meta().port();

      CRANE_TRACE("Crun task x11 enabled. Forwarding: {}, X11 Port: {}",
                  x11_fwd, x11_meta.x11_port);

      auto x11_auth_path =
          fmt::sprintf("%s/.crane/xauth/.Xauthority-XXXXXX", pwd.HomeDir());

      bool ok = util::os::CreateFoldersForFileEx(x11_auth_path, pwd.Uid(),
                                                 pwd.Gid(), 0700);
      if (!ok) {
        CRANE_ERROR("Failed to create xauth source file for");
        return CraneErrCode::ERR_SYSTEM_ERR;
      }

      // Default file permission is 0600.
      int xauth_fd = mkstemp(x11_auth_path.data());
      if (xauth_fd == -1) {
        CRANE_ERROR("mkstemp() for xauth file failed: {}\n", strerror(errno));
        return CraneErrCode::ERR_SYSTEM_ERR;
      }

      int ret = fchown(xauth_fd, pwd.Uid(), pwd.Gid());
      if (ret == -1) {
        CRANE_ERROR("fchown() for xauth file failed: {}\n", strerror(errno));
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
      x11_meta.x11_auth_path = x11_auth_path;
      this->x11_meta = std::move(x11_meta);
      close(xauth_fd);
    }
    if (!IsDaemon() && !m_step_to_supv_.interactive_meta().mpi().empty()) {
      auto runtime =
          mpi::CreateRuntime(m_step_to_supv_.interactive_meta().mpi());
      if (!runtime) {
        mpi_init_failed = true;
        return CraneErrCode::ERR_INVALID_PARAM;
      }
      uint32_t effective_prolog_timeout = 0;
      if (!g_config.JobLifecycleHook.Prologs.empty() ||
          !g_config.JobLifecycleHook.TaskPrologs.empty() ||
          g_config.JobLifecycleHook.PrologTimeout > 0) {
        effective_prolog_timeout =
            g_config.JobLifecycleHook.PrologEpilogTimeout > 0
                ? g_config.JobLifecycleHook.PrologEpilogTimeout
                : g_config.JobLifecycleHook.PrologTimeout;
      }
      const uint32_t endpoint_wait_timeout =
          effective_prolog_timeout > 0 ? effective_prolog_timeout + 15U : 0U;
      mpi::Config mpi_config{
          .UseTls = g_config.CforedListenConf.TlsConfig.Enabled,
          .TlsCerts = g_config.CforedListenConf.TlsConfig.TlsCerts,
          .DomainSuffix = g_config.CforedListenConf.TlsConfig.DomainSuffix,
          .CompressedRpc = g_config.CompressedRpc,
          .CraneBaseDir = g_config.CraneBaseDir,
          .CraneScriptDir = g_config.CraneScriptDir,
          .CranedUnixSocketPath = g_config.CranedUnixSocketPath,
          .CranedIdOfThisNode = g_config.CranedIdOfThisNode,
          .CranedIdToNodeHostname = g_config.CranedIdToNodeHostname,
          .CranedIdToNodeAddr = g_config.CranedIdToNodeAddr,
          .EnableSlurmCompatibleEnv = g_config.EnableSlurmCompatibleEnv,
          .EndpointWaitTimeoutSec = endpoint_wait_timeout,
          .OnPmiFailure = [] {
            g_task_mgr->TerminateStepAsync(TaskFinalizeCause::MPI_FAILURE);
          }};

      if (!InitMpiRuntime(std::move(runtime), mpi_config)) {
        return CraneErrCode::ERR_GENERIC_FAILURE;
      }
    }
  }
  return CraneErrCode::SUCCESS;
}

bool StepInstance::InitMpiRuntime(std::unique_ptr<mpi::Runtime> runtime,
                                  const mpi::Config& config) {
  auto* runtime_ptr = runtime.get();
  {
    std::lock_guard lock(m_mpi_runtime_mutex_);
    if (m_mpi_termination_requested_) return false;
    m_mpi_runtime_closing_ = false;
    mpi_runtime = std::move(runtime);
  }
  if (!runtime_ptr->Init(config, m_step_to_supv_)) {
    ResetMpiRuntime();
    std::lock_guard lock(m_mpi_runtime_mutex_);
    if (!m_mpi_termination_requested_) {
      mpi_init_failed = true;
    }
    return false;
  }
  return true;
}

void StepInstance::PublishMpiRuntime(std::unique_ptr<mpi::Runtime> runtime) {
  std::lock_guard lock(m_mpi_runtime_mutex_);
  m_mpi_runtime_closing_ = false;
  mpi_runtime = std::move(runtime);
}

bool StepInstance::DeliverMpiEndpoints(
    const std::vector<std::pair<CranedId, std::string>>& peers) {
  mpi::Runtime* runtime = nullptr;
  {
    std::lock_guard lock(m_mpi_runtime_mutex_);
    if (m_mpi_runtime_closing_ || !mpi_runtime) return false;
    runtime = mpi_runtime.get();
    ++m_mpi_endpoint_deliveries_;
  }
  struct DeliveryGuard {
    StepInstance* self;
    ~DeliveryGuard() {
      std::lock_guard lock(self->m_mpi_runtime_mutex_);
      --self->m_mpi_endpoint_deliveries_;
      if (self->m_mpi_endpoint_deliveries_ == 0 &&
          self->m_mpi_runtime_closing_) {
        self->m_mpi_runtime_cv_.notify_all();
      }
    }
  } guard{this};
  return runtime->ReceivePeers(peers);
}

void StepInstance::BeginMpiTermination() {
  mpi::Runtime* runtime = nullptr;
  {
    std::lock_guard lock(m_mpi_runtime_mutex_);
    m_mpi_termination_requested_ = true;
    if (m_mpi_runtime_closing_ || !mpi_runtime) return;
    runtime = mpi_runtime.get();
    ++m_mpi_endpoint_deliveries_;
  }
  struct DeliveryGuard {
    StepInstance* self;
    ~DeliveryGuard() {
      std::lock_guard lock(self->m_mpi_runtime_mutex_);
      --self->m_mpi_endpoint_deliveries_;
      if (self->m_mpi_endpoint_deliveries_ == 0 &&
          self->m_mpi_runtime_closing_) {
        self->m_mpi_runtime_cv_.notify_all();
      }
    }
  } guard{this};
  runtime->BeginTermination();
}

void StepInstance::ResetMpiRuntime() {
  std::unique_ptr<mpi::Runtime> runtime;
  {
    std::unique_lock lock(m_mpi_runtime_mutex_);
    m_mpi_runtime_closing_ = true;
    m_mpi_runtime_cv_.wait(lock,
                           [this] { return m_mpi_endpoint_deliveries_ == 0; });
    runtime = std::move(mpi_runtime);
  }
  runtime.reset();
}

void StepInstance::CleanUp() {
  // Clean up any remaining task instances (e.g. containers / IdMappedBindFs)
  // before closing the CRI client and tearing down cgroups.
  for (auto& [task_id, task] : m_task_map_) {
    if (task) {
      (void)task->Cleanup();
    }
  }
  m_task_map_.clear();

  ResetMpiRuntime();
  if (script_path.has_value()) util::os::DeleteFile(script_path.value());
  if (x11_meta.has_value()) {
    auto x11_auth_path = x11_meta.value().x11_auth_path;
    if (!x11_auth_path.empty() && !absl::EndsWith(x11_auth_path, "XXXXXX")) {
      std::error_code ec;
      bool ok = std::filesystem::remove(x11_auth_path, ec);
      if (!ok)
        CRANE_ERROR("Failed to remove x11 auth {}: {}", x11_auth_path,
                    ec.message());
    }
  }

  if (step_user_cg) {
    step_user_cg->KillAllProcesses(SIGKILL);
    CgroupManager::ThawCgroupTreeBestEffort(step_user_cg->CgroupPath());
    int cnt = 0;

    while (true) {
      if (step_user_cg->Empty()) break;

      if (cnt >= 5) {
        CRANE_ERROR(
            "Couldn't kill the processes in cgroup {} after {} times. "
            "Skipping it.",
            step_user_cg->CgroupName(), cnt);
        break;
      }

      step_user_cg->KillAllProcesses(SIGKILL);
      ++cnt;
      std::this_thread::sleep_for(100ms);
    }
    oom_monitor.Stop();
    step_user_cg->Destroy();

    step_user_cg.reset();
  }
  StopCforedClient();
  // Explicitly release CriClient
  StopCriClient();
}

bool StepInstance::IsBatch() const noexcept {
  return this->m_step_to_supv_.type() == crane::grpc::Batch;
}

bool StepInstance::IsInteractive() const noexcept {
  return interactive_type.has_value();
}

bool StepInstance::IsCrun() const noexcept {
  return interactive_type.has_value() &&
         interactive_type.value() == crane::grpc::Crun;
}

bool StepInstance::IsCalloc() const noexcept {
  return interactive_type.has_value() &&
         interactive_type.value() == crane::grpc::Calloc;
}

bool StepInstance::IsPod() const noexcept { return is_pod; }

bool StepInstance::IsContainer() const noexcept { return is_container; }

bool StepInstance::IsDaemon() const noexcept {
  return step_type == crane::grpc::StepType::DAEMON;
}
bool StepInstance::IsPrimary() const noexcept {
  return step_type == crane::grpc::StepType::PRIMARY;
}

EnvMap StepInstance::GetStepProcessEnv() const {
  std::unordered_map<std::string, std::string> env_map;

  // Job env from CraneD
  for (auto& [name, value] : g_config.JobEnv) {
    env_map.emplace(name, value);
  }

  // Crane env will override user task env;
  for (const auto& [name, value] : m_step_to_supv_.env()) {
    env_map.emplace(name, value);
  }

  if (m_step_to_supv_.get_user_env()) {
    // If --get-user-env is set, the new environment is inherited
    // from the execution CraneD rather than the submitting node.
    //
    // Since we want to reinitialize the environment variables of the user
    // by reloading the settings in something like .bashrc or /etc/profile,
    // we are actually performing two steps: login -> start shell.
    // Shell starting is done by calling "bash --login".
    //
    // During shell starting step, the settings in
    // /etc/profile, ~/.bash_profile, ... are loaded.
    //
    // During login step, "HOME" and "SHELL" are set.
    // Here we are just mimicking the login module.

    // Slurm uses `su <username> -c /usr/bin/env` to retrieve
    // all the environment variables.
    // We use a more tidy way.
    env_map.emplace("HOME", pwd.HomeDir());
    env_map.emplace("SHELL", pwd.Shell());
  }

  if (IsPrimary() && (IsBatch() || m_step_to_supv_.has_batch_meta())) {
    env_map.insert_or_assign("ENVIRONMENT", "BATCH");
    if (auto hostname = util::os::GetHostname(); hostname) {
      env_map.insert_or_assign("HOSTNAME", std::move(hostname.value()));
    } else {
      // Do not report the submit host or the scheduler's node alias.
      env_map.erase("HOSTNAME");
    }
  }

  int64_t time_limit_sec = m_step_to_supv_.time_limit().seconds();
  int64_t hours = time_limit_sec / 3600;
  int64_t minutes = (time_limit_sec % 3600) / 60;
  int64_t seconds = time_limit_sec % 60;
  std::string time_limit =
      fmt::format("{:0>2}:{:0>2}:{:0>2}", hours, minutes, seconds);
  env_map.emplace("CRANE_TIMELIMIT", time_limit);

  env_map.insert_or_assign("CRANE_WORKING_DIR", m_step_to_supv_.cwd());
  const uint32_t step_task_count =
      static_cast<uint32_t>(m_step_to_supv_.task_node_list_size());
  const uint32_t step_node_count =
      static_cast<uint32_t>(m_step_to_supv_.nodelist_size());
  const auto task_ids = FormatTaskIds_(m_step_to_supv_);
  const auto task_counts = GetTaskCounts_(m_step_to_supv_);
  const auto task_counts_str = absl::StrJoin(task_counts, ",");
  env_map.insert_or_assign("CRANE_STEP_NUM_TASKS",
                           std::to_string(step_task_count));
  env_map.insert_or_assign("CRANE_GTIDS", task_ids);

  const bool batch_like_primary =
      IsPrimary() &&
      (IsBatch() || IsCalloc() || m_step_to_supv_.has_batch_meta());
  if (!IsDaemon() && !batch_like_primary) {
    env_map.insert_or_assign("CRANE_STEP_ID",
                             std::to_string(m_step_to_supv_.step_id()));
    env_map.insert_or_assign("CRANE_STEP_NODELIST",
                             absl::StrJoin(m_step_to_supv_.nodelist(), ";"));
    env_map.insert_or_assign("CRANE_STEP_NUM_NODES",
                             std::to_string(step_node_count));
    env_map.insert_or_assign("CRANE_TASKS_PER_NODE", task_counts_str);
  }

  // SLURM
  if (g_config.EnableSlurmCompatibleEnv) {
    if (pwd.Valid()) env_map.insert_or_assign("SLURM_JOB_USER", pwd.Username());
    const auto slurm_nodelist = absl::StrJoin(m_step_to_supv_.nodelist(), ",");
    ResourceInNodeV3 step_res(m_step_to_supv_.res());
    const cpu_t cpus_on_node = step_res.GetCpuSet().cpu_count;
    const uint64_t gpus_on_node = step_res.ToResourceView().GpuCount();
    if (m_step_to_supv_.external_launcher()) {
      env_map.insert_or_assign("SLURM_EXTERNAL_LAUNCHER", "1");
    }
    const auto& mpi_type = m_step_to_supv_.interactive_meta().mpi();
    if (IsCrun() && !IsDaemon() && !mpi_type.empty())
      env_map.insert_or_assign("SLURM_MPI_TYPE", mpi_type);
    env_map.insert_or_assign("SLURM_CPU_BIND_TYPE", "none");
    env_map.insert_or_assign(
        "SLURM_CPUS_ON_NODE",
        fmt::format("{}", static_cast<double>(cpus_on_node)));
    env_map.insert_or_assign(
        "SLURM_CPUS_PER_TASK",
        fmt::format("{}", m_step_to_supv_.cpus_per_task()));
    env_map.insert_or_assign(
        "SLURM_MEM_PER_NODE",
        std::to_string(m_step_to_supv_.res().memory_bytes() /
                       static_cast<uint64_t>(1024 * 1024)));
    if (gpus_on_node > 0) {
      env_map.insert_or_assign("SLURM_GPUS_ON_NODE",
                               std::to_string(gpus_on_node));
    }
    env_map.insert_or_assign("SLURM_WORKING_DIR", m_step_to_supv_.cwd());
    env_map.insert_or_assign("SLURM_STEP_NUM_TASKS",
                             std::to_string(step_task_count));
    env_map.insert_or_assign("SLURM_GTIDS", task_ids);
    env_map.insert_or_assign("SLURM_RESTART_COUNT",
                             std::to_string(m_step_to_supv_.requeue_count()));

    if (!IsDaemon() && !batch_like_primary) {
      env_map.insert_or_assign("SLURM_NNODES", std::to_string(step_node_count));
      env_map.insert_or_assign("SLURM_NTASKS", std::to_string(step_task_count));
      env_map.insert_or_assign("SLURM_NPROCS", std::to_string(step_task_count));
      env_map.insert_or_assign(
          "SLURM_NTASKS_PER_NODE",
          std::to_string(m_step_to_supv_.ntasks_per_node()));
      env_map.insert_or_assign("SLURM_TASKS_PER_NODE", task_counts_str);
      env_map.insert_or_assign("SLURM_STEP_TASKS_PER_NODE", task_counts_str);

      env_map.insert_or_assign("SLURM_STEP_ID",
                               std::to_string(m_step_to_supv_.step_id()));
      env_map.insert_or_assign("SLURM_STEPID",
                               std::to_string(m_step_to_supv_.step_id()));
      env_map.insert_or_assign("SLURM_STEP_NODELIST", slurm_nodelist);
      env_map.insert_or_assign("SLURM_STEP_NUM_NODES",
                               std::to_string(step_node_count));
      const auto node_id = GetCurrentStepNodeId_(m_step_to_supv_);
      env_map.insert_or_assign("SLURM_NODEID", std::to_string(node_id));
      env_map.insert_or_assign("SLURM_STEP_NODEID", std::to_string(node_id));
    }
  }

  return env_map;
}

EnvMap StepInstance::GetTaskEpilogEnv(task_id_t task_id) const {
  auto env_map = GetStepProcessEnv();

  // Keep task identifiers consistent with the environment used by task
  // processes. This environment is constructed in the supervisor parent,
  // because the task's private m_env_ is initialized only after fork().
  env_map.insert_or_assign("CRANE_PROCID", std::to_string(task_id));
  env_map.insert_or_assign("CRANE_PROC_ID", std::to_string(task_id));
  const auto local_task_id =
      std::to_string(GetLocalTaskId_(m_step_to_supv_, task_id));
  env_map.insert_or_assign("CRANE_LOCALID", local_task_id);
  if (g_config.EnableSlurmCompatibleEnv) {
    env_map.insert_or_assign("SLURM_PROCID", std::to_string(task_id));
    env_map.insert_or_assign("SLURM_LOCALID", local_task_id);

    const bool batch_like_primary =
        IsPrimary() &&
        (IsBatch() || IsCalloc() || m_step_to_supv_.has_batch_meta());
    if (!IsDaemon() && !batch_like_primary) {
      const auto node_id = m_step_to_supv_.task_node_list().Get(task_id);
      env_map.insert_or_assign("SLURM_NODEID", std::to_string(node_id));
      env_map.insert_or_assign("SLURM_STEP_NODEID", std::to_string(node_id));
      env_map.insert_or_assign("SLURM_STEP_PROCID", std::to_string(task_id));
      env_map.insert_or_assign("SLURM_STEP_LOCALID", local_task_id);
    }
  }

  env_map.insert_or_assign("CRANE_SCRIPT_CONTEXT", "task_epilog");
  if (pwd.Valid()) {
    // RunPrologOrEpiLog uses an explicit environment and does not inherit
    // USER/LOGNAME from the supervisor's ambient environment.
    env_map.insert_or_assign("USER", pwd.Username());
    env_map.insert_or_assign("LOGNAME", pwd.Username());
  }

  return env_map;
}

void StepInstance::GotNewStatus(StepStatus new_status) {
  if (IsFinishedStepStatus(new_status)) {
    if (m_status_ == new_status) return;

    if (m_status_ != StepStatus::Running &&
        m_status_ != StepStatus::Completing &&
        m_status_ != StepStatus::Starting &&
        m_status_ != StepStatus::Configuring) {
      CRANE_WARN(
          "[Step {}.{}] Step status is not "
          "Running/Completing/Starting/Configuring when receiving new finished "
          "status {}, current status: {}.",
          job_id, step_id, new_status, m_status_.load());
    }

    m_status_ = new_status;
    return;
  }

  switch (new_status) {
  case StepStatus::Configuring:
  case StepStatus::Pending:
  case StepStatus::Invalid: {
    CRANE_ERROR("[Step #{}.{}] Invalid new status received: {}, ignored.",
                job_id, step_id, new_status);
    return;
  }

  case StepStatus::Running: {
    if (m_status_ != StepStatus::Configuring &&
        m_status_ != StepStatus::Starting) {
      CRANE_WARN(
          "[Step {}.{}] Step status is not 'Configuring' when "
          "receiving new status 'Running', current status: {}.",
          job_id, step_id, m_status_.load());
    }
    break;
  }

  case StepStatus::Starting: {
    CRANE_ASSERT_MSG(!this->IsDaemon(),
                     "Daemon step should never be set to STARTING status");

    if (m_status_ != StepStatus::Configuring)
      CRANE_WARN(
          "[Step {}.{}] Step status is not 'Configuring' when "
          "receiving new status 'Starting', current status: {}.",
          job_id, step_id, m_status_.load());

    break;
  }

  case StepStatus::Completing: {
    if (m_status_ == StepStatus::Completing) break;
    if (m_status_ != StepStatus::Running && m_status_ != StepStatus::Starting &&
        m_status_ != StepStatus::Configuring)
      CRANE_WARN(
          "[Step {}.{}] Step status is not 'Running/Starting' when receiving "
          "new status 'Completing', current status: {}.",
          job_id, step_id, m_status_.load());
    break;
  }

  default: {
    std::unreachable();
  }
  }

  m_status_ = new_status;
}

void StepInstance::AddTaskInstance(task_id_t task_id,
                                   std::unique_ptr<ITaskInstance>&& task) {
  m_task_map_.emplace(task_id, std::move(task));
}

std::unique_ptr<ITaskInstance> StepInstance::RemoveTaskInstance(
    task_id_t task_id) {
  auto it = m_task_map_.find(task_id);
  if (it == m_task_map_.end()) {
    return nullptr;
  }
  std::unique_ptr task = std::move(it->second);
  m_task_map_.erase(it);
  return task;
}

bool StepInstance::AllTaskFinished() const { return m_task_map_.empty(); }

bool StepInstance::AllTaskMainProcessesExited() const {
  for (const auto& task_entry : m_task_map_) {
    const ITaskInstance& task_instance = *task_entry.second;
    if (task_instance.GetExecId().has_value() &&
        !task_instance.GetFinalInfo()->raw_exit.has_value()) {
      return false;
    }
  }
  return true;
}

void StepInstance::CleanResidualProcesses() {
  if ((IsTerminating() && !HasStartedTermination()) ||
      IsWaitingForTermination() || !IsCrun() || m_residual_processes_cleaned_ ||
      AllTaskFinished() || !AllTaskMainProcessesExited())
    return;

  if (step_user_cg) {
    CgroupManager::ThawCgroupTreeBestEffort(step_user_cg->CgroupPath());
    if (step_user_cg->KillSubtree()) {
      m_residual_processes_cleaned_ = true;
      return;
    }
  }

  bool success = true;
  for (const auto& [task_id, task] : m_task_map_) {
    if (!task->GetExecId().has_value()) continue;
    if (task->Kill(SIGKILL) != CraneErrCode::SUCCESS) {
      CRANE_WARN("[Task #{}] Failed to kill residual task processes.", task_id);
      success = false;
    }
  }
  m_residual_processes_cleaned_ = success;
}

namespace {
constexpr bool IsPreSpawnFailureCause_(TaskFinalizeCause cause) noexcept {
  switch (cause) {
  case TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED:
  case TaskFinalizeCause::STEP_PREPARE_FAILED:
  case TaskFinalizeCause::STEP_CGROUP_FAILED:
  case TaskFinalizeCause::TASK_PREPARE_FAILED:
  case TaskFinalizeCause::TASK_SPAWN_FAILED:
  case TaskFinalizeCause::DAEMON_PROLOG_FAILED:
    return true;
  default:
    return false;
  }
}
}  // namespace

TaskFinalizeCause StepInstance::RequestTermination(TaskFinalizeCause cause) {
  if (!m_termination_cause_) {
    CRANE_ASSERT(UsesKillWait_(cause));
    m_termination_cause_ = cause;
    if (cause != TaskFinalizeCause::MPI_FAILURE) BeginMpiTermination();
    for (const auto& [task_id, task] : m_task_map_) {
      if (!task->GetExecId().has_value() &&
          IsPreSpawnFailureCause_(task->GetFinalInfo()->cause)) {
        continue;
      }
      task->GetFinalInfo()->cause = cause;
    }
  }
  return *m_termination_cause_;
}

bool StepInstance::BeginTermination(TaskFinalizeCause cause,
                                    uint32_t kill_wait_seconds,
                                    std::chrono::steady_clock::time_point now) {
  if (HasStartedTermination()) return false;
  cause = RequestTermination(cause);
  m_termination_intent_recorded_ = true;
  m_termination_started_ = true;

  for (const auto& [task_id, task] : m_task_map_) {
    if (!task->GetExecId().has_value() &&
        IsPreSpawnFailureCause_(task->GetFinalInfo()->cause)) {
      continue;
    }
    task->GetFinalInfo()->cause = cause;
    auto exec_id = task->GetExecId();
    if (!exec_id || !task->HasLiveProcesses()) continue;
    // CRI owns its graceful stop. While the task remains live, failures are
    // retried at the shared deadline without granting another grace period.
    // After an exit event, finalization performs best-effort cleanup.
    if (std::holds_alternative<std::string>(*exec_id)) {
      if (task->Kill(SIGTERM) == CraneErrCode::SUCCESS)
        m_termination_killed_tasks_.insert(task_id);
      continue;
    }
    const int graceful_sig =
        ((cause == TaskFinalizeCause::CFORED_DISCONNECTED ||
          cause == TaskFinalizeCause::NORMAL) &&
         IsInteractive())
            ? SIGHUP
            : SIGTERM;
    for (int signal : {SIGCONT, graceful_sig}) {
      if (task->Kill(signal) != CraneErrCode::SUCCESS) {
        CRANE_WARN("[Task #{}] Failed to send termination signal {}.", task_id,
                   signal);
      }
    }
  }
  if (std::ranges::any_of(m_task_map_, [](const auto& entry) {
        return entry.second->HasLiveProcesses();
      })) {
    m_kill_deadline_ = now + KillWaitDuration_(kill_wait_seconds);
    CRANE_DEBUG("[Step #{}.{}] Waiting up to {} seconds for task termination.",
                job_id, step_id, KillWaitDuration_(kill_wait_seconds).count());
  }
  return true;
}

void StepInstance::RetrySignalsAfterDelayedThaw(
    std::chrono::steady_clock::time_point now) {
  const bool in_grace_window =
      !m_termination_started_ ||
      (m_kill_deadline_.has_value() && now < *m_kill_deadline_);
  const int follow_up_sig =
      ((m_termination_cause_ == TaskFinalizeCause::CFORED_DISCONNECTED ||
        m_termination_cause_ == TaskFinalizeCause::NORMAL) &&
       IsInteractive())
          ? SIGHUP
          : SIGTERM;
  for (const auto& [task_id, task] : m_task_map_) {
    auto exec_id = task->GetExecId();
    if (!exec_id || !task->HasLiveProcesses()) continue;
    if (std::holds_alternative<std::string>(*exec_id)) continue;

    if (in_grace_window) {
      for (int signal : {SIGCONT, follow_up_sig}) {
        (void)task->Kill(signal);
      }
    } else {
      m_termination_killed_tasks_.erase(task_id);
      if (task->Kill(SIGKILL) == CraneErrCode::SUCCESS) {
        m_termination_killed_tasks_.insert(task_id);
      } else if (!m_kill_deadline_.has_value()) {
        m_kill_deadline_ = now;
      }
    }
  }
}

void StepInstance::CheckTermination(std::chrono::steady_clock::time_point now) {
  if (!m_kill_deadline_) return;
  if (std::ranges::none_of(m_task_map_, [](const auto& entry) {
        return entry.second->HasLiveProcesses();
      })) {
    m_kill_deadline_.reset();
    return;
  }
  if (now < *m_kill_deadline_) return;
  bool retry = false;
  for (const auto& [task_id, task] : m_task_map_) {
    if (!task->HasLiveProcesses() ||
        m_termination_killed_tasks_.contains(task_id))
      continue;
    CRANE_INFO("[Task #{}] KillWait expired; forcing termination.", task_id);
    if (task->Kill(SIGKILL) != CraneErrCode::SUCCESS) {
      retry = true;
      CRANE_WARN("[Task #{}] Failed to terminate after KillWait; will retry.",
                 task_id);
    } else {
      m_termination_killed_tasks_.insert(task_id);
    }
  }
  // Keep the original deadline after failure: the poll retries immediately
  // without resending TERM or extending the grace period.
  if (!retry) m_kill_deadline_.reset();
}

void StepInstance::InitOomMonitor() {
  if (!step_user_cg) return;
  if (!oom_monitor.Start(
          Common::CgroupManager::MemoryCgroupPath(step_user_cg->CgroupName()),
          Common::CgroupManager::MemoryCgroupPath(
              Common::CgConstant::kRootCgNamePrefix + "/" + g_config.JobCgStr),
          Common::CgroupManager::IsCgV2())) {
    CRANE_WARN("[Step #{}.{}] OOM monitoring is incomplete", job_id, step_id);
  }
}

void StepInstance::RecordTaskResult(StepStatus new_status, uint32_t exit_code,
                                    std::optional<std::string> reason,
                                    const TaskFinalInfo& final_info) {
  // Preserve task-result aggregation independently of OOM detection.
  auto& result = final_termination_status;
  if (result.max_exit_code < exit_code) {
    result.max_exit_code = exit_code;
    result.final_status_on_termination = new_status;
    result.final_reason_on_termination = reason.value_or("");
  }
  if (new_status != StepStatus::Completed)
    result.final_status_on_termination = new_status;

  if (final_info.oom_reason.has_value() && !final_info.oom_reason->empty() &&
      m_task_oom_reason_.empty()) {
    m_task_oom_reason_ = *final_info.oom_reason;
  }

  switch (final_info.cause) {
  case TaskFinalizeCause::NORMAL:
    m_has_natural_task_exit_ |= final_info.raw_exit.has_value();
    break;
  case TaskFinalizeCause::CANCELLED_BY_USER:
  case TaskFinalizeCause::TIMEOUT:
  case TaskFinalizeCause::DEADLINE:
  case TaskFinalizeCause::CFORED_DISCONNECTED:
    m_has_explicit_termination_ = true;
    break;
  default:
    break;
  }
}

void StepInstance::FinalizeOomStatus() {
  CRANE_ASSERT(AllTaskFinished());
  // Each task's cleanup saved its evidence before removing the cgroup. Drain
  // the step monitor once, after all results, so no later task can erase OOM.
  oom_monitor.Stop();
  if (IsCalloc() || !m_has_natural_task_exit_ || m_has_explicit_termination_)
    return;

  const auto& evidence = oom_monitor.GetEvidence();
  auto& result = final_termination_status;
  if (!m_task_oom_reason_.empty()) {
    result.final_status_on_termination = StepStatus::OutOfMemory;
    result.final_reason_on_termination = m_task_oom_reason_;
  } else if (!evidence.workload.empty()) {
    result.final_status_on_termination = StepStatus::OutOfMemory;
    result.final_reason_on_termination = evidence.workload;
  } else if (!evidence.ancestor.empty()) {
    // An old-v1 parent event can reach every sibling. A batch primary owns
    // the allocation's result, but a common step must not claim a local kill.
    if (IsBatch() && IsPrimary())
      result.final_status_on_termination = StepStatus::OutOfMemory;
    if (result.final_reason_on_termination.empty())
      result.final_reason_on_termination = evidence.ancestor;
  }
}

void ITaskInstance::InitEnvMap() {
  // Job env from CraneD
  for (const auto& [name, value] : g_config.JobEnv) {
    m_env_.emplace(name, value);
  }
  // Crane env will override user task env;
  for (const auto& [name, value] : m_parent_step_inst_->GetStep().env()) {
    m_env_.emplace(name, value);
  }
  for (const auto& [name, value] : m_parent_step_inst_->GetStepProcessEnv()) {
    m_env_.insert_or_assign(name, value);
  }
  const auto local_task_id =
      std::to_string(GetLocalTaskId_(m_parent_step_inst_->GetStep(), task_id));
  m_env_.insert_or_assign("CRANE_LOCALID", local_task_id);
  if (g_config.EnableSlurmCompatibleEnv) {
    // Global task id
    m_env_.insert_or_assign("SLURM_PROCID", std::to_string(task_id));
    m_env_.insert_or_assign("SLURM_LOCALID", local_task_id);

    const bool batch_like_primary =
        m_parent_step_inst_->IsPrimary() &&
        (m_parent_step_inst_->IsBatch() || m_parent_step_inst_->IsCalloc() ||
         m_parent_step_inst_->GetStep().has_batch_meta());
    if (!m_parent_step_inst_->IsDaemon() && !batch_like_primary) {
      const auto node_id =
          m_parent_step_inst_->GetStep().task_node_list().Get(task_id);
      m_env_.insert_or_assign("SLURM_NODEID", std::to_string(node_id));
      m_env_.insert_or_assign("SLURM_STEP_NODEID", std::to_string(node_id));
      m_env_.insert_or_assign("SLURM_STEP_PROCID", std::to_string(task_id));
      m_env_.insert_or_assign("SLURM_STEP_LOCALID", local_task_id);
    }
  }
}

ProcInstance::~ProcInstance() {
  if (m_parent_step_inst_->IsCrun()) {
    auto* crun_meta = GetCrunMeta_();

    // Non-PTY stdin_write ownership transfers to CforedClient on handoff;
    // only close here if setup failed before handoff.
    if (crun_meta && !m_parent_step_inst_->pty && crun_meta->stdin_write >= 0) {
      close(std::exchange(crun_meta->stdin_write, -1));
    }
  }
}

void ProcInstance::InitEnvMap() {
  ITaskInstance::InitEnvMap();
  if (m_parent_step_inst_->IsCrun()) {
    const auto& ia_meta = m_parent_step_inst_->GetStep().interactive_meta();
    if (!ia_meta.term_env().empty()) m_env_.emplace("TERM", ia_meta.term_env());
    if (ia_meta.x11()) {
      auto const& x11_meta = ia_meta.x11_meta();

      std::string target =
          ia_meta.x11_meta().enable_forwarding() ? "" : x11_meta.target();
      m_env_["DISPLAY"] = fmt::format(
          "{}:{}", target, m_parent_step_inst_->x11_meta->x11_port - 6000);
      m_env_["XAUTHORITY"] = m_parent_step_inst_->x11_meta->x11_auth_path;
    }
  }
  m_env_.insert_or_assign("CRANE_PROCID", std::to_string(task_id));
  m_env_.insert_or_assign("CRANE_PROC_ID", std::to_string(task_id));

  if (g_config.EnableSlurmCompatibleEnv)
    m_env_.insert_or_assign("SLURM_TASK_PID", std::to_string(getpid()));

  if (m_mpi_launch_) mpi::MergeLaunchEnvironment(m_env_, *m_mpi_launch_);
}

std::string ProcInstance::ParseFilePathPattern_(const std::string& pattern,
                                                const std::string& cwd,
                                                bool is_batch_stdout,
                                                bool* is_local_file) const {
  if (is_local_file != nullptr) *is_local_file = false;
  if (pattern.empty()) {
    if (is_batch_stdout) {
      std::filesystem::path default_path = cwd;

      // Path ends with a directory, append default stdout/err file name
      // `Crane-<Job ID>.out` to the path.
      if (std::filesystem::is_directory(default_path))
        default_path =
            default_path / fmt::format("Crane-{}.out", g_config.JobId);
      return default_path;
    } else
      return "";
  }

  auto path_to_parse = pattern;
  if (absl::StrContains(path_to_parse, "\\")) {
    absl::StrReplaceAll({{"\\", ""}}, &path_to_parse);
    return path_to_parse;
  }

  auto hostname_expt = util::os::GetHostname();
  if (!hostname_expt) {
    return path_to_parse;
  }
  auto& full_hostname = hostname_expt.value();
  auto short_hostname = full_hostname.substr(0, full_hostname.find('.'));
  auto& grpc_nodelist = m_parent_step_inst_->GetStep().nodelist();
  auto node_it = std::ranges::find(grpc_nodelist, g_config.CranedIdOfThisNode);
  if (node_it == grpc_nodelist.end()) {
    CRANE_ERROR("Failed to find current node {} in nodelist",
                g_config.CranedIdOfThisNode);
    return path_to_parse;
  }
  int node_index = std::distance(grpc_nodelist.begin(), node_it);
  // Pattern with following format specifiers will be created on compute node.
  // For crun, will redirect io to local file instead of forwarding from/to
  // cfored and crun , otherwise will be forwarded from/to cfored and crun.
  const std::unordered_set<char> local_file_replacement{'A', 'a', 'N', 'n',
                                                        't'};
  // Sentinel for "%a" when the step is not an array task. Matches Slurm's
  // NO_VAL (UINT32_MAX - 1) so filenames stay compatible with Slurm tooling.
  constexpr uint32_t kNoArrayTaskIdSentinel =
      std::numeric_limits<uint32_t>::max() - 1;
  const auto& step = GetParentStep();
  const uint32_t array_task_id = step.has_array_task()
                                     ? step.array_task().task_id()
                                     : kNoArrayTaskIdSentinel;
  //clang-format off
  std::unordered_map<char, std::string> replacement_map{
      {'%', "%"},
      // Job array's master job allocation number.
      {'A', step.has_array_task()
                ? std::to_string(step.array_task().array_job_id())
                : std::to_string(g_config.JobId)},
      // Job array ID (index) number.
      {'a', std::to_string(array_task_id)},
      {'b', std::to_string(array_task_id % 10)},
      {'r', std::to_string(step.requeue_count())},
      // jobid.stepid of the running job (e.g. "128.0")
      {'J', fmt::format("{}.{}", g_config.JobId, g_config.StepId)},
      // job id
      {'j', std::to_string(g_config.JobId)},
      // step id
      {'s', std::to_string(g_config.StepId)},
      // short hostname
      {'N', std::move(short_hostname)},
      // Node identifier relative to current job (e.g. "0" is the first node of
      // the running job)
      {'n', std::to_string(node_index)},
      // task identifier (rank) relative to current step.
      {'t', std::to_string(task_id)},
      // User name
      {'u', m_parent_step_inst_->pwd.Username()},
      // Job name
      {'x', step.name()},
  };
  //clang-format on

  static constexpr re2::LazyRE2 kPatternRe = {"%%|%(\\d*)([AabjJrsNntuUx])"};
  std::string result;
  result.reserve(path_to_parse.size() + 128);

  re2::StringPiece input(path_to_parse);
  re2::StringPiece groups[3];  // 0: full match, 1: padding, 2: specifier
  size_t cursor = 0;

  while (cursor < input.size() &&
         kPatternRe->Match(input, cursor, input.size(), re2::RE2::UNANCHORED,
                           groups, 3)) {
    size_t prefix_len =
        std::distance(input.begin() + cursor, groups[0].begin());
    absl::StrAppend(&result, input.substr(cursor, prefix_len));

    re2::StringPiece full_match = groups[0];  //  "%5j" or "%%"

    // Case 1: "%%"
    if (full_match == "%%") {
      result.push_back('%');
    }  // Case 2: "%5j" or "%j"
    else {
      re2::StringPiece padding_str = groups[1];  // "5"
      char specifier = groups[2][0];             // "j"

      auto it = replacement_map.find(specifier);
      if (it == replacement_map.end()) {
        result.append(full_match.data(), full_match.size());
      } else {
        const std::string& value = it->second;
        if (local_file_replacement.contains(specifier)) {
          if (is_local_file != nullptr) *is_local_file = true;
        }
        int width = 0;
        bool is_numeric_field =
            !(specifier == 'N' || specifier == 'u' || specifier == 'x');

        if (is_numeric_field && !padding_str.empty() &&
            absl::SimpleAtoi(padding_str, &width)) {
          absl::StrAppend(&result, fmt::format("{:0>{}}", value, width));
        } else {
          absl::StrAppend(&result, value);
        }
      }
    }
    cursor += prefix_len + full_match.size();
  }

  if (cursor < input.size()) {
    absl::StrAppend(&result, input.substr(cursor));
  }
  std::filesystem::path path(result);
  if (path.is_relative()) {
    return (cwd / path).string();
  } else {
    return result;
  }
}

std::pair<std::string, bool> ProcInstance::CrunParseFilePattern_(
    const std::string& pattern) const {
  if (pattern == kCrunFwdALL) {
    return {"", true};
  } else if (pattern == kCrunFwdNONE) {
    return {"", false};
  } else {
    task_id_t req_task_id;
    if (absl::SimpleAtoi(pattern, &req_task_id)) {
      if (req_task_id == task_id) {
        return {"", true};
      } else {
        return {"", false};
      }
    }
    bool local_file{false};
    auto path = ParseFilePathPattern_(pattern, GetParentStep().cwd(), false,
                                      &local_file);
    if (!local_file) {
      return {"", true};
    } else {
      return {path, false};
    }
  }
}

CraneExpected<pid_t> ProcInstance::ForkCrunAndInitIOfd_() {
  if (!m_parent_step_inst_->IsCrun()) return fork();
  auto* meta = GetCrunMeta_();
  CRANE_DEBUG("Launch crun task #{} pty: {}", task_id,
              m_parent_step_inst_->pty);

  std::set<int> opened_fd{};
  const auto open_dev_null = [this]() -> int {
    int dev_null_fd = open("/dev/null", O_RDWR);
    if (dev_null_fd == -1) {
      CRANE_ERROR("[Task #{}] Failed to open /dev/null: {}", task_id,
                  std::strerror(errno));
      return -1;
    }
    return dev_null_fd;
  };
  int stdin_local_fd = -1;
  int stdout_local_fd = -1;
  int stderr_local_fd = -1;

  int to_crun_pipe[2];
  int from_crun_stdout_pipe[2];
  int from_crun_stderr_pipe[2];
  int crun_pty_fd = -1;

  int open_mode =
      GetParentStep().io_meta().open_mode_append() ? O_APPEND : O_TRUNC;
  if (!m_parent_step_inst_->pty) {
    if (meta->fwd_stdin) {
      if (pipe(to_crun_pipe) == -1) {
        CRANE_ERROR("[Task #{}] Failed to create pipe for task io forward: {}",
                    task_id, std::strerror(errno));
        return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
      }
      opened_fd.insert(to_crun_pipe[0]);
      opened_fd.insert(to_crun_pipe[1]);
    } else {
      if (meta->parsed_input_file_pattern.empty()) {
        int null_fd = open_dev_null();
        if (null_fd == -1) {
          return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
        }
        stdin_local_fd = null_fd;
      } else {
        int fd = open(meta->parsed_input_file_pattern.c_str(), O_RDONLY);
        if (fd == -1) {
          CRANE_ERROR("[Task #{}] Failed to open input file {}: {}", task_id,
                      meta->parsed_input_file_pattern, std::strerror(errno));
          return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
        }
        stdin_local_fd = fd;
      }
      opened_fd.insert(stdin_local_fd);
    }

    if (meta->fwd_stdout) {
      if (pipe(from_crun_stdout_pipe) == -1) {
        CRANE_ERROR("[Task #{}] Failed to create pipe for task io forward: {}",
                    task_id, strerror(errno));
        for (int fd : opened_fd) {
          close(fd);
        }
        return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
      }
      opened_fd.insert(from_crun_stdout_pipe[0]);
      opened_fd.insert(from_crun_stdout_pipe[1]);
    } else {
      if (meta->parsed_output_file_pattern.empty()) {
        int null_fd = open_dev_null();
        if (null_fd == -1) {
          return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
        }
        stdout_local_fd = null_fd;
      } else {
        int fd = open(meta->parsed_output_file_pattern.c_str(),
                      O_RDWR | O_CREAT | open_mode, 0644);
        if (fd == -1) {
          CRANE_ERROR("[Task #{}] Failed to open output file {}: {}", task_id,
                      meta->parsed_output_file_pattern, std::strerror(errno));
          return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
        }
        stdout_local_fd = fd;
      }
      opened_fd.insert(stdout_local_fd);
    }

    if (meta->fwd_stderr) {
      if (pipe(from_crun_stderr_pipe) == -1) {
        CRANE_ERROR("[Task #{}] Failed to create pipe for task io forward: {}",
                    task_id, strerror(errno));
        for (int fd : opened_fd) {
          close(fd);
        }
        return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
      }
      opened_fd.insert(from_crun_stderr_pipe[0]);
      opened_fd.insert(from_crun_stderr_pipe[1]);
    } else {
      if (meta->parsed_error_file_pattern.empty() &&
          meta->parsed_output_file_pattern.empty()) {
        int null_fd = open_dev_null();
        if (null_fd == -1) {
          return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
        }
        stderr_local_fd = null_fd;
      } else {
        auto* err_path = meta->parsed_error_file_pattern.empty()
                             ? &meta->parsed_output_file_pattern
                             : &meta->parsed_error_file_pattern;
        int fd = open(err_path->c_str(), O_RDWR | O_CREAT | open_mode, 0644);
        if (fd == -1) {
          CRANE_ERROR("[Task #{}] Failed to open err file {}: {}", task_id,
                      *err_path, std::strerror(errno));
          return std::unexpected(CraneErrCode::ERR_SYSTEM_ERR);
        }
        stderr_local_fd = fd;
      }
      opened_fd.insert(stderr_local_fd);
    }
  }

  pid_t pid = -1;
  if (m_parent_step_inst_->pty && m_parent_step_inst_->task_ids.size() > 1) {
    CRANE_ERROR("Crun pty task with task-per-node >1 not supported.");
    return std::unexpected(CraneErrCode::ERR_INVALID_PARAM);
  }
  if (m_parent_step_inst_->pty) {
    struct winsize terminal_size{};
    struct winsize* terminal_size_ptr = nullptr;
    if (GetParentStep().has_interactive_meta() &&
        GetParentStep().interactive_meta().has_terminal_size()) {
      const auto& requested_size =
          GetParentStep().interactive_meta().terminal_size();
      if (requested_size.rows() > 0 &&
          requested_size.rows() <= std::numeric_limits<uint16_t>::max() &&
          requested_size.columns() > 0 &&
          requested_size.columns() <= std::numeric_limits<uint16_t>::max()) {
        terminal_size.ws_row = static_cast<uint16_t>(requested_size.rows());
        terminal_size.ws_col = static_cast<uint16_t>(requested_size.columns());
        terminal_size_ptr = &terminal_size;
      } else {
        if (ShouldLogInitialTerminalSizeDiagnostic()) {
          CRANE_WARN("[Task #{}] Ignoring invalid initial terminal size {}x{}.",
                     task_id, requested_size.rows(), requested_size.columns());
        }
      }
    }

    pid = forkpty(&crun_pty_fd, nullptr, nullptr, terminal_size_ptr);

    if (pid > 0) {
      meta->stdin_read = -1;
      meta->stdout_read = crun_pty_fd;
      meta->stderr_read = -1;
      meta->stdin_write = crun_pty_fd;
      meta->stdout_write = -1;
      meta->stderr_write = -1;
    }
  } else {
    pid = fork();

    if (meta->fwd_stdin) {
      meta->stdin_write = to_crun_pipe[1];
      meta->stdin_read = to_crun_pipe[0];
    } else {
      meta->stdin_write = -1;
      meta->stdin_read = stdin_local_fd;
    }
    if (meta->fwd_stdout) {
      meta->stdout_write = from_crun_stdout_pipe[1];
      meta->stdout_read = from_crun_stdout_pipe[0];
    } else {
      meta->stdout_write = stdout_local_fd;
      meta->stdout_read = -1;
    }

    if (meta->fwd_stderr) {
      meta->stderr_write = from_crun_stderr_pipe[1];
      meta->stderr_read = from_crun_stderr_pipe[0];
    } else {
      meta->stderr_write = stderr_local_fd;
      meta->stderr_read = -1;
    }

    if (pid == -1) {
      for (int fd : opened_fd) {
        close(fd);
      }
      meta->stdin_write = -1;
      meta->stdout_write = -1;
      meta->stderr_write = -1;
      meta->stdin_read = -1;
      meta->stdout_read = -1;
      meta->stderr_read = -1;
    }
  }

  return pid;
}

bool ProcInstance::SetupCrunFwdAtParent_() {
  auto* meta = GetCrunMeta_();

  if (!m_parent_step_inst_->pty) {
    // For non-pty tasks, pipe is used for stdin/stdout and one end should be
    // closed.
    if (meta->fwd_stdin) close(meta->stdin_read);
    if (meta->fwd_stdout) close(meta->stdout_write);
    if (meta->fwd_stderr) close(meta->stderr_write);
  }
  // For pty tasks, stdin_read and stdout_write are the same fd and should not
  // be closed.

  auto* parent_cfored_client = m_parent_step_inst_->GetCforedClient();

  const int stdin_fd = m_parent_step_inst_->pty
                           ? meta->stdin_write
                           : std::exchange(meta->stdin_write, -1);
  auto ok = parent_cfored_client->InitFwdMetaAndUvStdoutFwdHandler(
      task_id, stdin_fd, meta->stdout_read, meta->stderr_read,
      m_parent_step_inst_->pty);
  if (!ok) return false;
  CRANE_INFO("Task #{} fwd ready.", task_id);
  return true;
}

void ProcInstance::ResetChildProcSigHandler_() {
  // Recover SIGPIPE default handler in from child processes.
  signal(SIGPIPE, SIG_DFL);
  // Reset supervisor crash-log / backtrace handlers in child processes.
  ResetCrashSignalsToDefault();
  // Reset the following signal handlers to default.
  signal(SIGINT, SIG_DFL);
  signal(SIGTERM, SIG_DFL);
  signal(SIGTSTP, SIG_DFL);
  signal(SIGQUIT, SIG_DFL);
  signal(SIGUSR1, SIG_DFL);
  signal(SIGUSR2, SIG_DFL);
  signal(SIGALRM, SIG_DFL);
  signal(SIGHUP, SIG_DFL);
  // Prevent any suprocess like x11 trigger uvw signal handler
  signal(SIGCHLD, SIG_DFL);
}

CraneErrCode ProcInstance::SetChildProcProperty_() {
  // Reset OOM score adjustment for child process
  std::filesystem::path oom_score_adj_file =
      fmt::format("/proc/{}/oom_score_adj", getpid());
  std::ofstream oom_score_adj_stream(oom_score_adj_file);
  if (oom_score_adj_stream.is_open()) {
    oom_score_adj_stream << "0";
  } else {
    fmt::print(stderr,
               "[Subprocess] Error: Failed to open oom_score_adj file: pid #{}",
               getpid());
  }
  oom_score_adj_stream.close();

  auto& pwd = m_parent_step_inst_->pwd;
  std::vector<gid_t> gids = m_parent_step_inst_->gids;
  if (gids.empty()) {
    fmt::print(stderr, "[Subprocess] Error: resolved group list is empty\n");
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  int rc = setgroups(gids.size(), gids.data());
  if (rc == -1) {
    fmt::print(stderr, "[Subprocess] Error: setgroups() failed: {}\n",
               strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  rc = setresgid(gids[0], gids[0], gids[0]);
  if (rc == -1) {
    fmt::print(stderr, "[Subprocess] Error: setegid() failed: {}\n",
               strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  rc = setresuid(pwd.Uid(), pwd.Uid(), pwd.Uid());
  if (rc == -1) {
    fmt::print(stderr, "[Subprocess] Error: seteuid() failed: {}\n",
               strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  const std::string& cwd = GetParentStep().cwd();
  rc = chdir(cwd.c_str());
  if (rc == -1) {
    fmt::print(stderr, "[Subprocess] Error: chdir to {}. {}\n", cwd.c_str(),
               strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Set pgid to the pid of task root process.
  setpgid(0, 0);

  return CraneErrCode::SUCCESS;
}

CraneErrCode ProcInstance::SetChildProcBatchFd_() {
  int stdout_fd{-1}, stderr_fd{-1};

  auto* meta = dynamic_cast<BatchInstanceMeta*>(m_meta_.get());
  const std::string& stdin_file_path = meta->parsed_input_file_pattern;
  const std::string& stdout_file_path = meta->parsed_output_file_pattern;
  const std::string& stderr_file_path = meta->parsed_error_file_pattern;

  int open_mode =
      GetParentStep().io_meta().open_mode_append() ? O_APPEND : O_TRUNC;
  if (stdin_file_path.empty()) {
    // Close stdin for batch tasks.

    // If these file descriptors are not closed, a program like mpirun may
    // keep waiting for the input from stdin or other fds and will never
    // end.
    if (m_parent_step_inst_->IsBatch()) {
      int dev_null_fd = open("/dev/null", O_RDWR);
      if (dev_null_fd == -1) {
        fmt::println(stderr, "[Task #{}] Subprocess error: open /dev/null. {}",
                     task_id, std::strerror(errno));
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
      if (dup2(dev_null_fd, STDIN_FILENO) == -1) {
        fmt::println(stderr,
                     "[Task #{}] Subprocess error: dup2 /dev/null to stdin. {}",
                     task_id, std::strerror(errno));
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
      fmt::println(stderr, "[Task #{}] Subprocess stdin: dup2 /dev/null",
                   task_id);
    }
    fmt::println(stderr, "[Task #{}] Subprocess stdin: closed", task_id);
  } else {
    int stdin_fd = open(stdin_file_path.c_str(), O_RDONLY);
    if (stdin_fd == -1) {
      fmt::println(stderr, "[Task #{}] Subprocess error: open stdin: {}. {}\n",
                   task_id, stdin_file_path, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    fmt::println(stderr, "[Task #{}] Subprocess stdin: {}", task_id,
                 stdin_file_path);
    // STDIN -> input file
    if (dup2(stdin_fd, STDIN_FILENO) == -1) {
      fmt::println(stderr,
                   "[Task #{}] Subprocess error: dup2 stdin file to stdin. {}",
                   task_id, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  }

  stdout_fd =
      open(stdout_file_path.c_str(), O_RDWR | O_CREAT | open_mode, 0644);
  if (stdout_fd == -1) {
    fmt::println(stderr, "[Task #{}] Subprocess Error: open {}. {}", task_id,
                 stdout_file_path, strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (dup2(stdout_fd, STDOUT_FILENO) == -1) {
    fmt::println(stderr,
                 "[Task #{}] Subprocess error: dup2 stdout file to stdout. {}",
                 task_id, strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  fmt::println(stderr, "[Task #{}] Subprocess stdout: {}", task_id,
               stdout_file_path);

  if (stderr_file_path.empty() || stderr_file_path == stdout_file_path) {
    fmt::println(stderr, "[Task #{}] Subprocess stderr: {}", task_id,
                 stdout_file_path);
    if (dup2(stdout_fd, STDERR_FILENO) == -1) {
      fmt::println(stderr,
                   "[Task #{}] Subprocess error: dup2 stderr using stdout. {}",
                   task_id, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  } else {
    stderr_fd =
        open(stderr_file_path.c_str(), O_RDWR | O_CREAT | open_mode, 0644);
    if (stderr_fd == -1) {
      fmt::println(stderr, "[Task #{}] Subprocess error: open {}. {}", task_id,
                   stderr_file_path, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    fmt::println(stderr, "[Task #{}] Subprocess stderr: {}", task_id,
                 stderr_file_path);
    if (dup2(stderr_fd, STDERR_FILENO) == -1) {
      fmt::println(
          stderr, "[Task #{}] Subprocess error: dup2 stderr file to stderr. {}",
          task_id, strerror(errno));
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    close(stderr_fd);
  }
  close(stdout_fd);

  return CraneErrCode::SUCCESS;
}

void ProcInstance::SetupCrunFwdAtChild_() {
  const auto* meta = GetCrunMeta_();

  if (!m_parent_step_inst_->pty) {
    if (dup2(meta->stdin_read, STDIN_FILENO) == -1) std::exit(1);
    if (dup2(meta->stdout_write, STDOUT_FILENO) == -1) std::exit(1);
    if (dup2(meta->stderr_write, STDERR_FILENO) == -1) std::exit(1);
    close(meta->stdin_read);
    close(meta->stdout_write);
    close(meta->stderr_write);
  }
}

void ProcInstance::SetupChildProcCrunX11_() {
  auto x11_meta = m_parent_step_inst_->x11_meta.value();
  const auto& proto_x11_meta =
      this->GetParentStep().interactive_meta().x11_meta();

  std::string x11_target = proto_x11_meta.enable_forwarding()
                               ? g_config.CranedIdOfThisNode
                               : proto_x11_meta.target();
  std::string x11_disp_fmt =
      proto_x11_meta.enable_forwarding() ? "%s/unix:%u" : "%s:%u";

  std::string display =
      fmt::sprintf(x11_disp_fmt, x11_target,
                   m_parent_step_inst_->x11_meta.value().x11_port - 6000);

  std::vector<const char*> xauth_argv{
      "/usr/bin/xauth",
      "-v",
      "-f",
      x11_meta.x11_auth_path.c_str(),
      "add",
      display.c_str(),
      "MIT-MAGIC-COOKIE-1",
      proto_x11_meta.cookie().c_str(),
  };

  xauth_argv.push_back(nullptr);

  subprocess_s subprocess{};
  int result = subprocess_create(xauth_argv.data(), 0, &subprocess);
  if (0 != result) {
    fmt::print(stderr,
               "[Craned Subprocess] xauth subprocess creation failed: {}.\n",
               strerror(errno));
    std::abort();
  }

  auto buf = std::array<char, 4096>();
  std::string xauth_stdout_str;
  std::string xauth_stderr_str;

  std::FILE* cmd_fd = subprocess_stdout(&subprocess);
  while (std::fgets(buf.data(), 4096, cmd_fd) != nullptr)
    xauth_stdout_str.append(buf.data());

  cmd_fd = subprocess_stderr(&subprocess);
  while (std::fgets(buf.data(), 4096, cmd_fd) != nullptr)
    xauth_stderr_str.append(buf.data());

  if (0 != subprocess_join(&subprocess, &result))
    fmt::print(stderr, "[Craned Subprocess] xauth join failed.\n");

  if (0 != subprocess_destroy(&subprocess))
    fmt::print(stderr, "[Craned Subprocess] xauth destroy failed.\n");

  if (result != 0) {
    fmt::print(stderr, "[Craned Subprocess] xauth return with {}.\n", result);
    fmt::print(stderr, "[Craned Subprocess] xauth stdout: {}\n",
               xauth_stdout_str);
    fmt::print(stderr, "[Craned Subprocess] xauth stderr: {}\n",
               xauth_stderr_str);
  }
}

CraneErrCode ProcInstance::SetChildProcEnv_() const {
  if (clearenv() != 0)
    fmt::print(stderr, "[Subprocess] Warning: clearenv() failed.\n");

  for (const auto& [name, value] : m_env_)
    if (setenv(name.c_str(), value.c_str(), 1) != 0)
      fmt::print(stderr, "[Subprocess] Warning: setenv() for {}={} failed.\n",
                 name, value);

  if (setenv("TMPDIR", "/tmp", 0) != 0)
    fmt::print(stderr, "[Subprocess] Warning: setenv() for TMPDIR failed.\n");

  return CraneErrCode::SUCCESS;
}

std::vector<std::string> ProcInstance::GetChildProcExecArgv_() const {
  std::vector<std::string> argv;
  argv.emplace_back("/bin/bash");
  const auto& step = GetParentStep();
  if (step.get_user_env()) {
    // Use --login to load user's shell settings
    argv.emplace_back("--login");
  }
  argv.emplace_back("-c");
  argv.emplace_back("\"$@\"");
  argv.emplace_back("/bin/bash");
  argv.emplace_back(m_parent_step_inst_->script_path.value().string());
  if (step.has_batch_meta()) {
    for (const auto& arg : step.batch_meta().arguments()) {
      argv.push_back(arg);
    }
  }
  return argv;
}

std::string PodInstance::MakeHashId_(job_id_t job_id,
                                     const std::string& job_name,
                                     const std::string& node_name) {
  std::string h_msg =
      std::format("{}\x1f{}\x1f{}", job_id, node_name, job_name);
  uint64_t h64 =
      (static_cast<uint64_t>(util::Crc32Of(h_msg, 0xA5A5A5A5U)) << 32) |
      util::Adler32Of(h_msg, 0x3C3C3C3CU);
  return std::format("{:016x}", h64);  // 16 hex chars, lowercase
}

CraneErrCode PodInstance::ResolveUserNsMapping_(
    const PasswordEntry& pwd, cri::api::LinuxSandboxSecurityContext* sec_ctx) {
  using cri::CriClient;

  const uint64_t uid = pwd.Uid();
  const uint64_t gid = pwd.Gid();

  const auto& subid_conf = g_config.Container.SubId;

  uint64_t uid_start{};
  uint64_t uid_count{};
  uint64_t gid_start{};
  uint64_t gid_count{};

  auto resolve_managed_range = [&](const auto& mappings, uint64_t id,
                                   std::string_view id_label,
                                   std::string_view field_name, uint64_t& start,
                                   uint64_t& count) -> bool {
    for (const auto& mapping : mappings) {
      uint64_t id_end_exclusive{};
      if (util::AddOverflow(mapping.Id, mapping.IdCount, id_end_exclusive)) {
        CRANE_ERROR(
            "Failed to resolve {} SubId range for user {}: {} mapping "
            "overflowed.",
            id_label, pwd.Username(), field_name);
        return false;
      }

      if (id < mapping.Id || id >= id_end_exclusive) continue;

      const uint64_t id_offset = id - mapping.Id;
      uint64_t start_offset{};
      if (util::MulOverflow(id_offset, mapping.SubIdSize, start_offset) ||
          util::AddOverflow(mapping.SubIdStart, start_offset, start)) {
        CRANE_ERROR(
            "Failed to resolve {} SubId range for user {}: {} mapping "
            "overflowed.",
            id_label, pwd.Username(), field_name);
        return false;
      }

      count = mapping.SubIdSize;
      return true;
    }

    CRANE_ERROR(
        "Failed to resolve {} SubId range for user {}: {} {} is not covered "
        "by Container.SubId.{}.",
        id_label, pwd.Username(), id_label, id, field_name);
    return false;
  };

  if (subid_conf.Managed) {
    if (!resolve_managed_range(subid_conf.UidMappings, uid, "uid",
                               "UidMappings", uid_start, uid_count) ||
        !resolve_managed_range(subid_conf.GidMappings, gid, "gid",
                               "GidMappings", gid_start, gid_count)) {
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  }

  auto subuid = pwd.SubUidRanges();
  auto subgid = pwd.SubGidRanges();

  bool uid_exists = subuid.Valid() && subuid.Count() > 0;
  bool gid_exists = subgid.Valid() && subgid.Count() > 0;

  auto matches = [](const SubIdRanges& ranges, uint64_t start,
                    uint64_t count) -> bool {
    return ranges.Valid() && ranges.Count() == 1 && ranges[0].start == start &&
           ranges[0].count == count;
  };
  auto fits_runtime_mapping = [](uint64_t start, uint64_t count) -> bool {
    if (count == 0) return false;

    constexpr uint64_t kMaxRuntimeId = std::numeric_limits<uint32_t>::max();
    if (start > kMaxRuntimeId || count > kMaxRuntimeId) return false;

    uint64_t end{};
    if (util::AddOverflow(start, count - 1, end)) return false;
    return end <= kMaxRuntimeId;
  };

  if (!subid_conf.Managed) {
    // Unmanaged mode: require any usable ranges for both UID and GID.
    if (!uid_exists || !gid_exists) {
      CRANE_ERROR(
          "SubId unmanaged mode: missing subuid/subgid ranges for user {} "
          "(subuid: {}, subgid: {})",
          pwd.Username(), uid_exists ? "present" : "missing",
          gid_exists ? "present" : "missing");
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  } else {
    // Managed mode: validate or ensure mappings
    if (uid_exists || gid_exists) {
      // /etc/subuid and /etc/subgid are the higher-priority override.
      // If they exist, both entries must match the configured mapping exactly.
      if (!matches(subuid, uid_start, uid_count) ||
          !matches(subgid, gid_start, gid_count)) {
        CRANE_ERROR(
            "SubId mismatch: expected uid range [{}, {}], gid range [{}, {}] "
            "for user {}, but found uid range [{}, {}], gid range [{}, {}]",
            uid_start, uid_count, gid_start, gid_count, pwd.Username(),
            uid_exists ? subuid[0].start : 0, uid_exists ? subuid[0].count : 0,
            gid_exists ? subgid[0].start : 0, gid_exists ? subgid[0].count : 0);
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
    } else {
      // Both missing: allocate them
      auto ensure_result = PasswordEntry::EnsureSubIdRanges(
          pwd.Username(), uid_start, uid_count, gid_start, gid_count);
      if (!ensure_result) {
        CRANE_ERROR("Failed to ensure SubId ranges for user {}: {}",
                    pwd.Username(), ensure_result.error());
        return CraneErrCode::ERR_SYSTEM_ERR;
      }

      // Re-query to verify
      PasswordEntry pwd_recheck(uid);
      subuid = pwd_recheck.SubUidRanges();
      subgid = pwd_recheck.SubGidRanges();

      if (!matches(subuid, uid_start, uid_count) ||
          !matches(subgid, gid_start, gid_count)) {
        CRANE_ERROR(
            "SubId verification failed after allocation for user {}: expected "
            "uid range [{}, {}], gid range [{}, {}]",
            pwd.Username(), uid_start, uid_count, gid_start, gid_count);
        return CraneErrCode::ERR_SYSTEM_ERR;
      }
    }
  }

  if (!fits_runtime_mapping(subuid[0].start, subuid[0].count) ||
      !fits_runtime_mapping(subgid[0].start, subgid[0].count)) {
    CRANE_ERROR(
        "SubId range exceeds runtime 32-bit id mapping limits for user {}: "
        "uid range [{}, {}], gid range [{}, {}]. Adjust "
        "Container.SubId.UidMappings/GidMappings or the user's uid/gid "
        "assignments.",
        pwd.Username(), subuid[0].start, subuid[0].count, subgid[0].start,
        subgid[0].count);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // NOTE: Using 0 as the start of the range no matter run_as_user is 0 or not.
  auto uid_mapping =
      CriClient::MakeIdMapping(subuid[0].start, 0, subuid[0].count);
  auto gid_mapping =
      CriClient::MakeIdMapping(subgid[0].start, 0, subgid[0].count);

  auto* userns_options =
      sec_ctx->mutable_namespace_options()->mutable_userns_options();

  // NOTE: Always use POD mode for userns.
  userns_options->set_mode(cri::api::NamespaceMode::POD);
  userns_options->clear_uids();
  userns_options->clear_gids();

  // K8s/Containerd currently assume only one continuous range is set for
  // userns. Otherwise, netns in userns will fail. See:
  // https://kubernetes.io/docs/concepts/workloads/pods/user-namespaces/
  // https://github.com/containerd/containerd/blob/release/2.1/internal/cri/server/sandbox_run_linux.go#L51
  userns_options->mutable_uids()->Add(std::move(uid_mapping));
  userns_options->mutable_gids()->Add(std::move(gid_mapping));

  return CraneErrCode::SUCCESS;
}

void PodInstance::SetPodLabels_(
    const crane::grpc::PodJobAdditionalMeta& pod_meta, uid_t uid,
    job_id_t job_id, const std::string& job_name) {
  m_pod_config_.mutable_labels()->insert(
      {{std::string(cri::kCriUidKey), std::to_string(uid)},
       {std::string(cri::kCriJobIdKey), std::to_string(job_id)},
       {std::string(cri::kCriJobNameKey), job_name}});
  m_pod_config_.mutable_labels()->insert(pod_meta.labels().begin(),
                                         pod_meta.labels().end());
}

void PodInstance::SetPodAnnotations_(
    const crane::grpc::PodJobAdditionalMeta& pod_meta, uid_t uid,
    job_id_t job_id, const std::string& job_name, const std::string& hostname) {
  auto prefix = [](std::string_view key) -> std::string {
    return std::string(cri::kCriAnnotationPrefix) + std::string(key);
  };

  std::string fqdn =
      std::format("{}.{}", hostname, g_config.Container.Dns.ClusterDomain);

  m_pod_config_.mutable_annotations()->insert(
      {{prefix(cri::kCriUidKey), std::to_string(uid)},
       {prefix(cri::kCriJobIdKey), std::to_string(job_id)},
       {prefix(cri::kCriJobNameKey), job_name},
       {prefix(cri::kCriHostnameKey), hostname},
       {prefix(cri::kCriFQDNKey), std::move(fqdn)}});
  m_pod_config_.mutable_annotations()->insert(pod_meta.annotations().begin(),
                                              pod_meta.annotations().end());
}

CraneErrCode PodInstance::SetPodSandboxConfig_(
    const crane::grpc::PodJobAdditionalMeta& pod_meta) {
  // All steps in a job share the same pod.
  job_id_t job_id = g_config.JobId;

  const std::string& job_name = g_config.JobName;
  const std::string& node_name = g_config.CranedIdOfThisNode;

  uid_t uid = m_parent_step_inst_->pwd.Uid();

  // Generate hash for pod name and uid.
  std::string h16 = MakeHashId_(job_id, job_name, node_name);
  // Hostname: job-<job_id>-<node_name>, might not be used if network is `node`.
  std::string hostname = util::SlugDns1123(
      std::format("job-{}-{}", job_id, node_name), kCriDnsMaxLabelLen);

  // metadata
  auto* metadata = m_pod_config_.mutable_metadata();
  // pod name：same as hostname; pod uid: <h16>
  metadata->set_name(hostname);
  metadata->set_uid(std::move(h16));

  // labels
  SetPodLabels_(pod_meta, uid, job_id, job_name);

  // annotations
  SetPodAnnotations_(pod_meta, uid, job_id, job_name, hostname);

  auto* dns_config = m_pod_config_.mutable_dns_config();
  dns_config->clear_servers();
  dns_config->clear_searches();
  dns_config->clear_options();

  // User-specified DNS servers are prepended (higher priority)
  for (const auto& s : pod_meta.dns_servers()) dns_config->add_servers(s);
  // System default DNS servers follow
  for (const auto& s : g_config.Container.Dns.Servers)
    dns_config->add_servers(s);

  // Prepend ClusterDomain as the first search domain
  dns_config->add_searches(g_config.Container.Dns.ClusterDomain);
  for (const auto& s : g_config.Container.Dns.Searches)
    dns_config->add_searches(s);
  for (const auto& s : g_config.Container.Dns.Options)
    dns_config->add_options(s);

  // log directory
  m_pod_config_.set_log_directory(m_log_dir_);

  auto cgroup_parent = BuildCriCgroupParent_(g_config.JobCgStr);
  if (!cgroup_parent) {
    CRANE_ERROR("Invalid job cgroup '{}' for pod #{}: {}", g_config.JobCgStr,
                job_id, cgroup_parent.error());
    return CraneErrCode::ERR_CGROUP;
  }
  auto* linux_config = m_pod_config_.mutable_linux();
  linux_config->set_cgroup_parent(*cgroup_parent);

  // security context
  auto* sec_ctx = linux_config->mutable_security_context();
  if (m_parent_step_inst_->gids.empty()) {
    CRANE_ERROR("Container job #{} has no resolved execution groups", job_id);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  auto* ns_options = sec_ctx->mutable_namespace_options();
  ns_options->set_network(
      static_cast<cri::api::NamespaceMode>(pod_meta.namespace_().network()));
  ns_options->set_pid(
      static_cast<cri::api::NamespaceMode>(pod_meta.namespace_().pid()));
  ns_options->set_ipc(
      static_cast<cri::api::NamespaceMode>(pod_meta.namespace_().ipc()));
  ns_options->set_target_id(pod_meta.namespace_().target_id());

  // If network is not host mode, set hostname and port mappings
  if (ns_options->network() != cri::api::NamespaceMode::NODE) {
    m_pod_config_.set_hostname(std::move(hostname));
    for (const auto& ports : pod_meta.ports()) {
      auto* p = m_pod_config_.add_port_mappings();
      p->set_protocol(static_cast<cri::api::Protocol>(ports.protocol()));
      p->set_host_port(ports.host_port());
      p->set_container_port(ports.container_port());
      p->set_host_ip(ports.host_ip());
    }
  }

  if (pod_meta.userns() &&
      ns_options->network() == cri::api::NamespaceMode::NODE) {
    CRANE_ERROR(
        "Host network mode is incompatible with user namespaces for pod #{}",
        job_id);
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  // Resolve mappings before checking the requested container identity.
  if (pod_meta.userns()) {
    if (ResolveUserNsMapping_(m_parent_step_inst_->pwd, sec_ctx) !=
        CraneErrCode::SUCCESS) {
      CRANE_ERROR("Failed to setup userns config for pod of job #{}", job_id);
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
  }

  auto identity =
      SetContainerIdentity_(uid, m_parent_step_inst_->gids, pod_meta, sec_ctx);
  if (!identity) {
    CRANE_ERROR("Invalid container identity for pod #{}: {}", job_id,
                identity.error());
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  return CraneErrCode::SUCCESS;
}

bool PodInstance::RemoveJobStateDir_(
    const std::filesystem::path& crane_base_dir, job_id_t job_id) {
  const auto root_dir = PodStateRootDir_(crane_base_dir);
  if (root_dir.empty()) return true;

  auto root_fd_res =
      util::os::OpenServiceDirectoryFd(AT_FDCWD, root_dir.c_str(), false);
  if (!root_fd_res) {
    if (root_fd_res.error() == std::errc::no_such_file_or_directory) {
      return true;
    }
    CRANE_WARN("Failed to open pod state root {} for job #{} cleanup: {}",
               root_dir, job_id, root_fd_res.error().message());
    return false;
  }
  const int root_fd = *root_fd_res;
  absl::Cleanup close_root = [root_fd] { close(root_fd); };

  const std::string job_name = std::to_string(job_id);
  auto job_fd_res =
      util::os::OpenServiceDirectoryFd(root_fd, job_name.c_str(), false);
  if (!job_fd_res) {
    if (job_fd_res.error() == std::errc::no_such_file_or_directory) {
      return true;
    }
    CRANE_WARN("Failed to open pod state directory {} for job #{} cleanup: {}",
               root_dir / job_name, job_id, job_fd_res.error().message());
    return false;
  }

  bool ok = true;
  {
    const int job_fd = *job_fd_res;
    absl::Cleanup close_job = [job_fd] { close(job_fd); };

    std::vector<std::string> files_to_remove{kPodConfigFileName,
                                             kPodIdLockFileName};
    const int dup_fd = fcntl(job_fd, F_DUPFD_CLOEXEC, 0);
    if (dup_fd < 0) {
      CRANE_WARN("Failed to scan pod state directory {} for job #{}: {}",
                 root_dir / job_name, job_id, std::strerror(errno));
      ok = false;
    } else if (DIR* dir = fdopendir(dup_fd); dir == nullptr) {
      const int err = errno;
      close(dup_fd);
      CRANE_WARN("Failed to open pod state directory stream {} for job #{}: {}",
                 root_dir / job_name, job_id, std::strerror(err));
      ok = false;
    } else {
      absl::Cleanup close_dir = [dir] { closedir(dir); };
      while (true) {
        errno = 0;
        const dirent* ent = readdir(dir);
        if (ent == nullptr) break;
        if (IsPodStateTempFileName_(ent->d_name)) {
          files_to_remove.emplace_back(ent->d_name);
        }
      }
      if (errno != 0) {
        CRANE_WARN("Failed to read pod state directory {} for job #{}: {}",
                   root_dir / job_name, job_id, std::strerror(errno));
        ok = false;
      }
    }

    for (const auto& file_name : files_to_remove) {
      if (unlinkat(job_fd, file_name.c_str(), 0) != 0 && errno != ENOENT) {
        CRANE_WARN("Failed to remove pod state file {} for job #{}: {}",
                   root_dir / job_name / file_name, job_id,
                   std::strerror(errno));
        ok = false;
      }
    }
  }

  if (unlinkat(root_fd, job_name.c_str(), AT_REMOVEDIR) != 0 &&
      errno != ENOENT) {
    CRANE_WARN("Failed to remove pod state directory {} for job #{}: {}",
               root_dir / job_name, job_id, std::strerror(errno));
    ok = false;
  }
  return ok;
}

CraneErrCode PodInstance::PersistPodSandboxInfo_() {
  const auto& crane_base_dir = g_config.CraneBaseDir;
  const job_id_t job_id = g_config.JobId;

  std::string serialized_config;
  if (!m_pod_config_.SerializeToString(&serialized_config)) {
    CRANE_ERROR("Failed to serialize pod config for job #{}", job_id);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  const auto root_dir = PodStateRootDir_(crane_base_dir);
  const auto job_dir = PodJobStateDir_(crane_base_dir, job_id);
  if (auto root_res = util::os::EnsureServiceDirectory(root_dir, 0700);
      !root_res) {
    CRANE_ERROR("Failed to secure pod state root {} for job #{}: {}", root_dir,
                job_id, root_res.error().message());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (auto dir_res = util::os::EnsureServiceDirectory(job_dir, 0700);
      !dir_res) {
    CRANE_ERROR("Failed to secure pod state directory {} for job #{}: {}",
                job_dir, job_id, dir_res.error().message());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  auto dir_fd_res = OpenPodJobStateDir_(crane_base_dir, job_id);
  if (!dir_fd_res) {
    CRANE_ERROR("Pod state directory {} is unavailable or insecure: {}",
                job_dir, dir_fd_res.error().message());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  const auto lock_file = job_dir / kPodIdLockFileName;
  const auto config_file = job_dir / kPodConfigFileName;
  bool persisted_ok = false;
  {
    const int dir_fd = *dir_fd_res;
    absl::Cleanup close_dir = [dir_fd] { close(dir_fd); };

    if (auto lock_res = util::os::WritePrivateFileAt(
            dir_fd, job_dir, kPodIdLockFileName, m_pod_id_);
        !lock_res) {
      CRANE_ERROR("Failed to write pod id file {}: {}", lock_file,
                  lock_res.error());
    } else if (auto cfg_res = util::os::WritePrivateFileAt(
                   dir_fd, job_dir, kPodConfigFileName, serialized_config);
               !cfg_res) {
      CRANE_ERROR("Failed to write pod config file {}: {}", config_file,
                  cfg_res.error());
    } else {
      persisted_ok = true;
    }
  }
  if (!persisted_ok) {
    if (!RemoveJobStateDir_(crane_base_dir, job_id)) {
      CRANE_WARN("Failed to roll back pod state directory {} for job #{}",
                 job_dir, job_id);
    }
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  CRANE_DEBUG("Pod config saved to {}, id saved to {}", config_file, lock_file);
  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::StopAndRemovePodSandbox_(std::string_view context) {
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  auto stop_ret = cri_client->StopPodSandbox(m_pod_id_);
  if (!stop_ret.has_value()) {
    const auto& rich_err = stop_ret.error();
    CRANE_WARN("Failed to stop pod sandbox {} {} for job #{}: {}", m_pod_id_,
               context, g_config.JobId, rich_err.description());
  }

  auto remove_ret = cri_client->RemovePodSandbox(m_pod_id_);
  if (!remove_ret.has_value()) {
    const auto& rich_err = remove_ret.error();
    CRANE_ERROR("Failed to remove pod sandbox {} {} for job #{}: {}", m_pod_id_,
                context, g_config.JobId, rich_err.description());
    return rich_err.code();
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Prepare() {
  const auto& step_to_supv = m_parent_step_inst_->GetStep();
  const auto* pod_meta =
      step_to_supv.has_pod_meta() ? &step_to_supv.pod_meta() : nullptr;

  if (pod_meta == nullptr) {
    CRANE_ERROR("Missing pod meta for container job #{}", g_config.JobId);
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  if (g_config.CraneBaseDir.empty()) {
    CRANE_ERROR("CraneBaseDir is empty for container job #{}", g_config.JobId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Secure the node-local service-private parent directory for per-job pod
  // state (<CraneBaseDir>/craned/pod/<job_id>/), separate from user logs.
  const auto state_root = PodStateRootDir_(g_config.CraneBaseDir);
  if (auto state_dir_res = util::os::EnsureServiceDirectory(state_root, 0700);
      !state_dir_res) {
    CRANE_ERROR(
        "Failed to secure pod state directory {} for container #{}.{}: {}",
        state_root, g_config.JobId, g_config.StepId,
        state_dir_res.error().message());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  m_pod_id_.clear();
  m_state_persisted_ = false;
  m_sandbox_removal_pending_ = false;

  // Keep user-visible container logs in <cwd>/<job_id>.out/ for `ccon logs`.
  m_log_dir_ = std::filesystem::path(step_to_supv.cwd()) /
               std::format(kPodLogDirPattern, g_config.JobId);
  if (!util::os::CreateFoldersForFileEx(m_log_dir_ / ".keep",
                                        m_parent_step_inst_->pwd.Uid(),
                                        m_parent_step_inst_->pwd.Gid(), 0700)) {
    CRANE_ERROR("Failed to create log directory {} for container #{}.{}",
                m_log_dir_, g_config.JobId, g_config.StepId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Pod is solely associated with job, not step.
  if (auto err = SetPodSandboxConfig_(*pod_meta); err != CraneErrCode::SUCCESS)
    return err;

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Spawn() {
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  auto pod_id_expt = cri_client->RunPodSandbox(&m_pod_config_);
  if (!pod_id_expt.has_value()) {
    const auto& rich_err = pod_id_expt.error();
    CRANE_ERROR("Failed to run pod sandbox for container job #{}: {}",
                g_config.JobId, rich_err.description());
    return rich_err.code();
  }

  m_pod_id_ = std::move(pod_id_expt.value());
  m_sandbox_removal_pending_ = true;
  CRANE_DEBUG("Pod {} created for job #{}", m_pod_id_, g_config.JobId);

  if (auto err = PersistPodSandboxInfo_(); err != CraneErrCode::SUCCESS) {
    CRANE_ERROR("Failed to persist pod sandbox config for job #{}",
                g_config.JobId);
    if (StopAndRemovePodSandbox_("after persist error") ==
        CraneErrCode::SUCCESS) {
      m_sandbox_removal_pending_ = false;
      m_pod_id_.clear();
    }

    return err;
  }
  m_state_persisted_ = true;

  // TODO: Add monitoring for pod status, preferably in Craned, not here.

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Kill(int /*signum*/) {
  if (m_sandbox_removal_pending_ && !m_pod_id_.empty()) {
    if (auto err = StopAndRemovePodSandbox_("during stop request");
        err != CraneErrCode::SUCCESS)
      return err;
    m_sandbox_removal_pending_ = false;
    CRANE_DEBUG("Pod {} stopped for job #{}", m_pod_id_, g_config.JobId);
  }

  HandlePodExited();

  return CraneErrCode::SUCCESS;
}

CraneErrCode PodInstance::Cleanup() {
  CraneErrCode err = CraneErrCode::SUCCESS;
  if (m_sandbox_removal_pending_ && !m_pod_id_.empty()) {
    auto remove_err = StopAndRemovePodSandbox_("during cleanup");
    if (remove_err == CraneErrCode::SUCCESS) {
      m_sandbox_removal_pending_ = false;
      m_pod_id_.clear();
    } else {
      err = remove_err;
    }
  }
  if (m_state_persisted_) {
    if (RemoveJobStateDir_(g_config.CraneBaseDir, g_config.JobId)) {
      m_state_persisted_ = false;
    } else if (err == CraneErrCode::SUCCESS) {
      err = CraneErrCode::ERR_SYSTEM_ERR;
    }
  }
  return err;
}

const TaskExitInfo& PodInstance::HandlePodExited() {
  // TODO: See PodInstance::Spawn() TODO.
  m_final_info_.raw_exit = TaskExitInfo{
      .is_terminated_by_signal = false,
      .value = 0,
  };

  return m_final_info_.raw_exit.value();
}

void ContainerInstance::InitEnvMap() {
  ITaskInstance::InitEnvMap();
  if (!GetParentStep().has_container_meta()) return;
  const auto& ca_meta = this->GetParentStep().container_meta();
  for (const auto& [name, value] : ca_meta.env()) {
    m_env_.emplace(name, value);
  }
}

CraneErrCode ContainerInstance::Prepare() {
  const auto& step_to_supv = m_parent_step_inst_->GetStep();
  const auto* pod_meta =
      step_to_supv.has_pod_meta() ? &step_to_supv.pod_meta() : nullptr;
  const auto* ca_meta = step_to_supv.has_container_meta()
                            ? &step_to_supv.container_meta()
                            : nullptr;

  auto* cri_client = m_parent_step_inst_->GetCriClient();

  if (ca_meta == nullptr) {
    CRANE_ERROR("Missing container meta for container job #{}", g_config.JobId);
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  if (auto err = LoadPodSandboxInfo_(pod_meta); err != CraneErrCode::SUCCESS)
    return err;

  // CRI resolves ContainerConfig.log_path relative to
  // PodSandboxConfig.log_directory.
  auto log_file_expt = ResolveContainerLogFile_(m_pod_config_, g_config.StepId,
                                                g_config.CranedIdOfThisNode);
  if (!log_file_expt) {
    CRANE_ERROR("Failed to resolve log path for container #{}.{}: {}",
                g_config.JobId, g_config.StepId, log_file_expt.error());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  m_log_file_ = std::move(*log_file_expt);

  // Create private directory for container job
  if (!util::os::CreateFoldersForFileEx(m_log_file_,
                                        m_parent_step_inst_->pwd.Uid(),
                                        m_parent_step_inst_->pwd.Gid(), 0700)) {
    CRANE_ERROR("Failed to create log directory {} for container #{}.{}",
                m_log_file_, g_config.JobId, g_config.StepId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Create the log file before container runtime and chmod/chown it,
  // so the log file is always owned by the user, not root.
  std::ofstream(m_log_file_).close();
  if (chmod(m_log_file_.c_str(), 0600) != 0) {
    CRANE_ERROR("Failed to chmod log file {}", m_log_file_);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (chown(m_log_file_.c_str(), m_parent_step_inst_->pwd.Uid(),
            m_parent_step_inst_->pwd.Gid()) != 0) {
    CRANE_ERROR("Failed to chown log file {}", m_log_file_);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // Pull image according to pull policy
  auto image_id_opt = cri_client->PullImage(
      ca_meta->image().image(), ca_meta->image().username(),
      ca_meta->image().password(), ca_meta->image().pull_policy());

  if (!image_id_opt.has_value()) {
    CRANE_ERROR("Failed to pull image {} for container step #{}.{}",
                ca_meta->image().image(), g_config.JobId, g_config.StepId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  m_image_id_ = std::move(image_id_opt.value());

  // Prepare environment variables, will be used in SetContainerConfig_
  InitEnvMap();

  // Create the container but not start here
  if (auto err = SetContainerConfig_(*ca_meta, pod_meta);
      err != CraneErrCode::SUCCESS)
    return err;
  auto container_id_expt = cri_client->CreateContainer(m_pod_id_, m_pod_config_,
                                                       &m_container_config_);
  if (!container_id_expt.has_value()) {
    const auto& rich_err = container_id_expt.error();
    CRANE_ERROR("Failed to create container for #{}.{}: {}", g_config.JobId,
                g_config.StepId, rich_err.description());
    m_bindfs_mounts_.clear();
    return rich_err.code();
  }

  m_container_id_ = std::move(container_id_expt.value());
  CRANE_DEBUG("Container {} created for #{}.{}", m_container_id_,
              g_config.JobId, g_config.StepId);
  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::Spawn() {
  using cri::kCriJobIdKey;
  using cri::kCriStepIdKey;
  using cri::kCriUidKey;

  job_id_t job_id = m_parent_step_inst_->job_id;
  step_id_t step_id = m_parent_step_inst_->step_id;
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  // Subscribe to container event stream
  // NOTE: The callback is called in another thread!
  if (!cri_client->IsEventStreamActive())
    cri_client->StartContainerEventStream(
        [](const cri::api::ContainerEventResponse& ev) {
          // Only care about stopped and deleted events
          if (ev.container_event_type() !=
                  cri::api::ContainerEventType::CONTAINER_STOPPED_EVENT &&
              ev.container_event_type() !=
                  cri::api::ContainerEventType::CONTAINER_DELETED_EVENT)
            return;

          CRANE_TRACE("Received CRI event: {}", ev.ShortDebugString());

          auto changes =
              ev.containers_statuses() |
              std::views::filter([](const auto& status) {
                return cri::CriClient::ParseAndCompareLabel(
                           status.labels(), std::string(kCriJobIdKey),
                           g_config.JobId) &&
                       cri::CriClient::ParseAndCompareLabel(
                           status.labels(), std::string(kCriStepIdKey),
                           g_config.StepId) &&
                       (status.state() ==
                            cri::api::ContainerState::CONTAINER_EXITED ||
                        status.state() ==
                            cri::api::ContainerState::CONTAINER_UNKNOWN);
              }) |
              std::ranges::to<std::vector<cri::api::ContainerStatus>>();

          if (!changes.empty()) g_task_mgr->HandleCriEvents(std::move(changes));
        });

  auto ret = cri_client->StartContainer(m_container_id_);
  if (!ret.has_value()) {
    const auto& rich_err = ret.error();
    CRANE_ERROR("Failed to start container for #{}.{}: {}", job_id, step_id,
                rich_err.description());
    return rich_err.code();
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::Kill(int signum) {
  // CRI owns graceful stop and escalation. SIGKILL requests immediate stop.
  // Stop Container -> Remove Container. Pod is cleaned up in PodInstance.
  if (m_container_id_.empty() || m_container_removed_)
    return CraneErrCode::SUCCESS;
  auto* cri_client = m_parent_step_inst_->GetCriClient();

  // Step 1: Stop Container
  if (!m_container_stopped_ && !m_final_info_.raw_exit.has_value()) {
    const auto timeout = signum == SIGKILL ? 0
                         : UsesKillWait_(m_final_info_.cause)
                             ? KillWaitDuration_(g_config.KillWaitSec).count()
                             : 10;
    auto stop_ret = cri_client->StopContainer(m_container_id_, timeout);
    if (!stop_ret.has_value()) {
      const auto& rich_err = stop_ret.error();
      CRANE_ERROR("Failed to stop container {}: {}", m_container_id_,
                  rich_err.description());
      // Try best effort to remove container, continue even if stopping fails.
    } else {
      m_container_stopped_ = true;
    }
  }

  // Step 2: Remove Container
  auto remove_ret = cri_client->RemoveContainer(m_container_id_);
  if (!remove_ret.has_value()) {
    const auto& rich_err = remove_ret.error();
    CRANE_ERROR("Failed to remove container {}: {}", m_container_id_,
                rich_err.description());
    return rich_err.code();
  }
  m_container_removed_ = true;

  // Fallback finalization: if the CRI runtime no longer delivers a stopped or
  // deleted event after RemoveContainer succeeds, populate a synthetic signal
  // exit and schedule task finalization so cancellation/timeout cannot stall.
  // Skip re-enqueueing when an exit status was already recorded (for example
  // during ordinary exit Cleanup()).
  if (!m_final_info_.raw_exit.has_value()) {
    m_final_info_.raw_exit = TaskExitInfo{
        .is_terminated_by_signal = true,
        .value = signum,
    };
    if (g_task_mgr != nullptr) {
      g_task_mgr->FinalizeTaskAsync(task_id);
    }
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::Cleanup() {
  // Do not grant another grace period when retrying failed termination.
  return Kill(SIGKILL);
}

const TaskExitInfo& ContainerInstance::HandleContainerExited(
    const cri::api::ContainerStatus& status) {
  const bool is_exited =
      status.state() == cri::api::ContainerState::CONTAINER_EXITED;
  if (m_final_info_.raw_exit.has_value() &&
      (m_has_cri_exit_status_ || !is_exited)) {
    return m_final_info_.raw_exit.value();
  }
  if (is_exited) {
    m_has_cri_exit_status_ = true;
  }
  int32_t exit_code = status.exit_code();
  if (exit_code < 0 || exit_code > 255) {
    CRANE_WARN(
        "CRI reported out-of-range container exit_code {} for container {}; "
        "clamping to 255",
        exit_code, m_container_id_);
    exit_code = 255;
  }
  constexpr int32_t kSignalExitMin =
      static_cast<int32_t>(ExitCode::KCrunExitCodeStatusNum) + 1;
  constexpr int32_t kSignalExitMax =
      static_cast<int32_t>(ExitCode::KCrunExitCodeStatusNum +
                           ExitCode::kTerminationSignalNum) -
      1;
  const bool signaled =
      exit_code >= kSignalExitMin && exit_code <= kSignalExitMax;
  m_final_info_.raw_exit = TaskExitInfo{
      .is_terminated_by_signal = signaled,
      .value = signaled ? exit_code - static_cast<int32_t>(
                                          ExitCode::KCrunExitCodeStatusNum)
                        : exit_code,
  };
  if (status.reason() == "OOMKilled") {
    m_final_info_.oom_reason =
        status.message().empty()
            ? "Container killed by OOM (CRI reason=OOMKilled)"
            : std::format("Container killed by OOM (CRI reason=OOMKilled): {}",
                          status.message());
  }

  return m_final_info_.raw_exit.value();
}

CraneErrCode ContainerInstance::LoadPodSandboxInfo_(
    const crane::grpc::PodJobAdditionalMeta* pod_meta) {
  using cri::kCriDefaultLabel;
  using cri::kCriJobIdKey;
  using cri::kCriJobNameKey;
  using cri::kCriUidKey;

  if (g_config.CraneBaseDir.empty()) {
    CRANE_ERROR("CraneBaseDir is empty for container #{}.{}", g_config.JobId,
                g_config.StepId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  auto* cri_client = m_parent_step_inst_->GetCriClient();
  const auto job_dir = PodJobStateDir_(g_config.CraneBaseDir, g_config.JobId);
  auto dir_fd_res = OpenPodJobStateDir_(g_config.CraneBaseDir, g_config.JobId);
  if (!dir_fd_res) {
    CRANE_ERROR(
        "Pod state directory {} is unavailable or insecure for container "
        "#{}.{}: {}",
        job_dir, g_config.JobId, g_config.StepId, dir_fd_res.error().message());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  const int dir_fd = *dir_fd_res;
  absl::Cleanup close_dir = [dir_fd] { close(dir_fd); };

  const auto pod_config_file = job_dir / kPodConfigFileName;
  auto config_bytes_expt = util::os::ReadPrivateFileAt(
      dir_fd, job_dir, kPodConfigFileName, kMaxPodConfigBytes);
  if (!config_bytes_expt.has_value()) {
    CRANE_ERROR("Failed to read pod config file {} for container #{}.{}: {}",
                pod_config_file, g_config.JobId, g_config.StepId,
                config_bytes_expt.error());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (!config_bytes_expt->has_value()) {
    CRANE_ERROR("Pod config file {} does not exist for container #{}.{}",
                pod_config_file, g_config.JobId, g_config.StepId);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (!m_pod_config_.ParseFromString(**config_bytes_expt)) {
    CRANE_ERROR("Failed to parse pod config from file {}", pod_config_file);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  const auto lock_file = job_dir / kPodIdLockFileName;
  auto lock_bytes_expt = util::os::ReadPrivateFileAt(
      dir_fd, job_dir, kPodIdLockFileName, kMaxPodIdBytes);
  if (!lock_bytes_expt.has_value()) {
    CRANE_ERROR("Failed to read pod id file {} for container #{}.{}: {}",
                lock_file, g_config.JobId, g_config.StepId,
                lock_bytes_expt.error());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  std::string pod_id;
  if (lock_bytes_expt->has_value()) {
    auto parsed_id = ParsePodIdLockContent_(**lock_bytes_expt);
    if (!parsed_id) {
      CRANE_ERROR("Invalid pod id file {} for container #{}.{}: {}", lock_file,
                  g_config.JobId, g_config.StepId, parsed_id.error());
      return CraneErrCode::ERR_SYSTEM_ERR;
    }
    if (parsed_id->empty()) {
      CRANE_WARN("Pod id file {} is empty for container #{}.{}", lock_file,
                 g_config.JobId, g_config.StepId);
    } else {
      pod_id = std::move(*parsed_id);
      CRANE_DEBUG("Read pod id {} from lock file {}", pod_id, lock_file);
    }
  }

  if (pod_id.empty()) {
    std::unordered_map<std::string, std::string> label_selector{
        {std::string(kCriDefaultLabel), "true"},
        {std::string(kCriJobIdKey), std::to_string(g_config.JobId)},
        {std::string(kCriUidKey),
         std::to_string(m_parent_step_inst_->pwd.Uid())}};
    if (auto it = m_pod_config_.labels().find(std::string(kCriJobNameKey));
        it != m_pod_config_.labels().end()) {
      label_selector.emplace(std::string(kCriJobNameKey), it->second);
    }

    if (pod_meta != nullptr) {
      label_selector.insert(pod_meta->labels().begin(),
                            pod_meta->labels().end());
    }

    auto pod_id_expt = cri_client->GetPodSandboxId(label_selector);
    if (!pod_id_expt.has_value()) {
      const auto& rich_err = pod_id_expt.error();
      CRANE_ERROR("Failed to find pod sandbox for #{}.{}: {}", g_config.JobId,
                  g_config.StepId, rich_err.description());
      return rich_err.code();
    }

    pod_id = std::move(pod_id_expt.value());
    CRANE_DEBUG("Resolved pod id {} via label selector for #{}.{}", pod_id,
                g_config.JobId, g_config.StepId);
  }

  auto status_expt = cri_client->GetPodSandboxStatus(pod_id);
  if (!status_expt.has_value()) {
    const auto& rich_err = status_expt.error();
    CRANE_ERROR("Failed to get status for pod {}: {}", pod_id,
                rich_err.description());
    return rich_err.code();
  }

  if (auto valid = ValidatePodSandboxStatus_(
          status_expt.value(), g_config.JobId, m_parent_step_inst_->pwd.Uid());
      !valid) {
    CRANE_ERROR("Pod {} validation failed for container #{}.{}: {}", pod_id,
                g_config.JobId, g_config.StepId, valid.error());
    return CraneErrCode::ERR_CRI_GENERIC;
  }

  m_pod_id_ = std::move(pod_id);
  return CraneErrCode::SUCCESS;
}

void ContainerInstance::SetContainerLabels_(uid_t uid, job_id_t job_id,
                                            step_id_t step_id,
                                            const std::string& job_name,
                                            const std::string& step_name) {
  m_container_config_.mutable_labels()->insert({
      {std::string(cri::kCriUidKey), std::to_string(uid)},
      {std::string(cri::kCriJobIdKey), std::to_string(job_id)},
      {std::string(cri::kCriStepIdKey), std::to_string(step_id)},
      {std::string(cri::kCriJobNameKey), job_name},
      {std::string(cri::kCriStepNameKey), step_name},
  });
}

CraneErrCode ContainerInstance::SetContainerConfig_(
    const crane::grpc::ContainerJobAdditionalMeta& ca_meta,
    const crane::grpc::PodJobAdditionalMeta* pod_meta) {
  // There is only one container in a step. So we use step_id and job_id here.
  job_id_t job_id = g_config.JobId;
  step_id_t step_id = g_config.StepId;

  const std::string& job_name = g_config.JobName;
  const std::string& step_name = GetParentStep().name();

  uid_t uid = m_parent_step_inst_->pwd.Uid();

  // Using job_id/step_id to generate unique name in container metadata
  m_container_config_.mutable_metadata()->set_name(
      std::format("job-{}-{}", job_id, step_id));

  // labels
  SetContainerLabels_(uid, job_id, step_id, job_name, step_name);

  // log_path (a relative path to pod log dir)
  m_container_config_.set_log_path(m_log_file_.filename());

  // image already checked and pulled.
  m_container_config_.mutable_image()->set_image(m_image_id_);

  // interactive options
  m_container_config_.set_stdin(ca_meta.stdin());
  m_container_config_.set_stdin_once(ca_meta.stdin_once());
  m_container_config_.set_tty(ca_meta.tty());

  // Always recompute cgroup_parent from trusted job config as defense-in-depth
  // in addition to storing PodSandboxConfig in the service-private directory.
  auto cgroup_parent = BuildCriCgroupParent_(g_config.JobCgStr);
  if (!cgroup_parent) {
    CRANE_ERROR("Invalid job cgroup '{}' for container #{}.{}: {}",
                g_config.JobCgStr, job_id, step_id, cgroup_parent.error());
    return CraneErrCode::ERR_CGROUP;
  }
  m_pod_config_.mutable_linux()->set_cgroup_parent(*cgroup_parent);

  auto* linux_config = m_container_config_.mutable_linux();
  if (auto res_ok = SetContainerResources_(GetParentStep().res(),
                                           linux_config->mutable_resources());
      !res_ok) {
    CRANE_ERROR("Invalid container resource limits for #{}.{}: {}", job_id,
                step_id, res_ok.error());
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  // security context
  auto* sec_ctx = linux_config->mutable_security_context();

  if (m_parent_step_inst_->gids.empty()) {
    CRANE_ERROR("Container #{}.{} has no resolved execution groups", job_id,
                step_id);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  // Currently we don't support setting namespace mode per container.
  sec_ctx->mutable_namespace_options()->CopyFrom(
      m_pod_config_.mutable_linux()
          ->mutable_security_context()
          ->namespace_options());

  auto identity =
      SetContainerIdentity_(uid, m_parent_step_inst_->gids, *pod_meta, sec_ctx);
  if (!identity) {
    CRANE_ERROR("Invalid container identity for container #{}.{}: {}", job_id,
                step_id, identity.error());
    return CraneErrCode::ERR_INVALID_PARAM;
  }

  bool use_bindfs = pod_meta->userns() && g_config.Container.BindFs.Enabled &&
                    !ca_meta.mounts().empty();
  if (use_bindfs)
    CRANE_TRACE("Using bindfs for container mounts of #{}.{}", job_id, step_id);

  // mounts
  for (const auto& mount : ca_meta.mounts()) {
    auto* m = m_container_config_.add_mounts();

    // If relative path is given, handle it with cwd.
    std::filesystem::path host_path(mount.first);
    if (host_path.is_relative()) host_path = GetParentStep().cwd() / host_path;
    if (!std::filesystem::exists(host_path)) {
      CRANE_ERROR("Mount host path {} does not exist for #{}.{}", host_path,
                  job_id, step_id);
      return CraneErrCode::ERR_INVALID_PARAM;
    }

    // Check file permissions
    if (!util::os::CheckUserHasPermission(
            uid, m_parent_step_inst_->gids.front(), host_path)) {
      CRANE_ERROR("User {} does not have permission to access mount path {}",
                  uid, host_path);
      return CraneErrCode::ERR_INVALID_PARAM;
    }

    // Pre check for bindfs
    if (use_bindfs) {
      if (!std::filesystem::is_directory(host_path)) {
        CRANE_ERROR(
            "Bindfs only supports directory mounts. Host path {} is invalid "
            "for #{}.{}",
            host_path, job_id, step_id);
        return CraneErrCode::ERR_INVALID_PARAM;
      }
    }

    m->set_host_path(std::move(host_path));
    m->set_container_path(mount.second);
    m->set_propagation(cri::api::MountPropagation::PROPAGATION_PRIVATE);
  }

  // Setup idmapped mounts if using userns.
  if (pod_meta->userns() &&
      ApplyIdMappedMounts_(
          m_parent_step_inst_->pwd, m_parent_step_inst_->gids.front(),
          &m_container_config_, use_bindfs) != CraneErrCode::SUCCESS) {
    CRANE_ERROR("Failed to apply idmapped mounts for #{}.{}", job_id, step_id);
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // workdir
  if (!ca_meta.workdir().empty())
    m_container_config_.set_working_dir(ca_meta.workdir());

  // command and args
  if (!ca_meta.command().empty())
    m_container_config_.mutable_command()->Add()->assign(ca_meta.command());
  m_container_config_.mutable_args()->CopyFrom(ca_meta.args());

  // envs
  for (const auto& [name, value] : m_env_) {
    auto* env = m_container_config_.add_envs();
    env->set_key(name);
    env->set_value(value);
  }

  // CDI devices injection — read from container_meta populated by craned.
  if (ca_meta.cdi_devices_size() > 0) {
    for (const auto& cdi_name : ca_meta.cdi_devices())
      m_container_config_.add_cdi_devices()->set_name(cdi_name);
    CRANE_INFO("Injected {} CDI devices into container config for #{}.{}",
               ca_meta.cdi_devices_size(), job_id, step_id);
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode ContainerInstance::ApplyIdMappedMounts_(
    const PasswordEntry& pwd, gid_t egid, cri::api::ContainerConfig* config,
    bool use_bindfs) {
  if (use_bindfs) {
    // If idmapped mounts not supported by FS/kernel,
    // use bindfs as a workaround.
    return SetupIdMappedBindFs_(pwd, egid, config);
  }
  // Use standard linux idmapped mounts
  return ApplyUserNsMountMappings_(pwd, egid, config);
}

CraneErrCode ContainerInstance::SetupIdMappedBindFs_(
    const PasswordEntry& pwd, gid_t egid, cri::api::ContainerConfig* config) {
  if (!pwd.Valid()) {
    CRANE_ERROR("Invalid PasswordEntry for bindfs setup");
    return CraneErrCode::ERR_SYSTEM_ERR;
  }
  if (!config->has_linux() ||
      !config->mutable_linux()->has_security_context()) {
    CRANE_ERROR("Missing container security context for bindfs setup");
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  // For example, leo has UID 1000 on the host and SubUID range
  // [101000, 102000). To run as UID 10 inside the container:
  //   uid_offset = 101000 + (10 - 0) - 1000 = +100010
  // The user namespace maps container UID 10 to kernel UID 101010.
  // bindfs presents a source file owned by UID 1000 as UID 101010:
  //   1000(source) + 100010(offset) = 101010(bindfs)
  // If the host owner ID exceeds the mapped SubID (for example host UID 200000
  // with SubUID start 100000 and run_as_user 0), the offset is negative
  // (-100000) and is carried in signed 64-bit arithmetic. Both host owner IDs
  // and mapped IDs must stay within bindfs's [0, INT32_MAX] domain.
  const auto& sec_ctx = config->mutable_linux()->security_context();
  auto offsets = ComputeBindFsMountOffsets_(pwd.Uid(), egid, sec_ctx);
  if (!offsets) {
    CRANE_ERROR("Failed to compute bindfs offsets: {}", offsets.error());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  std::vector<std::unique_ptr<bindfs::IdMappedBindFs>> bindfs_mounts;
  bindfs_mounts.reserve(config->mounts().size());
  m_bindfs_mounts_.clear();

  try {
    for (const auto& m : config->mounts()) {
      auto mount = std::make_unique<bindfs::IdMappedBindFs>(
          m.host_path(), pwd.Uid(), egid, offsets->uid_offset,
          offsets->gid_offset, g_config.Container.BindFs.BindfsBinary,
          g_config.Container.BindFs.FusermountBinary,
          g_config.Container.BindFs.MountBaseDir);
      bindfs_mounts.emplace_back(std::move(mount));
    }
  } catch (const std::exception& e) {
    CRANE_ERROR("Failed to setup bindfs: {}", e.what());
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  for (int i = 0; i < config->mounts_size(); ++i) {
    config->mutable_mounts(i)->set_host_path(
        bindfs_mounts[static_cast<size_t>(i)]->GetMountedPath());
  }

  m_bindfs_mounts_ = std::move(bindfs_mounts);
  return CraneErrCode::SUCCESS;
}

std::expected<void, std::string> ProcInstance::PrepareCpuAffinity_() {
  const auto& step = GetParentStep();
  if (!step.has_cpu_binding() || !m_parent_step_inst_->IsCrun() ||
      m_parent_step_inst_->IsDaemon() || step.external_launcher())
    return {};
  const auto& binding = step.cpu_binding();
  if (binding.mode() != crane::grpc::CpuBinding::THREADS &&
      binding.mode() != crane::grpc::CpuBinding::NONE)
    return std::unexpected("Invalid CPU binding mode");

  const auto& resource = step.task_res_map().at(task_id);
  const bool bind = binding.mode() == crane::grpc::CpuBinding::THREADS &&
                    !resource.cpu_ids().empty();
  if (!bind && !binding.verbose()) return {};

  const size_t bytes = g_config.CpuAffinityMaskBytes;
  if (bytes == 0 || bytes % sizeof(unsigned long) != 0)
    return std::unexpected("No usable CPU affinity mask size from craned");
  const size_t words = bytes / sizeof(unsigned long);
  auto& affinity = m_cpu_affinity_.emplace();
  affinity.bind = bind;
  affinity.effective.resize(words);

  if (bind) {
    affinity.requested.resize(words);
    for (uint32_t id : resource.cpu_ids()) {
      if (id / std::numeric_limits<unsigned long>::digits >= words)
        return std::unexpected("CPU ID exceeds the CPU affinity mask capacity");
      CPU_SET_S(id, bytes,
                reinterpret_cast<cpu_set_t*>(affinity.requested.data()));
    }
  }
  return {};
}

std::expected<void, std::string> ProcInstance::ApplyCpuAffinity_() {
  auto& affinity = *m_cpu_affinity_;
  const size_t bytes = affinity.effective.size() * sizeof(unsigned long);
  if (affinity.bind && sched_setaffinity(0, bytes,
                                         reinterpret_cast<const cpu_set_t*>(
                                             affinity.requested.data())) != 0)
    return std::unexpected(std::string("Cannot set CPU affinity: ") +
                           std::strerror(errno));
  CPU_ZERO_S(bytes, reinterpret_cast<cpu_set_t*>(affinity.effective.data()));
  if (sched_getaffinity(
          0, bytes, reinterpret_cast<cpu_set_t*>(affinity.effective.data())) !=
      0)
    return std::unexpected(std::string("Cannot read CPU affinity: ") +
                           std::strerror(errno));
  if (affinity.bind && affinity.requested != affinity.effective)
    return std::unexpected("CPU affinity does not match the allocated CPU IDs");
  return {};
}

CraneErrCode ProcInstance::Prepare() {
  if (auto prepared = PrepareCpuAffinity_(); !prepared) {
    CRANE_ERROR("CPU binding preparation failed for task {}: {}", task_id,
                prepared.error());
    return CraneErrCode::ERR_INVALID_PARAM;
  }
  // Create cgroup for task.
  {
    CRANE_TRACE_SCOPE_FROM_REMOTE(task_cg_span, "cgroup/task_create",
                                  g_config.Tracing.Traceparent);
    task_cg_span.SetAttribute("job_id", g_config.JobId);
    task_cg_span.SetAttribute("step_id", g_config.StepId);
    task_cg_span.SetAttribute("task_id", static_cast<int64_t>(task_id));
    task_cg_span.SetAttribute("cgroup_name",
                              CgroupManager::CgroupStrByTaskId(
                                  g_config.JobCgStr, g_config.StepId, task_id));
    const auto& task_resource =
        m_parent_step_inst_->GetStep().task_res_map().at(task_id);
    // Tasks do not have an independent GRES allocation. Leave the task
    // cgroup unattached so it inherits the step device policy.
    auto cg_expt = CgroupManager::AllocateAndGetCgroup(
        CgroupManager::CgroupStrByTaskId(g_config.JobCgStr, g_config.StepId,
                                         task_id),
        task_resource, false, 0U, Common::CgroupLevel::TASK);
    if (!cg_expt.has_value()) {
      CRANE_WARN("[Step #{}.{}] Failed to allocate cgroup for task #{}: {}",
                 g_config.JobId, g_config.StepId, task_id,
                 static_cast<int>(cg_expt.error()));
      task_cg_span.SetStatus(crane::StatusCode::kError, "task_cgroup_failed");
      return cg_expt.error();
    }
    m_task_cg_ = std::move(cg_expt.value());
    if (!m_parent_step_inst_->oom_monitor.AddTask(
            CgroupManager::MemoryCgroupPath(m_task_cg_->CgroupName()))) {
      CRANE_WARN("[Task #{}] OOM monitoring is incomplete", task_id);
    }
  }

  // Write m_meta_
  if (m_parent_step_inst_->IsCrun()) {
    m_meta_ = std::make_unique<CrunInstanceMeta>();
  } else {
    // Prepare file output name for batch tasks.
    auto meta = std::make_unique<BatchInstanceMeta>();
    m_meta_ = std::move(meta);
  }
  if (m_parent_step_inst_->IsCrun()) {
    auto* meta = GetCrunMeta_();
    {
      auto [path, fwd] = CrunParseFilePattern_(
          GetParentStep().io_meta().output_file_pattern());
      meta->fwd_stdout = fwd;
      meta->parsed_output_file_pattern = path;
    }
    {
      auto [path, fwd] =
          CrunParseFilePattern_(GetParentStep().io_meta().input_file_pattern());
      meta->fwd_stdin = fwd;
      meta->parsed_output_file_pattern = path;
    }
    {
      auto [path, fwd] =
          CrunParseFilePattern_(GetParentStep().io_meta().error_file_pattern());
      meta->fwd_stderr = fwd;
      meta->parsed_error_file_pattern = path;
    }

  } else {
    m_meta_->parsed_output_file_pattern =
        ParseFilePathPattern_(GetParentStep().io_meta().output_file_pattern(),
                              GetParentStep().cwd(), true, nullptr);

    // If -e / --error is not defined, leave
    // parsed_error_file_pattern empty;
    m_meta_->parsed_error_file_pattern =
        ParseFilePathPattern_(GetParentStep().io_meta().error_file_pattern(),
                              GetParentStep().cwd(), false, nullptr);

    m_meta_->parsed_input_file_pattern =
        ParseFilePathPattern_(GetParentStep().io_meta().input_file_pattern(),
                              GetParentStep().cwd(), false, nullptr);
  }

  return CraneErrCode::SUCCESS;
}

CraneErrCode ProcInstance::Spawn() {
  using google::protobuf::io::FileInputStream;
  using google::protobuf::io::FileOutputStream;
  using google::protobuf::util::ParseDelimitedFromZeroCopyStream;
  using google::protobuf::util::SerializeDelimitedToZeroCopyStream;

  using crane::grpc::supervisor::CanStartMessage;
  using crane::grpc::supervisor::ChildProcessReady;

  if (m_parent_step_inst_->mpi_runtime) {
    m_mpi_launch_ = m_parent_step_inst_->mpi_runtime->PrepareTask(task_id);
    if (!m_mpi_launch_) return CraneErrCode::ERR_GENERIC_FAILURE;
  }

  // NOLINTNEXTLINE(hicpp-avoid-c-arrays, modernize-avoid-c-arrays)
  int ctrl_sock_pair[2];  // Socket pair for passing control messages.

  std::vector<int> to_crun_pipe(2, -1);
  std::vector<int> from_crun_pipe(2, -1);

  // NOLINTNEXTLINE(hicpp-no-array-decay)
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, ctrl_sock_pair) != 0) {
    CRANE_ERROR("Failed to create socket pair: {}", strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  pid_t child_pid = -1;
  if (m_parent_step_inst_->IsCrun()) {
    auto pid_expt = ForkCrunAndInitIOfd_();
    if (!pid_expt) return pid_expt.error();

    child_pid = pid_expt.value();

  } else {
    child_pid = fork();
  }

  if (child_pid == -1) {
    CRANE_ERROR("fork() failed for task #{}: {}", task_id, strerror(errno));
    return CraneErrCode::ERR_SYSTEM_ERR;
  }

  if (child_pid > 0) {  // Parent proc
    // Without this close the server would never observe EOF from an exited
    // rank.
    if (m_mpi_launch_) m_mpi_launch_->Close();
    m_pid_ = child_pid;
    CRANE_DEBUG("Subprocess was created for task #{} pid: {}", task_id, m_pid_);

    int ctrl_fd = ctrl_sock_pair[0];
    close(ctrl_sock_pair[1]);

    bool ok;
    FileInputStream istream(ctrl_fd);
    FileOutputStream ostream(ctrl_fd);
    CanStartMessage msg;
    ChildProcessReady child_process_ready;

    auto handle_comm_err = [this](std::string msg) {
      // Communication failure caused by process crash or grpc error.
      // Since now the parent cannot ask the child process to commit suicide,
      // kill child process here and just return.

      // We must return SUCCESS, as child process will be reaped in SIGCHLD
      // handler and thus only ONE TaskStatusChange will be triggered!

      m_final_info_.cause = TaskFinalizeCause::TASK_SPAWN_FAILED;
      m_final_info_.reason = std::move(msg);
    };

    bool crun_init_success{true};
    if (m_parent_step_inst_->IsCrun()) {
      if (m_parent_step_inst_->x11) {
        crun_init_success = SetupCrunFwdAtParent_();
        msg.set_x11_port(m_parent_step_inst_->x11_meta.value().x11_port);
      } else {
        crun_init_success = SetupCrunFwdAtParent_();
      }

      CRANE_DEBUG("Task #{} has initialized crun forwarding.", task_id);
    }

    CRANE_TRACE("New task #{} is ready. Asking subprocess to execv...",
                task_id);

    // Tell subprocess that the parent process is ready. Then the
    // subprocess should continue to exec().
    msg.set_ok(crun_init_success);
    ok = SerializeDelimitedToZeroCopyStream(msg, &ostream);
    if (!ok) {
      CRANE_ERROR("Failed to serialize msg to ostream: {}",
                  strerror(ostream.GetErrno()));
    }

    if (ok) ok &= ostream.Flush();
    if (!ok) {
      CRANE_ERROR("Failed to send ok=true to subprocess {} for task #{}: {}",
                  child_pid, task_id, strerror(ostream.GetErrno()));
      close(ctrl_fd);

      handle_comm_err("Failed to flush message to subprocess");
      Kill(SIGKILL);
      return CraneErrCode::SUCCESS;
    }

    ok = ParseDelimitedFromZeroCopyStream(&child_process_ready, &istream,
                                          nullptr);
    if (!ok || !child_process_ready.ok()) {
      if (!ok)
        CRANE_ERROR("Socket child endpoint failed: {}",
                    strerror(istream.GetErrno()));
      if (!child_process_ready.ok())
        CRANE_ERROR("False from subprocess {} of task #{}", child_pid, task_id);
      close(ctrl_fd);

      handle_comm_err("Failed to receive response from subprocess");
      Kill(SIGKILL);
      return CraneErrCode::SUCCESS;
    }

    close(ctrl_fd);
    return CraneErrCode::SUCCESS;

  } else {  // Child proc
    ResetChildProcSigHandler_();

    auto success = m_task_cg_->MigrateProcIn(getpid());
    if (!success) {
      fmt::print(stderr, "[Subprocess] MigrateProcIn returned {}\n", success);
      _exit(EXIT_FAILURE);
    }
    CraneErrCode err = SetChildProcProperty_();
    if (err != CraneErrCode::SUCCESS) _exit(EXIT_FAILURE);

    close(ctrl_sock_pair[0]);
    int ctrl_fd = ctrl_sock_pair[1];

    FileInputStream istream(ctrl_fd);
    FileOutputStream ostream(ctrl_fd);
    CanStartMessage msg;
    ChildProcessReady child_process_ready;
    bool ok;

    ok = ParseDelimitedFromZeroCopyStream(&msg, &istream, nullptr);
    if (!ok || !msg.ok()) {
      if (!ok) {
        int err = istream.GetErrno();
        fmt::print(stderr,
                   "[Subprocess] Error: Failed to read socket from "
                   "parent: {}\n",
                   strerror(err));
      }

      if (!msg.ok()) {
        fmt::print(stderr,
                   "[Subprocess] Error: Parent process ask to suicide.\n");
      }

      _exit(EXIT_FAILURE);
    }

    if (m_parent_step_inst_->IsCrun()) {
      SetupCrunFwdAtChild_();
    } else if (SetChildProcBatchFd_() != CraneErrCode::SUCCESS) {
      _exit(EXIT_FAILURE);
    }

    if (m_cpu_affinity_) {
      if (auto applied = ApplyCpuAffinity_(); !applied) {
        fmt::print(stderr, "CPU binding failed for task {}: {}\n", task_id,
                   applied.error());
        _exit(EXIT_FAILURE);
      }
      if (GetParentStep().cpu_binding().verbose()) {
        const auto& requested =
            GetParentStep().task_res_map().at(task_id).cpu_ids();
        const auto& effective = m_cpu_affinity_->effective;
        const size_t mask_bits =
            effective.size() * std::numeric_limits<unsigned long>::digits;
        const size_t mask_bytes = effective.size() * sizeof(unsigned long);
        const auto* mask = reinterpret_cast<const cpu_set_t*>(effective.data());
        auto effective_ids = std::views::iota(size_t{0}, mask_bits) |
                             std::views::filter([=](size_t id) {
                               return CPU_ISSET_S(id, mask_bytes, mask) != 0;
                             });
        fmt::print(stderr,
                   "cpu-bind: node={} job={} step={} task={} mode={} bound={} "
                   "allocated={} effective={}\n",
                   g_config.CranedIdOfThisNode, g_config.JobId, g_config.StepId,
                   task_id,
                   GetParentStep().cpu_binding().mode() ==
                           crane::grpc::CpuBinding::THREADS
                       ? "threads"
                       : "none",
                   m_cpu_affinity_->bind, fmt::join(requested, ","),
                   fmt::join(effective_ids, ","));
      }
    }

    child_process_ready.set_ok(true);
    ok = SerializeDelimitedToZeroCopyStream(child_process_ready, &ostream);
    ok &= ostream.Flush();
    if (!ok) {
      fmt::print(stderr, "[Subprocess] Error: Failed to flush.\n");
      _exit(EXIT_FAILURE);
    }

    close(ctrl_fd);
    if (m_mpi_launch_ && m_mpi_launch_->fd >= 0) {
      if (!util::os::CloseFdFromExcept(3, {m_mpi_launch_->fd})) {
        fmt::print(stderr,
                   "Cannot preserve internal channels during fd cleanup\n");
        _exit(EXIT_FAILURE);
      }
    } else {
      util::os::CloseFdFrom(3);
    }

    if (m_parent_step_inst_->IsCrun() && m_parent_step_inst_->x11) {
      SetupChildProcCrunX11_();
    }

    // Apply environment variables
    InitEnvMap();

    if (!g_config.JobLifecycleHook.TaskPrologs.empty()) {
      RunPrologEpilogArgs run_prolog_args{
          .scripts = g_config.JobLifecycleHook.TaskPrologs,
          .envs = m_env_,
          .timeout_sec = g_config.JobLifecycleHook.PrologTimeout,
          .run_uid = m_parent_step_inst_->uid,
          .run_gid = m_parent_step_inst_->gids[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};

      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_prolog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;
      auto result = util::os::RunPrologOrEpiLog(run_prolog_args);
      if (!result) {
        auto status = result.error();
        fmt::print(
            stderr,
            "[Subprocess] Error: Failed to run task prolog, status={}:{}\n",
            status.exit_code, status.signal_num);
        _exit(EXIT_FAILURE);
      }
      util::os::ApplyPrologOutputToEnvAndStdout(result.value(), &m_env_,
                                                STDOUT_FILENO);
    }

    if (!m_parent_step_inst_->GetStep().task_prolog().empty()) {
      RunPrologEpilogArgs run_prolog_args{
          .scripts =
              std::vector<std::string>{
                  m_parent_step_inst_->GetStep().task_prolog()},
          .envs = m_env_,
          .run_uid = m_parent_step_inst_->uid,
          .run_gid = m_parent_step_inst_->gids[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};
      if (g_config.JobLifecycleHook.PrologTimeout > 0)
        run_prolog_args.timeout_sec = g_config.JobLifecycleHook.PrologTimeout;
      else if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_prolog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;
      auto result = util::os::RunPrologOrEpiLog(run_prolog_args);
      if (!result) {
        auto status = result.error();
        fmt::print(stderr,
                   "[Subprocess] Error: Failed to run step task prolog, "
                   "status={}:{}\n",
                   status.exit_code, status.signal_num);
        _exit(EXIT_FAILURE);
      }
      util::os::ApplyPrologOutputToEnvAndStdout(result.value(), &m_env_,
                                                STDOUT_FILENO);
    }

    err = SetChildProcEnv_();
    if (err != CraneErrCode::SUCCESS) {
      fmt::print(stderr, "[Subprocess] Error: Failed to set environment ");
    }

    // Prepare the command line arguments.
    auto argv = GetChildProcExecArgv_();
    auto argv_ptrs = argv |
                     std::ranges::views::transform(
                         [](const std::string& s) { return s.c_str(); }) |
                     std::ranges::to<std::vector<const char*>>();
    argv_ptrs.push_back(nullptr);

    if (m_mpi_launch_ && m_mpi_launch_->fd >= 0) {
      // Prologs must not inherit the application channel. Clear CLOEXEC only
      // after all hooks finish, immediately before executing the MPI rank.
      auto fd = m_mpi_launch_->fd;
      auto flags = fcntl(fd, F_GETFD);
      if (flags < 0 || fcntl(fd, F_SETFD, flags & ~FD_CLOEXEC) < 0)
        _exit(EXIT_FAILURE);
    }
    // Exec
    execv(argv_ptrs[0], const_cast<char* const*>(argv_ptrs.data()));

    // Error occurred since execv returned. At this point, errno is set.
    fmt::print(stderr, "[Subprocess] Error: execv failed: {}\n",
               strerror(errno));
    // TODO: See https://tldp.org/LDP/abs/html/exitcodes.html, return standard
    //  exit codes
    _exit(EXIT_FAILURE);
  }
}

CraneErrCode ProcInstance::Kill(int signum) {
  if (m_pid_ != 0) {
    CRANE_TRACE("Killing pid {} with signal {}", m_pid_, signum);

    // Send the signal to every process in the task cgroup.
    bool success = this->m_task_cg_->KillAllProcesses(signum);
    if (success) return CraneErrCode::SUCCESS;

    CRANE_TRACE("[Task #{}] failed to kill.", task_id);
    return CraneErrCode::ERR_GENERIC_FAILURE;
  }

  return CraneErrCode::ERR_NON_EXISTENT;
}

bool ProcInstance::HasLiveProcesses() const {
  // A batch shell or crun task can exit while children are still handling TERM.
  return ITaskInstance::HasLiveProcesses() ||
         (m_task_cg_ && !m_task_cg_->Empty());
}

CraneErrCode ProcInstance::Cleanup() {
  if (m_task_cg_) {
    int cnt = 0;

    while (true) {
      if (m_task_cg_->Empty()) break;

      if (cnt >= 5) {
        CRANE_ERROR(
            "Couldn't kill the processes in cgroup {} after {} times. "
            "Skipping it.",
            m_task_cg_->CgroupName(), cnt);
        break;
      }

      m_task_cg_->KillAllProcesses(SIGKILL);
      ++cnt;
      std::this_thread::sleep_for(100ms);
    }

    // Drain and unregister before removal: removing a v1 cgroup can itself
    // signal its eventfd, which must not be recorded as an OOM.
    m_parent_step_inst_->oom_monitor.FinishTask(
        CgroupManager::MemoryCgroupPath(m_task_cg_->CgroupName()));
    m_task_cg_->Destroy();
    m_task_cg_.reset();
  }

  // TODO: Plugin support step cgroup destroy hooks?
  // NOTE: Pod and container have seperated cgroup handling.
  return CraneErrCode::SUCCESS;
}

std::optional<const TaskExitInfo> ProcInstance::HandleSigchld(pid_t pid,
                                                              int status) {
  auto exit_info = TaskExitInfo{};
  exit_info.pid = pid;

  if (WIFEXITED(status)) {
    // Exited with status WEXITSTATUS(status)
    exit_info.is_terminated_by_signal = false;
    exit_info.value = WEXITSTATUS(status);
  } else if (WIFSIGNALED(status)) {
    // Killed by signal WTERMSIG(status)
    exit_info.is_terminated_by_signal = true;
    exit_info.value = WTERMSIG(status);
  } else {
    CRANE_TRACE("Received SIGCHLD with status {} for task #{} but ignored.",
                status, task_id);
    return std::nullopt;
  }

  m_final_info_.raw_exit = std::move(exit_info);
  return m_final_info_.raw_exit;
}

TaskManager::TaskManager()
    : m_supervisor_exit_(false), m_step_(g_config.StepSpec) {
  m_freeze_.suspended = g_config.InitiallySuspended;
  m_uvw_loop_ = uvw::loop::create();

  m_shutdown_supervisor_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_shutdown_supervisor_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvShutdownSupervisorCb_();
      });

  m_sigchld_handle_ = m_uvw_loop_->resource<uvw::signal_handle>();
  m_sigchld_handle_->on<uvw::signal_event>(
      [this](const uvw::signal_event&, uvw::signal_handle&) {
        EvSigchldCb_();
      });
  if (m_sigchld_handle_->start(SIGCHLD) != 0) {
    CRANE_ERROR("Failed to start the SIGCHLD handle");
  }
  m_sigchld_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_sigchld_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        EvSigchldTimerCb_();
      });
  m_sigchld_timer_handle_->start(1s, 1s);

  m_process_sigchld_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_process_sigchld_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanSigchldQueueCb_();
      });

  m_task_finalizing_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_task_finalizing_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanFinalizingTaskQueueCb_();
      });

  m_cri_event_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_cri_event_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanCriEventQueueCb_();
      });

  m_execute_daemon_pod_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_execute_daemon_pod_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvExecuteDaemonPodCb_();
      });

  m_terminate_daemon_pod_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_terminate_daemon_pod_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanTerminateDaemonPodQueueCb_();
      });

  m_terminate_step_async_handle_ = m_uvw_loop_->resource<uvw::async_handle>();
  m_terminate_step_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanTerminateStepQueueCb_();
      });

  m_terminate_step_timer_handle_ = m_uvw_loop_->resource<uvw::timer_handle>();
  m_terminate_step_timer_handle_->on<uvw::timer_event>(
      [this](const uvw::timer_event&, uvw::timer_handle&) {
        m_terminate_step_async_handle_->send();
      });
  m_terminate_step_timer_handle_->start(
      std::chrono::milliseconds(kStepRequestCheckIntervalMs * 3),
      std::chrono::milliseconds(kStepRequestCheckIntervalMs));

  m_start_step_execution_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_start_step_execution_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvStartStepExecutionCb_();
      });

  m_grpc_query_step_env_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_query_step_env_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvGrpcQueryStepEnvCb_();
      });

  m_grpc_migrate_ssh_proc_to_cgroup_async_handle_ =
      m_uvw_loop_->resource<uvw::async_handle>();
  m_grpc_migrate_ssh_proc_to_cgroup_async_handle_->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvGrpcMigrateSshProcToCgroupCb_();
      });

  m_control_.async_handle = m_uvw_loop_->resource<uvw::async_handle>();
  m_control_.async_handle->on<uvw::async_event>(
      [this](const uvw::async_event&, uvw::async_handle&) {
        EvCleanStepControlQueueCb_();
      });

  m_uvw_thread_ = std::thread([this]() {
    util::SetCurrentThreadName("TaskMgrLoopThr");
    auto idle_handle = m_uvw_loop_->resource<uvw::idle_handle>();
    idle_handle->on<uvw::idle_event>(
        [this](const uvw::idle_event&, uvw::idle_handle& h) {
          if (m_supervisor_exit_) {
            {
              std::lock_guard<std::mutex> lk(m_control_.mtx);
              m_control_.closing_sync_rpcs = true;
              h.parent().walk([](auto&& h) { h.close(); });
            }
            h.parent().stop();
            CRANE_TRACE("Stopping supervisor.");
          }
          std::this_thread::sleep_for(50ms);
        });
    if (idle_handle->start() != 0) {
      CRANE_ERROR("Failed to start the idle event in TaskManager loop.");
    }
    m_uvw_loop_->run();
    DrainSyncRpcQueuesOnShutdown_();
  });
}

TaskManager::~TaskManager() {
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
  CRANE_TRACE("TaskManager destroyed.");

  if (!g_config.JobLifecycleHook.Epilogs.empty()) {
    CRANE_TRACE("Running Epilogs...");
    CRANE_TRACE_SCOPE_FROM_REMOTE(epilog_span, "step/supervisor_epilog",
                                  g_config.Tracing.Traceparent);
    epilog_span.SetAttribute("job_id", m_step_.job_id);
    epilog_span.SetAttribute("step_id", m_step_.step_id);

    auto epilog_env = g_config.JobEnv;
    epilog_env.insert_or_assign("CRANE_SCRIPT_CONTEXT", "epilog");
    RunPrologEpilogArgs run_epilog_args{
        .scripts = g_config.JobLifecycleHook.Epilogs,
        .envs = std::move(epilog_env),
        .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
        .run_uid = 0,
        .run_gid = 0,
        .output_size = g_config.JobLifecycleHook.MaxOutputSize};
    if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
      run_epilog_args.timeout_sec =
          g_config.JobLifecycleHook.PrologEpilogTimeout;

    auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
    if (!result) {
      auto status = result.error();
      CRANE_DEBUG("Epilog failed status={}:{}", status.exit_code,
                  status.signal_num);
      epilog_span.SetStatus(crane::StatusCode::kError,
                            "supervisor_epilog_failed");
    } else {
      CRANE_DEBUG("Epilog success");
    }
  }
}

void TaskManager::SupervisorFinishInit(StepStatus status) {
  std::lock_guard<std::mutex> lk(m_daemon_lifecycle_mtx_);
  if (m_step_.IsDaemon() && (m_allow_daemon_shutdown_.load() ||
                             m_step_.GetStatus() != StepStatus::Configuring)) {
    CRANE_DEBUG(
        "[Step #{}.{}] Skipping SupervisorFinishInit({}) because daemon "
        "shutdown is already in progress (status: {}).",
        g_config.JobId, g_config.StepId, status, m_step_.GetStatus());
    return;
  }
  m_step_.GotNewStatus(status);
  g_craned_client->StepStatusChangeAsync(status, 0, std::nullopt);
}

bool TaskManager::ReceiveMpiEndpoints(
    const crane::grpc::mpi::ReceiveMpiEndpointsRequest& request) {
  if (request.job_id() != m_step_.job_id ||
      request.step_id() != m_step_.step_id)
    return false;
  const auto& protocol = m_step_.mpi_type;
  if (!((request.protocol() == crane::grpc::mpi::PROTOCOL_PMI &&
         protocol == kMpiTypePmi2) ||
        (request.protocol() == crane::grpc::mpi::PROTOCOL_PMIX &&
         protocol == kMpiTypePmix)))
    return false;
  std::vector<std::pair<CranedId, std::string>> peers;
  peers.reserve(request.endpoints_size());
  for (const auto& endpoint : request.endpoints()) {
    if (endpoint.craned_id() != g_config.CranedIdOfThisNode)
      peers.emplace_back(endpoint.craned_id(), endpoint.address());
  }
  return m_step_.DeliverMpiEndpoints(peers);
}

void TaskManager::Wait() {
  if (m_uvw_thread_.joinable()) m_uvw_thread_.join();
}

void TaskManager::ShutdownSupervisorAsync(crane::grpc::JobStatus new_status,
                                          uint32_t exit_code,
                                          std::string reason) {
  std::lock_guard<std::mutex> lk(m_control_.mtx);
  if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) return;
  CRANE_INFO("All tasks finished, exiting...");
  m_shutdown_status_queue_.enqueue(
      std::make_tuple(new_status, exit_code, std::move(reason)));
  m_shutdown_supervisor_handle_->send();
}

void TaskManager::FinalizeTaskAsync(task_id_t task_id, TaskFinalizeCause cause,
                                    std::optional<std::string> reason) {
  auto* task = m_step_.GetTaskInstance(task_id);
  if (task == nullptr) {
    CRANE_DEBUG("[Task #{}] Task not found when setting finalize cause {}.",
                task_id, static_cast<int>(cause));
    return;
  }

  auto* final_info = task->GetFinalInfo();
  final_info->cause = cause;
  final_info->reason = std::move(reason);

  m_task_finalizing_queue_.enqueue(task_id);
  m_task_finalizing_async_handle_->send();
}

void TaskManager::FinalizeTaskAsync(task_id_t task_id) {
  m_task_finalizing_queue_.enqueue(task_id);
  m_task_finalizing_async_handle_->send();
}

void TaskManager::ResolveFinishedTask_(task_id_t task_id, StepStatus new_status,
                                       uint32_t exit_code,
                                       std::optional<std::string> reason) {
  CRANE_TRACE(
      "[Task #{}] Result before OOM evaluation: {} (exit code: {}, reason: "
      "{}).",
      task_id, new_status, exit_code, reason.value_or(""));

  auto task = m_step_.RemoveTaskInstance(task_id);
  if (task == nullptr) {
    CRANE_DEBUG("[Task #{}] Task not found.", task_id);
    return;
  }

  if (m_step_.mpi_runtime) m_step_.mpi_runtime->TaskExited(task_id);
  if (m_step_.AllTaskFinished()) {
    ThawUserWorkloadForStepTeardown_();
  }

  // One-shot model: nothing to stop, just proceed to cleanup.
  CraneErrCode err;
  {
    CRANE_TRACE_CHILD_NAMED(cleanup_span, m_step_.ExecuteSpan(),
                            "step/task_cleanup");
    cleanup_span.SetAttribute("job_id", m_step_.job_id);
    cleanup_span.SetAttribute("step_id", m_step_.step_id);
    cleanup_span.SetAttribute("task_id", static_cast<int64_t>(task_id));
    err = task->Cleanup();
  }
  if (err != CraneErrCode::SUCCESS) {
    CRANE_WARN("[Task #{}] Failed to cleanup task: {}", task_id,
               static_cast<int>(err));
  }

  m_step_.RecordTaskResult(new_status, exit_code, std::move(reason),
                           *task->GetFinalInfo());
  auto& status = m_step_.final_termination_status;

  if (m_step_.AllTaskFinished()) {
    m_step_.FinalizeOomStatus();
    const bool mpi_failure =
        m_step_.mpi_runtime && m_step_.mpi_runtime->Failed();
    if (mpi_failure &&
        status.final_status_on_termination == StepStatus::Completed) {
      status.final_status_on_termination = StepStatus::Failed;
      status.max_exit_code = ExitCode::EC_MPI_ERR;
      status.final_reason_on_termination = "MPI runtime failure";
    }
    DelTerminationTimer_();
    DelSignalTimers_();
    m_step_.StopCforedClient();

    if (m_step_.IsDaemon()) {
      std::lock_guard<std::mutex> lk(m_daemon_lifecycle_mtx_);
      if (status.final_status_on_termination == StepStatus::Completed &&
          m_daemon_init_failure_.has_value()) {
        status.final_status_on_termination = StepStatus::Failed;
        status.max_exit_code = m_daemon_init_failure_->exit_code;
        status.final_reason_on_termination = m_daemon_init_failure_->reason;
      }
      m_step_.GotNewStatus(StepStatus::Completing);
      g_craned_client->StepStatusChangeAsync(
          StepStatus::Completing, status.max_exit_code,
          status.final_reason_on_termination,
          status.final_status_on_termination, mpi_failure);
    } else {
      ReportCompletingOnce_();
    }

    CRANE_DEBUG("[Step #{}.{}] Final result: {} (exit code: {}, reason: {}).",
                m_step_.job_id, m_step_.step_id,
                status.final_status_on_termination, status.max_exit_code,
                status.final_reason_on_termination);

    // End the execute span now that all tasks have finished
    if (m_step_.ExecuteSpan().IsActive()) {
      if (status.final_status_on_termination != StepStatus::Completed)
        m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                        "task_failed");
      m_step_.ExecuteSpan().End();
    }

    {
      CRANE_TRACE_SCOPE_FROM_REMOTE(finish_span, "step/finish",
                                    g_config.Tracing.Traceparent);
      finish_span.SetAttribute("job_id", m_step_.job_id);
      finish_span.SetAttribute("step_id", m_step_.step_id);
      finish_span.SetAttribute("exit_code",
                               static_cast<int64_t>(status.max_exit_code));
      if (status.final_status_on_termination != StepStatus::Completed)
        finish_span.SetStatus(crane::StatusCode::kError, "task_failed");
    }

    ShutdownSupervisorAsync(status.final_status_on_termination,
                            status.max_exit_code,
                            status.final_reason_on_termination);
  }
}

void TaskManager::CompleteStepBeforeTaskStart_(uint32_t exit_code,
                                               std::string reason,
                                               StepStatus final_status_val) {
  auto step_status = m_step_.GetStatus();
  if (step_status == StepStatus::Completing ||
      IsFinishedStepStatus(step_status)) {
    CRANE_DEBUG("[Step #{}.{}] Pre-start failure ignored because status is {}.",
                m_step_.job_id, m_step_.step_id, step_status);
    return;
  }

  auto& final_status = m_step_.final_termination_status;
  final_status.max_exit_code = exit_code;
  final_status.final_status_on_termination = final_status_val;
  final_status.final_reason_on_termination = reason;

  if (m_step_.ExecuteSpan().IsActive()) {
    m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError, reason);
    m_step_.ExecuteSpan().End();
  }

  if (m_step_.IsDaemon()) {
    m_step_.GotNewStatus(StepStatus::Completing);
    g_craned_client->StepStatusChangeAsync(StepStatus::Completing, exit_code,
                                           reason, final_status_val);
  } else {
    ReportCompletingOnce_();
  }
  ShutdownSupervisorAsync(final_status_val, exit_code, std::move(reason));
}

void TaskManager::StartStepExecutionAsync() {
  CRANE_INFO("[Job #{}.{}] Starting self-driven step execution.",
             m_step_.job_id, m_step_.step_id);
  std::lock_guard<std::mutex> lk(m_control_.mtx);
  if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) return;
  m_start_step_execution_async_handle_->send();
}

CraneErrCode TaskManager::LaunchExecution_(ITaskInstance* task) {
  // Prepare/Spawn should not be called for Calloc steps.
  CRANE_ASSERT_MSG(!m_step_.IsCalloc(), "Calloc step should not launch tasks");

  // Prepare for execution
  CRANE_INFO("[Task #{}] Preparing task", task->task_id);
  CraneErrCode err = CraneErrCode::SUCCESS;
  {
    CRANE_TRACE_CHILD_NAMED(prepare_span, m_step_.ExecuteSpan(),
                            "task/prepare");
    prepare_span.SetAttribute("job_id", m_step_.job_id);
    prepare_span.SetAttribute("step_id", m_step_.step_id);
    prepare_span.SetAttribute("task_id", static_cast<int64_t>(task->task_id));
    err = task->Prepare();
    if (err != CraneErrCode::SUCCESS) {
      prepare_span.SetStatus(crane::StatusCode::kError, "task_prepare_failed");
      FinalizeTaskAsync(task->task_id, TaskFinalizeCause::TASK_PREPARE_FAILED,
                        std::format("Failed to prepare task, code: {}",
                                    static_cast<int>(err)));
      return err;
    }
  }

  if (!m_step_.IsDaemon() && HasPendingStepTermination_()) {
    CRANE_INFO(
        "[Task #{}] Termination requested during Prepare(); skipping Spawn().",
        task->task_id);
    (void)task->Cleanup();
    (void)m_step_.RemoveTaskInstance(task->task_id);
    return CraneErrCode::ERR_GENERIC_FAILURE;
  }

  CRANE_INFO("[Task #{}] Spawning in task", task->task_id);
  {
    CRANE_TRACE_CHILD_NAMED(spawn_span, m_step_.ExecuteSpan(), "task/spawn");
    spawn_span.SetAttribute("job_id", m_step_.job_id);
    spawn_span.SetAttribute("step_id", m_step_.step_id);
    spawn_span.SetAttribute("task_id", static_cast<int64_t>(task->task_id));
    err = task->Spawn();
    if (err != CraneErrCode::SUCCESS) {
      spawn_span.SetStatus(crane::StatusCode::kError, "task_spawn_failed");
      FinalizeTaskAsync(
          task->task_id, TaskFinalizeCause::TASK_SPAWN_FAILED,
          std::format("Cannot spawn child process in task, code: {}",
                      static_cast<int>(err)));
      return err;
    }
  }

  return CraneErrCode::SUCCESS;
}

void TaskManager::EvExecuteDaemonPodCb_() {
  // This method is only for pod in daemon step.
  CRANE_ASSERT_MSG(m_step_.IsPod(), "PreparePodTask is called in other cases!");

  ExecuteStepElem ev;
  auto err = CraneErrCode::SUCCESS;

  while (m_execute_daemon_pod_queue_.try_dequeue(ev)) {
    if (m_allow_daemon_shutdown_.load()) {
      CRANE_INFO("Daemon step #{}.{} already shutting down; skip pod creation.",
                 g_config.JobId, g_config.StepId);
      ev.ok_prom.set_value(CraneErrCode::ERR_SHUTTING_DOWN);
      continue;
    }

    // This should never happen.
    if (m_daemon_pod_executed_) {
      CRANE_ERROR(
          "Pod step should only execute once, but got another execute "
          "request. Ignoring this request.");
      ev.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }
    m_daemon_pod_executed_ = true;

    // Daemon pod steps run one local task whose id is fixed to kCriStepTaskId.
    task_id_t task_id = kCriStepTaskId;
    m_step_.AddTaskInstance(task_id,
                            std::make_unique<PodInstance>(&m_step_, task_id));
    m_step_.task_ids.emplace_back(task_id);
    auto* instance = m_step_.GetTaskInstance(task_id);

    m_step_.pwd.Init(m_step_.uid);
    if (!m_step_.pwd.Valid()) {
      CRANE_ERROR("Failed to look up password entry for uid {}", m_step_.uid);
      SetAllowDaemonShutdown();
      FinalizeTaskAsync(
          task_id, TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED,
          std::format("Failed to look up password entry for uid {}",
                      m_step_.uid));
      ev.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }

    err = m_step_.Prepare();
    if (err != CraneErrCode::SUCCESS) {
      CRANE_ERROR("Failed to prepare pod: {}", static_cast<int>(err));
      SetAllowDaemonShutdown();
      FinalizeTaskAsync(task_id, TaskFinalizeCause::STEP_PREPARE_FAILED,
                        std::format("Failed to prepare pod step, code: {}",
                                    static_cast<int>(err)));
      ev.ok_prom.set_value(CraneErrCode::ERR_SYSTEM_ERR);
      continue;
    }

    // For pod step, we will use job's cgroup directly.
    // NOTE: This assumes the job's cgroup is created before the pod step
    // starts.
    m_step_.step_user_cg = nullptr;
    // m_step_.InitOomMonitor(); No need to init oom for pod step.

    // Launch execution for pod.
    err = LaunchExecution_(instance);
    if (err != CraneErrCode::SUCCESS) SetAllowDaemonShutdown();
    if (err == CraneErrCode::SUCCESS) {
      auto pod_id = instance->GetExecId().value();
      CRANE_INFO("Pod is running, pod id: {}.", std::get<std::string>(pod_id));
      m_exec_id_task_id_map_[pod_id] = task_id;
    }

    ev.ok_prom.set_value(err);
  }
}

std::future<CraneErrCode> TaskManager::ExecutePodInDaemonStepAsync() {
  std::promise<CraneErrCode> ok_promise;
  std::future ok_future = ok_promise.get_future();

  {
    std::lock_guard<std::mutex> lk(m_control_.mtx);
    if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load() ||
        m_allow_daemon_shutdown_.load()) {
      ok_promise.set_value(CraneErrCode::ERR_SHUTTING_DOWN);
      return ok_future;
    }
    auto elem = ExecuteStepElem{.ok_prom = std::move(ok_promise)};
    m_execute_daemon_pod_queue_.enqueue(std::move(elem));
    m_execute_daemon_pod_async_handle_->send();
  }
  return ok_future;
}

std::future<CraneExpected<EnvMap>> TaskManager::QueryStepEnvAsync() {
  std::promise<CraneExpected<EnvMap>> env_promise;
  auto env_future = env_promise.get_future();
  {
    std::lock_guard<std::mutex> lk(m_control_.mtx);
    if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) {
      env_promise.set_value(std::unexpected(CraneErrCode::ERR_SHUTTING_DOWN));
      return env_future;
    }
    m_grpc_query_step_env_queue_.enqueue(std::move(env_promise));
    m_grpc_query_step_env_async_handle_->send();
  }
  return env_future;
}

CraneErrCode TaskManager::StepControlShutdownErrCode_(
    StepControlQueueElem::Kind kind) {
  return kind == StepControlQueueElem::Kind::kSuspend
             ? CraneErrCode::ERR_NON_EXISTENT
             : CraneErrCode::SUCCESS;
}

std::future<CraneErrCode> TaskManager::EnqueueStepControlOp_(
    StepControlQueueElem elem, grpc::ServerContext* context) {
  auto ok_future = elem.ok_prom.get_future();
  std::lock_guard<std::mutex> lk(m_control_.mtx);
  if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) {
    elem.ok_prom.set_value(StepControlShutdownErrCode_(elem.kind));
    return ok_future;
  }
  if (context != nullptr && context->IsCancelled()) {
    elem.ok_prom.set_value(CraneErrCode::ERR_RPC_FAILURE);
    return ok_future;
  }
  if (context != nullptr) {
    elem.rpc_deadline = context->deadline();
  }
  m_control_.queue.push_back(std::move(elem));
  m_control_.async_handle->send();
  return ok_future;
}

std::future<CraneErrCode> TaskManager::ChangeStepTimeConstraintAsync(
    std::optional<int64_t> time_limit, std::optional<int64_t> deadline_time,
    grpc::ServerContext* context) {
  return EnqueueStepControlOp_(
      StepControlQueueElem{
          .kind = StepControlQueueElem::Kind::kChangeTimeConstraint,
          .time_limit = time_limit,
          .deadline_time = deadline_time},
      context);
}

std::future<CraneErrCode> TaskManager::SetStepSuspendedAsync(
    bool suspended, grpc::ServerContext* context) {
  return EnqueueStepControlOp_(
      StepControlQueueElem{.kind = suspended
                                       ? StepControlQueueElem::Kind::kSuspend
                                       : StepControlQueueElem::Kind::kResume},
      context);
}

void TaskManager::TerminateStepAsync(TaskFinalizeCause cause) {
  {
    std::lock_guard<std::mutex> lk(m_control_.mtx);
    if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) return;
    if (!m_step_.IsDaemon()) {
      m_control_.termination_requested.store(true, std::memory_order_release);
      if (!m_control_.first_terminate_cause.has_value()) {
        m_control_.first_terminate_cause = cause;
      }
      if (UsesKillWait_(cause) &&
          !m_control_.first_graceful_cause.has_value()) {
        m_control_.first_graceful_cause = cause;
      }
    }
    m_step_terminate_queue_.enqueue(StepTerminateQueueElem{
        .cause = cause,
    });
    m_terminate_step_async_handle_->send();
  }
  m_step_.BeginMpiTermination();
}

bool TaskManager::HasPendingStepTermination_() const {
  return (!m_step_.IsDaemon() &&
          m_control_.termination_requested.load(std::memory_order_acquire)) ||
         m_step_.HasTerminationIntent();
}

TaskFinalizeCause TaskManager::LatchGracefulTerminationCause_(
    TaskFinalizeCause candidate) {
  std::lock_guard<std::mutex> lk(m_control_.mtx);
  if (!m_control_.first_graceful_cause.has_value()) {
    m_control_.first_graceful_cause = candidate;
  }
  return *m_control_.first_graceful_cause;
}

TaskFinalizeCause TaskManager::FirstTerminateCauseOr_(
    TaskFinalizeCause fallback) {
  std::lock_guard<std::mutex> lk(m_control_.mtx);
  return m_control_.first_terminate_cause.value_or(fallback);
}

void TaskManager::ReportCompletingOnce_() {
  if (m_step_.IsDaemon() || m_completing_reported_) return;
  m_completing_reported_ = true;
  if (m_step_.GetStatus() != StepStatus::Completing &&
      !IsFinishedStepStatus(m_step_.GetStatus())) {
    m_step_.GotNewStatus(StepStatus::Completing);
  }
  g_craned_client->StepStatusChangeAsync(StepStatus::Completing, 0,
                                         std::nullopt);
}

void TaskManager::TerminatePodInDaemonStepAsync() {
  {
    std::lock_guard<std::mutex> lk(m_daemon_lifecycle_mtx_);
    m_allow_daemon_shutdown_.store(true);
    if (m_supervisor_exit_.load()) return;
    m_daemon_pod_terminate_requested_.store(true);
  }
  std::lock_guard<std::mutex> sync_lk(m_control_.mtx);
  if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) return;
  m_terminate_daemon_pod_async_handle_->send();
}

void TaskManager::FailDaemonInitAsync(uint32_t exit_code, std::string reason) {
  bool is_pod = false;
  {
    std::lock_guard<std::mutex> lk(m_daemon_lifecycle_mtx_);
    const auto status = m_step_.GetStatus();
    if (m_supervisor_exit_.load() || status == StepStatus::Completing ||
        IsFinishedStepStatus(status)) {
      return;
    }
    m_allow_daemon_shutdown_.store(true);
    if (!m_daemon_init_failure_.has_value()) {
      m_daemon_init_failure_ =
          DaemonInitFailure{.exit_code = exit_code, .reason = reason};
    }
    is_pod = m_step_.IsPod();
    if (is_pod) {
      m_daemon_pod_terminate_requested_.store(true);
    }
  }
  if (is_pod) {
    std::lock_guard<std::mutex> sync_lk(m_control_.mtx);
    if (!m_control_.closing_sync_rpcs && !m_supervisor_exit_.load()) {
      m_terminate_daemon_pod_async_handle_->send();
    }
    return;
  }
  ShutdownSupervisorAsync(StepStatus::Failed, exit_code, std::move(reason));
}

std::future<CraneErrCode> TaskManager::MigrateSshProcToCgroupAsync(pid_t pid) {
  CRANE_INFO("Migrating ssh process pid {} to cgroup.", pid);
  std::promise<CraneErrCode> ok_promise;
  auto ok_future = ok_promise.get_future();

  {
    std::lock_guard<std::mutex> lk(m_control_.mtx);
    if (m_control_.closing_sync_rpcs || m_supervisor_exit_.load()) {
      ok_promise.set_value(CraneErrCode::ERR_NON_EXISTENT);
      return ok_future;
    }
    std::pair elem{pid, std::move(ok_promise)};
    m_grpc_migrate_ssh_proc_to_cgroup_queue_.enqueue(std::move(elem));
    m_grpc_migrate_ssh_proc_to_cgroup_async_handle_->send();
  }
  return ok_future;
}

void TaskManager::EvShutdownSupervisorCb_() {
  if (m_supervisor_exit_.load()) return;

  std::tuple<crane::grpc::JobStatus, uint32_t, std::string> final_status;
  while (m_shutdown_status_queue_.try_dequeue(final_status)) {
    if (m_step_.IsDaemon() && !m_allow_daemon_shutdown_.load()) {
      CRANE_WARN("Daemon step not shutting down unless explicitly requested.");
      continue;
    }

    auto& [status, exit_code, reason] = final_status;
    // Capture mpi_failure BEFORE m_step_.CleanUp() calls ResetMpiRuntime().
    const bool mpi_failure =
        (m_step_.mpi_runtime && m_step_.mpi_runtime->Failed()) ||
        m_step_.mpi_init_failed;
    if (m_step_.IsDaemon()) {
      std::lock_guard<std::mutex> lk(m_daemon_lifecycle_mtx_);
      if (m_step_.GetStatus() != StepStatus::Completing) {
        if (status == StepStatus::Completed &&
            m_daemon_init_failure_.has_value()) {
          status = StepStatus::Failed;
          exit_code = m_daemon_init_failure_->exit_code;
          reason = m_daemon_init_failure_->reason;
        }
        m_step_.GotNewStatus(StepStatus::Completing);
        CRANE_DEBUG("Sending Completing as daemon step (final: {}).", status);
        g_craned_client->StepStatusChangeAsync(StepStatus::Completing,
                                               exit_code, reason, status);
      }
    }

    DrainSyncRpcQueuesOnShutdown_();
    m_step_.CleanUp();

    if (!m_step_.IsDaemon()) {
      // Slurm-style symmetric self-cleanup: migrate out to standing pure leaf
      // and synchronously delete step_<id> tree before reporting final terminal
      // status directly to craned.
      if (CgroupManager::MigrateCurrentProcessOutToSystemLeaf()) {
        CgroupManager::CleanupStepTree(g_config.JobCgStr, m_step_.step_id);
      } else {
        CRANE_WARN(
            "[Step #{}.{}] Failed to migrate out of step cgroup before exit; "
            "craned will clean up step cgroup.",
            m_step_.job_id, m_step_.step_id);
      }
      g_craned_client->StepStatusChangeAsync(status, exit_code, reason,
                                             std::nullopt, mpi_failure);
    }

    g_craned_client->Shutdown();
    // Server shutdown runs on main() after TaskManager::Wait() returns so
    // draining in-flight RPC threads can never block on the uvw loop thread.
    this->Shutdown();
    return;
  }
}

void TaskManager::EvSigchldCb_() {
  int status;
  pid_t pid;

  while (true) {
    pid = waitpid(-1, &status, WNOHANG
                  /* TODO(More status tracing): | WUNTRACED | WCONTINUED */);

    if (pid > 0) {
      CRANE_TRACE("Receiving SIGCHLD for pid {}", pid);
      m_sigchld_queue_.enqueue({pid, status});
      m_process_sigchld_async_handle_->send();
    } else if (pid == 0) {
      break;
    } else if (pid < 0) {
      if (errno != ECHILD)
        CRANE_DEBUG("waitpid() error: {}, {}", errno, strerror(errno));
      break;
    }
  }
}

void TaskManager::EvSigchldTimerCb_() {
  m_process_sigchld_async_handle_->send();
}

void TaskManager::EvCleanSigchldQueueCb_() {
  std::vector<std::pair<pid_t, int>> not_found_tasks;
  std::pair<pid_t, int> elem;

  while (m_sigchld_queue_.try_dequeue(elem)) {
    auto [pid, status] = elem;
    auto it = m_exec_id_task_id_map_.find(pid);
    if (it == m_exec_id_task_id_map_.end()) {
      not_found_tasks.emplace_back(elem);
      CRANE_TRACE("Cannot find task for pid {}, will check next time.", pid);
      continue;
    }

    auto task_id = it->second;
    CRANE_TRACE("[Task #{}] Receiving SIGCHLD for pid {}", task_id, pid);

    // Only ProcInstance could receive SIGCHLD.
    auto* task = dynamic_cast<ProcInstance*>(m_step_.GetTaskInstance(task_id));
    const auto exit_info = task->HandleSigchld(pid, status);
    if (!exit_info.has_value()) continue;

    CRANE_INFO("Receiving SIGCHLD for pid {}. Signaled: {}, Value: {}", pid,
               exit_info->is_terminated_by_signal, exit_info->value);

    if (m_step_.IsCrun()) {
      // TaskStatusChange of a crun task is triggered in
      // CforedManager.
      uint32_t exit_code = exit_info->value;
      if (exit_info->is_terminated_by_signal)
        exit_code += ExitCode::KCrunExitCodeStatusNum;
      m_step_.GetCforedClient()->TaskProcessStop(
          task_id, exit_code, exit_info->is_terminated_by_signal);
    } else /* Batch / Calloc */ {
      FinalizeTaskAsync(task_id);
    }
  }

  // Put not found tasks back to the queue
  for (auto task : not_found_tasks) {
    m_sigchld_queue_.enqueue(task);
  }

  m_step_.CleanResidualProcesses();
}

void TaskManager::EvCleanCriEventQueueCb_() {
  // TODO: Refactor this to Craned.
  CRANE_ASSERT_MSG(
      m_step_.IsPod() || m_step_.IsContainer(),
      "CRI event queue should only be used by pod/container steps");

  cri::api::ContainerStatus status;
  while (m_cri_event_queue_.try_dequeue(status)) {
    // NOTE: a CRI event comes at LEAST once.
    auto it = m_exec_id_task_id_map_.find(status.id());
    if (it == m_exec_id_task_id_map_.end())
      continue;  // Unknown or duplicated event

    const task_id_t task_id = it->second;
    auto* t = m_step_.GetTaskInstance(task_id);
    if (t == nullptr) continue;  // Duplicated event

    if (m_step_.IsPod()) {
      // TODO: This branch is unused as pod doesn't have exit event in
      // containerd currently.
      auto* task = dynamic_cast<PodInstance*>(t);
      const auto& exit_info = task->HandlePodExited();

      CRANE_INFO("Receiving pod exited event: {}. Signaled: {}, Value: {}",
                 status.id(), exit_info.is_terminated_by_signal,
                 exit_info.value);

    } else if (m_step_.IsContainer()) {
      auto* task = dynamic_cast<ContainerInstance*>(t);
      const auto& exit_info = task->HandleContainerExited(status);

      CRANE_INFO(
          "Receiving container exited event: {}. Signaled: {}, Value: {}",
          status.id(), exit_info.is_terminated_by_signal, exit_info.value);

    } else {
      std::unreachable();
    }

    FinalizeTaskAsync(task_id);
  }
}

void TaskManager::EnqueueTimerExpiryTermination_(bool is_deadline) {
  const auto cause = LatchGracefulTerminationCause_(
      is_deadline ? TaskFinalizeCause::DEADLINE : TaskFinalizeCause::TIMEOUT);
  m_control_.termination_requested.store(true, std::memory_order_release);
  m_step_.RequestTermination(cause);
  m_step_.MarkTerminationIntent();
  DelTerminationTimer_();
  DelSignalTimers_();
  m_step_terminate_queue_.enqueue(StepTerminateQueueElem{.cause = cause});
  m_terminate_step_async_handle_->send();
}

void TaskManager::EvStepTimerCb_(bool is_deadline, bool poll_wall_clock) {
  if (poll_wall_clock) {
    const absl::Time now = absl::Now();
    const auto deadline_time = CurrentDeadlineTime_();
    if (!m_freeze_.IsSuspended()) {
      const auto steady_now = std::chrono::steady_clock::now();
      const auto tl_remaining = TimeLimitRemainingAt_(steady_now);
      const absl::Time tl_end_wall = tl_remaining.has_value()
                                         ? (now + *tl_remaining)
                                         : absl::InfiniteFuture();
      if (!tl_remaining.has_value() && !deadline_time.has_value()) {
        DelTerminationTimer_();
        return;
      }
      const StepTerminationPlan plan =
          ComputeStepTerminationPlan(now, tl_end_wall, deadline_time);
      if (!plan.expired) {
        DelTerminationTimer_();
        AddTerminationTimer_(plan.remaining, plan.is_deadline,
                             deadline_time.has_value());
        return;
      }
      is_deadline = plan.is_deadline;
    } else {
      if (!deadline_time.has_value()) {
        DelTerminationTimer_();
        return;
      }
      if (now < *deadline_time) {
        RearmStepTimers_(std::chrono::steady_clock::now(), now);
        return;
      }
      is_deadline = true;
    }
  }

  std::string log_reason =
      is_deadline ? "reached its deadline" : "exceeded its time limit";
  CRANE_TRACE("Step #{}.{} {}. Terminating it...", g_config.JobId,
              g_config.StepId, log_reason);
  EnqueueTimerExpiryTermination_(is_deadline);
}

void TaskManager::EvCleanFinalizingTaskQueueCb_() {
  // Task epilogs run synchronously on this loop. While terminating, defer
  // them until all main processes exit so an epilog cannot delay SIGKILL
  // for a different task which ignored SIGTERM.
  if ((m_step_.IsTerminating() && !m_step_.HasStartedTermination()) ||
      m_step_.IsWaitingForTermination() ||
      (m_step_.IsTerminating() && !m_step_.AllTaskMainProcessesExited()))
    return;

  // Drain any queued CRI exit events before finalizing so real container exit
  // status and OOM reasons supersede the synthetic fallback set in Kill().
  if (m_step_.IsContainer()) {
    EvCleanCriEventQueueCb_();
  }

  if (!m_step_.IsDaemon() && m_step_.AllTaskMainProcessesExited()) {
    ReportCompletingOnce_();
  }

  task_id_t task_id;
  while (m_task_finalizing_queue_.try_dequeue(task_id)) {
    CRANE_INFO("[Task #{}] Stopped and is doing StepStatusChange...", task_id);

    auto* task = m_step_.GetTaskInstance(task_id);
    if (task == nullptr) {
      CRANE_DEBUG("[Task #{}] Task not found in finalizing. Duplicated event?",
                  task_id);
      continue;
    }

    if (task->GetExecId().has_value())
      m_exec_id_task_id_map_.erase(*task->GetExecId());

    if (!m_step_.GetStep().task_epilog().empty()) {
      CRANE_TRACE("[Task #{}] Running step task_epilog...", task_id);
      CRANE_TRACE_SCOPE_FROM_REMOTE(epilog_span, "step/task_epilog",
                                    g_config.Tracing.Traceparent);
      epilog_span.SetAttribute("job_id", m_step_.job_id);
      epilog_span.SetAttribute("task_id", task_id);

      RunPrologEpilogArgs run_epilog_args{
          .scripts = std::vector<std::string>{m_step_.GetStep().task_epilog()},
          .envs = m_step_.GetTaskEpilogEnv(task_id),
          .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
          .run_uid = task->GetParentStep().uid(),
          .run_gid = task->GetParentStep().gids()[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};

      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_epilog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;

      auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
      if (!result) {
        auto status = result.error();
        CRANE_DEBUG("[Task #{}]: step task_epilog failed status={}:{}", task_id,
                    status.exit_code, status.signal_num);
        epilog_span.SetStatus(crane::StatusCode::kError, "task_epilog_failed");
      } else {
        CRANE_DEBUG("[Task #{}]: task_epilog success", task_id);
      }
    }

    if (!g_config.JobLifecycleHook.TaskEpilogs.empty()) {
      CRANE_TRACE("[Task #{}] Running task_epilog...", task_id);
      CRANE_TRACE_SCOPE_FROM_REMOTE(epilog_span, "step/config_task_epilog",
                                    g_config.Tracing.Traceparent);
      epilog_span.SetAttribute("job_id", m_step_.job_id);
      epilog_span.SetAttribute("task_id", task_id);

      RunPrologEpilogArgs run_epilog_args{
          .scripts = g_config.JobLifecycleHook.TaskEpilogs,
          .envs = m_step_.GetTaskEpilogEnv(task_id),
          .timeout_sec = g_config.JobLifecycleHook.EpilogTimeout,
          .run_uid = task->GetParentStep().uid(),
          .run_gid = task->GetParentStep().gids()[0],
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};

      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_epilog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;

      auto result = util::os::RunPrologOrEpiLog(run_epilog_args);
      if (!result) {
        auto status = result.error();
        CRANE_DEBUG("[Task #{}]: task_epilog failed status={}:{}", task_id,
                    status.exit_code, status.signal_num);
        epilog_span.SetStatus(crane::StatusCode::kError,
                              "config_task_epilog_failed");
      } else {
        CRANE_DEBUG("[Task #{}]: task_epilog success", task_id);
      }
    }

    auto* fi = task->GetFinalInfo();
    auto raw_exit_code = [](const TaskExitInfo& raw_exit) -> uint32_t {
      if (raw_exit.is_terminated_by_signal)
        return raw_exit.value + ExitCode::kTerminationSignalBase;
      return raw_exit.value;
    };

    switch (fi->cause) {
    case TaskFinalizeCause::TASK_PREPARE_FAILED:
    case TaskFinalizeCause::STEP_PREPARE_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_FILE_NOT_FOUND, fi->reason);
      continue;
    case TaskFinalizeCause::TASK_SPAWN_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_SPAWN_FAILED, fi->reason);
      continue;
    case TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_PERMISSION_DENIED, fi->reason);
      continue;
    case TaskFinalizeCause::STEP_CGROUP_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_CGROUP_ERR, fi->reason);
      continue;
    case TaskFinalizeCause::TIMEOUT:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::ExceedTimeLimit,
                           ExitCode::EC_EXCEED_TIME_LIMIT, fi->reason);
      continue;
    case TaskFinalizeCause::MPI_FAILURE:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_MPI_ERR, "MPI runtime failure");
      continue;
    case TaskFinalizeCause::CANCELLED_BY_USER: {
      uint32_t exit_code = fi->raw_exit.has_value()
                               ? raw_exit_code(*fi->raw_exit)
                               : ExitCode::EC_TERMINATED;
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Cancelled,
                           exit_code, fi->reason);
      continue;
    }
    case TaskFinalizeCause::CFORED_DISCONNECTED: {
      uint32_t exit_code = fi->raw_exit.has_value()
                               ? raw_exit_code(*fi->raw_exit)
                               : ExitCode::EC_TERMINATED;
      auto reason = fi->reason;
      if (!reason.has_value()) reason = "Cfored connection failure";
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed, exit_code,
                           std::move(reason));
      continue;
    }
    case TaskFinalizeCause::DAEMON_POD_SHUTDOWN_REQUESTED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed, 0,
                           fi->reason);
      continue;
    case TaskFinalizeCause::DAEMON_POD_SHUTDOWN_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_RPC_ERR, fi->reason);
      continue;
    case TaskFinalizeCause::DAEMON_PROLOG_FAILED:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_PROLOG_ERR, fi->reason);
      continue;
    case TaskFinalizeCause::INTERACTIVE_NO_PROCESS:
      // Releasing an allocation without a local process is a normal completion.
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed, 0,
                           fi->reason);
      continue;
    case TaskFinalizeCause::DEADLINE:
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Deadline,
                           ExitCode::EC_REACHED_DEADLINE, fi->reason);
      continue;
    case TaskFinalizeCause::NORMAL:
      break;
    }

    if (!fi->raw_exit.has_value()) {
      ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                           ExitCode::EC_TERMINATED,
                           "Missing raw exit info for natural-exit finalizer");
      continue;
    }

    const auto& raw_exit = fi->raw_exit.value();

    if (!m_step_.IsCalloc()) {
      // Apply OOM evidence after all task results and cgroup cleanup. Preserve
      // the actual wait status here, including exit(0).
      auto status = !raw_exit.is_terminated_by_signal && raw_exit.value == 0
                        ? StepStatus::Completed
                        : StepStatus::Failed;
      ResolveFinishedTask_(task_id, status, raw_exit_code(raw_exit),
                           std::nullopt);
    } else /* Calloc */ {
      // For a COMPLETING Calloc task with a process running,
      // the end of this process means that this task is done.
      if (raw_exit.is_terminated_by_signal)
        ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed,
                             raw_exit_code(raw_exit), std::nullopt);
      else if (raw_exit.value == 0)
        ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Completed, 0,
                             std::nullopt);
      else
        ResolveFinishedTask_(task_id, crane::grpc::JobStatus::Failed,
                             raw_exit.value, std::nullopt);
    }
  }
}

void TaskManager::EvCleanTerminateDaemonPodQueueCb_() {
  if (!m_daemon_pod_terminate_requested_.exchange(false)) return;

  CRANE_TRACE("Receive shutdown request for daemon pod #{}.{}.", g_config.JobId,
              g_config.StepId);

  if (!m_step_.IsDaemon() || !m_step_.IsPod()) {
    CRANE_ERROR(
        "Daemon pod shutdown requested for a non-daemon-pod step #{}.{}.",
        g_config.JobId, g_config.StepId);
    return;
  }

  std::optional<DaemonInitFailure> init_failure;
  {
    std::lock_guard<std::mutex> lk(m_daemon_lifecycle_mtx_);
    init_failure = m_daemon_init_failure_;
  }

  const auto status = m_step_.GetStatus();
  if (status == StepStatus::Completing || IsFinishedStepStatus(status)) {
    if (init_failure.has_value()) return;
    CRANE_DEBUG(
        "Daemon pod step #{}.{} is already finishing (status: {}), "
        "shutting down supervisor directly.",
        g_config.JobId, g_config.StepId, status);
    if (IsFinishedStepStatus(status)) {
      ShutdownSupervisorAsync(status);
    } else {
      const auto& final_status = m_step_.final_termination_status;
      ShutdownSupervisorAsync(final_status.final_status_on_termination,
                              final_status.max_exit_code,
                              final_status.final_reason_on_termination);
    }
    return;
  }

  auto* task = m_step_.GetTaskInstance(kCriStepTaskId);
  if (task == nullptr) {
    if (init_failure.has_value()) {
      ShutdownSupervisorAsync(StepStatus::Failed, init_failure->exit_code,
                              init_failure->reason);
    } else if (status == StepStatus::Running) {
      const std::string desc = "Daemon pod task missing during shutdown";
      CRANE_ERROR("Failed to shutdown daemon pod #{}.{}: {}", g_config.JobId,
                  g_config.StepId, desc);
      ShutdownSupervisorAsync(StepStatus::Failed, ExitCode::EC_RPC_ERR, desc);
    } else {
      // Configuring before PodInstance creation (or Container disabled):
      // no Pod exists yet; exit cleanly.
      ShutdownSupervisorAsync();
    }
    return;
  }

  auto* final_info = task->GetFinalInfo();
  if (final_info->cause != TaskFinalizeCause::NORMAL) {
    // Finalization (e.g., pod launch failure, prolog failure, or an earlier
    // shutdown request) is already in flight; preserve the existing cause and
    // let EvCleanFinalizingTaskQueueCb_ finish.
    return;
  }

  if (init_failure.has_value()) {
    final_info->cause = TaskFinalizeCause::DAEMON_PROLOG_FAILED;
    final_info->reason = init_failure->reason;
  } else {
    final_info->cause = TaskFinalizeCause::DAEMON_POD_SHUTDOWN_REQUESTED;
    final_info->reason = "Daemon pod shutdown requested";
  }

  if (auto err = task->Kill(SIGTERM); err != CraneErrCode::SUCCESS) {
    if (!init_failure.has_value()) {
      final_info->cause = TaskFinalizeCause::DAEMON_POD_SHUTDOWN_FAILED;
      final_info->reason =
          std::format("Failed to stop/remove daemon pod: {} ({})",
                      CraneErrStr(err), static_cast<int>(err));
    }
    CRANE_ERROR("Failed to stop/remove daemon pod #{}.{}: {} ({})",
                g_config.JobId, g_config.StepId, CraneErrStr(err),
                static_cast<int>(err));
  }
  FinalizeTaskAsync(kCriStepTaskId);
}

void TaskManager::EvCleanTerminateStepQueueCb_() {
  StepTerminateQueueElem elem;
  std::vector<StepTerminateQueueElem> not_ready_elems;
  while (m_step_terminate_queue_.try_dequeue(elem)) {
    CRANE_TRACE("Receive TerminateRunningStep Request for #{}.{}.",
                g_config.JobId, g_config.StepId);

    if (m_step_.IsDaemon()) {
      CRANE_TRACE(
          "Terminate request for daemon step is ignored. Use "
          "ShutdownSupervisor to actively stop a daemon pod.");
      continue;
    }

    auto step_status = m_step_.GetStatus();

    if (IsFinishedStepStatus(step_status)) {
      CRANE_DEBUG("[Step #{}.{}] Terminating a finished step, ignored.",
                  g_config.JobId, g_config.StepId);
      continue;
    }

    if (step_status == StepStatus::Configuring && m_step_.AllTaskFinished()) {
      CRANE_DEBUG(
          "Terminating step at Configuring state before task creation, "
          "completing without launching tasks...");
      if (UsesKillWait_(elem.cause)) {
        elem.cause = LatchGracefulTerminationCause_(elem.cause);
      }
      m_step_.MarkTerminationIntent();
      m_freeze_.suspended = false;
      m_time_.Reset();

      auto& final_status = m_step_.final_termination_status;
      final_status = TerminationBeforeLaunch_(m_step_, elem.cause);

      ReportCompletingOnce_();
      ShutdownSupervisorAsync(final_status.final_status_on_termination,
                              final_status.max_exit_code,
                              final_status.final_reason_on_termination);
      continue;
    }

    if (m_step_.AllTaskFinished() || m_step_.HasStartedTermination()) continue;
    m_control_.termination_requested.store(true, std::memory_order_release);
    m_step_.MarkTerminationIntent();
    const bool has_live_crun_task =
        m_step_.IsCrun() &&
        std::ranges::any_of(m_step_.GetTaskIds(), [this](task_id_t tid) {
          auto* t = m_step_.GetTaskInstance(tid);
          return t != nullptr && t->HasLiveProcesses();
        });
    const bool normal_uses_kill_wait =
        elem.cause == TaskFinalizeCause::NORMAL && has_live_crun_task;
    const bool cause_uses_kill_wait = elem.cause == TaskFinalizeCause::NORMAL
                                          ? normal_uses_kill_wait
                                          : UsesKillWait_(elem.cause);
    const bool graceful = m_step_.IsTerminating() || cause_uses_kill_wait;
    if (graceful && cause_uses_kill_wait) {
      elem.cause = LatchGracefulTerminationCause_(elem.cause);
    }
    ThawUserWorkloadForStepTeardown_();
    ReportCompletingOnce_();
    const auto teardown_steady_now = std::chrono::steady_clock::now();
    if (graceful) {
      elem.cause = m_step_.RequestTermination(elem.cause);
      DelTerminationTimer_();
      DelSignalTimers_();
      m_step_.BeginTermination(elem.cause, g_config.KillWaitSec,
                               teardown_steady_now);
    }
    const int sig = graceful || !m_step_.IsInteractive() ? SIGTERM : SIGHUP;

    CRANE_TRACE("Terminating all running tasks (reason: {})...",
                static_cast<int>(elem.cause));

    for (task_id_t task_id : m_step_.GetTaskIds()) {
      auto* task = m_step_.GetTaskInstance(task_id);
      if (!task->GetExecId().has_value() &&
          IsPreSpawnFailureCause_(task->GetFinalInfo()->cause)) {
        continue;
      }
      // Closing channels while cancelling or timing out a task can report an
      // MPI failure. Preserve the cause that initiated that shutdown.
      if (elem.cause == TaskFinalizeCause::MPI_FAILURE &&
          task->GetFinalInfo()->cause != TaskFinalizeCause::NORMAL)
        continue;
      task->GetFinalInfo()->cause = elem.cause;

      if (auto exec_id = task->GetExecId(); exec_id.has_value()) {
        // BeginTermination owns graceful stop and retries for both task kinds.
        if (!graceful) {
          if (std::holds_alternative<pid_t>(*exec_id)) {
            (void)task->Kill(SIGCONT);
          }
          task->Kill(sig);
        }
      } else if (m_step_.IsInteractive()) {
        // Interactive steps such as calloc may have no local process to kill.
        // Preserve external termination causes (timeout/deadline/cancel) and
        // only collapse natural-exit requests into the synthetic completion
        // cause.
        if (elem.cause == TaskFinalizeCause::NORMAL) {
          FinalizeTaskAsync(task_id, TaskFinalizeCause::INTERACTIVE_NO_PROCESS);
        } else {
          FinalizeTaskAsync(task_id, elem.cause);
        }
      } else {
        CRANE_ASSERT_MSG(false, "Terminating a step without any task");
      }
    }
  }

  m_step_terminate_queue_.enqueue_bulk(
      std::make_move_iterator(not_ready_elems.begin()), not_ready_elems.size());

  // This callback is also driven by the existing periodic termination poll.
  if (m_freeze_.teardown_thaw_pending) {
    if (!m_step_.step_user_cg) {
      m_freeze_.teardown_thaw_pending = false;
    } else {
      const auto cg_path = m_step_.step_user_cg->CgroupPath().string();
      const bool root_ok = CgroupManager::ThawCgroupByPath(cg_path);
      const bool children_ok = CgroupManager::ThawChildCgroupsByPath(cg_path);
      std::error_code ec;
      const auto freezer_path = CgroupManager::FreezerCgroupPath(cg_path);
      const bool vanished = !std::filesystem::exists(freezer_path, ec) && !ec;
      if ((root_ok && children_ok) || vanished) {
        m_freeze_.teardown_thaw_pending = false;
        m_step_.RetrySignalsAfterDelayedThaw(std::chrono::steady_clock::now());
      }
    }
  }
  m_step_.CheckTermination(std::chrono::steady_clock::now());
  if (m_step_.HasTerminationIntent() && m_step_.AllTaskMainProcessesExited())
    m_task_finalizing_async_handle_->send();
}

StepTerminationPlan ComputeStepTerminationPlan(
    absl::Time now, absl::Time time_limit_end_time,
    std::optional<absl::Time> deadline_time) {
  StepTerminationPlan plan;
  if (deadline_time.has_value() && *deadline_time <= time_limit_end_time) {
    plan.is_deadline = true;
    plan.target_end_time = *deadline_time;
  } else {
    plan.is_deadline = false;
    plan.target_end_time = time_limit_end_time;
  }

  if (now >= plan.target_end_time) {
    plan.expired = true;
    plan.remaining = std::chrono::milliseconds(0);
    return plan;
  }

  const absl::Duration remaining = plan.target_end_time - now;
  // Round sub-millisecond remainders up so the timer never fires strictly
  // before target_end_time.
  int64_t remaining_ms = absl::ToInt64Milliseconds(remaining);
  if (remaining_ms < std::numeric_limits<int64_t>::max() &&
      absl::Milliseconds(remaining_ms) < remaining) {
    ++remaining_ms;
  }
  plan.remaining =
      std::chrono::milliseconds(std::max<int64_t>(1, remaining_ms));
  return plan;
}

void TaskManager::AddSignalTimersForRemaining_(
    const StepToSupv& step, std::chrono::milliseconds remaining) {
  for (const auto& signal : step.signals()) {
    if (signal.signal_flag() == crane::grpc::Signal_SignalFlag_BATCH_ONLY &&
        !m_step_.IsPrimary())
      continue;
    if (signal.signal_flag() != crane::grpc::Signal_SignalFlag_BATCH_ONLY &&
        m_step_.IsPrimary())
      continue;
    const int64_t lead_ms =
        absl::ToInt64Milliseconds(absl::Seconds(signal.signal_time()));
    if (lead_ms >= remaining.count()) {
      CRANE_TRACE(
          "signal {} time of {}s >= remaining {}ms, ignore this signal.",
          signal.signal_number(), signal.signal_time(), remaining.count());
      continue;
    }
    AddSignalTimer_(std::chrono::milliseconds(remaining.count() - lead_ms),
                    signal.signal_number());
    CRANE_INFO("Add a signal time of {}s for signal {}", signal.signal_time(),
               signal.signal_number());
  }
}

void TaskManager::HandleChangeStepTimeConstraint_(StepControlQueueElem& elem) {
  const absl::Time now = absl::Now();
  const auto steady_now = std::chrono::steady_clock::now();
  auto status = m_step_.GetStatus();
  if (HasPendingStepTermination_() || status == StepStatus::Completing ||
      IsFinishedStepStatus(status)) {
    CRANE_DEBUG(
        "Change time constraint for a finished or completing step, ignored.");
    elem.ok_prom.set_value(CraneErrCode::SUCCESS);
    return;
  }

  const bool is_prelaunch =
      !m_execution_started_ && status == StepStatus::Configuring;
  if (!is_prelaunch && status != StepStatus::Running) {
    elem.ok_prom.set_value(CraneErrCode::SUCCESS);
    return;
  }

  auto& step = m_step_.GetMutableStep();
  if (elem.time_limit) {
    step.mutable_time_limit()->set_seconds(elem.time_limit.value());
  }

  // Resolve omitted fields here, after earlier queued changes have been
  // applied. The RPC thread cannot safely observe the event-loop-owned step.
  std::optional<int64_t> effective_deadline_time = elem.deadline_time;
  if (!effective_deadline_time && step.has_deadline_time())
    effective_deadline_time = step.deadline_time().seconds();
  if (effective_deadline_time &&
      *effective_deadline_time == kJobMaxTimeStampSec) {
    step.clear_deadline_time();
  } else if (effective_deadline_time) {
    step.mutable_deadline_time()->set_seconds(*effective_deadline_time);
  }

  if (!is_prelaunch) {
    RearmStepTimers_(steady_now, now);
  }
  elem.ok_prom.set_value(CraneErrCode::SUCCESS);
}

std::optional<absl::Time> TaskManager::CurrentDeadlineTime_() const {
  const auto& step = m_step_.GetStep();
  if (step.has_deadline_time() &&
      step.deadline_time().seconds() != kJobMaxTimeStampSec) {
    return absl::FromUnixSeconds(step.deadline_time().seconds());
  }
  return std::nullopt;
}

std::optional<absl::Duration> TaskManager::TimeLimitRemainingAt_(
    std::chrono::steady_clock::time_point steady_now) const {
  const int64_t limit_sec = m_step_.GetStep().time_limit().seconds();
  if (limit_sec >= kJobMaxTimeLimitSec) return std::nullopt;
  return absl::Seconds(limit_sec) - m_time_.ActiveElapsedAt(steady_now);
}

void TaskManager::RearmStepTimers_(
    std::chrono::steady_clock::time_point steady_now, absl::Time wall_now) {
  DelTerminationTimer_();
  DelSignalTimers_();
  if (m_step_.IsDaemon() || m_step_.GetStatus() != StepStatus::Running ||
      HasPendingStepTermination_()) {
    return;
  }

  const auto deadline_time = CurrentDeadlineTime_();
  const auto tl_remaining = m_freeze_.IsSuspended()
                                ? std::nullopt
                                : TimeLimitRemainingAt_(steady_now);
  if (!tl_remaining.has_value() && !deadline_time.has_value()) {
    return;
  }

  const absl::Time tl_end_wall = tl_remaining.has_value()
                                     ? (wall_now + *tl_remaining)
                                     : absl::InfiniteFuture();
  const StepTerminationPlan plan =
      ComputeStepTerminationPlan(wall_now, tl_end_wall, deadline_time);
  if (plan.expired) {
    EnqueueTimerExpiryTermination_(plan.is_deadline);
    return;
  }

  AddTerminationTimer_(plan.remaining, plan.is_deadline,
                       deadline_time.has_value());
  if (!m_freeze_.IsSuspended()) {
    AddSignalTimersForRemaining_(m_step_.GetStep(), plan.remaining);
  }
}

void TaskManager::DrainSyncRpcQueuesOnShutdown_() {
  std::deque<StepControlQueueElem> pending_ctrl;
  {
    std::lock_guard<std::mutex> lk(m_control_.mtx);
    m_control_.closing_sync_rpcs = true;
    pending_ctrl.swap(m_control_.queue);
  }
  for (auto& elem : pending_ctrl) {
    elem.ok_prom.set_value(StepControlShutdownErrCode_(elem.kind));
  }

  std::promise<CraneExpected<EnvMap>> pending_env;
  while (m_grpc_query_step_env_queue_.try_dequeue(pending_env)) {
    pending_env.set_value(std::unexpected(CraneErrCode::ERR_SHUTTING_DOWN));
  }

  std::pair<pid_t, std::promise<CraneErrCode>> pending_ssh;
  while (m_grpc_migrate_ssh_proc_to_cgroup_queue_.try_dequeue(pending_ssh)) {
    pending_ssh.second.set_value(CraneErrCode::ERR_NON_EXISTENT);
  }

  ExecuteStepElem pending_pod;
  while (m_execute_daemon_pod_queue_.try_dequeue(pending_pod)) {
    pending_pod.ok_prom.set_value(CraneErrCode::ERR_SHUTTING_DOWN);
  }
}

void TaskManager::ThawUserWorkloadForStepTeardown_() {
  const bool had_freeze_activity =
      m_freeze_.IsSuspended() || m_freeze_.teardown_thaw_pending;
  m_freeze_.suspended = false;
  m_time_.Reset();
  if (m_step_.step_user_cg) {
    if (!had_freeze_activity && !CgroupManager::IsCgV2() &&
        !CgroupManager::IsMounted(
            Common::CgConstant::Controller::FREEZE_CONTROLLER)) {
      m_freeze_.teardown_thaw_pending = false;
      return;
    }
    const auto cg_path = m_step_.step_user_cg->CgroupPath().string();
    const bool root_ok = CgroupManager::ThawCgroupByPath(cg_path);
    const bool children_ok = CgroupManager::ThawChildCgroupsByPath(cg_path);
    m_freeze_.teardown_thaw_pending = !(root_ok && children_ok);
  } else {
    m_freeze_.teardown_thaw_pending = false;
  }
}

void TaskManager::EvCleanStepControlQueueCb_() {
  std::deque<StepControlQueueElem> elems;
  {
    std::lock_guard<std::mutex> lk(m_control_.mtx);
    elems.swap(m_control_.queue);
  }
  for (auto& elem : elems) {
    if (elem.rpc_deadline.has_value() &&
        std::chrono::system_clock::now() >= *elem.rpc_deadline) {
      CRANE_WARN(
          "[Step #{}.{}] Dropping timed-out step control operation (kind={}) "
          "to preserve ordering with newer control updates.",
          m_step_.job_id, m_step_.step_id, static_cast<int>(elem.kind));
      elem.ok_prom.set_value(CraneErrCode::ERR_RPC_FAILURE);
      continue;
    }
    switch (elem.kind) {
    case StepControlQueueElem::Kind::kSuspend:
      HandleSuspendStep_(elem.ok_prom);
      break;
    case StepControlQueueElem::Kind::kResume:
      HandleResumeStep_(elem.ok_prom);
      break;
    case StepControlQueueElem::Kind::kChangeTimeConstraint:
      HandleChangeStepTimeConstraint_(elem);
      break;
    }
  }
}

void TaskManager::HandleSuspendStep_(std::promise<CraneErrCode>& prom) {
  const auto status = m_step_.GetStatus();
  if (HasPendingStepTermination_() || status == StepStatus::Completing ||
      IsFinishedStepStatus(status) ||
      (!m_step_.IsDaemon() && m_execution_started_ &&
       m_step_.AllTaskFinished())) {
    CRANE_DEBUG(
        "[Step #{}.{}] Rejecting SuspendStep in status {} (terminating={}).",
        m_step_.job_id, m_step_.step_id, status, HasPendingStepTermination_());
    prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
    return;
  }

  if (m_step_.step_user_cg) {
    const auto cg_path = m_step_.step_user_cg->CgroupPath().string();
    if (!CgroupManager::FreezeCgroupByPath(cg_path)) {
      CRANE_ERROR("[Step #{}.{}] Failed to freeze step user cgroup '{}'.",
                  m_step_.job_id, m_step_.step_id, cg_path);
      prom.set_value(CraneErrCode::ERR_CGROUP);
      return;
    }
  }

  if (!m_freeze_.IsSuspended()) {
    // Re-sample clocks after FreezeCgroupByPath succeeds so freeze polling time
    // is accounted accurately against pre-freeze execution.
    const auto steady_now = std::chrono::steady_clock::now();
    const absl::Time wall_now = absl::Now();
    m_time_.PauseAt(steady_now);
    m_freeze_.suspended = true;

    if (!m_step_.IsDaemon() && status == StepStatus::Running &&
        !HasPendingStepTermination_()) {
      const auto tl_remaining = TimeLimitRemainingAt_(steady_now);
      const absl::Time tl_end_wall = tl_remaining.has_value()
                                         ? (wall_now + *tl_remaining)
                                         : absl::InfiniteFuture();
      const auto deadline_time = CurrentDeadlineTime_();
      if (tl_end_wall != absl::InfiniteFuture() || deadline_time.has_value()) {
        const StepTerminationPlan plan =
            ComputeStepTerminationPlan(wall_now, tl_end_wall, deadline_time);
        if (plan.expired) {
          EnqueueTimerExpiryTermination_(plan.is_deadline);
          CRANE_INFO(
              "[Step #{}.{}] Time constraint expired before freeze completed; "
              "initiating termination (is_deadline={}).",
              m_step_.job_id, m_step_.step_id, plan.is_deadline);
          prom.set_value(CraneErrCode::SUCCESS);
          return;
        }
      }
    }

    RearmStepTimers_(steady_now, wall_now);
    CRANE_INFO("[Step #{}.{}] Suspended step workload and paused time limit.",
               m_step_.job_id, m_step_.step_id);
  }
  prom.set_value(CraneErrCode::SUCCESS);
}

void TaskManager::HandleResumeStep_(std::promise<CraneErrCode>& prom) {
  const auto status = m_step_.GetStatus();
  if (status == StepStatus::Completing || IsFinishedStepStatus(status) ||
      HasPendingStepTermination_()) {
    prom.set_value(CraneErrCode::SUCCESS);
    return;
  }

  const bool was_suspended = m_freeze_.IsSuspended();
  const auto deadline_time = CurrentDeadlineTime_();
  auto check_expiry = [&](std::chrono::steady_clock::time_point s_now,
                          absl::Time w_now) -> std::optional<bool> {
    if (m_step_.IsDaemon() || status != StepStatus::Running ||
        HasPendingStepTermination_()) {
      return std::nullopt;
    }
    const auto tl_rem = TimeLimitRemainingAt_(s_now);
    const absl::Time tl_end_wall =
        tl_rem.has_value() ? (w_now + *tl_rem) : absl::InfiniteFuture();
    if (tl_end_wall == absl::InfiniteFuture() && !deadline_time.has_value()) {
      return std::nullopt;
    }
    const StepTerminationPlan plan =
        ComputeStepTerminationPlan(w_now, tl_end_wall, deadline_time);
    return plan.expired ? std::optional<bool>(plan.is_deadline) : std::nullopt;
  };

  // Evaluate expiration BEFORE thawing so an already-expired deadline or time
  // limit transitions straight into termination without running thawed tasks.
  if (const auto expired_is_deadline =
          check_expiry(std::chrono::steady_clock::now(), absl::Now());
      expired_is_deadline.has_value()) {
    m_freeze_.suspended = false;
    m_time_.Reset();
    EnqueueTimerExpiryTermination_(*expired_is_deadline);
    prom.set_value(CraneErrCode::SUCCESS);
    return;
  }

  bool thaw_ok = true;
  if (m_step_.step_user_cg) {
    const auto cg_path = m_step_.step_user_cg->CgroupPath().string();
    // Clear descendant freeze state while the parent remains frozen so a
    // partial descendant failure never wakes running tasks with paused timers.
    const bool children_ok = CgroupManager::ThawChildCgroupsByPath(cg_path);
    const bool root_ok =
        children_ok && CgroupManager::ThawCgroupByPath(cg_path);
    thaw_ok = root_ok;
  }
  const auto thaw_steady = std::chrono::steady_clock::now();
  const absl::Time thaw_wall = absl::Now();
  if (!thaw_ok && was_suspended) {
    CRANE_ERROR("[Step #{}.{}] Failed to thaw step user cgroup '{}'.",
                m_step_.job_id, m_step_.step_id,
                m_step_.step_user_cg->CgroupPath().string());
    prom.set_value(CraneErrCode::ERR_CGROUP);
    return;
  }

  if (HasPendingStepTermination_()) {
    prom.set_value(CraneErrCode::SUCCESS);
    return;
  }

  if (const auto post_expired = check_expiry(thaw_steady, thaw_wall);
      post_expired.has_value()) {
    m_freeze_.suspended = false;
    m_time_.Reset();
    EnqueueTimerExpiryTermination_(*post_expired);
    prom.set_value(CraneErrCode::SUCCESS);
    return;
  }

  if (was_suspended) {
    m_freeze_.suspended = false;
    if (!m_step_.IsDaemon() && status == StepStatus::Running &&
        m_execution_started_) {
      m_time_.StartAt(thaw_steady);
    }
    CRANE_INFO("[Step #{}.{}] Resumed step workload.", m_step_.job_id,
               m_step_.step_id);
    RearmStepTimers_(thaw_steady, thaw_wall);
  }
  prom.set_value(thaw_ok ? CraneErrCode::SUCCESS : CraneErrCode::ERR_CGROUP);
}

bool TaskManager::ApplySuspendToRunningStep_() {
  if (!m_freeze_.IsSuspended()) return true;

  if (m_step_.step_user_cg) {
    const auto cg_path = m_step_.step_user_cg->CgroupPath().string();
    if (!CgroupManager::FreezeCgroupByPath(cg_path)) {
      CRANE_ERROR(
          "[Step #{}.{}] Failed to freeze step user cgroup '{}' during "
          "suspended launch.",
          m_step_.job_id, m_step_.step_id, cg_path);
      return false;
    }
  }

  RearmStepTimers_(std::chrono::steady_clock::now(), absl::Now());
  CRANE_INFO("[Step #{}.{}] Launched step into frozen user cgroup.",
             m_step_.job_id, m_step_.step_id);
  return true;
}

void TaskManager::EvStartStepExecutionCb_() {
  CRANE_ASSERT_MSG(!m_step_.IsDaemon(),
                   "Daemon step should never call EvStartStepExecutionCb_");

  auto step_status = m_step_.GetStatus();
  if (m_execution_started_ || step_status != StepStatus::Configuring) {
    CRANE_DEBUG(
        "[Step #{}.{}] StartStepExecution ignored because step status is {} "
        "(started={}).",
        m_step_.job_id, m_step_.step_id, step_status, m_execution_started_);
    return;
  }
  m_execution_started_ = true;

  auto finish_before_launch = [&](TaskFinalizeCause cause) {
    if (UsesKillWait_(cause)) {
      cause = LatchGracefulTerminationCause_(cause);
    }
    m_step_.MarkTerminationIntent();
    m_freeze_.suspended = false;
    m_time_.Reset();
    for (auto task_id : m_step_.task_ids) {
      if (auto removed = m_step_.RemoveTaskInstance(task_id)) {
        (void)removed->Cleanup();
      }
    }
    auto& final_status = m_step_.final_termination_status;
    final_status = TerminationBeforeLaunch_(m_step_, cause);
    ReportCompletingOnce_();
    ShutdownSupervisorAsync(final_status.final_status_on_termination,
                            final_status.max_exit_code,
                            final_status.final_reason_on_termination);
  };

  if (HasPendingStepTermination_()) {
    finish_before_launch(
        FirstTerminateCauseOr_(TaskFinalizeCause::CANCELLED_BY_USER));
    return;
  }

  if (m_step_.task_ids.empty()) {
    std::string reason =
        fmt::format("No task ids assigned for executable step #{}.{}",
                    m_step_.job_id, m_step_.step_id);
    CRANE_ERROR("{}", reason);
    CompleteStepBeforeTaskStart_(ExitCode::EC_EXEC_ERR, std::move(reason));
    return;
  }

  if (m_step_.IsContainer() && m_step_.task_ids.size() > 1) {
    std::string reason = fmt::format(
        "Container step #{}.{} has {} tasks, but container steps only "
        "support exactly one task",
        m_step_.job_id, m_step_.step_id, m_step_.task_ids.size());
    CRANE_ERROR("{}", reason);
    CompleteStepBeforeTaskStart_(ExitCode::EC_FILE_NOT_FOUND,
                                 std::move(reason));
    return;
  }

  CRANE_TRACE_MANUAL_FROM_REMOTE(exec_span, "step/execute",
                                 g_config.Tracing.Traceparent);
  exec_span.SetAttribute("job_id", m_step_.job_id);
  exec_span.SetAttribute("step_id", m_step_.step_id);
  exec_span.SetAttribute("task_count",
                         static_cast<int64_t>(m_step_.task_ids.size()));
  exec_span.SetAttribute("step_type", static_cast<int64_t>(m_step_.step_type));
  m_step_.ExecuteSpan() = std::move(exec_span);

  for (auto task_id : m_step_.task_ids) {
    std::unique_ptr<ITaskInstance> instance;
    if (m_step_.IsPod()) {
      CRANE_ASSERT_MSG(
          false,
          "PodInstance should have been created in EvExecutePodCb_, "
          "unexpected to create it here.");
    } else if (m_step_.IsContainer()) {
      instance = std::make_unique<ContainerInstance>(&m_step_, task_id);
    } else {
      instance = std::make_unique<ProcInstance>(&m_step_, task_id);
    }
    m_step_.AddTaskInstance(task_id, std::move(instance));
  }

  m_step_.pwd.Init(m_step_.uid);
  if (!m_step_.pwd.Valid()) {
    CRANE_ERROR("Failed to look up password entry for uid {}", m_step_.uid);
    m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                    "uid_lookup_failed");
    m_step_.MarkTerminationIntent();
    for (auto task_id : m_step_.task_ids)
      FinalizeTaskAsync(
          task_id, TaskFinalizeCause::STEP_PWD_LOOKUP_FAILED,
          fmt::format("Failed to look up password entry for uid {}",
                      m_step_.uid));
    return;
  }

  {
    CRANE_TRACE_CHILD_NAMED(prep_span, m_step_.ExecuteSpan(), "step/prepare");
    prep_span.SetAttribute("job_id", m_step_.job_id);
    prep_span.SetAttribute("step_id", m_step_.step_id);
    auto err = m_step_.Prepare();
    if (err != CraneErrCode::SUCCESS) {
      CRANE_ERROR("[Step #{}.{}] Failed to prepare step: {}", m_step_.job_id,
                  m_step_.step_id, static_cast<int>(err));
      prep_span.SetStatus(crane::StatusCode::kError, "prepare_failed");
      m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                      "prepare_failed");
      const bool has_pending_term = HasPendingStepTermination_();
      const auto cause =
          has_pending_term
              ? FirstTerminateCauseOr_(TaskFinalizeCause::CANCELLED_BY_USER)
              : (m_step_.mpi_init_failed
                     ? TaskFinalizeCause::MPI_FAILURE
                     : TaskFinalizeCause::STEP_PREPARE_FAILED);
      if (has_pending_term) {
        finish_before_launch(cause);
        return;
      }
      m_step_.MarkTerminationIntent();
      for (auto task_id : m_step_.task_ids) {
        FinalizeTaskAsync(task_id, cause,
                          std::format("Failed to prepare step, code: {}",
                                      static_cast<int>(err)));
      }
      return;
    }
  }

  if (HasPendingStepTermination_()) {
    finish_before_launch(
        FirstTerminateCauseOr_(TaskFinalizeCause::CANCELLED_BY_USER));
    return;
  }

  // Pre-expiry check before launching tasks (zero time limit or already-expired
  // absolute deadline).
  const absl::Time now = absl::Now();
  const auto steady_now = std::chrono::steady_clock::now();
  const std::optional<absl::Time> deadline_time = CurrentDeadlineTime_();
  m_time_.Reset();
  const auto tl_remaining = m_freeze_.IsSuspended()
                                ? std::nullopt
                                : TimeLimitRemainingAt_(steady_now);
  if (tl_remaining.has_value() || deadline_time.has_value()) {
    const absl::Time tl_end_wall = tl_remaining.has_value()
                                       ? (now + *tl_remaining)
                                       : absl::InfiniteFuture();
    const StepTerminationPlan plan =
        ComputeStepTerminationPlan(now, tl_end_wall, deadline_time);
    if (plan.expired) {
      const auto cause = LatchGracefulTerminationCause_(
          plan.is_deadline ? TaskFinalizeCause::DEADLINE
                           : TaskFinalizeCause::TIMEOUT);
      m_control_.termination_requested.store(true, std::memory_order_release);
      m_step_.RequestTermination(cause);
      m_step_.MarkTerminationIntent();
      m_freeze_.suspended = false;
      m_time_.Reset();
      for (auto task_id : m_step_.task_ids) {
        if (auto removed = m_step_.RemoveTaskInstance(task_id)) {
          (void)removed->Cleanup();
        }
      }

      StepStatus final_status_val = StepStatus::ExceedTimeLimit;
      uint32_t exit_code = ExitCode::EC_EXCEED_TIME_LIMIT;
      std::string reason = "Step time limit expired before launch";
      if (cause == TaskFinalizeCause::DEADLINE) {
        final_status_val = StepStatus::Deadline;
        exit_code = ExitCode::EC_REACHED_DEADLINE;
        reason = "Step deadline expired before launch";
      } else if (cause == TaskFinalizeCause::CANCELLED_BY_USER) {
        final_status_val = StepStatus::Cancelled;
        exit_code = ExitCode::EC_TERMINATED;
        reason = "Step cancelled before launch";
      } else if (cause == TaskFinalizeCause::MPI_FAILURE) {
        final_status_val = StepStatus::Failed;
        exit_code = ExitCode::EC_MPI_ERR;
        reason = "MPI runtime failure";
      } else if (cause == TaskFinalizeCause::CFORED_DISCONNECTED) {
        final_status_val = StepStatus::Failed;
        exit_code = ExitCode::EC_TERMINATED;
        reason = "Cfored connection failure";
      }
      CRANE_INFO("[Step #{}.{}] {} before task launch; skipping execution.",
                 m_step_.job_id, m_step_.step_id, reason);
      CompleteStepBeforeTaskStart_(exit_code, std::move(reason),
                                   final_status_val);
      return;
    }
  }

  // Calloc tasks have no scripts to run.
  if (m_step_.IsCalloc()) {
    CRANE_DEBUG("Calloc step, no script to run.");
    m_exec_id_task_id_map_[0] = 0;
    m_step_.GotNewStatus(StepStatus::Running);
    const auto launch_steady = std::chrono::steady_clock::now();
    const auto launch_wall = absl::Now();
    if (!m_freeze_.IsSuspended()) {
      m_time_.StartAt(launch_steady);
      RearmStepTimers_(launch_steady, launch_wall);
    } else if (!ApplySuspendToRunningStep_()) {
      m_freeze_.suspended = false;
      m_time_.Reset();
      m_step_.MarkTerminationIntent();
      ReportCompletingOnce_();
      FinalizeTaskAsync(0, TaskFinalizeCause::STEP_CGROUP_FAILED,
                        "Failed to apply suspend to calloc step");
      return;
    }
    if (!HasPendingStepTermination_()) {
      g_craned_client->StepStatusChangeAsync(StepStatus::Running, 0,
                                             std::nullopt);
    }
    return;
  }

  {
    CRANE_TRACE_CHILD_NAMED(cg_span, m_step_.ExecuteSpan(),
                            "step/cgroup_alloc");
    cg_span.SetAttribute("job_id", m_step_.job_id);
    cg_span.SetAttribute("step_id", m_step_.step_id);
    auto cg_expt = CgroupManager::AllocateAndGetCgroup(
        CgroupManager::CgroupStrByStepId(g_config.JobCgStr, m_step_.step_id,
                                         Common::StepSubgroup::User),
        m_step_.GetStep().res(), false, Common::CgConstant::kCgMinMem);
    if (!cg_expt.has_value()) {
      CRANE_ERROR("[Step #{}.{}] Failed to allocate cgroup", m_step_.job_id,
                  m_step_.step_id);
      cg_span.SetStatus(crane::StatusCode::kError, "cgroup_alloc_failed");
      m_step_.ExecuteSpan().SetStatus(crane::StatusCode::kError,
                                      "cgroup_failed");
      m_step_.MarkTerminationIntent();
      for (auto task_id : m_step_.task_ids) {
        FinalizeTaskAsync(task_id, TaskFinalizeCause::STEP_CGROUP_FAILED,
                          "Failed to allocate cgroup");
      }
      return;
    }
    m_step_.step_user_cg = std::move(cg_expt.value());
    cg_span.SetAttribute("cgroup_path",
                         m_step_.step_user_cg->CgroupPath().string());
  }

  m_step_.InitOomMonitor();
  CRANE_TRACE_CHILD_NAMED(launch_span, m_step_.ExecuteSpan(),
                          "step/task_launch");
  launch_span.SetAttribute("job_id", m_step_.job_id);
  launch_span.SetAttribute("step_id", m_step_.step_id);
  launch_span.SetAttribute("task_count",
                           static_cast<int64_t>(m_step_.task_ids.size()));

  if (!m_freeze_.IsSuspended()) {
    m_time_.StartAt(std::chrono::steady_clock::now());
  }

  auto launch_window_expired = [&]() -> bool {
    const auto check_steady = std::chrono::steady_clock::now();
    const auto check_wall = absl::Now();
    const auto check_deadline = CurrentDeadlineTime_();
    const auto check_tl = m_freeze_.IsSuspended()
                              ? std::nullopt
                              : TimeLimitRemainingAt_(check_steady);
    if (!check_tl.has_value() && !check_deadline.has_value()) return false;
    const absl::Time check_tl_end = check_tl.has_value()
                                        ? (check_wall + *check_tl)
                                        : absl::InfiniteFuture();
    const StepTerminationPlan check_plan =
        ComputeStepTerminationPlan(check_wall, check_tl_end, check_deadline);
    if (!check_plan.expired) return false;
    EnqueueTimerExpiryTermination_(check_plan.is_deadline);
    return true;
  };

  bool launch_aborted = false;
  std::vector<task_id_t> spawned_tasks;
  size_t next_unreached_idx = 0;
  for (size_t idx = 0; idx < m_step_.task_ids.size(); ++idx) {
    if (HasPendingStepTermination_() || launch_window_expired()) {
      launch_aborted = true;
      next_unreached_idx = idx;
      break;
    }
    const task_id_t task_id = m_step_.task_ids[idx];
    auto* task = m_step_.GetTaskInstance(task_id);
    next_unreached_idx = idx + 1;
    auto task_err = LaunchExecution_(task);
    if (task_err != CraneErrCode::SUCCESS) {
      CRANE_WARN("[task #{}] Failed to launch process.", task_id);
      launch_aborted = true;
      break;
    }
    auto exec_id = task->GetExecId().value();
    CRANE_INFO(
        "[task #{}] Launched execution, id: {}.", task_id,
        std::visit([](auto&& arg) { return std::format("{}", arg); }, exec_id));
    m_exec_id_task_id_map_[exec_id] = task_id;
    if (task->GetFinalInfo()->cause != TaskFinalizeCause::NORMAL) {
      launch_aborted = true;
      break;
    }
    spawned_tasks.push_back(task_id);
  }
  launch_span.End();

  if (launch_aborted) {
    for (size_t j = next_unreached_idx; j < m_step_.task_ids.size(); ++j) {
      if (auto removed = m_step_.RemoveTaskInstance(m_step_.task_ids[j])) {
        (void)removed->Cleanup();
      }
    }
    if (HasPendingStepTermination_()) {
      if (spawned_tasks.empty()) {
        finish_before_launch(
            FirstTerminateCauseOr_(TaskFinalizeCause::CANCELLED_BY_USER));
        return;
      }
      // Fall through to Running so EvCleanTerminateStepQueueCb_ routes already
      // spawned tasks through BeginTermination + KillWait.
    } else {
      m_time_.Reset();
      m_step_.MarkTerminationIntent();
      ReportCompletingOnce_();
      for (task_id_t sid : spawned_tasks) {
        auto* task = m_step_.GetTaskInstance(sid);
        if (task == nullptr) continue;
        if (task->GetFinalInfo()->cause == TaskFinalizeCause::NORMAL) {
          task->GetFinalInfo()->cause = TaskFinalizeCause::TASK_SPAWN_FAILED;
        }
        (void)task->Kill(SIGKILL);
      }
      if (m_step_.AllTaskFinished()) {
        finish_before_launch(TaskFinalizeCause::TASK_SPAWN_FAILED);
      }
      return;
    }
  }

  if (m_step_.IsCrun()) m_step_.StartCforedClient();

  m_step_.GotNewStatus(StepStatus::Running);
  const auto launch_steady = std::chrono::steady_clock::now();
  const auto launch_wall = absl::Now();
  if (!m_freeze_.IsSuspended()) {
    RearmStepTimers_(launch_steady, launch_wall);
  } else if (!HasPendingStepTermination_() && !ApplySuspendToRunningStep_()) {
    m_freeze_.suspended = false;
    m_time_.Reset();
    m_step_.MarkTerminationIntent();
    ReportCompletingOnce_();
    for (auto task_id : m_step_.task_ids) {
      auto* task = m_step_.GetTaskInstance(task_id);
      if (task == nullptr) continue;
      if (task->GetFinalInfo()->cause == TaskFinalizeCause::NORMAL) {
        task->GetFinalInfo()->cause = TaskFinalizeCause::STEP_CGROUP_FAILED;
        task->GetFinalInfo()->reason =
            "Failed to freeze step user cgroup during suspended launch";
      }
      if (task->GetExecId().has_value()) {
        (void)task->Kill(SIGKILL);
      }
    }
    if (m_step_.step_user_cg) {
      m_step_.step_user_cg->KillAllProcesses(SIGKILL);
      CgroupManager::ThawCgroupTreeBestEffort(
          m_step_.step_user_cg->CgroupPath());
    }
    return;
  }

  if (!HasPendingStepTermination_()) {
    g_craned_client->StepStatusChangeAsync(StepStatus::Running, 0,
                                           std::nullopt);
  }
}

void TaskManager::EvGrpcQueryStepEnvCb_() {
  std::promise<CraneExpected<EnvMap>> elem;
  while (m_grpc_query_step_env_queue_.try_dequeue(elem)) {
    elem.set_value(m_step_.GetStepProcessEnv());
  }
}

void TaskManager::EvGrpcMigrateSshProcToCgroupCb_() {
  std::pair<pid_t, std::promise<CraneErrCode>> elem;
  while (m_grpc_migrate_ssh_proc_to_cgroup_queue_.try_dequeue(elem)) {
    auto& pid = elem.first;
    auto& prom = elem.second;
    if (!m_step_.IsDaemon()) {
      CRANE_ERROR("Trying to move pid {} to no daemon step", pid);
      prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
      continue;
    }
    if (pid <= 0 || pid == ::getpid()) {
      CRANE_WARN("Rejecting invalid SSH pid {} migration into daemon step.",
                 pid);
      prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
      continue;
    }
    if (m_freeze_.IsSuspended()) {
      CRANE_INFO(
          "[Step #{}.{}] Rejecting SSH pid {} migration while job is "
          "suspended.",
          m_step_.job_id, m_step_.step_id, pid);
      prom.set_value(CraneErrCode::ERR_INVALID_PARAM);
      continue;
    }
    if (!m_step_.step_user_cg) {
      auto cg_expt = CgroupManager::AllocateAndGetCgroup(
          CgroupManager::CgroupStrByStepId(g_config.JobCgStr, m_step_.step_id,
                                           Common::StepSubgroup::User),
          m_step_.GetStep().res(), false, Common::CgConstant::kCgMinMem);
      if (!cg_expt.has_value()) {
        CRANE_ERROR("[Step #{}.{}] Failed to allocate cgroup", m_step_.job_id,
                    m_step_.step_id);
        prom.set_value(CraneErrCode::ERR_CGROUP);
        continue;
      }
      m_step_.step_user_cg = std::move(cg_expt.value());
    }
    if (m_step_.step_user_cg->MigrateProcIn(pid)) {
      prom.set_value(CraneErrCode::SUCCESS);
    } else {
      prom.set_value(CraneErrCode::ERR_CGROUP);
    }
  }
}

}  // namespace Craned::Supervisor
