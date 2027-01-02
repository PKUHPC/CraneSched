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

#include "CranedPublicDefs.h"
// Precompiled header comes first.

#include <sched.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <yaml-cpp/yaml.h>

#include <array>
#include <charconv>
#include <cmath>
#include <cxxopts.hpp>
#include <limits>

#include "CgroupManager.h"
#include "CgroupV2Fs.h"
#include "CranedForPamServer.h"
#include "CranedServer.h"
#include "CtldClient.h"
#include "DeviceManager.h"
#include "JobManager.h"
#include "SupervisorStub.h"
#include "crane/CriClient.h"
#include "crane/PluginClient.h"
#include "crane/String.h"
#include "crane/TraceConfigProto.h"
#include "crane/Tracing.h"
#ifdef CRANE_ENABLE_TRACING
#  include "crane/CraneSpanExporter.h"
#endif

using namespace Craned::Common;
using Craned::g_config;
using Craned::JobInD;
using Craned::StepInstance;

namespace {

uint32_t ProbeCpuAffinityMaskBytes_() {
  for (int cpu_count = CPU_SETSIZE;; cpu_count *= 2) {
    const size_t bytes = CPU_ALLOC_SIZE(cpu_count);
    cpu_set_t* mask = CPU_ALLOC(cpu_count);
    if (!mask) {
      CRANE_ERROR("Cannot allocate {} bytes for CPU affinity mask: {}", bytes,
                  strerror(errno));
      return 0;
    }
    const int rc = sched_getaffinity(0, bytes, mask);
    const int err = errno;
    CPU_FREE(mask);
    if (rc == 0) return static_cast<uint32_t>(bytes);
    if (err != EINVAL || cpu_count > std::numeric_limits<int>::max() / 2) {
      CRANE_ERROR("Cannot probe CPU affinity mask size with {} bytes: {}",
                  bytes, strerror(err));
      return 0;
    }
  }
}

void RegisterNodeHostnameAliasOrExit_(const std::string& alias,
                                      const CranedId& craned_id) {
  auto [it, inserted] =
      g_config.NodeHostnameToCranedId.emplace(alias, craned_id);
  if (!inserted && it->second != craned_id) {
    CRANE_ERROR("Node hostname alias '{}' is used by both '{}' and '{}'.",
                alias, it->second, craned_id);
    std::exit(1);
  }
}

void RegisterNodeAddrOrExit_(const std::string& node_addr,
                             const CranedId& craned_id) {
  ipv4_t ipv4;
  ipv6_t ipv6;
  switch (crane::GetIpAddrVer(node_addr)) {
  case -1: {
    bool ip_resolved = false;
    if (crane::ResolveIpv4FromHostname(node_addr, &ipv4)) {
      g_config.Ipv4ToCranedHostname[ipv4] = craned_id;
      CRANE_INFO("Resolve node address `{}` for `{}` to `{}`", node_addr,
                 craned_id, crane::Ipv4ToStr(ipv4));
      ip_resolved = true;
    }

    if (crane::ResolveIpv6FromHostname(node_addr, &ipv6)) {
      g_config.Ipv6ToCranedHostname[ipv6] = craned_id;
      CRANE_INFO("Resolve node address `{}` for `{}` to `{}`", node_addr,
                 craned_id, crane::Ipv6ToStr(ipv6));
      ip_resolved = true;
    }

    if (!ip_resolved) {
      CRANE_ERROR("Init error: Cannot resolve node address `{}` for `{}`",
                  node_addr, craned_id);
      std::exit(1);
    }
    break;
  }

  case 4:
    CRANE_INFO("Node address `{}` for `{}` is a valid ipv4 address.", node_addr,
               craned_id);
    if (!crane::StrToIpv4(node_addr, &ipv4)) std::exit(1);
    g_config.Ipv4ToCranedHostname[ipv4] = craned_id;
    break;

  case 6:
    CRANE_INFO("Node address `{}` for `{}` is a valid ipv6 address.", node_addr,
               craned_id);
    if (!crane::StrToIpv6(node_addr, &ipv6)) std::exit(1);
    g_config.Ipv6ToCranedHostname[ipv6] = craned_id;
    break;

  default:
    ABSL_UNREACHABLE();
  }
}

}  // namespace

CraneErrCode RecoverCgForJobSteps(
    std::unordered_map<job_id_t, JobInD>& rn_jobs_from_ctld,
    absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                        std::unique_ptr<StepInstance>>& rn_step_from_ctld) {
  using namespace Craned;
  using namespace Common::CgConstant;

  std::set<CgroupStrParsedIds> rn_job_ids_with_cg;
  if (CgroupManager::GetCgroupVersion() == CgroupVersion::CGROUP_V1) {
    // FIXME: What about the case of inconsistency?

    rn_job_ids_with_cg.merge(
        CgroupManager::GetIdsFromCgroupV1_(Controller::CPU_CONTROLLER));
    rn_job_ids_with_cg.merge(
        CgroupManager::GetIdsFromCgroupV1_(Controller::MEMORY_CONTROLLER));
    rn_job_ids_with_cg.merge(
        CgroupManager::GetIdsFromCgroupV1_(Controller::DEVICES_CONTROLLER));

  } else if (CgroupManager::GetCgroupVersion() == CgroupVersion::CGROUP_V2) {
    rn_job_ids_with_cg = CgroupManager::GetIdsFromCgroupV2_(
        kSystemCgPathPrefix / kRootCgNamePrefix);
  } else {
    CRANE_WARN("Error Cgroup version is not supported");
    return CraneErrCode::ERR_CGROUP;
  }

  auto clean_invalid_cg = [](CgroupStrParsedIds ids) {
    std::unique_ptr<CgroupInterface> cg_ptr;

    // Open cgroup and destroy it.
    auto cg_str = CgroupManager::CgroupStrByParsedIds(ids);

    if (CgroupManager::GetCgroupVersion() == CgroupVersion::CGROUP_V1 ||
        CgroupManager::GetCgroupVersion() == CgroupVersion::CGROUP_V2) {
      auto cg_expt = CgroupManager::CreateOrOpenCgroup(cg_str, true);
      if (cg_expt.has_value()) cg_ptr = std::move(cg_expt.value());
    } else {
      std::unreachable();
    }

    const auto invalid_cg_path =
        kSystemCgPathPrefix / kRootCgNamePrefix / cg_str;
    if (!cg_ptr) {
      CgroupManager::ThawCgroupTreeBestEffort(invalid_cg_path);
      CgroupManager::BlockShardLaunches(
          "Failed to reopen orphan cgroup during recovery; GPU capacity "
          "reuse blocked");
      // FIXME: Clean incomplete cgroups!
      CRANE_ERROR("Failed to reopen cgroup of job #{}.",
                  std::get<kParsedJobIdIdx>(ids).value());
      return;
    }

    if (!CgroupManager::KillAndDestroyCgroup(std::move(cg_ptr))) {
      CgroupManager::BlockShardLaunches(
          "Failed to clean orphan cgroup during recovery; GPU capacity "
          "reuse blocked");
    }
  };

  bool has_int_recovery = false;
  for (const auto& ids : rn_job_ids_with_cg) {
    if (!CgroupManager::IsCranedRecoveryCandidate(ids)) continue;
    const auto& [job_id_opt, step_id_opt, subgroup, task_id_opt, is_overflow] =
        ids;
    job_id_t job_id = job_id_opt.value();

    // Construct job path info for recovery.
    // v1: cg_str never has overflow prefix (flat cpuset)
    // v2: overflow jobs have overflow prefix in unified hierarchy
    auto job_name = CgroupManager::CgroupStrByJobId(job_id);
    CgroupPathInfo job_path_info;
    if (CgroupManager::IsCgV2()) {
      job_path_info.cg_str = is_overflow
                                 ? std::string(kOverflowCgName) + "/" + job_name
                                 : job_name;
    } else {
      job_path_info.cg_str = job_name;
      job_path_info.cpuset_cg_str =
          is_overflow ? std::string(kOverflowCgName) : job_name;
    }

    if (step_id_opt.has_value()) {
      step_id_t step_id = step_id_opt.value();
      // Step cgroup recovery
      if (rn_step_from_ctld.contains({job_id, step_id})) {
        // Step is found in both ctld and cgroup
        auto& step_instance = rn_step_from_ctld.at({job_id, step_id});

        const bool shared =
            !step_instance->step_to_d.res().shared_devices().empty();
        // For common step cgroup, craned only cares about system cgroup unless
        // the step owns shared device resources. Daemon steps own both.
        if (!step_instance->IsDaemonStep() && !shared &&
            subgroup != StepSubgroup::System) {
          continue;
        }
        CRANE_DEBUG("Recover existing cgroup for step {} of job #{}", step_id,
                    job_id);
        std::string step_cg_str = CgroupManager::CgroupStrByParsedIds(ids);
        step_instance->job_path_info = job_path_info;
        step_instance->cg_str = CgroupManager::CgroupStrByStepId(
            job_path_info.cg_str, step_id, StepSubgroup::System);
        // A lost shared supervisor is recovered for cleanup, not execution.
        // Partial deletion or changed policy must not discard its owner.
        auto cg_expt =
            shared && step_instance->supv_pid <= 0
                ? CgroupManager::CreateOrOpenCgroup(step_cg_str, true)
                : CgroupManager::AllocateAndGetCgroup(
                      step_cg_str, step_instance->step_to_d.res(), true);
        if (cg_expt.has_value()) {
          if (subgroup == StepSubgroup::System) {
            step_instance->cg_str = step_cg_str;
            step_instance->job_path_info = job_path_info;
            step_instance->crane_cgroup = std::move(cg_expt.value());
          }
          continue;
        } else {
          CRANE_ERROR(
              "Cgroup for step {} of job #{} is found but not "
              "recoverable.",
              step_id, job_id);
        }
      } else {
        // Step is found in cgroup but not in ctld. Cleaning up.
        CRANE_DEBUG("Removing cgroup for step #{}.{} not in Ctld.", job_id,
                    step_id);
        clean_invalid_cg(ids);
      }
      continue;
    }

    if (rn_jobs_from_ctld.contains(job_id)) {
      JobInD& job = rn_jobs_from_ctld.at(job_id);

      CRANE_DEBUG("Recover cgroup for job #{} (overflow={})", job_id,
                  is_overflow);
      auto cg_expt = CgroupManager::AllocateAndGetCgroupForJob(
          job_id, job.job_to_d.res(), true);
      if (cg_expt.has_value()) {
        job.cgroup = std::move(cg_expt.value());
        job.path_info = job_path_info;

        ResourceInNodeV3 res_v3(job.job_to_d.res());
        if (res_v3.GetCpuSet().IsInteger()) {
          CgroupManager::ClaimCoresForIntJob(res_v3.GetCpuSet().core_ids);
          has_int_recovery = true;
        }
      } else {
        CRANE_ERROR("Cgroup for job #{} not recoverable.", job_id);
        if (!job.job_to_d.res().shared_devices().empty()) {
          CgroupManager::BlockShardLaunches(
              "Shared job cgroup recovery failed; retaining cleanup owner");
          auto cleanup =
              CgroupManager::CreateOrOpenCgroup(job_path_info.cg_str, true);
          if (cleanup) job.cgroup = std::move(*cleanup);
          job.path_info = job_path_info;
          ResourceInNodeV3 res_v3(job.job_to_d.res());
          if (res_v3.GetCpuSet().IsInteger()) {
            CgroupManager::ClaimCoresForIntJob(res_v3.GetCpuSet().core_ids);
            has_int_recovery = true;
          }
        }
      }
      continue;
    }
    // Job is found in cgroup but not in ctld. Cleaning up.
    CRANE_DEBUG("Removing cgroup for job #{} not in Ctld.", job_id);
    clean_invalid_cg(ids);
  }

  for (const auto& [key, step] : rn_step_from_ctld) {
    if (step->step_to_d.res().shared_devices().empty() || step->supv_pid <= 0)
      continue;
    const auto user_name = CgroupManager::CgroupStrByStepId(
        step->job_path_info.cg_str, step->step_id, StepSubgroup::User);
    auto user = CgroupManager::AllocateAndGetCgroup(
        user_name, step->step_to_d.res(), true);
    if (!user)
      CgroupManager::BlockShardLaunches(
          "Recovered shared workload subtree is absent or has different "
          "policy/snapshot");
  }

  if (has_int_recovery) CgroupManager::WriteOverflowCpuset();
  return CraneErrCode::SUCCESS;
}

void ParseCranedConfig(const YAML::Node& config) {
  Craned::Config::CranedConfig conf{};
  using util::YamlValueOr;
  conf.PingIntervalSec = kCranedPingIntervalSec;
  conf.CtldTimeoutSec = Craned::kCtldClientTimeoutSec;
  conf.MaxLogFileSize = kDefaultCranedMaxLogFileSize;
  conf.MaxLogFileNum = kDefaultCranedMaxLogFileNum;

  if (config["Craned"]) {
    auto craned_config = config["Craned"];
    conf.ConstrainDeviceMemory =
        YamlValueOr<bool>(craned_config["ConstrainDeviceMemory"], false);
    if (craned_config["PingInterval"])
      conf.PingIntervalSec = craned_config["PingInterval"].as<uint32_t>();
    if (craned_config["CraneCtldTimeout"])
      conf.CtldTimeoutSec = craned_config["CraneCtldTimeout"].as<uint32_t>();
    if (craned_config["MaxLogFileSize"]) {
      auto file_size =
          util::ParseMemory(craned_config["MaxLogFileSize"].as<std::string>());
      if (file_size.has_value()) {
        conf.MaxLogFileSize = file_size.value();
      } else {
        CRANE_ERROR("Illegal memory format.");
        std::exit(1);
      }
    }
    if (craned_config["MaxLogFileNum"]) {
      conf.MaxLogFileNum = craned_config["MaxLogFileNum"].as<uint64_t>();
    }

    conf.NodeHealthCheckInterval =
        YamlValueOr<uint32_t>(craned_config["NodeHealthCheckInterval"], 0);
    conf.ThreadPoolSize =
        YamlValueOr<uint32_t>(craned_config["ThreadPoolSize"], 0);
    conf.CgroupOpConcurrency =
        YamlValueOr<uint32_t>(craned_config["CgroupOpConcurrency"], 0);
    if (const auto kill_wait = craned_config["KillWait"]) {
      const auto seconds = kill_wait.as<int64_t>(-1);
      if (seconds < 0 || seconds > 65533) {
        CRANE_ERROR("Craned.KillWait must be an integer between 0 and 65533.");
        std::exit(1);
      }
      conf.KillWaitSec = static_cast<uint32_t>(seconds);
    }
    if (const auto timeout = craned_config["SupervisorCompletionTimeout"]) {
      conf.SupervisorCompletionTimeoutSec = timeout.as<uint32_t>(0);
      if (conf.SupervisorCompletionTimeoutSec == 0) {
        CRANE_ERROR(
            "Craned.SupervisorCompletionTimeout must be a positive integer "
            "(1-4294967295).");
        std::exit(1);
      }
    }
    conf.CgroupV2FastPath =
        YamlValueOr<bool>(craned_config["CgroupV2FastPath"], true);
    conf.CgroupV2CleanupMode = YamlValueOr<std::string>(
        craned_config["CgroupV2CleanupMode"], "sync_rmdir");
    if (const auto pids_per_cpu = craned_config["PidsMaxPerCpu"]) {
      const auto value = pids_per_cpu.as<int64_t>(-1);
      if (value < 0) {
        CRANE_ERROR("Craned.PidsMaxPerCpu must be a non-negative integer.");
        std::exit(1);
      }
      conf.PidsMaxPerCpu = static_cast<uint64_t>(value);
    }
    if (const auto constrain_swap = craned_config["ConstrainSwapSpace"]) {
      if (!constrain_swap.IsScalar()) {
        CRANE_ERROR("Craned.ConstrainSwapSpace must be a boolean.");
        std::exit(1);
      }
      try {
        conf.ConstrainSwapSpace = constrain_swap.as<bool>();
      } catch (const YAML::Exception&) {
        CRANE_ERROR("Craned.ConstrainSwapSpace must be a boolean.");
        std::exit(1);
      }
    }
    if (const auto allowed_swap = craned_config["AllowedSwapSpace"]) {
      double percent = -1.0;
      try {
        if (!allowed_swap.IsScalar()) {
          throw YAML::BadConversion(allowed_swap.Mark());
        }
        percent = allowed_swap.as<double>();
      } catch (const YAML::Exception&) {
        CRANE_ERROR(
            "Craned.AllowedSwapSpace must be a number between 0 and 100.");
        std::exit(1);
      }
      if (!std::isfinite(percent) || percent < 0.0 || percent > 100.0) {
        CRANE_ERROR(
            "Craned.AllowedSwapSpace must be a number between 0 and 100.");
        std::exit(1);
      }
      conf.AllowedSwapSpace = percent;
    }
  }
  g_config.CranedConf = std::move(conf);
}

void ParseSupervisorConfig(const YAML::Node& supervisor_config) {
  using util::YamlValueOr;
  g_config.Supervisor.Path =
      YamlValueOr(supervisor_config["Path"], kDefaultSupervisorPath);
  if (!std::filesystem::exists(g_config.Supervisor.Path)) {
    fmt::print(stderr, "csupervisor {} does not exist\n",
               g_config.Supervisor.Path);
    std::exit(1);
  }
  g_config.Supervisor.DebugLevel =
      YamlValueOr(supervisor_config["DebugLevel"], "trace");
  if (!StrToLogLevel(g_config.Supervisor.DebugLevel).has_value()) {
    fmt::print(stderr,
               "Illegal Supervisor debug-level: {}, should be one of trace,"
               ", debug, info, warn, error, off.\n",
               g_config.Supervisor.DebugLevel);
    std::exit(1);
  }
  g_config.Supervisor.LogDir =
      g_config.CraneBaseDir /
      YamlValueOr(supervisor_config["LogDir"], "supervisor");

  if (supervisor_config["MaxLogFileSize"]) {
    auto file_size = util::ParseMemory(
        supervisor_config["MaxLogFileSize"].as<std::string>());
    if (file_size.has_value()) {
      g_config.Supervisor.MaxLogFileSize = file_size.value();
    } else {
      CRANE_ERROR("Illegal memory format.");
      std::exit(1);
    }
  } else {
    g_config.Supervisor.MaxLogFileSize = kDefaultSupervisorMaxLogFileSize;
  }

  g_config.Supervisor.MaxLogFileNum = YamlValueOr<uint64_t>(
      supervisor_config["MaxLogFileNum"], kDefaultSupervisorMaxLogFileNum);
  g_config.Supervisor.ThreadPoolSize = YamlValueOr<uint32_t>(
      supervisor_config["ThreadPoolSize"], kDefaultSupervisorThreadPoolSize);
}

void ParseContainerConfig(const YAML::Node& container_config) {
  using SubIdMapping = Craned::Config::ContainerConfig::SubIdConfig::Mapping;
  using util::YamlValueOr;

  g_config.Container.Enabled =
      YamlValueOr<bool>(container_config["Enabled"], false);
  if (!g_config.Container.Enabled) return;

  g_config.Container.UserNsEnabledByDefault =
      YamlValueOr<bool>(container_config["UserNsEnabledByDefault"], true);

  if (container_config["RuntimeEndpoint"]) {
    g_config.Container.RuntimeEndpoint =
        container_config["RuntimeEndpoint"].as<std::string>();
  } else {
    CRANE_ERROR("RuntimeEndpoint is not configured.");
    std::exit(1);
  }

  // In most cases, ImageEndpoint is the same as RuntimeEndpoint.
  g_config.Container.ImageEndpoint =
      YamlValueOr(container_config["ImageEndpoint"],
                  g_config.Container.RuntimeEndpoint.string());

  const auto request_timeout =
      YamlValueOr<int64_t>(container_config["CriRequestTimeout"],
                           cri::kCriDefaultReqTimeout.count());
  const auto image_pulling_timeout =
      YamlValueOr<int64_t>(container_config["ImagePullingTimeout"],
                           cri::kCriDefaultImagePullingTimeout.count());
  if (!cri::CriClientConfig{std::chrono::seconds(request_timeout),
                            std::chrono::seconds(image_pulling_timeout)}
           .IsValid()) {
    CRANE_ERROR(
        "Container.CriRequestTimeout must be between 1 and 2147483647 "
        "seconds, and Container.ImagePullingTimeout must be between 1 and "
        "3600 seconds.");
    std::exit(1);
  }
  g_config.Container.CriRequestTimeout = std::chrono::seconds(request_timeout);
  g_config.Container.ImagePullingTimeout =
      std::chrono::seconds(image_pulling_timeout);

  // Prepend unix protocol
  g_config.Container.RuntimeEndpoint =
      fmt::format("unix://{}", g_config.Container.RuntimeEndpoint);
  g_config.Container.ImageEndpoint =
      fmt::format("unix://{}", g_config.Container.ImageEndpoint);

  if (container_config["Dns"]) {
    auto dns_node = container_config["Dns"];

    g_config.Container.Dns.ClusterDomain = util::NormalizeClusterDomain(
        YamlValueOr(dns_node["ClusterDomain"], kDefaultContainerClusterDomain));

    if (dns_node["Servers"]) {
      g_config.Container.Dns.Servers.clear();
      for (const auto& s : dns_node["Servers"]) {
        auto addr = s.as<std::string>();
        ipv4_t dummy;
        if (!crane::StrToIpv4(addr, &dummy)) {
          CRANE_ERROR("Dns.Servers entry '{}' is not a valid ipv4 address.",
                      addr);
          std::exit(1);
        }
        g_config.Container.Dns.Servers.push_back(std::move(addr));
      }
    }
    if (dns_node["Searches"]) {
      for (const auto& s : dns_node["Searches"])
        g_config.Container.Dns.Searches.push_back(s.as<std::string>());
    }
    if (dns_node["Options"]) {
      for (const auto& s : dns_node["Options"])
        g_config.Container.Dns.Options.push_back(s.as<std::string>());
    }
  }

  if (container_config["BindFs"]) {
    const auto& bindfs_config = container_config["BindFs"];
    g_config.Container.BindFs.Enabled =
        YamlValueOr<bool>(bindfs_config["Enabled"], false);

    if (g_config.Container.BindFs.Enabled) {
      g_config.Container.BindFs.BindfsBinary =
          YamlValueOr(bindfs_config["BindfsBinary"],
                      g_config.Container.BindFs.BindfsBinary.string());
      g_config.Container.BindFs.FusermountBinary =
          YamlValueOr(bindfs_config["FusermountBinary"],
                      g_config.Container.BindFs.FusermountBinary.string());
      std::filesystem::path mount_base_dir =
          YamlValueOr(bindfs_config["MountBaseDir"],
                      g_config.Container.BindFs.MountBaseDir.string());

      if (mount_base_dir.is_relative())
        mount_base_dir = g_config.CraneBaseDir / mount_base_dir;
      g_config.Container.BindFs.MountBaseDir = std::move(mount_base_dir);
    }
  }

  if (container_config["SubId"]) {
    const auto& subid_config = container_config["SubId"];
    g_config.Container.SubId.Managed =
        YamlValueOr<bool>(subid_config["Managed"], false);

    auto parse_managed_subid_mappings =
        [&](const YAML::Node& mappings_node,
            std::string_view field_name) -> std::vector<SubIdMapping> {
      if (!mappings_node || !mappings_node.IsSequence()) {
        CRANE_ERROR("Container.SubId.{} must be a non-empty sequence.",
                    field_name);
        std::exit(1);
      }

      std::vector<SubIdMapping> mappings;
      mappings.reserve(mappings_node.size());

      for (std::size_t i = 0; i < mappings_node.size(); ++i) {
        const auto& mapping_node = mappings_node[i];
        if (!mapping_node.IsMap()) {
          CRANE_ERROR("Container.SubId.{}[{}] must be a mapping.", field_name,
                      i);
          std::exit(1);
        }

        if (!mapping_node["Id"] || !mapping_node["IdCount"] ||
            !mapping_node["SubIdStart"] || !mapping_node["SubIdSize"]) {
          CRANE_ERROR(
              "Container.SubId.{}[{}] must contain Id, IdCount, SubIdStart "
              "and SubIdSize.",
              field_name, i);
          std::exit(1);
        }

        SubIdMapping mapping{
            .Id = mapping_node["Id"].as<uint64_t>(),
            .IdCount = mapping_node["IdCount"].as<uint64_t>(),
            .SubIdStart = mapping_node["SubIdStart"].as<uint64_t>(),
            .SubIdSize = mapping_node["SubIdSize"].as<uint64_t>(),
        };

        if (mapping.IdCount == 0) {
          CRANE_ERROR("Container.SubId.{}[{}].IdCount must be > 0.", field_name,
                      i);
          std::exit(1);
        }
        if (mapping.SubIdSize == 0) {
          CRANE_ERROR("Container.SubId.{}[{}].SubIdSize must be > 0.",
                      field_name, i);
          std::exit(1);
        }

        uint64_t id_end_exclusive{};
        if (util::AddOverflow(mapping.Id, mapping.IdCount, id_end_exclusive)) {
          CRANE_ERROR("Container.SubId.{}[{}] id range overflowed.", field_name,
                      i);
          std::exit(1);
        }

        uint64_t subid_span{};
        uint64_t subid_end_exclusive{};
        if (util::MulOverflow(mapping.IdCount, mapping.SubIdSize, subid_span) ||
            util::AddOverflow(mapping.SubIdStart, subid_span,
                              subid_end_exclusive)) {
          CRANE_ERROR("Container.SubId.{}[{}] subid range overflowed.",
                      field_name, i);
          std::exit(1);
        }

        for (std::size_t j = 0; j < mappings.size(); ++j) {
          const auto& existing = mappings[j];

          uint64_t existing_id_end_exclusive{};
          uint64_t existing_subid_span{};
          uint64_t existing_subid_end_exclusive{};

          [[maybe_unused]] const bool id_overflow = util::AddOverflow(
              existing.Id, existing.IdCount, existing_id_end_exclusive);
          [[maybe_unused]] const bool subid_overflow =
              util::MulOverflow(existing.IdCount, existing.SubIdSize,
                                existing_subid_span) ||
              util::AddOverflow(existing.SubIdStart, existing_subid_span,
                                existing_subid_end_exclusive);
          CRANE_ASSERT(!id_overflow && !subid_overflow);

          const bool id_ranges_overlap =
              mapping.Id < existing_id_end_exclusive &&
              existing.Id < id_end_exclusive;
          if (id_ranges_overlap) {
            CRANE_ERROR("Container.SubId.{}[{}] overlaps id range with [{}].",
                        field_name, i, j);
            std::exit(1);
          }

          const bool subid_ranges_overlap =
              mapping.SubIdStart < existing_subid_end_exclusive &&
              existing.SubIdStart < subid_end_exclusive;
          if (subid_ranges_overlap) {
            CRANE_ERROR(
                "Container.SubId.{}[{}] overlaps subid range with [{}].",
                field_name, i, j);
            std::exit(1);
          }
        }

        mappings.push_back(mapping);
      }

      if (mappings.empty()) {
        CRANE_ERROR("Container.SubId.{} must not be empty in managed mode.",
                    field_name);
        std::exit(1);
      }

      return mappings;
    };

    if (g_config.Container.SubId.Managed) {
      g_config.Container.SubId.UidMappings = parse_managed_subid_mappings(
          subid_config["UidMappings"], "UidMappings");
      g_config.Container.SubId.GidMappings = parse_managed_subid_mappings(
          subid_config["GidMappings"], "GidMappings");
    } else {
      g_config.Container.SubId.UidMappings.clear();
      g_config.Container.SubId.GidMappings.clear();
    }
  }
}

void ParseConfig(int argc, char** argv) {
  cxxopts::Options options("craned");

  // clang-format off
  options.add_options()
      ("f,config-file", "Path to configuration file",
      cxxopts::value<std::string>()->default_value(kDefaultConfigPath))
      ("P,plugin-config", "Path to Plugin configuration file",
       cxxopts::value<std::string>()->default_value(kDefaultPluginConfigPath))
      ("l,listen", "Listening address, format: <IP>:<port>",
       cxxopts::value<std::string>()->default_value(fmt::format("0.0.0.0:{}", kCranedDefaultPort)))
      ("s,server-address", "CraneCtld address, format: <IP>:<port>",
       cxxopts::value<std::string>())
      ("L,log-file", "Path to Craned log file",
       cxxopts::value<std::string>()->default_value(fmt::format("{}{}",kDefaultCraneBaseDir, kDefaultCranedLogPath)))
      ("D,debug-level", "Logging level of Craned, format: <trace|debug|info|warn|error>",
       cxxopts::value<std::string>()->default_value("info"))
      ("v,version", "Display version information")
      ("h,help", "Display help for Craned")
      ("C,nodeinfo", "Print current node cpu and memory info")
      ("F,future", "Register as a FUTURE node, optionally filtered by a feature",
       cxxopts::value<std::string>()->implicit_value(""))
      ;
  // clang-format on

  cxxopts::ParseResult parsed_args;
  try {
    parsed_args = options.parse(argc, argv);
  } catch (cxxopts::OptionException& e) {
    CRANE_ERROR("{}\n{}", e.what(), options.help());
    std::exit(1);
  }

  if (parsed_args.count("help") > 0) {
    fmt::print("{}\n", options.help());
    std::exit(0);
  }

  if (parsed_args.count("version") > 0) {
    fmt::print("Version: {}\n", CRANE_VERSION_STRING);
    std::exit(0);
  }

  if (parsed_args.count("nodeinfo") > 0) {
    // Print CPU cores and memory information of current node.
    // Similar to `slurmd -C`.
    NodeSpecInfo node;
    if (!util::os::GetNodeInfo(&node)) {
      fmt::print(stderr, "Failed to get node info. Exiting...\n");
      std::exit(1);
    }

    fmt::print("Nodes:\n");
    fmt::print("  - name: {}\n", node.name);
    fmt::print("    cpu: {}\n", node.cpu);
    fmt::print("    memory: {:.2f}G\n", node.memory_gb);
    std::exit(0);
  }

  std::string config_path = parsed_args["config-file"].as<std::string>();
  std::string plugin_config_path =
      parsed_args["plugin-config"].as<std::string>();
  std::unordered_map<std::string,
                     std::vector<Craned::Common::DeviceMetaInConfig>>
      each_node_device;
  std::unordered_map<std::string, NodeTopoInfo> node_topologies;
  if (std::filesystem::exists(config_path)) {
    try {
      using util::YamlValueOr;
      YAML::Node config = YAML::LoadFile(config_path);

      g_config.ConfigCrcVal = util::CalcConfigCRC32(config);

      g_config.CraneBaseDir =
          YamlValueOr(config["CraneBaseDir"], kDefaultCraneBaseDir);

      if (parsed_args.count("log-file"))
        g_config.CranedLogFile = parsed_args["log-file"].as<std::string>();
      else
        g_config.CranedLogFile =
            g_config.CraneBaseDir /
            YamlValueOr(config["CranedLogFile"], kDefaultCranedLogPath);
      g_config.CranedLogFile =
          std::filesystem::absolute(g_config.CranedLogFile);

      if (parsed_args.count("debug-level"))
        g_config.CranedDebugLevel =
            parsed_args["debug-level"].as<std::string>();
      else
        g_config.CranedDebugLevel =
            YamlValueOr(config["CranedDebugLevel"], "info");

      if (config["Supervisor"]) {
        ParseSupervisorConfig(config["Supervisor"]);
      } else {
        fmt::print(stderr, "No Supervisor configuration found.\n");
        std::exit(1);
      }

      ParseCranedConfig(config);

      // spdlog should be initialized as soon as possible
      std::optional log_level = StrToLogLevel(g_config.CranedDebugLevel);
      if (log_level.has_value()) {
        InitLogger(log_level.value(), g_config.CranedLogFile, true,
                   g_config.CranedConf.MaxLogFileSize,
                   g_config.CranedConf.MaxLogFileNum, kDefaultAsyncLogQueueSize,
                   kDefaultAsyncLogThreadCount, kDefaultAsyncLogBlockWhenFull,
                   LogFilePolicy::PRIVATE_ON_CREATE);
        Craned::g_runtime_status.conn_logger =
            AddLogger("conn", log_level.value(), true);
      } else {
        fmt::print(stderr, "Illegal Craned debug-level format: {}.\n",
                   g_config.CranedDebugLevel);
        std::exit(1);
      }

      g_config.CranedUnixSockPath =
          g_config.CraneBaseDir /
          YamlValueOr(config["CranedUnixSockPath"], kDefaultCranedUnixSockPath);

      g_config.CranedForPamUnixSockPath =
          g_config.CraneBaseDir /
          YamlValueOr(config["CranedForPamUnixSockPath"],
                      kDefaultCranedForPamUnixSockPath);

      g_config.CranedScriptDir =
          g_config.CraneBaseDir /
          YamlValueOr(config["CranedScriptDir"], kDefaultCranedScriptDir);

      g_config.CranedMutexFilePath =
          g_config.CraneBaseDir /
          YamlValueOr(config["CranedMutexFilePath"], kDefaultCranedMutexFile);

      // Parsing node hostnames needs network functions, initialize it first.
      crane::InitializeNetworkFunctions();

      g_config.ListenConf.CranedListenAddr =
          YamlValueOr(config["CranedListen"], kDefaultHost);

      g_config.ListenConf.CranedListenPort =
          YamlValueOr(config["CranedListenPort"], kCranedDefaultPort);

      g_config.ListenConf.UnixSocketListenAddr =
          fmt::format("unix://{}", g_config.CranedUnixSockPath);

      g_config.ListenConf.UnixSocketForPamListenAddr =
          fmt::format("unix://{}", g_config.CranedForPamUnixSockPath);

      g_config.CompressedRpc =
          YamlValueOr<bool>(config["CompressedRpc"], false);

      g_config.EnableSlurmCompatibleEnv = YamlValueOr<bool>(
          config["EnableSlurmCompatibleEnv"], kDefaultEnableSlurmCompatibleEnv);

      if (config["TLS"]) {
        auto& g_tls_config = g_config.ListenConf.TlsConfig;

        TlsCertificates& tls_certs = g_tls_config.TlsCerts;

        const auto& tls_config = config["TLS"];

        if (tls_config["Enabled"])
          g_tls_config.Enabled = tls_config["Enabled"].as<bool>();

        if (g_tls_config.Enabled) {
          g_tls_config.DomainSuffix =
              YamlValueOr(tls_config["DomainSuffix"], "");

          if (auto result = util::ParseCertConfig(
                  "InternalCertFilePath", tls_config, &tls_certs.CertFilePath,
                  &tls_certs.CertContent);
              result) {
            CRANE_ERROR(result.value());
            std::exit(1);
          }
          if (auto result = util::ParseCertConfig(
                  "InternalKeyFilePath", tls_config, &tls_certs.KeyFilePath,
                  &tls_certs.KeyContent);
              result) {
            CRANE_ERROR(result.value());
            std::exit(1);
          }
          if (auto result = util::ParseCertConfig("CaFilePath", tls_config,
                                                  &g_tls_config.CaFilePath,
                                                  &g_tls_config.CaContent);
              result) {
            CRANE_ERROR(result.value());
            std::exit(1);
          }
        }
      }

      if (config["ControlMachine"]) {
        g_config.ControlMachine = config["ControlMachine"].as<std::string>();
      } else {
        CRANE_ERROR("ControlMachine is not configured.");
        std::exit(1);
      }
      g_config.ControlMachineAddr =
          YamlValueOr(config["ControlMachineAddr"], g_config.ControlMachine);

      g_config.CraneCtldForInternalListenPort =
          YamlValueOr(config["CraneCtldForInternalListenPort"],
                      kCtldForInternalDefaultPort);
      if (config["ClusterName"]) {
        g_config.CraneClusterName = config["ClusterName"].as<std::string>();
        if (g_config.CraneClusterName.empty()) {
          CRANE_ERROR("Cluster name is empty.");
          std::exit(1);
        }
      } else {
        CRANE_ERROR("Cluster name is empty.");
        std::exit(1);
      }

      if (config["HealthCheck"]) {
        const auto& health_check_config = config["HealthCheck"];
        g_config.HealthCheck.Program =
            YamlValueOr(health_check_config["Program"], "");
        if (g_config.HealthCheck.Program.empty()) {
          CRANE_ERROR("HealthCheckProgram is not configured");
          std::exit(1);
        }
        g_config.HealthCheck.Interval =
            YamlValueOr<uint64_t>(health_check_config["Interval"], 0L);
        std::vector<std::string> node_states = absl::StrSplit(
            absl::StripAsciiWhitespace(absl::AsciiStrToLower(
                YamlValueOr(health_check_config["NodeState"], "any"))),
            ",");
        for (const auto& state : node_states) {
          if (state == "any")
            g_config.HealthCheck.NodeState |=
                Craned::HealthCheckNodeStateEnum::ANY;
          else if (state == "idle")
            g_config.HealthCheck.NodeState |=
                Craned::HealthCheckNodeStateEnum::IDLE;
          else if (state == "alloc")
            g_config.HealthCheck.NodeState |=
                Craned::HealthCheckNodeStateEnum::ALLOC;
          else if (state == "mixed")
            g_config.HealthCheck.NodeState |=
                Craned::HealthCheckNodeStateEnum::MIXED;
          else if (state == "nondrained_idle")
            g_config.HealthCheck.NodeState |=
                Craned::HealthCheckNodeStateEnum::NONDRAINED_IDLE;
          else if (state == "start_only")
            g_config.HealthCheck.NodeState |=
                Craned::HealthCheckNodeStateEnum::START_ONLY;
        }

        g_config.HealthCheck.Cycle =
            YamlValueOr<bool>(health_check_config["Cycle"], false);
      }

      if (config["Nodes"]) {
        for (auto it = config["Nodes"].begin(); it != config["Nodes"].end();
             ++it) {
          auto node = it->as<YAML::Node>();
          auto node_res = std::make_shared<ResourceInNodeV3>();
          std::list<std::string> name_list;

          if (node["name"]) {
            if (!util::ParseHostList(node["name"].Scalar(), &name_list) ||
                name_list.empty()) {
              CRANE_ERROR("Illegal node name string format.");
              std::exit(1);
            }
            CRANE_TRACE("node name list parsed: {}",
                        fmt::join(name_list, ", "));
          } else
            std::exit(1);

          std::list<std::string> node_hostname_list;
          if (node["NodeHostname"]) {
            if (!util::ParseHostList(node["NodeHostname"].Scalar(),
                                     &node_hostname_list)) {
              CRANE_ERROR("Illegal NodeHostname string format: {}",
                          node["NodeHostname"].Scalar());
              std::exit(1);
            }
            if (node_hostname_list.size() != name_list.size()) {
              CRANE_ERROR(
                  "NodeHostname count ({}) must match node name count ({}) in "
                  "Nodes entry '{}'.",
                  node_hostname_list.size(), name_list.size(),
                  node["name"].Scalar());
              std::exit(1);
            }
          } else {
            node_hostname_list = name_list;
          }

          std::list<std::string> node_addr_list;
          if (node["NodeAddr"]) {
            if (!util::ParseHostList(node["NodeAddr"].Scalar(),
                                     &node_addr_list)) {
              CRANE_ERROR("Illegal NodeAddr string format: {}",
                          node["NodeAddr"].Scalar());
              std::exit(1);
            }
            if (node_addr_list.size() != name_list.size()) {
              CRANE_ERROR(
                  "NodeAddr count ({}) must match node name count ({}) in "
                  "Nodes entry '{}'.",
                  node_addr_list.size(), name_list.size(),
                  node["name"].Scalar());
              std::exit(1);
            }
          } else {
            node_addr_list = node_hostname_list;
          }

          uint32_t cpu_count;
          if (node["cpu"])
            cpu_count = node["cpu"].as<uint32_t>();
          else
            std::exit(1);

          if (node["memory"]) {
            auto memory_bytes =
                util::ParseMemory(node["memory"].as<std::string>());
            if (memory_bytes.has_value()) {
              node_res->SetMemoryBytes(memory_bytes.value());
              node_res->SetMemorySwBytes(memory_bytes.value());
            } else {
              CRANE_ERROR("Illegal memory format.");
              std::exit(1);
            }
          } else
            std::exit(1);

          NodeTopoInfo node_topo;
          if (node["sockets"])
            node_topo.sockets = node["sockets"].as<uint32_t>();
          if (auto error = NodeResourceError(
                  cpu_count, node_res->GetMemoryBytes(), node_topo.sockets);
              !error.empty()) {
            CRANE_ERROR("Invalid resources for node '{}': {}",
                        node["name"].Scalar(), error);
            std::exit(1);
          }
          node_res->GetCpuSet().cpu_count = cpu_t(cpu_count);
          for (uint32_t i = 0; i < cpu_count; ++i)
            node_res->GetCpuSet().core_ids.insert(i);

          std::vector<DeviceMetaInConfig> devices;
          std::vector<SharedShardConfig> shard_configs;
          if (node["gres"]) {
            std::set<std::pair<std::string, std::string>> seen_gres_types;
            for (auto gres_it = node["gres"].begin();
                 gres_it != node["gres"].end(); ++gres_it) {
              const auto& gres_node = gres_it->as<YAML::Node>();
              const auto& device_name = gres_node["name"].as<std::string>();
              const auto device_type = gres_node["type"].as<std::string>("");
              if (device_name == "shard") {
                if (!gres_node["Count"] || !gres_node["Count"].IsScalar())
                  throw std::invalid_argument(
                      "shard requires an unsigned integer Count");
                const auto count_text = gres_node["Count"].Scalar();
                uint64_t count{};
                const auto [end, error] = std::from_chars(
                    count_text.data(), count_text.data() + count_text.size(),
                    count);
                if (error != std::errc{} ||
                    end != count_text.data() + count_text.size())
                  throw std::invalid_argument(
                      "shard Count must be an unsigned integer");
                SharedShardConfig shared{device_type, {}, count};
                auto expand = [&](const std::string& pattern) {
                  std::list<std::string> paths;
                  if (!util::ParseHostList(pattern, &paths) || paths.empty())
                    throw std::invalid_argument(
                        "Invalid shard DeviceFile expansion");
                  shared.device_files.insert(shared.device_files.end(),
                                             paths.begin(), paths.end());
                };
                if (gres_node["DeviceFileRegex"])
                  expand(gres_node["DeviceFileRegex"].as<std::string>());
                if (gres_node["DeviceFileList"]) {
                  if (!gres_node["DeviceFileList"].IsSequence())
                    throw std::invalid_argument(
                        "shard DeviceFileList must be a sequence");
                  for (const auto& item : gres_node["DeviceFileList"])
                    expand(item.as<std::string>());
                }
                shard_configs.push_back(std::move(shared));
                continue;
              }

              auto [_, inserted] =
                  seen_gres_types.emplace(device_name, device_type);
              if (!inserted) {
                CRANE_ERROR(
                    "Duplicate GRES definition: {}:{} appears more than once "
                    "in the same node group. Each (name, type) pair must be "
                    "unique.",
                    device_name, device_type);
                std::exit(1);
              }

              bool device_file_configured = false;
              std::string env_injector;
              if (gres_node["EnvInjector"]) {
                env_injector = gres_node["EnvInjector"].as<std::string>();
              }
              std::optional<std::string> cni_pipeline;
              if (gres_node["DeviceCniPipeline"]) {
                cni_pipeline = gres_node["DeviceCniPipeline"].as<std::string>();
              }
              // Parse CDI names (optional, mutually exclusive)
              std::vector<std::string> cdi_names;
              bool has_cdi_regex =
                  gres_node["DeviceCDIRegex"] &&
                  !gres_node["DeviceCDIRegex"].Scalar().empty();
              bool has_cdi_list = gres_node["DeviceCDIList"] &&
                                  gres_node["DeviceCDIList"].IsSequence();
              if (has_cdi_regex && has_cdi_list) {
                CRANE_ERROR(
                    "GRES {}:{} has both DeviceCDIRegex and DeviceCDIList "
                    "configured. Only one is allowed.",
                    device_name, device_type);
                std::exit(1);
              }
              if (has_cdi_regex) {
                std::list<std::string> cdi_name_list;
                if (!util::ParseHostList(gres_node["DeviceCDIRegex"].Scalar(),
                                         &cdi_name_list)) {
                  CRANE_ERROR(
                      "Illegal gres {}:{} DeviceCDIRegex string format.",
                      device_name, device_type);
                  std::exit(1);
                }
                cdi_names.assign(cdi_name_list.begin(), cdi_name_list.end());
              }
              if (has_cdi_list) {
                for (const auto& cdi_entry :
                     gres_node["DeviceCDIList"]
                         .as<std::vector<std::string>>()) {
                  cdi_names.push_back(cdi_entry);
                }
              }

              size_t device_count_before = devices.size();
              if (gres_node["DeviceFileRegex"]) {
                device_file_configured = true;
                std::list<std::string> device_path_list;
                if (!util::ParseHostList(gres_node["DeviceFileRegex"].Scalar(),
                                         &device_path_list)) {
                  CRANE_ERROR(
                      "Illegal gres {}:{} DeviceFileRegex path string format.",
                      device_name, device_type);
                  std::exit(1);
                }
                if (device_path_list.empty()) {
                  CRANE_ERROR(
                      "GRES {}:{} DeviceFileRegex expanded to zero paths.",
                      device_name, device_type);
                  std::exit(1);
                }
                for (const auto& device_path : device_path_list) {
                  devices.push_back(
                      {.name = device_name,
                       .type = device_type,
                       .path = std::vector{device_path},
                       .EnvInjectorStr = !env_injector.empty()
                                             ? std::optional(env_injector)
                                             : std::nullopt,
                       .CdiName = std::nullopt,
                       .CniPipeline = cni_pipeline});
                }
              }
              if (gres_node["DeviceFileList"] &&
                  gres_node["DeviceFileList"].IsSequence()) {
                device_file_configured = true;
                for (const auto& file_regex :
                     gres_node["DeviceFileList"]
                         .as<std::vector<std::string>>()) {
                  std::list<std::string> device_path_list;
                  if (!util::ParseHostList(file_regex, &device_path_list)) {
                    CRANE_ERROR(
                        "Illegal gres {}:{} DeviceFileList path string format.",
                        device_name, device_type);
                    std::exit(1);
                  }
                  if (device_path_list.empty()) {
                    CRANE_ERROR(
                        "GRES {}:{} DeviceFileList entry expanded to zero "
                        "paths.",
                        device_name, device_type);
                    std::exit(1);
                  }
                  devices.push_back({device_name, device_type,
                                     std::vector(device_path_list.begin(),
                                                 device_path_list.end()),
                                     !env_injector.empty()
                                         ? std::optional(env_injector)
                                         : std::nullopt,
                                     std::nullopt, cni_pipeline});
                }
              }

              for (size_t i = device_count_before; i < devices.size(); ++i)
                devices[i].DmemRegion =
                    gres_node["DmemRegion"].as<std::string>("");
              // Assign CDI names to the devices just added (same-index mapping)
              size_t new_device_count = devices.size() - device_count_before;
              if (!cdi_names.empty()) {
                if (cdi_names.size() != new_device_count) {
                  CRANE_ERROR(
                      "GRES {}:{} CDI name count ({}) does not match device "
                      "count ({}). They must be equal.",
                      device_name, device_type, cdi_names.size(),
                      new_device_count);
                  std::exit(1);
                }
                for (size_t i = 0; i < cdi_names.size(); ++i) {
                  devices[device_count_before + i].CdiName = cdi_names[i];
                }
              }
              if (!device_file_configured) {
                CRANE_ERROR(
                    "At least one of DeviceFileRegex or DeviceFileList must be "
                    "configured for GRES {}:{} device.",
                    device_name, device_type);
                std::exit(1);
              }
            }
          }

          std::vector<SharedGpuConfig> gpu_configs;
          for (const auto& dev : devices)
            if (dev.name == "gpu")
              gpu_configs.push_back({dev.path.front(), dev.type, dev.DmemRegion,
                                     dev.path.size()});
          try {
            node_res->GetSharedDevices() = NormalizeSharedDevices(
                gpu_configs, shard_configs,
                g_config.CranedConf.ConstrainDeviceMemory);
          } catch (const std::exception& e) {
            CRANE_ERROR("Invalid shared GPU configuration for node '{}': {}",
                        node["name"].Scalar(), e.what());
            std::exit(1);
          }

          auto hostname_it = node_hostname_list.begin();
          auto addr_it = node_addr_list.begin();
          for (auto&& name : name_list) {
            const std::string node_hostname = *hostname_it++;
            const std::string node_addr = *addr_it++;

            for (auto& dev : devices) {
              each_node_device[name].push_back(dev);
            }

            RegisterNodeHostnameAliasOrExit_(name, name);
            RegisterNodeHostnameAliasOrExit_(node_hostname, name);
            g_config.CranedIdToNodeHostname[name] = node_hostname;
            if (!node["state"] ||
                absl::AsciiStrToUpper(node["state"].as<std::string>()) !=
                    "FUTURE")
              RegisterNodeAddrOrExit_(node_addr, name);
            g_config.CranedRes[name] = node_res;
            node_topologies[name] = node_topo;
          }
        }
      }

      if (config["Partitions"]) {
        const std::list<std::string> all_node_list =
            g_config.CranedRes | std::ranges::views::keys |
            std::ranges::to<std::list<std::string>>();
        for (auto it = config["Partitions"].begin();
             it != config["Partitions"].end(); ++it) {
          auto partition = it->as<YAML::Node>();
          std::string name;
          std::string nodes;
          Craned::Partition part;

          if (partition["name"]) {
            name.assign(partition["name"].Scalar());
          } else
            std::exit(1);

          if (partition["nodes"]) {
            nodes = partition["nodes"].as<std::string>();
          } else
            std::exit(1);

          if (!util::PartitionNodesProcess(nodes, all_node_list, name, false,
                                           &part.nodes)) {
            std::exit(1);
          }

          g_config.Partitions.emplace(std::move(name), std::move(part));
        }
      }

      g_config.CranedForeground =
          YamlValueOr<bool>(config["CranedForeground"], false);

      if (config["Container"]) {
        ParseContainerConfig(config["Container"]);
      }

      if (config["JobLifecycleHook"]) {
        const auto& job_log_hook_config = config["JobLifecycleHook"];

        util::ParsePrologEpilogHookPaths(
            YamlValueOr(job_log_hook_config["Prolog"], ""), config_path,
            &g_config.JobLifecycleHook.Prologs);
        util::ParsePrologEpilogHookPaths(
            YamlValueOr(job_log_hook_config["Epilog"], ""), config_path,
            &g_config.JobLifecycleHook.Epilogs);
        util::ParsePrologEpilogHookPaths(
            YamlValueOr(job_log_hook_config["TaskProlog"], ""), config_path,
            &g_config.JobLifecycleHook.TaskPrologs);
        util::ParsePrologEpilogHookPaths(
            YamlValueOr(job_log_hook_config["TaskEpilog"], ""), config_path,
            &g_config.JobLifecycleHook.TaskEpilogs);

        g_config.JobLifecycleHook.PrologTimeout =
            YamlValueOr<uint32_t>(job_log_hook_config["PrologTimeout"], 60);
        g_config.JobLifecycleHook.EpilogTimeout =
            YamlValueOr<uint32_t>(job_log_hook_config["EpilogTimeout"], 60);
        g_config.JobLifecycleHook.PrologEpilogTimeout = YamlValueOr<uint32_t>(
            job_log_hook_config["PrologEpilogTimeout"], 0);
        g_config.JobLifecycleHook.MaxOutputSize = YamlValueOr<uint64_t>(
            job_log_hook_config["MaxOutputSize"], kDefaultPrologOutputSize);

        auto prolog_flags =
            YamlValueOr<std::string>(job_log_hook_config["PrologFlags"], "");

        for (const auto& item : absl::StrSplit(prolog_flags, ',')) {
          std::string trimmed(
              absl::AsciiStrToLower(absl::StripAsciiWhitespace(item)));
          if (trimmed == "contain")
            g_config.JobLifecycleHook.PrologFlags |= PrologFlagEnum::Contain;
          if (trimmed == "forcerequeueonfail")
            g_config.JobLifecycleHook.PrologFlags |= ForceRequeueOnFail;
          if (trimmed == "runinjob")
            g_config.JobLifecycleHook.PrologFlags |= PrologFlagEnum::RunInJob;
          if (trimmed == "serial")
            g_config.JobLifecycleHook.PrologFlags |= PrologFlagEnum::Serial;
        }
        // judge
        if (g_config.JobLifecycleHook.PrologFlags & PrologFlagEnum::RunInJob) {
          g_config.JobLifecycleHook.PrologFlags |= PrologFlagEnum::Contain;
          if (g_config.JobLifecycleHook.PrologFlags & PrologFlagEnum::Serial) {
            CRANE_ERROR(
                "Cannot set RunInJob and Serial flags at the same time.");
            std::exit(1);
          }
        }
      }  // end of JobLifecycleHook

      if (config["Tracing"]) {
        const auto& tracing_config = config["Tracing"];
        if (tracing_config["Enabled"])
          g_config.Tracing.Enabled = tracing_config["Enabled"].as<bool>();
        if (tracing_config["Level"])
          g_config.Tracing.Level = crane::TraceLevelFromString(
              tracing_config["Level"].as<std::string>());
      }

    } catch (const YAML::Exception& e) {
      CRANE_CRITICAL("Invalid config file {}: {}", config_path, e.what());
      std::exit(1);
    } catch (const std::invalid_argument& e) {
      CRANE_CRITICAL("Invalid GPU/shard configuration: {}", e.what());
      std::exit(1);
    }
  } else {
    CRANE_CRITICAL("Config file '{}' not existed", config_path);
    std::exit(1);
  }

  // Load plugin configuration from separate plugin.yaml file
  if (std::filesystem::exists(plugin_config_path)) {
    try {
      using util::YamlValueOr;
      YAML::Node plugin_config = YAML::LoadFile(plugin_config_path);

      if (plugin_config["Enabled"])
        g_config.Plugin.Enabled = plugin_config["Enabled"].as<bool>();

      g_config.Plugin.PlugindSockPath =
          fmt::format("unix://{}{}", g_config.CraneBaseDir,
                      YamlValueOr(plugin_config["PlugindSockPath"],
                                  kDefaultPlugindUnixSockPath));
      g_config.Plugin.TraceHookMaxRequestBytes =
          YamlValueOr<size_t>(plugin_config["TraceHookMaxRequestBytes"],
                              kDefaultTraceHookMaxRequestBytes);

      CRANE_INFO("Plugin config loaded from {}", plugin_config_path);
    } catch (YAML::BadFile& e) {
      CRANE_WARN("Can't open plugin config file {}: {}. Plugin disabled.",
                 plugin_config_path, e.what());
      g_config.Plugin.Enabled = false;
    }
  } else {
    CRANE_INFO("Plugin config file '{}' not found. Plugin disabled.",
               plugin_config_path);
    g_config.Plugin.Enabled = false;
  }

  if (parsed_args.count("listen")) {
    g_config.ListenConf.CranedListenAddr =
        parsed_args["listen"].as<std::string>();
    g_config.ListenConf.CranedListenPort = kCranedDefaultPort;
  }

  if (parsed_args.count("server-address") == 0) {
    if (g_config.ControlMachine.empty()) {
      CRANE_CRITICAL(
          "CraneCtld address must be specified in command line or config "
          "file.\n{}",
          options.help());
      std::exit(1);
    }
  } else {
    g_config.ControlMachine = parsed_args["server-address"].as<std::string>();
    g_config.ControlMachineAddr = g_config.ControlMachine;
  }

  if (parsed_args.count("future") > 0) {
    g_config.FutureMode = true;
    g_config.FutureFeature = parsed_args["future"].as<std::string>();
    const auto& args = parsed_args.unmatched();
    if (!args.empty()) {
      if (args.size() != 1 || !g_config.FutureFeature.empty()) {
        CRANE_ERROR("Invalid FUTURE feature arguments.\n{}", options.help());
        std::exit(1);
      }
      g_config.FutureFeature = args.front();
    }
  }

  if (crane::GetIpAddrVer(g_config.ListenConf.CranedListenAddr) == -1) {
    CRANE_ERROR("Listening address is invalid.");
    std::exit(1);
  }

  std::regex regex_port(R"(^([0-9]{1,4}|[1-5][0-9]{4}|6[0-4][0-9]{3}|)"
                        R"(65[0-4][0-9]{2}|655[0-2][0-9]|6553[0-5])$)");
  if (!std::regex_match(g_config.ListenConf.CranedListenPort, regex_port)) {
    CRANE_ERROR("Listening port is invalid.");
    std::exit(1);
  }

  std::array<char, HOST_NAME_MAX + 1> hostname{};
  int rc = gethostname(hostname.data(), hostname.size());
  if (rc != 0) {
    CRANE_ERROR("Error: get hostname.");
    std::exit(1);
  }
  g_config.Hostname.assign(hostname.data());

  if (!g_config.FutureMode) {
    const std::string short_hostname = util::ShortHostname(g_config.Hostname);
    auto craned_id_it = g_config.NodeHostnameToCranedId.find(short_hostname);
    if (craned_id_it == g_config.NodeHostnameToCranedId.end() &&
        short_hostname != g_config.Hostname) {
      craned_id_it = g_config.NodeHostnameToCranedId.find(g_config.Hostname);
    }
    if (craned_id_it == g_config.NodeHostnameToCranedId.end()) {
      CRANE_ERROR(
          "This machine {} (short hostname: {}) is not contained in "
          "Nodes!",
          g_config.Hostname, short_hostname);
      std::exit(1);
    }
    g_config.CranedIdOfThisNode = craned_id_it->second;

    CRANE_INFO("Found this machine {} as CranedId {} in Nodes",
               g_config.Hostname, g_config.CranedIdOfThisNode);
    g_config.node_topo_info = node_topologies.at(g_config.CranedIdOfThisNode);
    // get this node device info
    // Todo: Auto detect device
    {
      auto node_res = g_config.CranedRes.at(g_config.CranedIdOfThisNode);
      auto& devices = each_node_device[g_config.CranedIdOfThisNode];
      for (auto& dev_arg : devices) {
        auto& [name, type, path_vec, env_injector, cdi_name, cni_pipeline,
               dmem_region] = dev_arg;
        auto env_injector_enum = GetDeviceEnvInjectorFromStr(env_injector);
        if (env_injector_enum == InvalidInjector) {
          CRANE_ERROR("Invalid injector type:{} for device {}.",
                      env_injector.value_or("EmptyVal"), path_vec);
          std::exit(1);
        }

        std::unique_ptr dev = DeviceManager::ConstructDevice(
            name, type, path_vec, env_injector_enum, cdi_name, cni_pipeline);
        if (!dev->Init()) {
          CRANE_ERROR("Access Device {} failed.",
                      static_cast<std::string>(*dev));
          std::exit(1);
        }

        dev->slot_id = dev->device_file_metas.front().path;
        node_res->GetGres().name_type_slots_map[dev->name][dev->type].emplace(
            dev->slot_id);

        if (g_this_node_device.contains(dev->slot_id)) {
          CRANE_ERROR("Duplicate physical device slot: {}", dev->slot_id);
          std::exit(1);
        }
        g_this_node_device[dev->slot_id] = std::move(dev);
      }
      each_node_device.clear();
      g_this_node_shared_devices = node_res->GetSharedDevices();
      if (auto discovered =
              DeviceManager::DiscoverSharedDevices(&g_this_node_shared_devices);
          !discovered) {
        CRANE_ERROR("Invalid shared GPU configuration: {}", discovered.error());
        std::exit(1);
      }
      node_res->GetSharedDevices() = g_this_node_shared_devices;
      node_res->SetSharedInventory();

      // Validate CDI consistency: for each (name, type), either ALL slots
      // have CDI names or NONE do. Partial CDI is a config error.
      // key: (name, type) -> {has_cdi_count, missing_cdi_count, example_slot}
      std::map<std::pair<std::string, std::string>,
               std::tuple<size_t, size_t, std::string>>
          cdi_consistency;
      for (const auto& [slot_id, dev] : g_this_node_device) {
        auto& [has_cnt, miss_cnt, example] =
            cdi_consistency[{dev->name, dev->type}];
        if (dev->cdi_name.has_value()) {
          ++has_cnt;
        } else {
          ++miss_cnt;
          if (example.empty()) example = slot_id;
        }
      }
      for (const auto& [name_type, counts] : cdi_consistency) {
        const auto& [has_cnt, miss_cnt, example] = counts;
        if (has_cnt > 0 && miss_cnt > 0) {
          CRANE_ERROR(
              "GRES {}:{} has inconsistent CDI configuration: {} slot(s) have "
              "CDI names but {} slot(s) do not (e.g. '{}'). "
              "When CDI is configured for a GRES name/type, ALL devices of "
              "that name/type must have CDI names.",
              name_type.first, name_type.second, has_cnt, miss_cnt, example);
          std::exit(1);
        }
      }

      // Validate DeviceCniPipeline requires CDI: if a device has cni_pipeline
      // set, it must also have a valid CDI name (to extract the device
      // identifier). Check at startup to fail fast.
      for (const auto& [slot_id, dev] : g_this_node_device) {
        if (!dev->cni_pipeline.has_value()) continue;
        if (!dev->cdi_name.has_value()) {
          CRANE_ERROR(
              "GRES {}:{} (slot '{}') has DeviceCniPipeline '{}' set but no "
              "CDI name configured. DeviceCniPipeline requires CDI to extract "
              "device identifier.",
              dev->name, dev->type, slot_id, dev->cni_pipeline.value());
          std::exit(1);
        }
        auto extracted =
            DeviceManager::ExtractCdiDeviceName(dev->cdi_name.value());
        if (!extracted.has_value()) {
          CRANE_ERROR("GRES {}:{} (slot '{}'): {}", dev->name, dev->type,
                      slot_id, extracted.error());
          std::exit(1);
        }
      }
    }

    std::string part_name;
    for (const auto& par : g_config.Partitions) {
      if (par.second.nodes.contains(g_config.CranedIdOfThisNode)) {
        part_name = par.first;
        CRANE_INFO("Found CranedId {} in partition {}",
                   g_config.CranedIdOfThisNode, par.first);
        break;
      }
    }
    if (part_name.empty()) {
      CRANE_ERROR("CranedId {} doesn't belong to any partition",
                  g_config.CranedIdOfThisNode);
      std::exit(1);
    }

    CRANE_INFO("CranedId of this machine: {}", g_config.CranedIdOfThisNode);
  }

  if (auto numa_nodes = util::os::GetNumaTopology(); numa_nodes) {
    g_config.node_topo_info.numa_nodes = std::move(*numa_nodes);
  } else {
    CRANE_WARN("NUMA topology is unavailable: {}", numa_nodes.error());
  }
  auto& meta = g_config.CranedMeta;
  if (bool ok = util::os::GetSystemReleaseInfo(&meta.SysInfo); !ok) {
    CRANE_ERROR("Error when get system release info");
  } else if (g_config.Container.Enabled &&
             g_config.Container.UserNsEnabledByDefault) {
    auto kernel_version =
        util::os::ParseKernelReleaseMajorMinor(meta.SysInfo.release);
    if (kernel_version.has_value()) {
      const auto [major, minor] = kernel_version.value();
      if (major < kUserNsMinKernelMajor ||
          (major == kUserNsMinKernelMajor && minor < kUserNsMinKernelMinor)) {
        CRANE_ERROR(
            "Container.UserNsEnabledByDefault is true, but current kernel "
            "version '{}' is lower than {}.{}. UserNS may be unavailable and "
            "Rootless container startup may fail. Administrators should "
            "upgrade the kernel or set Container.UserNsEnabledByDefault to "
            "false before running container workloads.",
            meta.SysInfo.release, kUserNsMinKernelMajor, kUserNsMinKernelMinor);
      }
    }
  }

  g_config.CranedMeta.CranedStartTime = absl::Now();
  g_config.CranedMeta.SystemBootTime = util::os::GetSystemBootTime();
  g_config.CranedMeta.NetworkInterfaces = crane::GetNetworkInterfaces();
}

void CreateRequiredDirectories() {
  bool ok;
  auto result =
      util::os::EnsureServiceDirectory(g_config.CranedScriptDir, 0755);
  if (!result) {
    CRANE_ERROR("Failed to secure script directory {}: {}",
                g_config.CranedScriptDir, result.error().message());
    std::exit(1);
  }
  // Protect historical supervisor logs even before the first new step starts.
  result = util::os::EnsureServiceDirectory(g_config.Supervisor.LogDir, 0700);
  if (!result) {
    CRANE_ERROR("Failed to secure supervisor log directory {}: {}",
                g_config.Supervisor.LogDir, result.error().message());
    std::exit(1);
  }

  ok = util::os::CreateFolders(g_config.CraneBaseDir /
                               kDefaultSupervisorUnixSockDir);
  if (!ok) std::exit(1);

  ok = util::os::CreateFoldersForFile(g_config.CranedLogFile);
  if (!ok) std::exit(1);

  if (g_config.Container.Enabled) {
    const auto pod_dir = g_config.CraneBaseDir / kDefaultPodStateDir;
    result = util::os::EnsureServiceDirectory(pod_dir, 0700);
    if (!result) {
      CRANE_ERROR("Failed to secure pod state directory {}: {}", pod_dir,
                  result.error().message());
      std::exit(1);
    }
  }
}

void Recover(const crane::grpc::ConfigureCranedRequest& config_from_ctld) {
  // FIXME: Ctld cancel job after Configure Request sent, will keep invalid jobs
  // FIXME: Add API InitAndRetryToRecoverJobs(Expected Job List) -> Result
  using Craned::SupervisorStub;
  std::map<job_id_t, std::set<step_id_t>> ctld_step_ids;

  for (const auto& [job_id, job_steps] : config_from_ctld.job_steps()) {
    ctld_step_ids[job_id] =
        job_steps.steps() | std::views::keys | std::ranges::to<std::set>();
  }

  CRANE_DEBUG("CraneCtld claimed [{}] are running on this node.",
              util::JobStepsToString(ctld_step_ids));

  CraneExpected<absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                                    SupervisorStub::SupervisorRecoverInfo>>
      steps = SupervisorStub::InitAndGetRecoveredMap();

  absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                      SupervisorStub::SupervisorRecoverInfo>
      step_supv_map;
  if (steps.has_value()) step_supv_map = steps.value();

  // All job ids from supervisor
  std::map<job_id_t, std::set<step_id_t>> supv_step_ids;
  for (const auto& [job_id, step_id] : step_supv_map | std::views::keys) {
    supv_step_ids[job_id].emplace(step_id);
  }

  if (!supv_step_ids.empty()) {
    CRANE_TRACE("[Supervisor] step [{}] still running.",
                util::JobStepsToString(supv_step_ids));
  }

  /* Filter valid job/steps (Intersection of job/steps form ctld/supervisor) */
  auto supv_jobs =
      supv_step_ids | std::views::keys | std::ranges::to<std::set<job_id_t>>();
  auto ctld_jobs =
      ctld_step_ids | std::views::keys | std::ranges::to<std::set<job_id_t>>();
  std::set<job_id_t> lost_jobs;
  std::set<job_id_t> valid_jobs;
  std::ranges::set_difference(ctld_jobs, supv_jobs,
                              std::inserter(lost_jobs, lost_jobs.end()));
  std::ranges::set_intersection(ctld_jobs, supv_jobs,
                                std::inserter(valid_jobs, valid_jobs.end()));
  CRANE_INFO("Job [{}] is lost when craned down. Valid jobs [{}].",
             absl::StrJoin(lost_jobs, ","), absl::StrJoin(valid_jobs, ","));

  std::unordered_map<job_id_t, std::set<step_id_t>> lost_steps{};
  std::unordered_map<job_id_t, std::set<step_id_t>> invalid_steps{};
  std::unordered_map<job_id_t, std::set<step_id_t>> valid_steps{};
  for (auto job_id : valid_jobs) {
    const auto& ctld_steps = ctld_step_ids.at(job_id);
    const auto& craned_steps = supv_step_ids.at(job_id);
    std::ranges::set_difference(
        ctld_steps, craned_steps,
        std::inserter(lost_steps[job_id], lost_steps[job_id].end()));
    std::ranges::set_difference(
        craned_steps, ctld_steps,
        std::inserter(invalid_steps[job_id], invalid_steps[job_id].end()));
    std::ranges::set_intersection(
        craned_steps, ctld_steps,
        std::inserter(valid_steps[job_id], valid_steps[job_id].end()));
  }

  // For lost jobs, all steps are lost
  for (auto job_id : lost_jobs) {
    lost_steps[job_id].merge(ctld_step_ids.at(job_id));
  }
  CRANE_INFO("Step [{}] is lost when craned down. Valid steps [{}].",
             util::JobStepsToString(lost_steps),
             util::JobStepsToString(valid_steps));

  /******************* Recover all JobInD and StepInstance *******************/
  absl::flat_hash_map<std::pair<job_id_t, step_id_t>,
                      std::unique_ptr<StepInstance>>
      step_map;
  step_map.reserve(supv_step_ids.size());

  for (const auto& [job_id, job_steps] : valid_steps) {
    const auto& proto_job_steps = config_from_ctld.job_steps().at(job_id);
    for (const auto& step_id : job_steps) {
      auto& [pid, status, stub] =
          step_supv_map.at(std::make_pair(job_id, step_id));
      auto step_inst = std::make_unique<StepInstance>(
          proto_job_steps.steps().at(step_id), pid, status, stub);
      step_map.emplace(std::make_pair(job_id, step_id), std::move(step_inst));
    }
  }

  std::unordered_map<job_id_t, JobInD> job_map;
  job_map.reserve(valid_jobs.size());
  for (const auto& job_id : valid_jobs) {
    const auto& proto_job_steps = config_from_ctld.job_steps().at(job_id);
    JobInD job_in_d{proto_job_steps.job()};
    const bool want_suspended =
        proto_job_steps.has_job_suspended() && proto_job_steps.job_suspended();
    job_in_d.suspended = want_suspended;
    job_map.emplace(job_id, std::move(job_in_d));
  }

  // Shared allocations without a surviving supervisor remain cleanup owners.
  for (const auto& [job_id, job_steps] : lost_steps) {
    const auto& persisted = config_from_ctld.job_steps().at(job_id);
    for (const auto step_id : job_steps) {
      const auto& spec = persisted.steps().at(step_id);
      if (spec.res().shared_devices().empty()) continue;
      auto step = std::make_unique<StepInstance>(
          spec, 0, crane::grpc::JobStatus::Completing, nullptr);
      ResourceInNodeV3 resource(persisted.job().res());
      step->job_path_info =
          CgroupManager::MakeCgroupPathInfo(job_id, resource.GetCpuSet());
      step->cg_str = CgroupManager::CgroupStrByStepId(
          step->job_path_info.cg_str, step_id, StepSubgroup::System);
      step_map[std::make_pair(job_id, step_id)] = std::move(step);
      job_map.try_emplace(job_id, persisted.job());
    }
  }

  /******************* Recover job cgroup info *******************/
  RecoverCgForJobSteps(job_map, step_map);

  g_job_mgr->Recover(std::move(job_map), std::move(step_map));

  if (!invalid_steps.empty()) {
    CRANE_INFO("[Supervisor] step [{}] is not recorded in Ctld.",
               util::JobStepsToString(invalid_steps));
  }
  g_server->MarkSupervisorAsRecovered();
}

void GlobalVariableInit() {
  CreateRequiredDirectories();

  // Mask SIGPIPE to prevent Craned from crushing due to
  // SIGPIPE while communicating with spawned job processes.
  signal(SIGPIPE, SIG_IGN);

  PasswordEntry::InitializeEntrySize();

  // It is always ok to create thread pool first.
  {
    uint32_t pool_size = g_config.CranedConf.ThreadPoolSize > 0
                             ? g_config.CranedConf.ThreadPoolSize
                             : std::thread::hardware_concurrency();
    CRANE_INFO("Craned thread pool size: {}", pool_size);
    g_thread_pool = std::make_unique<BS::thread_pool>(
        pool_size, [] { util::SetCurrentThreadName("BsThreadPool"); });
  }

  using CgConstant::Controller;
  CgroupManager::ConfigureCgroupV2FastPath(
      g_config.CranedConf.CgroupV2FastPath);
  CgroupManager::ConfigureCgroupV2CleanupMode(
      g_config.CranedConf.CgroupV2CleanupMode);
  CgroupManager::ConfigurePidsMaxPerCpu(g_config.CranedConf.PidsMaxPerCpu);
  CgroupManager::ConfigureSwapPolicy({
      .constrain_swap_space = g_config.CranedConf.ConstrainSwapSpace,
      .allowed_swap_space_percent = g_config.CranedConf.AllowedSwapSpace,
  });
  CgroupManager::Init(StrToLogLevel(g_config.CranedDebugLevel).value());
  CgroupManager::shard_failure_marker =
      g_config.CraneBaseDir / "shard-launch-blocked";
  CgroupManager::shard_snapshot_validator = [](const auto& resource) {
    auto valid = DeviceManager::ValidateSharedAllocation(resource);
    if (!valid) CRANE_ERROR("{}", valid.error());
    return valid.has_value();
  };
  CgroupManager::shard_failure_handler = [](const std::string& reason) {
    return g_ctld_client && g_ctld_client->UpdateNodeDrainState(true, reason);
  };
  if (g_config.CranedConf.ConstrainDeviceMemory && !CgroupManager::IsCgV2()) {
    CRANE_ERROR("ConstrainDeviceMemory requires cgroup v2; v1 is unsupported");
    std::exit(1);
  }
  CgroupManager::ConfigureCgroupOpConcurrency(
      g_config.CranedConf.CgroupOpConcurrency);
  if (g_config.Container.Enabled && CgroupManager::GetCgroupVersion() !=
                                        CgConstant::CgroupVersion::CGROUP_V2) {
    CRANE_ERROR(
        "Container host prerequisite check failed: container feature requires "
        "host cgroup v2 (unified hierarchy); cgroup v1 and hybrid modes are "
        "unsupported when Container.Enabled is true.");
    std::exit(1);
  }
  if (CgroupManager::GetCgroupVersion() ==
          CgConstant::CgroupVersion::CGROUP_V1 &&
      (!CgroupManager::IsMounted(Controller::CPU_CONTROLLER) ||
       !CgroupManager::IsMounted(Controller::MEMORY_CONTROLLER) ||
       !CgroupManager::IsMounted(Controller::DEVICES_CONTROLLER) ||
       !CgroupManager::IsMounted(Controller::BLOCK_CONTROLLER))) {
    CRANE_ERROR(
        "Failed to initialize cpu,memory,devices,block cgroups controller.");
    std::exit(1);
  }
  if (CgroupManager::GetCgroupVersion() ==
          CgConstant::CgroupVersion::CGROUP_V2 &&
      (!CgroupManager::IsMounted(Controller::CPU_CONTROLLER_V2) ||
       !CgroupManager::IsMounted(Controller::MEMORY_CONTROLLER_V2) ||
       !CgroupManager::IsMounted(Controller::IO_CONTROLLER_V2))) {
    CRANE_ERROR("Failed to initialize cpu,memory,IO cgroups controller.");
    std::exit(1);
  }

#ifdef CRANE_ENABLE_BPF
  if (!CgroupManager::InitializeDeviceControl()) std::exit(1);
#endif

  if (!g_config.FutureMode && g_config.CranedConf.ConstrainDeviceMemory) {
    const auto root = Craned::Common::CgConstant::kSystemCgPathPrefix;
    if (!Craned::Common::CgroupV2FsBackend::PrepareDmemAncestors(
            root, root / Craned::Common::CgConstant::kRootCgNamePrefix)) {
      for (auto& [slot, device] : Craned::Common::g_this_node_shared_devices) {
        if (device.discovery_state() != crane::grpc::SHARED_DEVICE_USABLE)
          continue;
        device.set_discovery_state(crane::grpc::SHARED_DEVICE_NONE);
        device.set_reason(
            "dmem controller unavailable or ancestor subtree is not writable");
      }
      g_config.CranedRes.at(g_config.CranedIdOfThisNode)->GetSharedDevices() =
          Craned::Common::g_this_node_shared_devices;
    }
  }

  g_config.CpuAffinityMaskBytes = ProbeCpuAffinityMaskBytes_();

  // Initialize CPU pool (overflow cgroup and pool state). FUTURE resources are
  // initialized when Configure assigns the identity.
  if (!g_config.FutureMode) {
    auto node_res = g_config.CranedRes.at(g_config.CranedIdOfThisNode);
    if (!CgroupManager::InitCpuPool(node_res->GetCpuSet().core_ids)) {
      CRANE_ERROR("Failed to initialize CPU pool.");
      std::exit(1);
    }
  }

  // If Container is enabled, verify CRI runtime compatibility.
  if (g_config.Container.Enabled) {
    g_cri_client = std::make_unique<cri::CriClient>();
    g_cri_client->InitChannelAndStub(
        g_config.Container.RuntimeEndpoint, g_config.Container.ImageEndpoint,
        {.request_timeout = g_config.Container.CriRequestTimeout,
         .image_pulling_timeout = g_config.Container.ImagePullingTimeout});

    if (auto runtime_ok = g_cri_client->CheckRuntimeCompatibility();
        !runtime_ok.has_value()) {
      CRANE_ERROR("Container runtime compatibility check failed: {}",
                  runtime_ok.error().description());
      std::exit(1);
    }
  }

  g_server = std::make_unique<Craned::CranedServer>(g_config.ListenConf);

  g_job_mgr = std::make_unique<Craned::JobManager>();

  g_ctld_client_sm = std::make_unique<Craned::CtldClientStateMachine>();
  g_ctld_client = std::make_unique<Craned::CtldClient>();

  g_ctld_client_sm->AddActionConfigureCb(
      [](const Craned::CtldClientStateMachine::ConfigureArg& arg) {
        if (arg.req.has_trace_config()) {
          auto applied_config =
              crane::ApplyRuntimeTraceConfig(arg.req.trace_config());
          g_config.Tracing.Enabled = applied_config.enabled;
          g_config.Tracing.Level = applied_config.runtime_level;
          if (applied_config.clamped) {
            CRANE_WARN(
                "Tracing runtime level {} exceeds compiled max level {}; "
                "effective level is {}.",
                crane::TraceLevelToString(applied_config.runtime_level),
                crane::TraceLevelToString(applied_config.compiled_max_level),
                crane::TraceLevelToString(applied_config.effective_level));
          }
        }
        if (arg.req.shard_launch_blocked())
          CgroupManager::SetShardLaunchBlockedFromController();
        // Recover jobs and steps
        // Status synchronization is handled in CtldClient.cpp
        Recover(arg.req);
      },
      Craned::CallbackInvokeMode::SYNC, true);

  g_ctld_client->Init();

  g_ctld_client->InitGrpcChannel(g_config.ControlMachineAddr,
                                 g_config.ControlMachine);

  if (g_config.Plugin.Enabled) {
    CRANE_INFO("[Plugin] Plugin module is enabled.");
    g_plugin_client = std::make_unique<plugin::PluginClient>();
    g_plugin_client->InitChannelAndStub(
        g_config.Plugin.PlugindSockPath,
        g_config.Plugin.TraceHookMaxRequestBytes);
  }

#ifdef CRANE_ENABLE_TRACING
  if (g_config.Plugin.Enabled && g_plugin_client) {
    auto exporter =
        std::make_unique<crane::CraneSpanExporter>(*g_plugin_client);
    crane::TracerManager::GetInstance().Initialize(
        fmt::format("Craned@{}", g_config.Hostname), std::move(exporter));
  } else {
    crane::TracerManager::GetInstance().Initialize(
        fmt::format("Craned@{}", g_config.Hostname));
  }
  auto trace_config = crane::ApplyRuntimeTraceConfig(g_config.Tracing.Enabled,
                                                     g_config.Tracing.Level);
  if (trace_config.clamped) {
    CRANE_WARN(
        "Tracing runtime level {} exceeds compiled max level {}; effective "
        "level is {}.",
        crane::TraceLevelToString(trace_config.runtime_level),
        crane::TraceLevelToString(trace_config.compiled_max_level),
        crane::TraceLevelToString(trace_config.effective_level));
  }
#endif

  g_craned_for_pam_server =
      std::make_unique<Craned::CranedForPamServer>(g_config.ListenConf);

  g_job_mgr->Start([] {
    g_ctld_client_sm->StopRegistration();
    g_server->Shutdown();
    g_craned_for_pam_server->Shutdown();
    CRANE_INFO("Grpc Server Shutdown() was called.");
  });

  // Make sure all grpc server is ready to receive requests.
  std::this_thread::sleep_for(1000ms);
}

void WaitForStopAndDoGvarFini() {
  /*
   * JobMgr is ending
   * g_server and g_craned_for_pam_server Shutdown() called
   */
  g_server->Wait();

  g_craned_for_pam_server->Wait();
  g_job_mgr->Wait();
  g_ctld_client_sm->WaitForConfigCleanups();
  g_ctld_client_sm->Shutdown();

  // Let queued callbacks finish reporting step status before the final send.
  g_thread_pool->wait();
  g_ctld_client->Shutdown();
  g_ctld_client->Wait();

  g_server.reset();
  g_craned_for_pam_server.reset();
  g_cri_client.reset();
  g_job_mgr.reset();

  g_ctld_client.reset();
  // After ctld client destroyed, it is ok to destroy ctld client state machine
  g_ctld_client_sm.reset();

  g_thread_pool.reset();

  if (g_plugin_client) g_plugin_client->Shutdown();
#ifdef CRANE_ENABLE_TRACING
  crane::TracerManager::GetInstance().Shutdown();
#endif
  // Plugin client must be destroyed after the thread pool.
  // It may be called in the thread pool.
  g_plugin_client.reset();

  CgroupManager::ShutdownCpuPool();
  CgroupManager::ShutdownCgroupV2FastPath();

  std::exit(0);
}

void StartServer() {
  constexpr uint64_t file_max = 640000;
  if (!util::os::SetMaxFileDescriptorNumber(file_max)) {
    CRANE_ERROR("Unable to set file descriptor limits to {}", file_max);
    std::exit(1);
  }

  GlobalVariableInit();

  util::os::CheckProxyEnvironmentVariable();

  g_ctld_client->StartGrpcCtldConnection();

  WaitForStopAndDoGvarFini();
}

void StartDaemon() {
  /* Our process ID and Session ID */
  pid_t pid, sid;

  /* Fork off the parent process */
  pid = fork();
  if (pid < 0) {
    CRANE_ERROR("Error: fork()");
    exit(1);
  }
  /* If we got a good PID, then
     we can exit the parent process. */
  if (pid > 0) {
    exit(0);
  }

  /* Change the file mode mask */
  umask(0);

  /* Open any logs here */

  /* Create a new SID for the child process */
  sid = setsid();
  if (sid < 0) {
    /* Log the failure */
    CRANE_ERROR("Error: setsid()");
    exit(1);
  }

  /* Change the current working directory */
  if ((chdir("/")) < 0) {
    CRANE_ERROR("Error: chdir()");
    /* Log the failure */
    exit(1);
  }

  /* Close out the standard file descriptors */
  close(STDIN_FILENO);
  close(STDOUT_FILENO);
  close(STDERR_FILENO);

  /* Daemon-specific initialization goes here */
  StartServer();

  exit(EXIT_SUCCESS);
}

void CheckSingleton() {
  bool ok = util::os::CreateFoldersForFile(g_config.CranedMutexFilePath);
  if (!ok) std::exit(1);

  int pid_file =
      open(g_config.CranedMutexFilePath.c_str(), O_CREAT | O_RDWR, 0666);
  int rc = flock(pid_file, LOCK_EX | LOCK_NB);
  if (rc) {
    if (EWOULDBLOCK == errno) {
      CRANE_CRITICAL("There is another Craned instance running. Exiting...");
      std::exit(1);
    } else {
      CRANE_CRITICAL("Failed to lock {}: {}. Exiting...",
                     g_config.CranedMutexFilePath, strerror(errno));
      std::exit(1);
    }
  }
}

void InstallStackTraceHooks() {
  static backward::SignalHandling sh;
  if (!sh.loaded()) {
    CRANE_ERROR("Failed to install stacktrace hooks.");
    std::exit(1);
  }
}

int main(int argc, char** argv) {
  // If config parsing fails, this function will not return and will call
  // std::exit(1) instead.
  ParseConfig(argc, argv);
  CheckSingleton();
  InstallStackTraceHooks();

  if (g_config.CranedForeground)
    StartServer();
  else
    StartDaemon();

  return 0;
}
