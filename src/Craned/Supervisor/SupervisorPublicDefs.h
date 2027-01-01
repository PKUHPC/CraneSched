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

#include "PreCompiledHeader.h"
// Precompiled header comes first

#include <unordered_map>

#include "CgroupManager.h"
#include "CommonPublicDefs.h"
#include "crane/CriClient.h"
#include "crane/TracerManager.h"
#include "crane/Tracing.h"

namespace Craned::Supervisor {

using Common::CgroupManager;
using Common::EnvMap;

using StepToSupv = crane::grpc::StepToD;
using StepStatus = crane::grpc::JobStatus;
struct TaskStatusChangeQueueElem {
  task_id_t task_id{};
  crane::grpc::JobStatus new_status{};
  uint32_t exit_code{};
  std::optional<std::string> reason;
};

struct Config {
#ifdef CRANE_ENABLE_BPF
  Common::ManagedDeviceIndicesBySlot managed_device_indices_by_slot;
#endif
  struct CforedListenConf {
    struct TlsCertConfig {
      bool Enabled{false};
      TlsCertificates TlsCerts;
      std::string CaFilePath;
      std::string CaContent;
      std::string DomainSuffix;
    };
    TlsCertConfig TlsConfig;
  };
  CforedListenConf CforedListenConf;

  struct ContainerConfig {
    bool Enabled{false};
    std::filesystem::path RuntimeEndpoint;
    std::filesystem::path ImageEndpoint;
    std::chrono::seconds CriRequestTimeout{cri::kCriDefaultReqTimeout};
    std::chrono::seconds ImagePullingTimeout{
        cri::kCriDefaultImagePullingTimeout};

    struct DnsConfig {
      std::string ClusterDomain{"cluster.local"};
      std::vector<std::string> Servers{"127.0.0.1"};
      std::vector<std::string> Searches;
      std::vector<std::string> Options;
    };
    DnsConfig Dns;

    struct BindFsConfig {
      bool Enabled{false};
      std::filesystem::path BindfsBinary{"bindfs"};
      std::filesystem::path FusermountBinary{"fusermount3"};
      std::filesystem::path MountBaseDir{"/mnt/crane"};
    };
    BindFsConfig BindFs;
    struct SubIdConfig {
      struct Mapping {
        uint64_t Id{0};
        uint64_t IdCount{0};
        uint64_t SubIdStart{0};
        uint64_t SubIdSize{0};
      };

      bool Managed{false};
      std::vector<Mapping> UidMappings;
      std::vector<Mapping> GidMappings;
    };
    SubIdConfig SubId;
  };
  ContainerConfig Container;

  struct PluginConfig {
    bool Enabled{false};
    std::string PlugindSockPath;
  };
  PluginConfig Plugin;

  struct TracingConfig {
    bool Enabled{false};
    crane::TraceLevel Level{crane::TraceLevel::Debug};
    std::string Traceparent;
  };
  TracingConfig Tracing;

  bool CompressedRpc{};

  std::string SupervisorDebugLevel;

  std::filesystem::path CraneBaseDir;
  std::filesystem::path CraneScriptDir;
  std::filesystem::path CranedUnixSocketPath;

  // Only for debugging
  std::filesystem::path SupervisorLogFile;
  uint64_t SupervisorMaxLogFileSize{kDefaultSupervisorMaxLogFileSize};
  uint64_t SupervisorMaxLogFileNum;
  uint32_t ThreadPoolSize{kDefaultSupervisorThreadPoolSize};
  uint32_t KillWaitSec{30};
  bool InitiallySuspended{false};
  CranedId CranedIdOfThisNode;
  uint32_t CpuAffinityMaskBytes{};
  std::unordered_map<CranedId, std::string> CranedIdToNodeHostname;
  std::unordered_map<CranedId, std::string> CranedIdToNodeAddr;

  std::filesystem::path SupervisorUnixSockPath;

  job_id_t JobId;
  std::string JobName;
  EnvMap JobEnv;
  step_id_t StepId;
  StepToSupv StepSpec;
  int64_t PreSupervisorElapsedMs{0};
  std::atomic_int TaskCount;

  // Cgroup path of this supervisor (crane system cgroup)
  std::string SupvCgroupPath;

  // Job cgroup str (w/o "crane/" prefix), e.g. "job_1" (v1) or "overflow/job_1"
  // (v2). Used to construct step/task cgroup paths.
  std::string JobCgStr;

  // Cpuset cgroup str for v1 migration, e.g. "overflow" or "" (v2/INT).
  std::string CpusetCgStr;

  struct JobLifecycleHookConfig {
    std::vector<std::string> Prologs;
    std::vector<std::string> Epilogs;
    std::vector<std::string> TaskPrologs;
    std::vector<std::string> TaskEpilogs;
    uint32_t PrologTimeout{0};
    uint32_t EpilogTimeout{0};
    uint32_t PrologEpilogTimeout{0};
    uint64_t MaxOutputSize;
  };

  JobLifecycleHookConfig JobLifecycleHook;

  bool EnableSlurmCompatibleEnv{kDefaultEnableSlurmCompatibleEnv};
};

inline Config g_config;

}  // namespace Craned::Supervisor

inline std::unique_ptr<BS::thread_pool> g_thread_pool;
