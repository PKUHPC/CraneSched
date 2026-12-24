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
#include "SupervisorPublicDefs.h"
// Precompiled header comes first.

#include <google/protobuf/util/delimited_message_util.h>
#include <limits.h>
#include <signal.h>
#include <sys/select.h>
#include <sys/syscall.h>

#include <array>
#include <atomic>
#include <cstring>
#include <cxxopts.hpp>

#include "CranedClient.h"
#include "SupervisorServer.h"
#include "TaskManager.h"
#include "crane/PasswordEntry.h"
#include "crane/PluginClient.h"
#include "crane/String.h"
#include "crane/Tracing.h"
#ifdef CRANE_ENABLE_TRACING
#  include "crane/CraneSpanExporter.h"
#endif

using Craned::Supervisor::g_config;

namespace {

constexpr std::array<std::pair<int, const char*>, 9> kSupervisorCrashSignals = {
    {{SIGBUS, "SIGBUS"},
     {SIGSEGV, "SIGSEGV"},
     {SIGABRT, "SIGABRT"},
     {SIGFPE, "SIGFPE"},
     {SIGILL, "SIGILL"},
     {SIGTRAP, "SIGTRAP"},
     {SIGSYS, "SIGSYS"},
     {SIGXCPU, "SIGXCPU"},
     {SIGXFSZ, "SIGXFSZ"}}};

char g_crash_log_path[PATH_MAX] = {};
uint32_t g_crash_job_id = 0;
uint32_t g_crash_step_id = 0;
std::array<struct sigaction, kSupervisorCrashSignals.size()>
    g_prev_crash_actions = {};
std::atomic<int> g_crash_signal{0};
std::atomic<pid_t> g_crash_tid{0};
static_assert(std::atomic<int>::is_always_lock_free,
              "g_crash_signal must be lock-free for async-signal-safety");
static_assert(std::atomic<pid_t>::is_always_lock_free,
              "g_crash_tid must be lock-free for async-signal-safety");

const char* CrashSignalName(int sig) noexcept {
  for (const auto& [num, name] : kSupervisorCrashSignals) {
    if (num == sig) return name;
  }
  return "UNKNOWN";
}

bool SignalHasFaultAddress(int sig, int si_code) noexcept {
  if (si_code <= 0) return false;
  switch (sig) {
  case SIGBUS:
  case SIGSEGV:
  case SIGILL:
  case SIGFPE:
  case SIGTRAP:
    return true;
  default:
    return false;
  }
}

[[noreturn]] void TerminateWithSignal(int sig) noexcept {
  struct sigaction dfl{};
  dfl.sa_handler = SIG_DFL;
  sigemptyset(&dfl.sa_mask);
  (void)::sigaction(sig, &dfl, nullptr);
  sigset_t unblock;
  sigemptyset(&unblock);
  sigaddset(&unblock, sig);
  (void)::sigprocmask(SIG_UNBLOCK, &unblock, nullptr);
  (void)::raise(sig);
  ::_exit(128 + (sig > 0 ? sig : 1));
}

void AppendStr(char* buf, size_t cap, size_t* pos, const char* s) noexcept {
  if (s == nullptr) return;
  while (*s != '\0' && *pos < cap) buf[(*pos)++] = *s++;
}

void AppendUint(char* buf, size_t cap, size_t* pos, uint64_t val) noexcept {
  char tmp[32];
  size_t n = 0;
  do {
    tmp[n++] = static_cast<char>('0' + (val % 10));
    val /= 10;
  } while (val != 0 && n < sizeof(tmp));
  while (n > 0 && *pos < cap) buf[(*pos)++] = tmp[--n];
}

void AppendInt(char* buf, size_t cap, size_t* pos, int64_t val) noexcept {
  if (val < 0) {
    AppendStr(buf, cap, pos, "-");
    AppendUint(buf, cap, pos,
               static_cast<uint64_t>(-(val + 1)) + static_cast<uint64_t>(1));
    return;
  }
  AppendUint(buf, cap, pos, static_cast<uint64_t>(val));
}

void AppendHex(char* buf, size_t cap, size_t* pos, uintptr_t val) noexcept {
  static constexpr char kHex[] = "0123456789abcdef";
  AppendStr(buf, cap, pos, "0x");
  char tmp[2 * sizeof(uintptr_t)];
  size_t n = 0;
  do {
    tmp[n++] = kHex[val & 0xfU];
    val >>= 4U;
  } while (val != 0 && n < sizeof(tmp));
  while (n > 0 && *pos < cap) buf[(*pos)++] = tmp[--n];
}

void WriteAllAsyncSignalSafe(int fd, const char* buf, size_t len) noexcept {
  size_t written = 0;
  while (written < len) {
    ssize_t rc = ::write(fd, buf + written, len - written);
    if (rc > 0) {
      written += static_cast<size_t>(rc);
    } else if (rc == -1 && errno == EINTR) {
      continue;
    } else {
      break;
    }
  }
}

void SupervisorCrashSignalHandler(int sig, siginfo_t* info, void* ucontext) {
  const pid_t my_tid = static_cast<pid_t>(::syscall(SYS_gettid));
  int first_sig = 0;
  if (!g_crash_signal.compare_exchange_strong(first_sig, sig,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire)) {
    const int exit_sig = first_sig != 0 ? first_sig : sig;
    if (g_crash_tid.load(std::memory_order_acquire) != my_tid) {
      // Another thread is actively writing the crash log; wait briefly so it
      // can finish and terminate the process cleanly.
      for (int i = 0; i < 10; ++i) {
        struct timeval tv{.tv_sec = 0, .tv_usec = 100000};
        (void)::select(0, nullptr, nullptr, nullptr, &tv);
      }
    }
    TerminateWithSignal(exit_sig);
  }
  g_crash_tid.store(my_tid, std::memory_order_release);

  if (g_crash_log_path[0] != '\0') {
    int fd =
        ::open(g_crash_log_path,
               O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd >= 0) {
      char line[256];
      size_t pos = 0;
      AppendStr(line, sizeof(line), &pos, "[csupervisor crash] pid=");
      AppendInt(line, sizeof(line), &pos, ::getpid());
      AppendStr(line, sizeof(line), &pos, " job=");
      AppendUint(line, sizeof(line), &pos, g_crash_job_id);
      AppendStr(line, sizeof(line), &pos, " step=");
      AppendUint(line, sizeof(line), &pos, g_crash_step_id);
      AppendStr(line, sizeof(line), &pos, " signal=");
      AppendInt(line, sizeof(line), &pos, sig);
      AppendStr(line, sizeof(line), &pos, " (");
      AppendStr(line, sizeof(line), &pos, CrashSignalName(sig));
      AppendStr(line, sizeof(line), &pos, ")");
      if (info != nullptr) {
        AppendStr(line, sizeof(line), &pos, " si_code=");
        AppendInt(line, sizeof(line), &pos, info->si_code);
        if (SignalHasFaultAddress(sig, info->si_code)) {
          AppendStr(line, sizeof(line), &pos, " si_addr=");
          AppendHex(line, sizeof(line), &pos,
                    reinterpret_cast<uintptr_t>(info->si_addr));
        } else if (info->si_code <= 0) {
          AppendStr(line, sizeof(line), &pos, " si_pid=");
          AppendInt(line, sizeof(line), &pos, info->si_pid);
          AppendStr(line, sizeof(line), &pos, " si_uid=");
          AppendUint(line, sizeof(line), &pos, info->si_uid);
        }
      }
      AppendStr(line, sizeof(line), &pos, "\n");
      WriteAllAsyncSignalSafe(fd, line, pos);
      if (fd != STDERR_FILENO) {
        (void)::dup3(fd, STDERR_FILENO, O_CLOEXEC);
        ::close(fd);
      }
    }
  }

  for (size_t i = 0; i < kSupervisorCrashSignals.size(); ++i) {
    if (kSupervisorCrashSignals[i].first != sig) continue;
    const auto& prev = g_prev_crash_actions[i];
    if ((prev.sa_flags & SA_SIGINFO) != 0 && prev.sa_sigaction != nullptr) {
      prev.sa_sigaction(sig, info, ucontext);
      break;
    }
    if ((prev.sa_flags & SA_SIGINFO) == 0 && prev.sa_handler != nullptr &&
        prev.sa_handler != SIG_DFL && prev.sa_handler != SIG_IGN) {
      prev.sa_handler(sig);
      break;
    }
    break;
  }

  TerminateWithSignal(sig);
}

}  // namespace

int InitFromStdin(int argc, char** argv) {
  auto supervisor_start_time = std::chrono::system_clock::now();
  cxxopts::Options options("CSupervisor");

  // clang-format off
  options.add_options()
      ("v,version", "Display version information")
      ("h,help", "Display help for CSupervisor")
      ("i,input-fd",
        "Input file descriptor for supervisor(For internal use only)",cxxopts::value<int>())
      ("o,output-fd",
        "Output file descriptor for supervisor(For internal use only)",cxxopts::value<int>())
      ;
  // clang-format on

  cxxopts::ParseResult parsed_args;
  try {
    parsed_args = options.parse(argc, argv);
  } catch (cxxopts::OptionException& e) {
    fmt::print(stderr, "{}\n{}", e.what(), options.help());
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

  int grpc_input_fd = -1;
  int grpc_output_fd = -1;
  if (parsed_args.count("input-fd") > 0) {
    grpc_input_fd = parsed_args["input-fd"].as<int>();
  } else {
    fmt::print(stderr, "Input fd is required.\n");
    std::exit(1);
  }
  if (parsed_args.count("output-fd") > 0) {
    grpc_output_fd = parsed_args["output-fd"].as<int>();
  } else {
    fmt::print(stderr, "Output fd is required.\n");
    std::exit(1);
  }

  using google::protobuf::io::FileInputStream;
  using google::protobuf::util::ParseDelimitedFromZeroCopyStream;

  auto istream = FileInputStream(grpc_input_fd);
  crane::grpc::supervisor::InitSupervisorRequest msg;
  auto ok = ParseDelimitedFromZeroCopyStream(&msg, &istream, nullptr);
  if (!ok) {
    fmt::print(stderr,
               "[Supervisor pid#{}] Failed to recv message from Craned with "
               "input fd {},output fd{}.\n",
               getpid(), grpc_input_fd, grpc_output_fd);
    std::abort();
  }
  close(grpc_input_fd);
  auto recv_init_msg_time = std::chrono::system_clock::now();

  g_config.JobId = msg.job_id();
  g_config.JobName = msg.job_name();
  g_config.StepId = msg.step_id();
  g_config.StepSpec = msg.step_spec();
#ifdef CRANE_ENABLE_BPF
  for (const auto& [slot, entry] : msg.bpf_device_indices()) {
    g_config.managed_device_indices_by_slot[slot] =
        std::vector<uint32_t>(entry.indices().begin(), entry.indices().end());
  }
#endif
  g_config.CranedIdOfThisNode = msg.craned_id();
  g_config.CpuAffinityMaskBytes = msg.cpu_affinity_mask_bytes();
  g_config.CranedIdToNodeHostname.insert(
      msg.craned_id_to_node_hostname().begin(),
      msg.craned_id_to_node_hostname().end());
  g_config.CranedIdToNodeAddr.insert(msg.craned_id_to_node_addr().begin(),
                                     msg.craned_id_to_node_addr().end());
  g_config.TaskCount = 1;
  g_config.SupervisorDebugLevel = msg.debug_level();
  g_config.CranedUnixSocketPath = msg.craned_unix_socket_path();
  g_config.CraneBaseDir = msg.crane_base_dir();
  g_config.CraneScriptDir = msg.crane_script_dir();
  g_config.CforedListenConf.TlsConfig.Enabled =
      msg.cfored_listen_conf().use_tls();
  g_config.CforedListenConf.TlsConfig.TlsCerts.CertContent =
      msg.cfored_listen_conf().tls_certs().cert_content();
  g_config.CforedListenConf.TlsConfig.CaContent =
      msg.cfored_listen_conf().tls_certs().ca_content();
  g_config.CforedListenConf.TlsConfig.TlsCerts.KeyContent =
      msg.cfored_listen_conf().tls_certs().key_content();
  g_config.CforedListenConf.TlsConfig.DomainSuffix =
      msg.cfored_listen_conf().domain_suffix();

  // Environment from JobManager
  g_config.JobEnv.clear();
  for (const auto& [key, value] : msg.env()) {
    g_config.JobEnv.emplace(key, value);
  }

  // Cgroup path of this supervisor (crane system cgroup)
  g_config.SupvCgroupPath = msg.supv_cgroup_path();

  // Job cgroup path info from craned (no fragile path parsing needed)
  g_config.JobCgStr = msg.job_cg_str();
  g_config.CpusetCgStr = msg.cpuset_cg_str();

  // Container config
  g_config.Container.Enabled = msg.has_container_config();
  if (g_config.Container.Enabled) {
    g_config.Container.RuntimeEndpoint =
        msg.container_config().runtime_endpoint();
    g_config.Container.ImageEndpoint = msg.container_config().image_endpoint();
    if (msg.container_config().has_cri_request_timeout_seconds()) {
      g_config.Container.CriRequestTimeout = std::chrono::seconds(
          msg.container_config().cri_request_timeout_seconds());
    }
    if (msg.container_config().has_pull_timeout_sec()) {
      g_config.Container.ImagePullingTimeout =
          std::chrono::seconds(msg.container_config().pull_timeout_sec());
    }
    if (!cri::CriClientConfig{g_config.Container.CriRequestTimeout,
                              g_config.Container.ImagePullingTimeout}
             .IsValid()) {
      CRANE_ERROR("Invalid CRI timeout configuration received from Craned.");
      std::exit(1);
    }

    if (msg.container_config().has_dns_config()) {
      const auto& dc = msg.container_config().dns_config();
      g_config.Container.Dns.ClusterDomain =
          util::NormalizeClusterDomain(dc.cluster_domain());
      g_config.Container.Dns.Servers.assign(dc.servers().begin(),
                                            dc.servers().end());
      g_config.Container.Dns.Searches.assign(dc.searches().begin(),
                                             dc.searches().end());
      g_config.Container.Dns.Options.assign(dc.options().begin(),
                                            dc.options().end());
    }

    g_config.Container.BindFs.Enabled = msg.container_config().has_bindfs();
    if (g_config.Container.BindFs.Enabled) {
      const auto& bindfs_conf = msg.container_config().bindfs();
      g_config.Container.BindFs.BindfsBinary = bindfs_conf.bindfs_binary();
      g_config.Container.BindFs.FusermountBinary =
          bindfs_conf.fusermount_binary();
      g_config.Container.BindFs.MountBaseDir = bindfs_conf.mount_base_dir();
    }
    if (msg.container_config().has_subid()) {
      const auto& subid_conf = msg.container_config().subid();
      g_config.Container.SubId.Managed = subid_conf.managed();
      g_config.Container.SubId.UidMappings.clear();
      g_config.Container.SubId.UidMappings.reserve(
          subid_conf.uid_mappings_size());
      for (const auto& mapping : subid_conf.uid_mappings()) {
        g_config.Container.SubId.UidMappings.push_back({
            .Id = mapping.id(),
            .IdCount = mapping.id_count(),
            .SubIdStart = mapping.subid_start(),
            .SubIdSize = mapping.subid_size(),
        });
      }
      g_config.Container.SubId.GidMappings.clear();
      g_config.Container.SubId.GidMappings.reserve(
          subid_conf.gid_mappings_size());
      for (const auto& mapping : subid_conf.gid_mappings()) {
        g_config.Container.SubId.GidMappings.push_back({
            .Id = mapping.id(),
            .IdCount = mapping.id_count(),
            .SubIdStart = mapping.subid_start(),
            .SubIdSize = mapping.subid_size(),
        });
      }
    }
  }

  // Plugin config
  g_config.Plugin.Enabled = msg.has_plugin_config();
  if (g_config.Plugin.Enabled)
    g_config.Plugin.PlugindSockPath = msg.plugin_config().socket_path();

  // Tracing config
  g_config.Tracing.Enabled = msg.tracing_enabled();
  g_config.Tracing.Level = msg.trace_level().empty()
                               ? crane::TraceLevel::Debug
                               : crane::TraceLevelFromString(msg.trace_level());
  g_config.Tracing.Traceparent = msg.traceparent();

  g_config.SupervisorLogFile =
      std::filesystem::path(msg.log_dir()) /
      fmt::format("{}.{}.log", g_config.JobId, g_config.StepId);
  const std::string crash_log_path =
      (std::filesystem::path(msg.log_dir()) /
       fmt::format("{}.{}.crash.log", g_config.JobId, g_config.StepId))
          .string();
  if (crash_log_path.size() < sizeof(g_crash_log_path)) {
    std::memcpy(g_crash_log_path, crash_log_path.c_str(),
                crash_log_path.size() + 1);
  }
  g_crash_job_id = g_config.JobId;
  g_crash_step_id = g_config.StepId;
  g_config.SupervisorMaxLogFileSize = msg.max_log_file_size();
  g_config.SupervisorMaxLogFileNum = msg.max_log_file_num();
  g_config.SupervisorUnixSockPath =
      g_config.CraneBaseDir / kDefaultSupervisorUnixSockDir /
      fmt::format("step_{}.{}.sock", g_config.JobId, g_config.StepId);

  if (msg.has_job_lifecycle_hook_config()) {
    g_config.JobLifecycleHook.TaskPrologs.reserve(
        msg.job_lifecycle_hook_config().task_prologs_size());
    for (const auto& task_prolog :
         msg.job_lifecycle_hook_config().task_prologs()) {
      g_config.JobLifecycleHook.TaskPrologs.emplace_back(task_prolog);
    }
    g_config.JobLifecycleHook.TaskEpilogs.reserve(
        msg.job_lifecycle_hook_config().task_epilogs_size());
    for (const auto& task_epilog :
         msg.job_lifecycle_hook_config().task_epilogs()) {
      g_config.JobLifecycleHook.TaskEpilogs.emplace_back(task_epilog);
    }

    g_config.JobLifecycleHook.Prologs.reserve(
        msg.job_lifecycle_hook_config().prologs_size());
    for (const auto& prolog : msg.job_lifecycle_hook_config().prologs()) {
      g_config.JobLifecycleHook.Prologs.emplace_back(prolog);
    }
    g_config.JobLifecycleHook.Epilogs.reserve(
        msg.job_lifecycle_hook_config().epilogs_size());
    for (const auto& epilog : msg.job_lifecycle_hook_config().epilogs()) {
      g_config.JobLifecycleHook.Epilogs.emplace_back(epilog);
    }

    g_config.JobLifecycleHook.PrologTimeout =
        msg.job_lifecycle_hook_config().prolog_timeout();
    g_config.JobLifecycleHook.EpilogTimeout =
        msg.job_lifecycle_hook_config().epilog_timeout();
    g_config.JobLifecycleHook.PrologEpilogTimeout =
        msg.job_lifecycle_hook_config().prolog_epilog_timeout();
    g_config.JobLifecycleHook.MaxOutputSize =
        msg.job_lifecycle_hook_config().max_output_size();
  }

  g_config.EnableSlurmCompatibleEnv = msg.enable_slurm_compatible_env();
  g_config.ThreadPoolSize = msg.thread_pool_size();
  if (msg.has_kill_wait_seconds())
    g_config.KillWaitSec = msg.kill_wait_seconds();

  auto log_level = StrToLogLevel(g_config.SupervisorDebugLevel);
  if (log_level.has_value()) {
    try {
      InitLogger(log_level.value(), g_config.SupervisorLogFile, false,
                 g_config.SupervisorMaxLogFileSize,
                 g_config.SupervisorMaxLogFileNum, kDefaultAsyncLogQueueSize,
                 kDefaultAsyncLogThreadCount, kDefaultAsyncLogBlockWhenFull,
                 LogFilePolicy::PRIVATE_DIRECTORY);
    } catch (const spdlog::spdlog_ex& e) {
      fmt::print(stderr, "[Supervisor #{}.{}] Failed to initialize log: {}\n",
                 g_config.JobId, g_config.StepId, e.what());
      ok = false;
    }
  } else {
    fmt::print(stderr, "[Supervisor #{}.{}] Invalid debug level: {}\n",
               g_config.SupervisorDebugLevel, g_config.JobId, g_config.StepId);
    ok = false;
  }
  if (ok) {
    int null_fd = open("/dev/null", O_WRONLY);
    if (null_fd != -1) {
      if (dup2(null_fd, STDOUT_FILENO) == -1) {
        fmt::print(
            stderr,
            "[Supervisor #{}.{}] Stdout failed to redirect to /dev/null: {}\n",
            g_config.JobId, g_config.StepId, std::strerror(errno));
        ok = false;
      }
      if (dup2(null_fd, STDERR_FILENO) == -1) {
        fmt::print(
            stderr,
            "[Supervisor #{}.{}] Stderr failed to redirect to /dev/null: {}\n",
            g_config.JobId, g_config.StepId, std::strerror(errno));
        ok = false;
      }
      close(null_fd);
    } else {
      fmt::print(
          stderr,
          "[Supervisor #{}.{}] Failed to open /dev/null for stdout and stderr "
          "writing: {}\n",
          g_config.JobId, g_config.StepId, std::strerror(errno));
      ok = false;
    }
  }

  if (!ok) {
    using google::protobuf::io::FileOutputStream;
    using google::protobuf::util::SerializeDelimitedToZeroCopyStream;
    auto ostream = FileOutputStream(grpc_output_fd);
    crane::grpc::supervisor::SupervisorReady msg;
    msg.set_ok(ok);
    SerializeDelimitedToZeroCopyStream(msg, &ostream);
    ostream.Flush();
    std::abort();
  }
  CRANE_INFO("Supervisor start at: {}",
             std::chrono::current_zone()->to_local(supervisor_start_time));
  CRANE_INFO("Supervisor recv init msg at: {}",
             std::chrono::current_zone()->to_local(recv_init_msg_time));
  return grpc_output_fd;
}

bool CreateRequiredDirectories() {
  auto result = util::os::EnsureServiceDirectory(g_config.CraneScriptDir, 0755);
  if (!result) {
    CRANE_ERROR("Failed to secure script directory {}: {}",
                g_config.CraneScriptDir, result.error().message());
    return false;
  }
  return true;
}

void GlobalVariableInit(int grpc_output_fd) {
  bool ok = CreateRequiredDirectories();
  using google::protobuf::io::FileOutputStream;
  using google::protobuf::util::SerializeDelimitedToZeroCopyStream;
  auto ostream = FileOutputStream(grpc_output_fd);

  // Ready for grpc call
  crane::grpc::supervisor::SupervisorReady msg;
  msg.set_ok(ok);
  if (!ok) {
    SerializeDelimitedToZeroCopyStream(msg, &ostream);
    ostream.Close();
    std::abort();
  }

  // Ignore following sig
  signal(SIGINT, SIG_IGN);
  signal(SIGTERM, SIG_IGN);
  signal(SIGTSTP, SIG_IGN);
  signal(SIGQUIT, SIG_IGN);
  // Mask SIGPIPE to prevent Supervisor from crushing due to
  // SIGPIPE while communicating with spawned task processes.
  signal(SIGPIPE, SIG_IGN);
  signal(SIGUSR1, SIG_IGN);
  signal(SIGUSR2, SIG_IGN);
  signal(SIGALRM, SIG_IGN);
  signal(SIGHUP, SIG_IGN);

  // Set OOM score adjustment for supervisor process
  std::filesystem::path oom_adj_file =
      fmt::format("/proc/{}/oom_score_adj", getpid());

  std::ofstream oom_adj_file_stream(oom_adj_file);
  if (!oom_adj_file_stream.is_open()) {
    std::exit(1);
  }

  oom_adj_file_stream << "-1000";
  oom_adj_file_stream.close();

  if (oom_adj_file_stream.fail()) {
    std::exit(1);
  }

  PasswordEntry::InitializeEntrySize();

  Craned::Common::CgroupManager::Init(
      StrToLogLevel(g_config.SupervisorDebugLevel).value());
#ifdef CRANE_ENABLE_BPF
  if (Craned::Common::CgroupManager::IsCgV2()) {
    auto result = Craned::Common::CgroupManager::bpf_runtime_info.Connect(
        g_config.managed_device_indices_by_slot);
    if (!result) {
      CRANE_ERROR("Connect to device control: {}", result.error());
      std::exit(1);
    }
  }
#endif
  {
    uint32_t pool_size = g_config.ThreadPoolSize > 0
                             ? g_config.ThreadPoolSize
                             : std::thread::hardware_concurrency();
    CRANE_INFO("Supervisor thread pool size: {}", pool_size);
    g_thread_pool = std::make_unique<BS::thread_pool>(
        pool_size, [] { util::SetCurrentThreadName("BsThreadPool"); });
  }
  g_task_mgr = std::make_unique<Craned::Supervisor::TaskManager>();

  g_craned_client = std::make_unique<Craned::Supervisor::CranedClient>();
  g_craned_client->InitChannelAndStub(
      fmt::format("unix://{}", g_config.CranedUnixSocketPath.string()));

  if (g_config.Plugin.Enabled) {
    CRANE_INFO("[Plugin] Plugin module is enabled.");
    g_plugin_client = std::make_unique<plugin::PluginClient>();
    g_plugin_client->InitChannelAndStub(g_config.Plugin.PlugindSockPath);
  }

#ifdef CRANE_ENABLE_TRACING
  if (g_config.Plugin.Enabled && g_plugin_client) {
    auto exporter =
        std::make_unique<crane::CraneSpanExporter>(*g_plugin_client);
    crane::TracerManager::GetInstance().Initialize(
        fmt::format("Supervisor@{}", g_config.CranedIdOfThisNode),
        std::move(exporter));
  } else {
    crane::TracerManager::GetInstance().Initialize(
        fmt::format("Supervisor@{}", g_config.CranedIdOfThisNode));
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

  g_server = std::make_unique<Craned::Supervisor::SupervisorServer>();

  ok = SerializeDelimitedToZeroCopyStream(msg, &ostream);
  ok &= ostream.Flush();
  if (!ok) std::abort();
  close(grpc_output_fd);
}

void StartServer(int grpc_output_fd) {
  using crane::grpc::StepType;
  using Craned::Supervisor::StepStatus;

  constexpr uint64_t file_max = 640000;
  if (!util::os::SetMaxFileDescriptorNumber(file_max)) {
    CRANE_ERROR("Unable to set file descriptor limits to {}", file_max);
    std::exit(1);
  }

  GlobalVariableInit(grpc_output_fd);

  // Set FD_CLOEXEC on stdin, stdout, stderr
  util::os::SetCloseOnExecOnFdRange(STDIN_FILENO, STDERR_FILENO + 1);

  CRANE_INFO("Supervisor started for step type: {}.",
             static_cast<int>(g_config.StepSpec.step_type()));

  if (g_config.StepSpec.step_type() == StepType::DAEMON) {
    // For container jobs, the daemon step need to setup a pod per node,
    // then the following common steps will launch containers inside the pod.
    bool ready = true;
    bool pod_launch_failed = false;
    uint32_t init_fail_code = ExitCode::EC_EXEC_ERR;
    std::string init_fail_reason;
    if (g_config.StepSpec.has_pod_meta()) {
      if (!g_config.Container.Enabled) {
        init_fail_reason =
            "Container config is required for daemon step with pod spec.";
        CRANE_ERROR("{}", init_fail_reason);
        ready = false;
      } else {
        // Just wait here for pod setup. if pod failed, daemon step failed.
        auto err_prom = g_task_mgr->ExecutePodInDaemonStepAsync();
        if (auto err = err_prom.get(); err != CraneErrCode::SUCCESS) {
          CRANE_ERROR("Failed to start daemon step, code: {}",
                      static_cast<int>(err));
          ready = false;
          pod_launch_failed = true;
        }
      }
    }

    if (ready && !g_task_mgr->IsDaemonShutdownRequested() &&
        !g_config.JobLifecycleHook.Prologs.empty()) {
      CRANE_TRACE("Running Prologs...");
      RunPrologEpilogArgs run_prolog_args{
          .scripts = g_config.JobLifecycleHook.Prologs,
          .envs = g_config.JobEnv,
          .timeout_sec = g_config.JobLifecycleHook.PrologTimeout,
          .run_uid = 0,
          .run_gid = 0,
          .output_size = g_config.JobLifecycleHook.MaxOutputSize};
      if (g_config.JobLifecycleHook.PrologEpilogTimeout > 0)
        run_prolog_args.timeout_sec =
            g_config.JobLifecycleHook.PrologEpilogTimeout;

      auto result = util::os::RunPrologOrEpiLog(run_prolog_args);
      if (!result) {
        auto prolog_status = result.error();
        CRANE_DEBUG("Prolog failed status={}:{}", prolog_status.exit_code,
                    prolog_status.signal_num);
        ready = false;
        init_fail_code = ExitCode::EC_PROLOG_ERR;
        init_fail_reason =
            std::format("Prolog failed status={}:{}", prolog_status.exit_code,
                        prolog_status.signal_num);
      } else {
        CRANE_DEBUG("Prolog success");
      }
    }

    // Daemon step is RUNNING after supervisor and related resources are ready.
    if (ready) {
      g_task_mgr->SupervisorFinishInit(StepStatus::Running);
    } else if (!pod_launch_failed) {
      // Pod launch failure already initiated task finalization (Completing +
      // local Pod cleanup + shutdown). Route remaining init failures through
      // the daemon failure shutdown path so craned forwards Completing and any
      // started Pod is cleaned up before CRI client teardown.
      g_task_mgr->FailDaemonInitAsync(init_fail_code,
                                      std::move(init_fail_reason));
    }
  } else {
    // Common step is Starting after supervisor is ready.
    g_task_mgr->SupervisorFinishInit(StepStatus::Starting);
  }

  g_server->Wait();
  g_server.reset();
  g_task_mgr->Wait();
  g_task_mgr.reset();

  g_craned_client.reset();
  Craned::Common::CgroupManager::ShutdownCgroupV2FastPath();

  // Finish tasks that may still enqueue plugin hooks before stopping the
  // client that owns their queue.
  g_thread_pool.reset();
  // Stop plugin delivery before trace flushing can wait on an unavailable peer.
  if (g_plugin_client) g_plugin_client->Shutdown();
#ifdef CRANE_ENABLE_TRACING
  crane::TracerManager::GetInstance().Shutdown();
#endif
  g_plugin_client.reset();

  spdlog::default_logger()->flush();
  spdlog::shutdown();

  // All supervisor-owned resources have been released above.  Bypass the
  // process-wide gRPC/OpenSSL exit handler, which can wait for unavailable
  // plugin channels longer than craned's supervisor cleanup deadline.
  _exit(0);
}

void InstallStackTraceHooks() {
  static backward::SignalHandling sh;
  if (!sh.loaded()) {
    CRANE_ERROR("Failed to install stacktrace hooks.");
    std::exit(1);
  }
  for (size_t i = 0; i < kSupervisorCrashSignals.size(); ++i) {
    const int sig = kSupervisorCrashSignals[i].first;
    if (sigaction(sig, nullptr, &g_prev_crash_actions[i]) != 0) continue;
    struct sigaction sa{};
    sa.sa_sigaction = SupervisorCrashSignalHandler;
    sigemptyset(&sa.sa_mask);
    // Keep the wrapper installed (no SA_RESETHAND) so concurrent crashes with
    // the same signal still hit the atomic guard and wait for the first crash
    // log. Keep SA_NODEFER so backward's raise(signo) or a same-thread
    // secondary fault re-enters immediately and calls TerminateWithSignal.
    sa.sa_flags = SA_SIGINFO | SA_NODEFER;
    if ((g_prev_crash_actions[i].sa_flags & SA_ONSTACK) != 0)
      sa.sa_flags |= SA_ONSTACK;
    (void)sigaction(sig, &sa, nullptr);
  }
}

int main(int argc, char** argv) {
  auto grpc_output_fd = InitFromStdin(argc, argv);
  InstallStackTraceHooks();
  StartServer(grpc_output_fd);
}
