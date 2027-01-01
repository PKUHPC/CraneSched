/**
 * Copyright (c) 2026 Peking University and Peking University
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

#include "PmixPluginLoader.h"

#ifdef HAVE_PMIX

#  include <dlfcn.h>
#  include <unistd.h>

#  include <cstdlib>
#  include <filesystem>
#  include <mutex>
#  include <optional>
#  include <string>
#  include <unordered_map>
#  include <utility>
#  include <vector>

#  include "PmixPluginApi.h"
#  include "crane/Logger.h"

namespace mpi {
namespace {

constexpr const char* kPluginFilename = "libcrane_mpi_pmix.so";
constexpr const char* kPluginPathEnvVar = "CRANE_PMIX_PLUGIN_PATH";

struct PmixPluginApi {
  CranePmixRuntimeCreateFn create{nullptr};
  CranePmixRuntimeDestroyFn destroy{nullptr};
  CranePmixRuntimeInitFn init{nullptr};
  CranePmixRuntimePrepareTaskFn prepare_task{nullptr};
  CranePmixRuntimeReceivePeersFn receive_peers{nullptr};
  CranePmixRuntimeBeginTerminationFn begin_termination{nullptr};
  CranePmixRuntimeFailedFn failed{nullptr};
};

CranePmixStringC MakeStringC(const std::string& s) {
  return {.data = s.data(), .len = s.size()};
}

std::optional<std::filesystem::path> CurrentExecutableDir() {
  std::string buf(4096, '\0');
  for (;;) {
    const ssize_t n = ::readlink("/proc/self/exe", buf.data(), buf.size());
    if (n < 0) return std::nullopt;
    if (static_cast<size_t>(n) < buf.size()) {
      buf.resize(static_cast<size_t>(n));
      return std::filesystem::path(buf).parent_path();
    }
    if (buf.size() >= 65536) return std::nullopt;
    buf.resize(buf.size() * 2);
  }
}

void AppendUnique(std::vector<std::filesystem::path>& list,
                  const std::filesystem::path& path) {
  if (path.empty()) return;
  const std::filesystem::path normalized = path.lexically_normal();
  for (const auto& existing : list) {
    if (existing == normalized) return;
  }
  list.push_back(normalized);
}

std::vector<std::filesystem::path> ResolvePluginCandidates() {
  std::vector<std::filesystem::path> candidates;
  if (const char* env_path = std::getenv(kPluginPathEnvVar);
      env_path != nullptr && env_path[0] != '\0') {
    candidates.emplace_back(env_path);
    return candidates;
  }

  if (auto exe_dir = CurrentExecutableDir(); exe_dir.has_value()) {
#  ifdef CRANE_PMIX_PLUGIN_LIBDIR
    AppendUnique(candidates, *exe_dir / ".." / CRANE_PMIX_PLUGIN_LIBDIR /
                                 "crane" / "mpi" / kPluginFilename);
#  endif
    AppendUnique(candidates,
                 *exe_dir / ".." / "lib64" / "crane" / "mpi" / kPluginFilename);
    AppendUnique(candidates,
                 *exe_dir / ".." / "lib" / "crane" / "mpi" / kPluginFilename);
  }

#  ifdef CRANE_PMIX_PLUGIN_INSTALL_PATH
  AppendUnique(candidates, CRANE_PMIX_PLUGIN_INSTALL_PATH);
#  endif

  return candidates;
}

template <typename Fn>
bool LoadSymbol(void* handle, const char* name, Fn* out,
                const std::string& path) {
  ::dlerror();
  void* sym = ::dlsym(handle, name);
  const char* err = ::dlerror();
  if (err != nullptr || sym == nullptr) {
    CRANE_ERROR("PMIx plugin '{}' missing required symbol '{}': {}", path, name,
                err ? err : "null symbol");
    return false;
  }
  *out = reinterpret_cast<Fn>(sym);
  return true;
}

std::optional<PmixPluginApi> LoadPmixPlugin() {
  const auto candidates = ResolvePluginCandidates();
  std::optional<std::filesystem::path> chosen;
  for (const auto& candidate : candidates) {
    std::error_code ec;
    if (std::filesystem::is_regular_file(candidate, ec)) {
      chosen = candidate;
      break;
    }
  }
  if (!chosen.has_value()) {
    std::string searched;
    for (size_t i = 0; i < candidates.size(); ++i) {
      if (i > 0) searched += ", ";
      searched += candidates[i].string();
    }
    CRANE_ERROR("PMIx plugin '{}' not found (searched: {})", kPluginFilename,
                searched);
    return std::nullopt;
  }

  std::error_code ec;
  const std::filesystem::path canonical =
      std::filesystem::weakly_canonical(*chosen, ec);
  const std::string path_str = ec ? chosen->string() : canonical.string();

  static std::mutex cache_mtx;
  static std::unordered_map<std::string, PmixPluginApi> loaded_plugins;

  std::lock_guard lock(cache_mtx);
  if (auto it = loaded_plugins.find(path_str); it != loaded_plugins.end()) {
    return it->second;
  }

  // Use RTLD_GLOBAL so OpenPMIx dynamic MCA DSO components can resolve
  // libpmix.so symbols during PMIx_server_init(). All internal C++, protobuf,
  // gRPC, spdlog, and libstdc++ symbols in libcrane_mpi_pmix.so remain hidden
  // by plugin-exports.map and --exclude-libs,ALL.
  ::dlerror();
  void* handle = ::dlopen(path_str.c_str(), RTLD_NOW | RTLD_GLOBAL);
  if (!handle) {
    const char* err = ::dlerror();
    CRANE_ERROR("Failed to dlopen PMIx plugin '{}': {}", path_str,
                err ? err : "unknown error");
    return std::nullopt;
  }

  CranePmixPluginAbiVersionFn abi_version_fn = nullptr;
  if (!LoadSymbol(handle, "crane_pmix_plugin_abi_version", &abi_version_fn,
                  path_str)) {
    ::dlclose(handle);
    return std::nullopt;
  }

  const uint32_t abi_version = abi_version_fn();
  if (abi_version != kCranePmixPluginAbiVersion) {
    CRANE_ERROR("PMIx plugin '{}' ABI mismatch: got {}, expected {}", path_str,
                abi_version, kCranePmixPluginAbiVersion);
    ::dlclose(handle);
    return std::nullopt;
  }

  PmixPluginApi api;
  const bool symbols_ok =
      LoadSymbol(handle, "crane_pmix_runtime_create", &api.create, path_str) &&
      LoadSymbol(handle, "crane_pmix_runtime_destroy", &api.destroy,
                 path_str) &&
      LoadSymbol(handle, "crane_pmix_runtime_init", &api.init, path_str) &&
      LoadSymbol(handle, "crane_pmix_runtime_prepare_task", &api.prepare_task,
                 path_str) &&
      LoadSymbol(handle, "crane_pmix_runtime_receive_peers", &api.receive_peers,
                 path_str) &&
      LoadSymbol(handle, "crane_pmix_runtime_begin_termination",
                 &api.begin_termination, path_str) &&
      LoadSymbol(handle, "crane_pmix_runtime_failed", &api.failed, path_str);

  if (!symbols_ok) {
    ::dlclose(handle);
    return std::nullopt;
  }

  // Keep valid plugin loaded for process lifetime so gRPC/PMIx teardown hooks
  // cannot reference unmapped code on process exit.
  loaded_plugins.emplace(path_str, api);
  CRANE_DEBUG("Loaded PMIx runtime plugin '{}'", path_str);
  return api;
}

void ForwardPluginLog(int level, const char* filename, int line,
                      const char* funcname, const char* msg, size_t msg_len,
                      void* /*user_data*/) {
  thread_local bool in_forward = false;
  if (in_forward) return;
  in_forward = true;
  struct Guard {
    bool& flag;
    ~Guard() { flag = false; }
  } guard{in_forward};

  auto logger = spdlog::default_logger();
  if (!logger) return;
  const auto spd_level = (level >= static_cast<int>(spdlog::level::trace) &&
                          level <= static_cast<int>(spdlog::level::off))
                             ? static_cast<spdlog::level::level_enum>(level)
                             : spdlog::level::info;
  spdlog::source_loc loc{filename ? filename : "", line,
                         funcname ? funcname : ""};
  const spdlog::string_view_t payload =
      msg ? spdlog::string_view_t{msg, msg_len} : spdlog::string_view_t{};
  logger->log(loc, spd_level, payload);
}

class PmixPluginRuntime final : public Runtime {
 public:
  PmixPluginRuntime(PmixPluginApi api, void* handle)
      : api_(api), handle_(handle) {}

  ~PmixPluginRuntime() override {
    if (handle_ != nullptr) {
      api_.destroy(handle_);
      handle_ = nullptr;
    }
  }

  PmixPluginRuntime(const PmixPluginRuntime&) = delete;
  PmixPluginRuntime& operator=(const PmixPluginRuntime&) = delete;

  bool Init(const Config& config, const crane::grpc::StepToD& step) override {
    std::string step_bytes;
    if (!step.SerializeToString(&step_bytes)) {
      CRANE_ERROR("Failed to serialize StepToD for PMIx plugin.");
      return false;
    }

    on_pmi_failure_ = config.OnPmiFailure;

    const std::string base_dir = config.CraneBaseDir.string();
    const std::string script_dir = config.CraneScriptDir.string();
    const std::string unix_sock = config.CranedUnixSocketPath.string();

    std::vector<CranePmixKeyValueC> hostnames;
    hostnames.reserve(config.CranedIdToNodeHostname.size());
    for (const auto& [id, host] : config.CranedIdToNodeHostname) {
      hostnames.push_back({.key = MakeStringC(id), .value = MakeStringC(host)});
    }

    std::vector<CranePmixKeyValueC> addrs;
    addrs.reserve(config.CranedIdToNodeAddr.size());
    for (const auto& [id, addr] : config.CranedIdToNodeAddr) {
      addrs.push_back({.key = MakeStringC(id), .value = MakeStringC(addr)});
    }

    auto logger = spdlog::default_logger();
    const int log_level =
        static_cast<int>(logger ? logger->level() : spdlog::level::info);

    CranePmixConfigC config_c{
        .struct_size = sizeof(CranePmixConfigC),
        .use_tls = config.UseTls ? 1 : 0,
        .tls_certs =
            {
                .cert_file_path = MakeStringC(config.TlsCerts.CertFilePath),
                .cert_content = MakeStringC(config.TlsCerts.CertContent),
                .key_file_path = MakeStringC(config.TlsCerts.KeyFilePath),
                .key_content = MakeStringC(config.TlsCerts.KeyContent),
            },
        .domain_suffix = MakeStringC(config.DomainSuffix),
        .compressed_rpc = config.CompressedRpc ? 1 : 0,
        .crane_base_dir = MakeStringC(base_dir),
        .crane_script_dir = MakeStringC(script_dir),
        .craned_unix_socket_path = MakeStringC(unix_sock),
        .craned_id_of_this_node = MakeStringC(config.CranedIdOfThisNode),
        .node_hostnames = hostnames.empty() ? nullptr : hostnames.data(),
        .node_hostnames_count = hostnames.size(),
        .node_addrs = addrs.empty() ? nullptr : addrs.data(),
        .node_addrs_count = addrs.size(),
        .enable_slurm_compatible_env = config.EnableSlurmCompatibleEnv ? 1 : 0,
        .on_pmi_failure = on_pmi_failure_ ? &InvokeFailureCallback : nullptr,
        .on_pmi_failure_user_data = this,
        .log_cb = &ForwardPluginLog,
        .log_user_data = nullptr,
        .log_level = log_level,
        .endpoint_wait_timeout_sec = config.EndpointWaitTimeoutSec,
    };

    return api_.init(handle_, &config_c, step_bytes.data(),
                     step_bytes.size()) != 0;
  }

  std::optional<LaunchInfo> PrepareTask(uint32_t rank) override {
    LaunchInfo launch;
    const int ok =
        api_.prepare_task(handle_, rank, &CollectEnvEntry, &launch.env);
    if (ok == 0) return std::nullopt;
    return launch;
  }

  bool ReceivePeers(
      const std::vector<std::pair<CranedId, std::string>>& peers) override {
    std::vector<CranePmixKeyValueC> peers_c;
    peers_c.reserve(peers.size());
    for (const auto& [id, addr] : peers) {
      peers_c.push_back({.key = MakeStringC(id), .value = MakeStringC(addr)});
    }
    return api_.receive_peers(handle_,
                              peers_c.empty() ? nullptr : peers_c.data(),
                              peers_c.size()) != 0;
  }

  void BeginTermination() override {
    if (api_.begin_termination) api_.begin_termination(handle_);
  }

  void TaskExited(uint32_t) override {}

  bool Failed() const override { return api_.failed(handle_) != 0; }

 private:
  static void InvokeFailureCallback(void* user_data) {
    auto* self = static_cast<PmixPluginRuntime*>(user_data);
    if (self && self->on_pmi_failure_) self->on_pmi_failure_();
  }

  static void CollectEnvEntry(const char* key, size_t key_len,
                              const char* value, size_t value_len,
                              void* user_data) {
    auto* env =
        static_cast<std::unordered_map<std::string, std::string>*>(user_data);
    if (!env || !key) return;
    env->insert_or_assign(
        std::string(key, key_len),
        value ? std::string(value, value_len) : std::string());
  }

  PmixPluginApi api_;
  void* handle_{nullptr};
  std::function<void()> on_pmi_failure_;
};

}  // namespace

std::unique_ptr<Runtime> CreatePmixRuntime() {
  auto api = LoadPmixPlugin();
  if (!api.has_value()) return nullptr;
  void* handle = api->create();
  if (!handle) {
    CRANE_ERROR("PMIx plugin failed to create runtime instance.");
    return nullptr;
  }
  return std::make_unique<PmixPluginRuntime>(*api, handle);
}

}  // namespace mpi

#else  // !HAVE_PMIX

namespace mpi {

std::unique_ptr<Runtime> CreatePmixRuntime() { return nullptr; }

}  // namespace mpi

#endif  // HAVE_PMIX
