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

#include <spdlog/sinks/base_sink.h>
#include <spdlog/spdlog.h>

#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "Pmix/Server.h"
#include "PmixPluginApi.h"
#include "Runtime.h"

namespace {

std::string CopyString(CranePmixStringC s) {
  if (s.data == nullptr || s.len == 0) return {};
  return std::string(s.data, s.len);
}

class HostCallbackSink final : public spdlog::sinks::base_sink<std::mutex> {
 public:
  HostCallbackSink(CranePmixLogCallback cb, void* user_data)
      : cb_(cb), user_data_(user_data) {}

 protected:
  void sink_it_(const spdlog::details::log_msg& msg) override {
    if (!cb_) return;
    cb_(static_cast<int>(msg.level), msg.source.filename, msg.source.line,
        msg.source.funcname, msg.payload.data(), msg.payload.size(),
        user_data_);
  }

  void flush_() override {}

 private:
  CranePmixLogCallback cb_;
  void* user_data_;
};

void ConfigurePluginLogger(CranePmixLogCallback log_cb, void* log_user_data,
                           int log_level) {
#ifdef SPDLOG_SHARED_LIB
  // When spdlog is linked dynamically, plugin and host already share the same
  // default logger registry; installing a callback sink would self-recurse.
  (void)log_cb;
  (void)log_user_data;
  (void)log_level;
  return;
#else
  if (!log_cb) return;
  static std::mutex log_mtx;
  std::lock_guard lock(log_mtx);
  auto sink = std::make_shared<HostCallbackSink>(log_cb, log_user_data);
  auto logger = std::make_shared<spdlog::logger>("crane_pmix_plugin", sink);
  const auto level = (log_level >= static_cast<int>(spdlog::level::trace) &&
                      log_level <= static_cast<int>(spdlog::level::off))
                         ? static_cast<spdlog::level::level_enum>(log_level)
                         : spdlog::level::info;
  logger->set_level(level);
  spdlog::set_default_logger(std::move(logger));
#endif
}

struct PluginRuntimeHandle {
  std::unique_ptr<mpi::Runtime> runtime;
};

}  // namespace

extern "C" {

__attribute__((visibility("default"))) uint32_t
crane_pmix_plugin_abi_version() {
  return kCranePmixPluginAbiVersion;
}

__attribute__((visibility("default"))) void* crane_pmix_runtime_create() {
  try {
    auto runtime = pmix::CreateRuntime();
    if (!runtime) return nullptr;
    return new PluginRuntimeHandle{.runtime = std::move(runtime)};
  } catch (...) {
    return nullptr;
  }
}

__attribute__((visibility("default"))) void crane_pmix_runtime_destroy(
    void* handle) {
  try {
    delete static_cast<PluginRuntimeHandle*>(handle);
  } catch (...) {}
}

__attribute__((visibility("default"))) int crane_pmix_runtime_init(
    void* handle, const CranePmixConfigC* config_c,
    const void* step_proto_bytes, size_t step_proto_size) {
  try {
    auto* holder = static_cast<PluginRuntimeHandle*>(handle);
    if (!holder || !holder->runtime || !config_c ||
        config_c->struct_size != sizeof(CranePmixConfigC)) {
      return 0;
    }
    if (step_proto_size >
        static_cast<size_t>(std::numeric_limits<int>::max())) {
      return 0;
    }
    if (step_proto_size > 0 && step_proto_bytes == nullptr) return 0;

    ConfigurePluginLogger(config_c->log_cb, config_c->log_user_data,
                          config_c->log_level);

    crane::grpc::StepToD step;
    if (!step.ParseFromArray(step_proto_bytes,
                             static_cast<int>(step_proto_size))) {
      CRANE_ERROR("PMIx plugin failed to parse serialized StepToD message.");
      return 0;
    }

    mpi::Config config;
    config.UseTls = config_c->use_tls != 0;
    config.TlsCerts.CertFilePath =
        CopyString(config_c->tls_certs.cert_file_path);
    config.TlsCerts.CertContent = CopyString(config_c->tls_certs.cert_content);
    config.TlsCerts.KeyFilePath = CopyString(config_c->tls_certs.key_file_path);
    config.TlsCerts.KeyContent = CopyString(config_c->tls_certs.key_content);
    config.DomainSuffix = CopyString(config_c->domain_suffix);
    config.CompressedRpc = config_c->compressed_rpc != 0;
    config.CraneBaseDir = CopyString(config_c->crane_base_dir);
    config.CraneScriptDir = CopyString(config_c->crane_script_dir);
    config.CranedUnixSocketPath = CopyString(config_c->craned_unix_socket_path);
    config.CranedIdOfThisNode = CopyString(config_c->craned_id_of_this_node);
    if (config_c->node_hostnames_count > 0 && !config_c->node_hostnames) {
      return 0;
    }
    for (size_t i = 0; i < config_c->node_hostnames_count; ++i) {
      config.CranedIdToNodeHostname.emplace(
          CopyString(config_c->node_hostnames[i].key),
          CopyString(config_c->node_hostnames[i].value));
    }
    if (config_c->node_addrs_count > 0 && !config_c->node_addrs) {
      return 0;
    }
    for (size_t i = 0; i < config_c->node_addrs_count; ++i) {
      config.CranedIdToNodeAddr.emplace(
          CopyString(config_c->node_addrs[i].key),
          CopyString(config_c->node_addrs[i].value));
    }
    config.EnableSlurmCompatibleEnv =
        config_c->enable_slurm_compatible_env != 0;
    config.EndpointWaitTimeoutSec = config_c->endpoint_wait_timeout_sec;
    if (config_c->on_pmi_failure) {
      auto cb = config_c->on_pmi_failure;
      void* user_data = config_c->on_pmi_failure_user_data;
      config.OnPmiFailure = [cb, user_data] { cb(user_data); };
    }

    return holder->runtime->Init(config, step) ? 1 : 0;
  } catch (...) {
    return 0;
  }
}

__attribute__((visibility("default"))) int crane_pmix_runtime_prepare_task(
    void* handle, uint32_t rank, CranePmixEnvCallback env_cb, void* user_data) {
  try {
    auto* holder = static_cast<PluginRuntimeHandle*>(handle);
    if (!holder || !holder->runtime || !env_cb) return 0;
    auto launch = holder->runtime->PrepareTask(rank);
    if (!launch.has_value()) return 0;
    for (const auto& [k, v] : launch->env) {
      env_cb(k.data(), k.size(), v.data(), v.size(), user_data);
    }
    return 1;
  } catch (...) {
    return 0;
  }
}

__attribute__((visibility("default"))) int crane_pmix_runtime_receive_peers(
    void* handle, const CranePmixKeyValueC* peers_c, size_t peers_count) {
  try {
    auto* holder = static_cast<PluginRuntimeHandle*>(handle);
    if (!holder || !holder->runtime) return 0;
    if (peers_count > 0 && peers_c == nullptr) return 0;
    std::vector<std::pair<CranedId, std::string>> peers;
    peers.reserve(peers_count);
    for (size_t i = 0; i < peers_count; ++i) {
      peers.emplace_back(CopyString(peers_c[i].key),
                         CopyString(peers_c[i].value));
    }
    return holder->runtime->ReceivePeers(peers) ? 1 : 0;
  } catch (...) {
    return 0;
  }
}

__attribute__((visibility("default"))) void
crane_pmix_runtime_begin_termination(void* handle) {
  try {
    auto* holder = static_cast<PluginRuntimeHandle*>(handle);
    if (!holder || !holder->runtime) return;
    holder->runtime->BeginTermination();
  } catch (...) {}
}

__attribute__((visibility("default"))) int crane_pmix_runtime_failed(
    const void* handle) {
  try {
    const auto* holder = static_cast<const PluginRuntimeHandle*>(handle);
    if (!holder || !holder->runtime) return 0;
    return holder->runtime->Failed() ? 1 : 0;
  } catch (...) {
    return 0;
  }
}

}  // extern "C"
