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

#pragma once

#include <cstddef>
#include <cstdint>

extern "C" {

constexpr uint32_t kCranePmixPluginAbiVersion = 2;

struct CranePmixStringC {
  const char* data;
  size_t len;
};

struct CranePmixKeyValueC {
  CranePmixStringC key;
  CranePmixStringC value;
};

struct CranePmixTlsCertsC {
  CranePmixStringC cert_file_path;
  CranePmixStringC cert_content;
  CranePmixStringC key_file_path;
  CranePmixStringC key_content;
};

using CranePmixFailureCallback = void (*)(void* user_data);
using CranePmixLogCallback = void (*)(int spdlog_level, const char* filename,
                                      int line, const char* funcname,
                                      const char* msg, size_t msg_len,
                                      void* user_data);
using CranePmixEnvCallback = void (*)(const char* key, size_t key_len,
                                      const char* value, size_t value_len,
                                      void* user_data);

struct CranePmixConfigC {
  uint32_t struct_size;
  int use_tls;
  CranePmixTlsCertsC tls_certs;
  CranePmixStringC domain_suffix;
  int compressed_rpc;
  CranePmixStringC crane_base_dir;
  CranePmixStringC crane_script_dir;
  CranePmixStringC craned_unix_socket_path;
  CranePmixStringC craned_id_of_this_node;
  const CranePmixKeyValueC* node_hostnames;
  size_t node_hostnames_count;
  const CranePmixKeyValueC* node_addrs;
  size_t node_addrs_count;
  int enable_slurm_compatible_env;
  CranePmixFailureCallback on_pmi_failure;
  void* on_pmi_failure_user_data;
  CranePmixLogCallback log_cb;
  void* log_user_data;
  int log_level;
  uint32_t endpoint_wait_timeout_sec;
};

using CranePmixPluginAbiVersionFn = uint32_t (*)();
using CranePmixRuntimeCreateFn = void* (*)();
using CranePmixRuntimeDestroyFn = void (*)(void* handle);
using CranePmixRuntimeInitFn = int (*)(void* handle,
                                       const CranePmixConfigC* config,
                                       const void* step_proto_bytes,
                                       size_t step_proto_size);
using CranePmixRuntimePrepareTaskFn = int (*)(void* handle, uint32_t rank,
                                              CranePmixEnvCallback env_cb,
                                              void* user_data);
using CranePmixRuntimeReceivePeersFn = int (*)(void* handle,
                                               const CranePmixKeyValueC* peers,
                                               size_t peers_count);
using CranePmixRuntimeBeginTerminationFn = void (*)(void* handle);
using CranePmixRuntimeFailedFn = int (*)(const void* handle);

}  // extern "C"
