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

#include <memory>
#include <mutex>
#include <string>

#include "PMI/Codec.h"
#include "Transport.h"
#include "crane/pmi2/pmi2.h"

namespace crane::pmi2 {

using crane::pmi::Transport;

class Session final {
 public:
  int Initialize(int* spawned, int* size, int* rank, int* appnum);
  int Finalize();
  int Initialized() const;
  int Abort(int flag, const char* message);
  int JobGetId(char* jobid, int size);
  int JobGetRank(int* rank) const;
  int InfoGetSize(int* size) const;
  int Ring(const char* value, int* rank, int* ranks, char* left, char* right,
           int maxvalue);
  int KvsPut(const char* key, const char* value);
  int KvsFence();
  int KvsGet(const char* jobid, int source, const char* key, char* value,
             int maxvalue, int* value_length);
  int NodeAttrGet(const char* name, char* value, int value_length, int* found,
                  int wait);
  int NodeAttrPut(const char* name, const char* value);
  int JobAttrGet(const char* name, char* value, int value_length, int* found);
  int JobAttrGetIntArray(const char* name, int* array, int array_length,
                         int* output_length, int* found);
  int NodeAttrGetIntArray(const char* name, int* array, int array_length,
                          int* output_length, int* found);

 private:
  enum class State { kUninitialized, kSingleton, kConnected, kFinalized };

  int CommandLocked(std::string_view command, const Fields& fields,
                    std::string_view expected, Fields* response);
  int AttributeGetLocked(std::string_view command, const char* name,
                         char* value, int value_length, int* found, bool wait);
  int AttributeGetIntArray(std::string_view command, const char* name,
                           int* array, int array_length, int* output_length,
                           int* found);
  int CopyValue(std::string_view source, char* destination, int capacity,
                int* value_length) const;
  int CopyArray(std::string_view source, int* array, int array_length,
                int* output_length) const;
  int ValidateKeyValue(const char* key, const char* value) const;

  mutable std::mutex m_mutex_;
  State m_state_{State::kUninitialized};
  std::unique_ptr<Transport> m_transport_;
  std::string m_jobid_;
  int m_rank_{0};
  int m_size_{1};
};

Session& GetSession();

}  // namespace crane::pmi2
