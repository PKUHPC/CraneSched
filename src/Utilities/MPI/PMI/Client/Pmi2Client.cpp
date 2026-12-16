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

#include "Pmi2Client.h"

#include <sys/socket.h>

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <cstring>
#include <string_view>

#include "Transport.h"

namespace crane::pmi2 {
namespace {

using crane::pmi::ParseInt;

bool IsTrue(std::string_view value) {
  return value == "TRUE" || value == "true" || value == "1";
}

int ServerError(int rc) {
  if (rc == 0) return PMI2_SUCCESS;
  if (rc == PMI2_ERR_INVALID_ARG) return PMI2_ERR_INVALID_ARG;
  return PMI2_ERR_OTHER;
}

}  // namespace

Session& GetSession() {
  static Session session;
  return session;
}

int Session::CommandLocked(std::string_view command, const Fields& fields,
                           std::string_view expected, Fields* response) {
  if (m_state_ != State::kConnected || m_transport_ == nullptr)
    return PMI2_ERR_INIT;
  Fields request = fields;
  request["cmd"] = std::string(command);
  auto body = Codec::EncodeFrame(request);
  if (!body || !m_transport_->SendFrame(*body)) return PMI2_ERR_OTHER;
  auto response_body = m_transport_->ReceiveFrame();
  if (!response_body) return PMI2_ERR_OTHER;
  auto parsed = Codec::ParseFrame(*response_body);
  if (!parsed) return PMI2_ERR_OTHER;
  auto command_it = parsed->find("cmd");
  if (command_it == parsed->end() || command_it->second != expected)
    return PMI2_ERR_OTHER;
  int rc = 0;
  if (auto it = parsed->find("rc"); it != parsed->end()) {
    auto parsed_rc = ParseInt(it->second);
    if (!parsed_rc) return PMI2_ERR_OTHER;
    rc = *parsed_rc;
  }
  if (response != nullptr) *response = std::move(*parsed);
  return ServerError(rc);
}

int Session::Initialize(int* spawned, int* size, int* rank, int* appnum) {
  if (spawned == nullptr || size == nullptr || rank == nullptr ||
      appnum == nullptr)
    return PMI2_ERR_INVALID_ARG;
  std::lock_guard lock(m_mutex_);
  if (m_state_ == State::kConnected || m_state_ == State::kFinalized)
    return PMI2_ERR_INIT;

  const char* fd_text = std::getenv("PMI_FD");
  if (fd_text == nullptr) {
    m_state_ = State::kSingleton;
    *spawned = 0;
    *size = m_size_ = 1;
    *rank = m_rank_ = 0;
    *appnum = -1;
    if (const char* jobid = std::getenv("PMI_JOBID")) m_jobid_ = jobid;
    return PMI2_SUCCESS;
  }
  const auto fd = ParseInt(fd_text);
  if (!fd || *fd < 0) return PMI2_ERR_INVALID_ARG;

  m_transport_ = std::make_unique<Transport>(*fd, std::chrono::seconds(60));
  auto fail = [&] {
    m_transport_.reset();
    m_state_ = State::kUninitialized;
    return PMI2_ERR_OTHER;
  };

  Fields init{{"cmd", "init"}, {"pmi_version", "2"}, {"pmi_subversion", "0"}};
  if (!m_transport_->SendLine(Codec::EncodeInit(init))) return fail();
  auto init_response = m_transport_->ReceiveLine();
  if (!init_response) return fail();
  auto init_fields = Codec::ParseInit(*init_response);
  if (!init_fields || init_fields->at("cmd") != "response_to_init" ||
      !init_fields->contains("rc") || init_fields->at("rc") != "0")
    return fail();

  int environment_rank = 0;
  if (const char* rank_text = std::getenv("PMI_RANK")) {
    auto parsed_rank = ParseInt(rank_text);
    if (!parsed_rank || *parsed_rank < 0) return fail();
    environment_rank = *parsed_rank;
  }
  Fields fullinit{{"cmd", "fullinit"},
                  {"pmirank", std::to_string(environment_rank)},
                  {"threaded", "FALSE"}};
  if (const char* pmi_id = std::getenv("PMI_ID"))
    fullinit.emplace("srcid", pmi_id);
  if (const char* pmi_jobid = std::getenv("PMI_JOBID")) {
    m_jobid_ = pmi_jobid;
    fullinit.emplace("pmijobid", pmi_jobid);
  }
  auto body = Codec::EncodeFrame(fullinit);
  if (!body || !m_transport_->SendFrame(*body)) return fail();
  auto full_response = m_transport_->ReceiveFrame();
  if (!full_response) return fail();
  auto fields = Codec::ParseFrame(*full_response);
  if (!fields) return fail();
  auto command_it = fields->find("cmd");
  if (command_it == fields->end() || command_it->second != "fullinit-response")
    return fail();
  auto rc = fields->find("rc");
  if (rc == fields->end() || rc->second != "0") return fail();

  auto read_required = [&](const char* key) -> std::optional<int> {
    auto it = fields->find(key);
    return it == fields->end() ? std::nullopt : ParseInt(it->second);
  };
  auto response_rank = read_required("rank");
  auto response_size = read_required("size");
  auto response_appnum = read_required("appnum");
  if (!response_rank || !response_size || !response_appnum ||
      *response_size < 1 || *response_rank < 0 ||
      *response_rank >= *response_size)
    return fail();

  m_rank_ = *response_rank;
  m_size_ = *response_size;
  m_state_ = State::kConnected;
  *spawned = fields->contains("spawner-jobid") ? 1 : 0;
  *size = m_size_;
  *rank = m_rank_;
  *appnum = *response_appnum;
  return PMI2_SUCCESS;
}

int Session::Finalize() {
  std::lock_guard lock(m_mutex_);
  if (m_state_ == State::kUninitialized) return PMI2_ERR_INIT;
  if (m_state_ == State::kConnected) {
    Fields response;
    int result = CommandLocked("finalize", {}, "finalize-response", &response);
    m_transport_->Close();
    m_transport_.reset();
    m_state_ = State::kFinalized;
    return result;
  }
  m_state_ = State::kFinalized;
  return PMI2_SUCCESS;
}

int Session::Initialized() const {
  std::lock_guard lock(m_mutex_);
  return m_state_ == State::kSingleton || m_state_ == State::kConnected;
}

int Session::Abort(int flag, const char* message) {
  {
    std::lock_guard lock(m_mutex_);
    if (m_state_ != State::kConnected && m_state_ != State::kSingleton)
      return PMI2_ERR_INIT;
    if (m_transport_) {
      Fields request{{"cmd", "abort"},
                     {"isworld", flag ? "TRUE" : "FALSE"},
                     {"msg", message == nullptr ? "" : message}};
      if (auto body = Codec::EncodeFrame(request))
        (void)m_transport_->SendFrame(*body);
      m_transport_.reset();
    }
    m_state_ = State::kFinalized;
  }
  // exit runs application callbacks, which may re-enter PMI. The terminal
  // session must be unlocked before those callbacks run. flag is a scope,
  // not a process exit status.
  std::exit(EXIT_FAILURE);
}

int Session::CopyValue(std::string_view source, char* destination, int capacity,
                       int* value_length) const {
  if (destination == nullptr || value_length == nullptr || capacity <= 0)
    return PMI2_ERR_INVALID_ARG;
  const auto length = static_cast<int>(source.size());
  const auto copied = std::min<int>(length, capacity - 1);
  std::memcpy(destination, source.data(), copied);
  destination[copied] = '\0';
  *value_length = copied == length ? length : -length;
  return PMI2_SUCCESS;
}

int Session::JobGetId(char* jobid, int size) {
  if (jobid == nullptr || size <= 0) return PMI2_ERR_INVALID_ARG;
  std::lock_guard lock(m_mutex_);
  if (m_state_ == State::kSingleton) {
    std::string_view value = m_jobid_;
    const auto copied = std::min<int>(value.size(), size - 1);
    std::memcpy(jobid, value.data(), copied);
    jobid[copied] = '\0';
    return copied == static_cast<int>(value.size()) ? PMI2_SUCCESS
                                                    : PMI2_ERR_INVALID_LENGTH;
  }
  Fields response;
  int result = CommandLocked("job-getid", {}, "job-getid-response", &response);
  if (result != PMI2_SUCCESS) return result;
  auto it = response.find("jobid");
  if (it == response.end()) return PMI2_ERR_OTHER;
  const auto copied = std::min<int>(it->second.size(), size - 1);
  std::memcpy(jobid, it->second.data(), copied);
  jobid[copied] = '\0';
  return copied == static_cast<int>(it->second.size())
             ? PMI2_SUCCESS
             : PMI2_ERR_INVALID_LENGTH;
}

int Session::JobGetRank(int* rank) const {
  if (rank == nullptr) return PMI2_ERR_INVALID_ARG;
  std::lock_guard lock(m_mutex_);
  if (m_state_ == State::kUninitialized || m_state_ == State::kFinalized)
    return PMI2_ERR_INIT;
  *rank = m_rank_;
  return PMI2_SUCCESS;
}

int Session::InfoGetSize(int* size) const {
  if (size == nullptr) return PMI2_ERR_INVALID_ARG;
  std::lock_guard lock(m_mutex_);
  if (m_state_ == State::kUninitialized || m_state_ == State::kFinalized)
    return PMI2_ERR_INIT;
  *size = m_size_;
  return PMI2_SUCCESS;
}

int Session::ValidateKeyValue(const char* key, const char* value) const {
  if (key == nullptr || value == nullptr) return PMI2_ERR_INVALID_ARG;
  const auto key_length = std::strlen(key);
  const auto value_length = std::strlen(value);
  if (key_length == 0 || key_length >= Codec::kMaxKey)
    return PMI2_ERR_INVALID_KEY_LENGTH;
  if (value_length >= Codec::kMaxValue) return PMI2_ERR_INVALID_VAL_LENGTH;
  return PMI2_SUCCESS;
}

int Session::KvsPut(const char* key, const char* value) {
  int result = ValidateKeyValue(key, value);
  if (result != PMI2_SUCCESS) return result;
  std::lock_guard lock(m_mutex_);
  return CommandLocked("kvs-put", {{"key", key}, {"value", value}},
                       "kvs-put-response", nullptr);
}

int Session::KvsFence() {
  std::lock_guard lock(m_mutex_);
  return CommandLocked("kvs-fence", {}, "kvs-fence-response", nullptr);
}

int Session::KvsGet(const char* jobid, int source, const char* key, char* value,
                    int maxvalue, int* value_length) {
  if (key == nullptr || value == nullptr || value_length == nullptr ||
      maxvalue <= 0)
    return PMI2_ERR_INVALID_ARG;
  if (std::strlen(key) >= Codec::kMaxKey) return PMI2_ERR_INVALID_KEY_LENGTH;
  std::lock_guard lock(m_mutex_);
  if (m_state_ != State::kConnected) return PMI2_ERR_INIT;
  Fields response;
  int result = CommandLocked("kvs-get",
                             {{"jobid", jobid == nullptr ? m_jobid_ : jobid},
                              {"srcid", std::to_string(source)},
                              {"key", key}},
                             "kvs-get-response", &response);
  if (result != PMI2_SUCCESS) return result;
  auto found = response.find("found");
  auto found_value = response.find("value");
  if (found == response.end() || !IsTrue(found->second) ||
      found_value == response.end())
    return PMI2_ERR_OTHER;
  return CopyValue(found_value->second, value, maxvalue, value_length);
}

int Session::AttributeGetLocked(std::string_view command, const char* name,
                                char* value, int value_length, int* found,
                                bool wait) {
  if (name == nullptr || value == nullptr || found == nullptr ||
      value_length <= 0)
    return PMI2_ERR_INVALID_ARG;
  if (std::strlen(name) >= Codec::kMaxKey) return PMI2_ERR_INVALID_KEY_LENGTH;
  Fields response;
  int result =
      CommandLocked(command, {{"key", name}, {"wait", wait ? "TRUE" : "FALSE"}},
                    command == "info-getnodeattr" ? "info-getnodeattr-response"
                                                  : "info-getjobattr-response",
                    &response);
  if (result != PMI2_SUCCESS) return result;
  auto found_value = response.find("found");
  if (found_value == response.end()) return PMI2_ERR_OTHER;
  *found = IsTrue(found_value->second) ? 1 : 0;
  if (!*found) {
    value[0] = '\0';
    return PMI2_SUCCESS;
  }
  auto value_it = response.find("value");
  if (value_it == response.end()) return PMI2_ERR_OTHER;
  int ignored_length = 0;
  return CopyValue(value_it->second, value, value_length, &ignored_length);
}

int Session::NodeAttrGet(const char* name, char* value, int value_length,
                         int* found, int wait) {
  std::lock_guard lock(m_mutex_);
  return AttributeGetLocked("info-getnodeattr", name, value, value_length,
                            found, wait != 0);
}

int Session::NodeAttrPut(const char* name, const char* value) {
  int result = ValidateKeyValue(name, value);
  if (result != PMI2_SUCCESS) return result;
  std::lock_guard lock(m_mutex_);
  return CommandLocked("info-putnodeattr", {{"key", name}, {"value", value}},
                       "info-putnodeattr-response", nullptr);
}

int Session::JobAttrGet(const char* name, char* value, int value_length,
                        int* found) {
  std::lock_guard lock(m_mutex_);
  return AttributeGetLocked("info-getjobattr", name, value, value_length, found,
                            false);
}

int Session::CopyArray(std::string_view source, int* array, int array_length,
                       int* output_length) const {
  if (array == nullptr || output_length == nullptr || array_length < 0)
    return PMI2_ERR_INVALID_ARG;
  if (source.empty()) {
    *output_length = 0;
    return PMI2_SUCCESS;
  }
  size_t start = 0;
  int count = 0;
  while (start <= source.size()) {
    size_t end = source.find(',', start);
    if (end == std::string_view::npos) end = source.size();
    if (count >= array_length) return PMI2_ERR_INVALID_SIZE;
    auto parsed = ParseInt(source.substr(start, end - start));
    if (!parsed) return PMI2_ERR_OTHER;
    array[count++] = *parsed;
    if (end == source.size()) break;
    start = end + 1;
  }
  *output_length = count;
  return PMI2_SUCCESS;
}

int Session::NodeAttrGetIntArray(const char* name, int* array, int array_length,
                                 int* output_length, int* found) {
  return AttributeGetIntArray("info-getnodeattr", name, array, array_length,
                              output_length, found);
}

int Session::JobAttrGetIntArray(const char* name, int* array, int array_length,
                                int* output_length, int* found) {
  return AttributeGetIntArray("info-getjobattr", name, array, array_length,
                              output_length, found);
}

int Session::AttributeGetIntArray(std::string_view command, const char* name,
                                  int* array, int array_length,
                                  int* output_length, int* found) {
  if (name == nullptr || array == nullptr || output_length == nullptr ||
      found == nullptr)
    return PMI2_ERR_INVALID_ARG;
  std::lock_guard lock(m_mutex_);
  if (m_state_ != State::kConnected) return PMI2_ERR_INIT;
  Fields request{{"key", name}};
  if (command == "info-getnodeattr") request["wait"] = "FALSE";
  Fields response;
  int result = CommandLocked(command, request,
                             std::string(command) + "-response", &response);
  if (result != PMI2_SUCCESS) return result;
  auto found_value = response.find("found");
  if (found_value == response.end()) return PMI2_ERR_OTHER;
  *found = IsTrue(found_value->second) ? 1 : 0;
  if (!*found) {
    *output_length = 0;
    return PMI2_SUCCESS;
  }
  auto value = response.find("value");
  return value == response.end()
             ? PMI2_ERR_OTHER
             : CopyArray(value->second, array, array_length, output_length);
}

int Session::Ring(const char* value, int* rank, int* ranks, char* left,
                  char* right, int maxvalue) {
  if (value == nullptr || rank == nullptr || ranks == nullptr ||
      left == nullptr || right == nullptr || maxvalue <= 0)
    return PMI2_ERR_INVALID_ARG;
  std::lock_guard lock(m_mutex_);
  if (m_state_ == State::kSingleton) {
    *rank = 0;
    *ranks = 1;
    std::strncpy(left, value, maxvalue - 1);
    std::strncpy(right, value, maxvalue - 1);
    left[maxvalue - 1] = right[maxvalue - 1] = '\0';
    return PMI2_SUCCESS;
  }
  Fields response;
  int result = CommandLocked(
      "ring",
      {{"ring-count", "1"}, {"ring-left", value}, {"ring-right", value}},
      "ring-response", &response);
  if (result != PMI2_SUCCESS) return result;
  auto read = [&](const char* key, std::string* destination) {
    auto it = response.find(key);
    if (it == response.end()) return false;
    *destination = it->second;
    return true;
  };
  auto rank_it = response.find("ring-count");
  std::string left_value, right_value;
  auto response_rank = rank_it == response.end() ? std::optional<int>{}
                                                 : ParseInt(rank_it->second);
  if (!response_rank || *response_rank < 0 || *response_rank >= m_size_ ||
      !read("ring-left", &left_value) || !read("ring-right", &right_value))
    return PMI2_ERR_OTHER;
  *rank = *response_rank;
  *ranks = m_size_;
  std::strncpy(left, left_value.c_str(), maxvalue - 1);
  std::strncpy(right, right_value.c_str(), maxvalue - 1);
  left[maxvalue - 1] = right[maxvalue - 1] = '\0';
  return PMI2_SUCCESS;
}

}  // namespace crane::pmi2

using crane::pmi2::GetSession;

extern "C" {

int PMI2_Init(int* spawned, int* size, int* rank, int* appnum) {
  return GetSession().Initialize(spawned, size, rank, appnum);
}

int PMI2_Finalize(void) { return GetSession().Finalize(); }

int PMI2_Initialized(void) { return GetSession().Initialized(); }

int PMI2_Abort(int flag, const char msg[]) {
  return GetSession().Abort(flag, msg);
}

int PMI2_Job_Spawn(int count, const char*[], int[], const char***, const int[],
                   const int[], const struct MPID_Info*[], int,
                   const struct MPID_Info*[], char jobId[], int jobIdSize,
                   int errors[]) {
  if (count < 0 || (jobId != nullptr && jobIdSize < 0))
    return PMI2_ERR_INVALID_ARG;
  if (errors != nullptr) std::fill_n(errors, count, PMI2_ERR_NOT_SUPPORTED);
  if (jobId != nullptr && jobIdSize > 0) jobId[0] = '\0';
  return PMI2_ERR_NOT_SUPPORTED;
}

int PMI2_Job_GetId(char jobid[], int jobid_size) {
  return GetSession().JobGetId(jobid, jobid_size);
}

int PMI2_Job_GetRank(int* rank) { return GetSession().JobGetRank(rank); }

int PMI2_Info_GetSize(int* size) { return GetSession().InfoGetSize(size); }

int PMI2_Job_Connect(const char[], PMI2_Connect_comm_t*) {
  return PMI2_ERR_NOT_SUPPORTED;
}

int PMI2_Job_Disconnect(const char[]) { return PMI2_ERR_NOT_SUPPORTED; }

int PMIX_Ring(const char value[], int* rank, int* ranks, char left[],
              char right[], int maxvalue) {
  return GetSession().Ring(value, rank, ranks, left, right, maxvalue);
}

int PMI2_KVS_Put(const char key[], const char value[]) {
  return GetSession().KvsPut(key, value);
}

int PMI2_KVS_Fence(void) { return GetSession().KvsFence(); }

int PMI2_KVS_Get(const char* jobid, int src_pmi_id, const char key[],
                 char value[], int maxvalue, int* vallen) {
  return GetSession().KvsGet(jobid, src_pmi_id, key, value, maxvalue, vallen);
}

int PMI2_Info_GetNodeAttr(const char name[], char value[], int valuelen,
                          int* found, int waitfor) {
  return GetSession().NodeAttrGet(name, value, valuelen, found, waitfor);
}

int PMI2_Info_GetNodeAttrIntArray(const char name[], int array[], int arraylen,
                                  int* outlen, int* found) {
  return GetSession().NodeAttrGetIntArray(name, array, arraylen, outlen, found);
}

int PMI2_Info_PutNodeAttr(const char name[], const char value[]) {
  return GetSession().NodeAttrPut(name, value);
}

int PMI2_Info_GetJobAttr(const char name[], char value[], int valuelen,
                         int* found) {
  return GetSession().JobAttrGet(name, value, valuelen, found);
}

int PMI2_Info_GetJobAttrIntArray(const char name[], int array[], int arraylen,
                                 int* outlen, int* found) {
  return GetSession().JobAttrGetIntArray(name, array, arraylen, outlen, found);
}

int PMI2_Nameserv_publish(const char[], const struct MPID_Info*, const char[]) {
  return PMI2_ERR_NOT_SUPPORTED;
}

int PMI2_Nameserv_lookup(const char[], const struct MPID_Info*, char port[],
                         int portLen) {
  if (port != nullptr && portLen > 0) port[0] = '\0';
  return PMI2_ERR_NOT_SUPPORTED;
}

int PMI2_Nameserv_unpublish(const char[], const struct MPID_Info*) {
  return PMI2_ERR_NOT_SUPPORTED;
}

}  // extern "C"
