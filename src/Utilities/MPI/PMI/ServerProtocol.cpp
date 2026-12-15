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

#include "PMI/ServerInternal.h"
#include "crane/Logger.h"
#include "fmt/format.h"

namespace pmi {

void Server::Impl::Reply_(Client& c, const Fields& request, Fields fields,
                          int rc) {
  const auto& command = request.at("cmd");
  if (c.protocol == Protocol::kPmi11) {
    static const std::map<std::string, std::string> responses{
        {"get_maxes", "maxes"},        {"get_universe_size", "universe_size"},
        {"get_appnum", "appnum"},      {"get_my_kvsname", "my_kvsname"},
        {"put", "put_result"},         {"get", "get_result"},
        {"barrier_in", "barrier_out"}, {"finalize", "finalize_ack"}};
    auto response = responses.find(command);
    std::string_view response_command = "error";
    if (response == responses.end()) {
      fields["errmsg"] = "unsupported_command";
      if (rc == 0) rc = 14;
    } else {
      response_command = response->second;
    }
    fields["rc"] = std::to_string(rc);
    auto line = pmi1::Codec::EncodeLine(response_command, fields);
    if (!line || c.output.size() + line->size() > 2 * kMaxFrame) {
      Fail_("PMI-1 response exceeds the protocol limit");
      return;
    }
    c.output += *line;
    Wake_();
    return;
  }

  fields["cmd"] = command + "-response";
  fields["rc"] = std::to_string(rc);
  if (auto it = request.find("thrid"); it != request.end())
    fields["thrid"] = it->second;
  auto body = crane::pmi2::Codec::EncodeFrame(fields);
  if (!body || c.output.size() + 6 + body->size() > 2 * kMaxFrame) {
    Fail_("PMI-2 response exceeds the protocol limit");
    return;
  }
  c.output += fmt::format("{:6}", body->size());
  c.output += *body;
  Wake_();
}

void Server::Impl::Attribute_(Client& c, const Fields& request,
                              const Fields& attributes) {
  auto it = attributes.find(request.at("key"));
  Fields response{{"found", it == attributes.end() ? "FALSE" : "TRUE"}};
  if (it != attributes.end()) response["value"] = it->second;
  Reply_(c, request, std::move(response));
}
void Server::Impl::WaitForFence_(Client& c, const pmi1::Fields& request) {
  c.waiting = Fields(request.begin(), request.end());
  c.deadline = std::chrono::steady_clock::now() + m_timeout_;
  StartFenceDeadline_();
}

void Server::Impl::Finalize_(Client& c, const pmi1::Fields& request) {
  c.finalized = true;
  c.closing = true;
  Reply_(c, request, {});
}

void Server::Impl::Pmi1InvalidRequest_(Client& c, const pmi1::Fields& request) {
  Reply_(c, request, {{"errmsg", "invalid_argument"}}, 3);
}

void Server::Impl::Pmi1GetMaxes_(Client& c, const pmi1::Fields& request) {
  Reply_(
      c, request,
      {{"kvsname_max", "256"}, {"keylen_max", "64"}, {"vallen_max", "1024"}});
}

void Server::Impl::Pmi1GetUniverseSize_(Client& c,
                                        const pmi1::Fields& request) {
  Reply_(c, request, {{"size", std::to_string(m_step_.task_node_list_size())}});
}

void Server::Impl::Pmi1GetAppnum_(Client& c, const pmi1::Fields& request) {
  Reply_(c, request, {{"appnum", "-1"}});
}

void Server::Impl::Pmi1GetKvsName_(Client& c, const pmi1::Fields& request) {
  Reply_(c, request, {{"kvsname", m_jobid_}});
}

void Server::Impl::Pmi1Put_(Client& c, const pmi1::Fields& request) {
  if ((request.contains("kvsname") && request.at("kvsname") != m_jobid_) ||
      !request.contains("key") || !request.contains("value") ||
      request.at("key").empty() || request.at("key").size() >= kMaxKey ||
      request.at("value").size() >= kMaxValue) {
    Pmi1InvalidRequest_(c, request);
    return;
  }
  m_pending_kvs_[request.at("key")] = request.at("value");
  Reply_(c, request, {});
}

void Server::Impl::Pmi1Get_(Client& c, const pmi1::Fields& request) {
  if ((request.contains("kvsname") && request.at("kvsname") != m_jobid_) ||
      !request.contains("key") || request.at("key").empty() ||
      request.at("key").size() >= kMaxKey) {
    Pmi1InvalidRequest_(c, request);
    return;
  }
  auto it = m_visible_kvs_.find(request.at("key"));
  if (it == m_visible_kvs_.end())
    Reply_(c, request, {}, 1);
  else
    Reply_(c, request, {{"value", it->second}});
}

void Server::Impl::Pmi1Abort_(Client&, const pmi1::Fields&) {
  Fail_("PMI-1 client requested Abort");
}

void Server::Impl::RequestPmi11_(Client& c, const pmi1::Fields& request) {
  if (!c.initialized || c.finalized || c.waiting) {
    Fail_("PMI-1 request out of order");
    return;
  }
  using Handler = void (Impl::*)(Client&, const pmi1::Fields&);
  static const std::map<std::string, Handler> handlers{
      {"get_maxes", &Impl::Pmi1GetMaxes_},
      {"get_universe_size", &Impl::Pmi1GetUniverseSize_},
      {"get_appnum", &Impl::Pmi1GetAppnum_},
      {"get_my_kvsname", &Impl::Pmi1GetKvsName_},
      {"put", &Impl::Pmi1Put_},
      {"get", &Impl::Pmi1Get_},
      {"barrier_in", &Impl::WaitForFence_},
      {"finalize", &Impl::Finalize_},
      {"abort", &Impl::Pmi1Abort_}};
  auto handler = handlers.find(request.at("cmd"));
  if (handler == handlers.end()) {
    Reply_(c, request, {{"errmsg", "unsupported_command"}}, 14);
    return;
  }
  (this->*handler->second)(c, request);
}

void Server::Impl::Request_(Client& client, const Fields& request) {
  const auto& command = request.at("cmd");
  if (command == "fullinit" && !client.initialized) {
    Pmi2Initialize_(client, request);
    return;
  }
  if (!client.initialized || client.finalized || client.waiting) {
    Fail_("request out of order");
    return;
  }
  using Handler = void (Impl::*)(Client&, const Fields&);
  static const std::map<std::string, Handler> handlers{
      {"finalize", &Impl::Finalize_},
      {"abort", &Impl::Pmi2Abort_},
      {"job-getid", &Impl::Pmi2JobId_},
      {"kvs-put", &Impl::Pmi2Put_},
      {"info-putnodeattr", &Impl::Pmi2Put_},
      {"kvs-get", &Impl::Pmi2Get_},
      {"kvs-fence", &Impl::WaitForFence_},
      {"ring", &Impl::WaitForRing_},
      {"info-getjobattr", &Impl::Pmi2Attribute_},
      {"info-getnodeattr", &Impl::Pmi2Attribute_}};
  auto handler = handlers.find(command);
  if (handler == handlers.end()) {
    Reply_(client, request, {{"errmsg", "operation not supported"}}, 14);
    return;
  }
  (this->*handler->second)(client, request);
}

void Server::Impl::Pmi2Initialize_(Client& client, const Fields& request) {
  auto rank = request.find("pmirank");
  if (rank == request.end() || ParseNumber(rank->second) != client.rank) {
    Reply_(client, request,
           {{"errmsg", "rank does not match the assigned channel"}}, 3);
    return;
  }
  client.initialized = true;
  Reply_(client, request,
         {{"pmi-version", "2"},
          {"pmi-subversion", "0"},
          {"rank", std::to_string(client.rank)},
          {"size", std::to_string(m_step_.task_node_list_size())},
          {"appnum", "0"},
          {"debugged", "FALSE"},
          {"pmiverbose", "FALSE"}});
}

void Server::Impl::Pmi2Abort_(Client&, const Fields&) {
  Fail_("client requested Abort");
}
void Server::Impl::Pmi2JobId_(Client& client, const Fields& request) {
  Reply_(client, request, {{"jobid", m_jobid_}});
}
void Server::Impl::Pmi2Put_(Client& client, const Fields& request) {
  if (!request.contains("key") || !request.contains("value") ||
      request.at("key").empty() || request.at("key").size() >= kMaxKey ||
      request.at("value").size() >= kMaxValue) {
    Reply_(client, request, {{"errmsg", "invalid key or value length"}}, 3);
    return;
  }
  const bool node_attribute = request.at("cmd") == "info-putnodeattr";
  auto& destination = node_attribute ? m_node_attrs_ : m_pending_kvs_;
  destination[request.at("key")] = request.at("value");
  Reply_(client, request, {});
  if (!node_attribute) return;
  for (auto& [rank, waiting] : m_clients_) {
    if (waiting->waiting && waiting->waiting->at("cmd") == "info-getnodeattr" &&
        m_node_attrs_.contains(waiting->waiting->at("key"))) {
      Attribute_(*waiting, *waiting->waiting, m_node_attrs_);
      waiting->waiting.reset();
    }
  }
}
void Server::Impl::Pmi2Get_(Client& client, const Fields& request) {
  const auto jobid = request.find("jobid");
  if (!request.contains("key") ||
      (jobid != request.end() && !jobid->second.empty() &&
       jobid->second != m_jobid_)) {
    Reply_(client, request, {{"errmsg", "invalid job or key"}}, 3);
    return;
  }
  auto it = m_visible_kvs_.find(request.at("key"));
  if (it == m_visible_kvs_.end())
    Reply_(client, request, {{"errmsg", "key not found"}}, 4);
  else
    Reply_(client, request, {{"value", it->second}, {"found", "TRUE"}});
}
void Server::Impl::Pmi2Attribute_(Client& client, const Fields& request) {
  if (!request.contains("key")) {
    Reply_(client, request, {}, 3);
    return;
  }
  if (request.at("cmd") == "info-getjobattr") {
    Attribute_(client, request, m_job_attrs_);
    return;
  }
  if (!m_node_attrs_.contains(request.at("key")) && request.contains("wait") &&
      request.at("wait") == "TRUE") {
    client.waiting = request;
    client.deadline = std::chrono::steady_clock::now() + m_timeout_;
    return;
  }
  Attribute_(client, request, m_node_attrs_);
}

void Server::Impl::Decode_(Client& c) {
  while (!c.input.empty() && !m_failed_ && !c.closing) {
    if (!c.protocol.has_value()) {
      auto end = c.input.find('\n');
      if (end == std::string::npos) {
        if (c.input.size() > 1024) Fail_("oversized PMI initialization");
        return;
      }
      auto request =
          pmi1::Codec::ParseLine(std::string_view(c.input).substr(0, end + 1));
      if (!request || request->at("cmd") != "init") {
        Fail_("invalid PMI initialization");
        return;
      }
      auto version = request->contains("pmi_version")
                         ? ParseNumber(request->at("pmi_version"))
                         : std::nullopt;
      auto subversion = request->contains("pmi_subversion")
                            ? ParseNumber(request->at("pmi_subversion"))
                            : std::nullopt;
      Protocol requested_protocol = Protocol::kPmi20;
      bool supported = false;
      if (version && subversion && *version == 1 && *subversion == 1) {
        requested_protocol = Protocol::kPmi11;
        supported = true;
      } else if (version && subversion && *version == 2 && *subversion == 0) {
        supported = true;
      }
      const bool version_supported = supported;
      const bool consistent = !version_supported || !m_protocol_ ||
                              *m_protocol_ == requested_protocol;
      supported = version_supported && consistent;
      if (supported) {
        m_protocol_ = requested_protocol;
        c.protocol = requested_protocol;
        c.initialized = requested_protocol == Protocol::kPmi11;
        c.deadline = std::chrono::steady_clock::now() + m_timeout_;
      }
      if (!consistent) Fail_("inconsistent PMI protocol versions in step");
      uint32_t response_version = version.value_or(2);
      uint32_t response_subversion = subversion.value_or(0);
      if (!consistent && m_protocol_) {
        response_version = static_cast<uint32_t>(*m_protocol_);
        response_subversion = *m_protocol_ == Protocol::kPmi11 ? 1 : 0;
      }
      auto response = pmi1::Codec::EncodeLine(
          "response_to_init",
          {{"rc", supported ? "0" : "1"},
           {"pmi_version", std::to_string(response_version)},
           {"pmi_subversion", std::to_string(response_subversion)}});
      if (!response || c.output.size() + response->size() > 2 * kMaxFrame) {
        Fail_("invalid PMI initialization response");
        return;
      }
      c.output += *response;
      c.input.erase(0, end + 1);
      c.closing = !supported;
    } else {
      if (c.protocol == Protocol::kPmi11) {
        auto end = c.input.find('\n');
        if (end == std::string::npos) {
          if (c.input.size() > pmi1::Codec::kMaxLine)
            Fail_("oversized PMI-1 request");
          return;
        }
        auto request = pmi1::Codec::ParseLine(
            std::string_view(c.input).substr(0, end + 1));
        if (!request) {
          Fail_("invalid PMI-1 fields");
          return;
        }
        c.input.erase(0, end + 1);
        RequestPmi11_(c, *request);
        continue;
      }
      if (c.input.size() < 6) return;
      auto header = std::string_view(c.input).substr(0, 6);
      while (!header.empty() && header.front() == ' ') header.remove_prefix(1);
      while (!header.empty() && header.back() == ' ') header.remove_suffix(1);
      auto length = ParseNumber(header);
      if (!length || *length == 0 || *length > kMaxFrame) {
        Fail_("invalid PMI-2 frame length");
        return;
      }
      if (c.input.size() < 6 + *length) return;
      auto request = crane::pmi2::Codec::ParseFrame(
          std::string_view(c.input).substr(6, *length));
      if (!request) {
        Fail_("invalid PMI-2 fields");
        return;
      }
      c.input.erase(0, 6 + *length);
      Request_(c, *request);
    }
  }
}

}  // namespace pmi
