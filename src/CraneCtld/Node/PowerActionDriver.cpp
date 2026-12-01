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

#include "Node/PowerActionDriver.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <iomanip>
#include <map>
#include <nlohmann/json.hpp>
#include <sstream>
#include <system_error>

#include "crane/Logger.h"
#include "crane/PrologEpilogExecutor.h"

namespace Ctld::power {

namespace {

constexpr char kSafeDefaultPath[] =
    "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

const char* ActionEnvValue(Action action) {
  switch (action) {
  case Action::Suspend:
    return "suspend";
  case Action::Resume:
    return "resume";
  case Action::ResumeFailed:
    return "resume-failed";
  }
  return "unknown";
}

struct ParsedHost {
  std::string prefix;
  bool has_number{false};
  int width{0};
  uint64_t number{0};
  std::string raw;
};

ParsedHost ParseHostName(const std::string& host) {
  ParsedHost out;
  out.raw = host;
  size_t pos = host.size();
  while (pos > 0 &&
         std::isdigit(static_cast<unsigned char>(host[pos - 1])) != 0) {
    --pos;
  }
  if (pos == host.size() || pos == 0) return out;
  const std::string digits = host.substr(pos);
  if (digits.size() > 18) return out;
  out.prefix = host.substr(0, pos);
  out.has_number = true;
  out.width = static_cast<int>(digits.size());
  out.number = std::stoull(digits);
  return out;
}

std::string FormatPaddedNumber(uint64_t value, int width) {
  std::ostringstream oss;
  oss << std::setw(width) << std::setfill('0') << value;
  return oss.str();
}

}  // namespace

bool ValidatePowerProgram(const std::string& path, std::string* error) {
  auto fail = [&](const std::string& msg) {
    if (error) *error = msg;
    return false;
  };
  if (path.empty() || path[0] != '/') {
    return fail("power program path must be absolute: '" + path + "'");
  }
  struct stat st{};
  if (stat(path.c_str(), &st) != 0) {
    return fail("cannot stat power program '" + path + "': " + strerror(errno));
  }
  if (!S_ISREG(st.st_mode)) {
    return fail("power program is not a regular file: '" + path + "'");
  }
  if ((st.st_mode & (S_IWGRP | S_IWOTH)) != 0) {
    return fail("power program must not be group- or world-writable: '" + path +
                "'");
  }
  if (access(path.c_str(), X_OK) != 0) {
    return fail("power program is not executable: '" + path +
                "': " + strerror(errno));
  }
  return true;
}

std::string FormatHostList(std::vector<std::string> nodes) {
  if (nodes.empty()) return {};
  std::ranges::sort(nodes);
  nodes.erase(std::unique(nodes.begin(), nodes.end()), nodes.end());
  if (nodes.size() == 1) return nodes.front();

  std::vector<ParsedHost> parsed;
  parsed.reserve(nodes.size());
  for (const auto& n : nodes) parsed.push_back(ParseHostName(n));

  // Group numeric hosts by (prefix, width) so zero-padding is preserved.
  struct GroupKey {
    std::string prefix;
    int width{0};
    bool operator<(const GroupKey& other) const {
      if (prefix != other.prefix) return prefix < other.prefix;
      return width < other.width;
    }
  };
  std::map<GroupKey, std::vector<uint64_t>> grouped;
  std::vector<std::string> plain;
  for (const auto& h : parsed) {
    if (!h.has_number) {
      plain.push_back(h.raw);
      continue;
    }
    grouped[{h.prefix, h.width}].push_back(h.number);
  }

  std::vector<std::string> parts;
  for (auto& [key, nums] : grouped) {
    std::ranges::sort(nums);
    nums.erase(std::unique(nums.begin(), nums.end()), nums.end());
    if (nums.size() == 1) {
      parts.push_back(key.prefix + FormatPaddedNumber(nums.front(), key.width));
      continue;
    }
    std::vector<std::string> ranges;
    size_t i = 0;
    while (i < nums.size()) {
      size_t j = i;
      while (j + 1 < nums.size() && nums[j + 1] == nums[j] + 1) ++j;
      if (i == j) {
        ranges.push_back(FormatPaddedNumber(nums[i], key.width));
      } else {
        ranges.push_back(FormatPaddedNumber(nums[i], key.width) + "-" +
                         FormatPaddedNumber(nums[j], key.width));
      }
      i = j + 1;
    }
    std::string expr = key.prefix + "[";
    for (size_t k = 0; k < ranges.size(); ++k) {
      if (k > 0) expr.push_back(',');
      expr += ranges[k];
    }
    expr.push_back(']');
    parts.push_back(std::move(expr));
  }
  for (const auto& raw : plain) parts.push_back(raw);

  std::string out;
  for (size_t i = 0; i < parts.size(); ++i) {
    if (i > 0) out.push_back(',');
    out += parts[i];
  }
  return out;
}

std::string BuildResumeJson(const std::string& all_nodes_resume,
                            const std::vector<ResumeJobContext>& jobs) {
  nlohmann::json doc;
  doc["all_nodes_resume"] = all_nodes_resume;
  nlohmann::json job_array = nlohmann::json::array();
  for (const auto& job : jobs) {
    nlohmann::json entry;
    entry["job_id"] = job.job_id;
    entry["partition"] = job.partition;
    entry["nodes_alloc"] = job.nodes_alloc;
    entry["nodes_resume"] = job.nodes_resume;
    if (job.reservation.empty()) {
      entry["reservation"] = nullptr;
    } else {
      entry["reservation"] = job.reservation;
    }
    job_array.push_back(std::move(entry));
  }
  doc["jobs"] = std::move(job_array);
  return doc.dump();
}

std::unordered_map<std::string, ProbeState> ParseProbeOutput(
    const std::string& stdout_text) {
  std::unordered_map<std::string, ProbeState> results;
  std::istringstream stream(stdout_text);
  std::string line;
  while (std::getline(stream, line)) {
    std::istringstream row(line);
    std::string node, state;
    if (!(row >> node)) continue;
    if (!node.empty() && node[0] == '#') continue;
    if (!(row >> state)) continue;
    std::ranges::transform(state, state.begin(), [](unsigned char c) {
      return static_cast<char>(std::tolower(c));
    });
    if (state == "on" || state == "up" || state == "powered_on") {
      results[node] = ProbeState::On;
    } else if (state == "off" || state == "down" || state == "powered_off") {
      results[node] = ProbeState::Off;
    } else {
      results[node] = ProbeState::Unknown;
    }
  }
  return results;
}

ProgramDriver::ProgramDriver(ProgramConfig config, OutcomeCallback outcome_cb)
    : config_(std::move(config)),
      outcome_cb_(std::move(outcome_cb)),
      executor_(std::make_unique<util::os::PrologEpilogExecutor>()) {
  if (!config_.state_dir.empty()) {
    std::error_code ec;
    const auto tmp_dir = config_.state_dir / "tmp";
    std::filesystem::create_directories(tmp_dir, ec);
    for (const auto& entry : std::filesystem::directory_iterator(tmp_dir, ec)) {
      if (entry.is_regular_file()) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
  }
}

ProgramDriver::~ProgramDriver() { Shutdown(); }

void ProgramDriver::Shutdown() {
  if (executor_) {
    executor_->Shutdown(std::chrono::seconds(10));
    executor_.reset();
  }
}

std::string ProgramDriver::WriteResumeFile_(const std::string& json_payload) {
  if (config_.state_dir.empty()) return {};
  const auto tmp_dir = config_.state_dir / "tmp";
  std::error_code ec;
  std::filesystem::create_directories(tmp_dir, ec);
  if (ec) {
    CRANE_ERROR("Failed to create power saving tmp dir '{}': {}",
                tmp_dir.string(), ec.message());
    return {};
  }
  const uint64_t id = ++resume_file_seq_;
  const auto path = tmp_dir / ("resume-" + std::to_string(getpid()) + "-" +
                               std::to_string(id) + ".json");
  int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
  if (fd < 0) {
    CRANE_ERROR("Failed to create CRANE_RESUME_FILE '{}': {}", path.string(),
                strerror(errno));
    return {};
  }
  const char* data = json_payload.data();
  size_t remaining = json_payload.size();
  bool ok = true;
  while (remaining > 0) {
    ssize_t written = write(fd, data, remaining);
    if (written < 0) {
      if (errno == EINTR) continue;
      ok = false;
      break;
    }
    data += written;
    remaining -= static_cast<size_t>(written);
  }
  close(fd);
  if (!ok) {
    std::filesystem::remove(path, ec);
    return {};
  }
  return path.string();
}

void ProgramDriver::Dispatch(std::vector<DispatchItem> items) {
  if (items.empty() || !executor_) return;

  std::vector<DispatchItem> suspends, resumes, faileds;
  for (auto& item : items) {
    if (!item.state.action) continue;
    switch (*item.state.action) {
    case Action::Suspend:
      suspends.push_back(std::move(item));
      break;
    case Action::Resume:
      resumes.push_back(std::move(item));
      break;
    case Action::ResumeFailed:
      faileds.push_back(std::move(item));
      break;
    }
  }

  auto dispatch_action = [&](Action action, std::vector<DispatchItem> group) {
    if (group.empty()) return;
    if (config_.batch_dispatch) {
      DispatchGroup_(action, std::move(group));
    } else {
      for (auto& item : group) {
        std::vector<DispatchItem> single;
        single.push_back(std::move(item));
        DispatchGroup_(action, std::move(single));
      }
    }
  };

  dispatch_action(Action::Suspend, std::move(suspends));
  dispatch_action(Action::Resume, std::move(resumes));
  dispatch_action(Action::ResumeFailed, std::move(faileds));
}

void ProgramDriver::DispatchGroup_(Action action,
                                   std::vector<DispatchItem> group) {
  std::string program;
  switch (action) {
  case Action::Suspend:
    program = config_.suspend_program;
    break;
  case Action::Resume:
    program = config_.resume_program;
    break;
  case Action::ResumeFailed:
    program = config_.resume_fail_program;
    break;
  }
  if (program.empty()) return;

  std::vector<std::string> node_names;
  std::vector<std::pair<std::string, uint64_t>> targets;
  node_names.reserve(group.size());
  targets.reserve(group.size());

  // Deduplicate resume jobs by job_id across nodes in the same batch.
  std::map<uint32_t, ResumeJobContext> merged_jobs;
  std::map<uint32_t, std::vector<std::string>> job_resume_nodes;

  for (const auto& item : group) {
    node_names.push_back(item.node);
    targets.emplace_back(item.node, item.state.sequence);
    if (action == Action::Resume) {
      for (const auto& job : item.jobs) {
        if (!merged_jobs.contains(job.job_id)) {
          merged_jobs[job.job_id] = job;
        }
        job_resume_nodes[job.job_id].push_back(item.node);
      }
    }
  }

  const std::string hostlist = FormatHostList(std::move(node_names));

  RunPrologEpilogArgs args;
  args.scripts = {program};
  args.script_args = {hostlist};
  args.timeout_sec = static_cast<uint32_t>(
      std::clamp<int64_t>(config_.program_timeout, 1, UINT32_MAX));
  args.output_size = 64 * 1024;
  args.change_identity = false;
  args.separate_stderr = true;
  args.orphan_on_shutdown = true;
  args.envs["PATH"] = kSafeDefaultPath;
  args.envs["CRANE_POWER_ACTION"] = ActionEnvValue(action);
  if (!config_.config_file.empty()) {
    args.envs["CRANE_CONF"] = config_.config_file;
  }

  std::string resume_file;
  if (action == Action::Resume) {
    std::vector<ResumeJobContext> jobs;
    jobs.reserve(merged_jobs.size());
    for (auto& [job_id, ctx] : merged_jobs) {
      ctx.nodes_resume = FormatHostList(job_resume_nodes[job_id]);
      jobs.push_back(std::move(ctx));
    }
    const std::string json_payload = BuildResumeJson(hostlist, jobs);
    resume_file = WriteResumeFile_(json_payload);
    if (!resume_file.empty()) {
      args.envs["CRANE_RESUME_FILE"] = resume_file;
    }
  }

  CRANE_INFO("PowerSaving invoking {} for action '{}' nodes '{}'", program,
             ActionEnvValue(action), hostlist);

  auto outcome_cb = outcome_cb_;
  executor_->Submit(
      std::move(args),
      [action, program, hostlist, targets = std::move(targets), resume_file,
       outcome_cb](util::os::PrologEpilogResult result) mutable {
        if (!resume_file.empty()) {
          std::error_code ec;
          std::filesystem::remove(resume_file, ec);
        }
        if (!result.ok) {
          CRANE_ERROR(
              "PowerSaving program '{}' ({}) for nodes '{}' failed: "
              "exit_code={} signal={} timed_out={} stderr='{}'",
              program, ActionEnvValue(action), hostlist, result.exit_code,
              result.signal_num, result.timed_out, result.stderr_output);
        } else {
          CRANE_INFO("PowerSaving program '{}' ({}) for nodes '{}' succeeded.",
                     program, ActionEnvValue(action), hostlist);
        }
        if (outcome_cb) {
          outcome_cb(ActionOutcome{
              .action = action,
              .targets = std::move(targets),
              .ok = result.ok,
              .exit_code = result.exit_code,
              .signal_num = result.signal_num,
              .timed_out = result.timed_out,
              .stderr_output = std::move(result.stderr_output),
          });
        }
      });
}

void ProgramDriver::Probe(std::vector<std::string> nodes,
                          ProbeCallback callback) {
  if (config_.probe_program.empty() || nodes.empty() || !executor_) {
    if (callback) callback(false, {});
    return;
  }
  const std::string hostlist = FormatHostList(std::move(nodes));
  RunPrologEpilogArgs args;
  args.scripts = {config_.probe_program};
  args.script_args = {hostlist};
  args.timeout_sec = static_cast<uint32_t>(
      std::clamp<int64_t>(config_.program_timeout, 1, UINT32_MAX));
  args.output_size = 256 * 1024;
  args.change_identity = false;
  args.separate_stderr = true;
  args.orphan_on_shutdown = false;
  args.envs["PATH"] = kSafeDefaultPath;
  args.envs["CRANE_POWER_ACTION"] = "probe";
  if (!config_.config_file.empty()) {
    args.envs["CRANE_CONF"] = config_.config_file;
  }

  CRANE_INFO("PowerSaving invoking ProbeProgram '{}' for nodes '{}'",
             config_.probe_program, hostlist);

  executor_->Submit(std::move(args), [program = config_.probe_program, hostlist,
                                      callback = std::move(callback)](
                                         util::os::PrologEpilogResult result) {
    if (!result.ok) {
      CRANE_WARN(
          "PowerSaving ProbeProgram '{}' for nodes '{}' failed: "
          "exit_code={} signal={} timed_out={} stderr='{}'",
          program, hostlist, result.exit_code, result.signal_num,
          result.timed_out, result.stderr_output);
      if (callback) callback(false, {});
      return;
    }
    auto states = ParseProbeOutput(result.output);
    if (callback) callback(true, std::move(states));
  });
}

}  // namespace Ctld::power
