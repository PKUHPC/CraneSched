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

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "Node/PowerSaving.h"

namespace util::os {
class PrologEpilogExecutor;
}

namespace Ctld::power {

enum class ProbeState { Unknown, On, Off };

struct ResumeJobContext {
  uint32_t job_id{0};
  std::string partition;
  std::string nodes_alloc;
  std::string nodes_resume;
  std::string reservation;
};

struct DispatchItem {
  std::string node;
  State state;
  std::vector<ResumeJobContext> jobs;
};

struct ActionOutcome {
  Action action{Action::Suspend};
  std::vector<std::pair<std::string, uint64_t>> targets;
  bool ok{false};
  int exit_code{0};
  int signal_num{0};
  bool timed_out{false};
  std::string stderr_output;
};

struct ProgramConfig {
  std::string suspend_program;
  std::string resume_program;
  std::string resume_fail_program;
  std::string probe_program;
  std::string config_file;
  std::filesystem::path state_dir;
  int64_t program_timeout{60};
  bool batch_dispatch{true};
};

bool ValidatePowerProgram(const std::string& path,
                          std::string* error = nullptr);
std::string FormatHostList(std::vector<std::string> nodes);
std::string BuildResumeJson(const std::string& all_nodes_resume,
                            const std::vector<ResumeJobContext>& jobs);
std::unordered_map<std::string, ProbeState> ParseProbeOutput(
    const std::string& stdout_text);

class ActionDriver {
 public:
  using OutcomeCallback = std::function<void(ActionOutcome)>;
  using ProbeCallback =
      std::function<void(bool ok, std::unordered_map<std::string, ProbeState>)>;

  virtual ~ActionDriver() = default;
  virtual void Dispatch(std::vector<DispatchItem> items) = 0;
  virtual void Probe(std::vector<std::string> nodes, ProbeCallback callback) {
    (void)nodes;
    if (callback) callback(false, {});
  }
  virtual void Shutdown() {}
};

class SimulationDriver final : public ActionDriver {
 public:
  void Dispatch(std::vector<DispatchItem> items) override { (void)items; }
};

class ProgramDriver final : public ActionDriver {
 public:
  ProgramDriver(ProgramConfig config, OutcomeCallback outcome_cb = {});
  ~ProgramDriver() override;

  void Dispatch(std::vector<DispatchItem> items) override;
  void Probe(std::vector<std::string> nodes, ProbeCallback callback) override;
  void Shutdown() override;

 private:
  void DispatchGroup_(Action action, std::vector<DispatchItem> group);
  std::string WriteResumeFile_(const std::string& json_payload);

  ProgramConfig config_;
  OutcomeCallback outcome_cb_;
  std::unique_ptr<util::os::PrologEpilogExecutor> executor_;
  std::atomic<uint64_t> resume_file_seq_{0};
};

}  // namespace Ctld::power
