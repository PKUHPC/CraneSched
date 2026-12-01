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

#include "PowerSavingStore.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <system_error>

namespace Ctld::power {
namespace {

void Sync(const std::filesystem::path& path) {
  int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) throw std::system_error(errno, std::generic_category(), path);
  int rc = fsync(fd);
  int error = errno;
  close(fd);
  if (rc < 0) throw std::system_error(error, std::generic_category(), path);
}

void WriteAtomically(const std::filesystem::path& destination,
                     const std::string& data) {
  auto temporary = destination;
  temporary += ".tmp";
  std::ofstream output;
  output.exceptions(std::ios::badbit | std::ios::failbit);
  output.open(temporary);
  output << data;
  output.close();
  Sync(temporary);
  std::filesystem::rename(temporary, destination);
  Sync(destination.parent_path());
}

const char* ActionName(Action action) {
  switch (action) {
  case Action::Suspend:
    return "suspend";
  case Action::Resume:
    return "resume";
  case Action::ResumeFailed:
    return "resume-failed";
  }
  throw std::logic_error("unknown power action");
}

std::string NodeKey(const std::string& node) {
  std::string key;
  constexpr char hex[] = "0123456789abcdef";
  for (unsigned char ch : node) {
    key += hex[ch >> 4];
    key += hex[ch & 15];
  }
  return key;
}

}  // namespace

Store::Store(std::filesystem::path directory)
    : directory_(std::move(directory)) {
  std::filesystem::create_directories(directory_ / "state");
  std::filesystem::create_directories(directory_ / "actions");
  for (const auto& entry :
       std::filesystem::directory_iterator(directory_ / "actions")) {
    if (entry.path().extension() != ".event") continue;
    std::ifstream input(entry.path());
    std::string action, node;
    int64_t time;
    if (!(input >> action >> node >> time))
      throw std::runtime_error("invalid power action receipt: " +
                               entry.path().string());
    if (action == "suspend") recent_suspend_.push_back(time);
    if (action == "resume") recent_resume_.push_back(time);
  }
  std::ranges::sort(recent_suspend_);
  std::ranges::sort(recent_resume_);
}

State Store::Load(const std::string& node) const {
  const auto path = directory_ / "state" / NodeKey(node);
  if (!std::filesystem::exists(path)) return {};
  std::ifstream input(path);
  State state;
  int version, phase, action;
  if (!(input >> version >> phase >> state.boot_time >> state.deadline >>
        state.sequence >> state.dispatched_at >> action) ||
      (version != 1 && version != 2) || phase < 0 ||
      phase > static_cast<int>(Phase::Failed) || action < -1 ||
      action > static_cast<int>(Action::ResumeFailed)) {
    throw std::runtime_error("invalid power state: " + path.string());
  }
  if (version == 2) {
    int failure_kind = 0;
    if (!(input >> state.control_flags >> failure_kind) || failure_kind < 0 ||
        failure_kind > static_cast<int>(FailureKind::SuspendStillAlive)) {
      throw std::runtime_error("invalid v2 power state: " + path.string());
    }
    state.failure_kind = static_cast<FailureKind>(failure_kind);
  }
  state.phase = static_cast<Phase>(phase);
  if (action >= 0) state.action = static_cast<Action>(action);
  return state;
}

void Store::Save(const std::string& node, const State& state) const {
  std::ostringstream output;
  output << 2 << ' ' << static_cast<int>(state.phase) << ' ' << state.boot_time
         << ' ' << state.deadline << ' ' << state.sequence << ' '
         << state.dispatched_at << ' '
         << (state.action ? static_cast<int>(*state.action) : -1) << ' '
         << state.control_flags << ' ' << static_cast<int>(state.failure_kind)
         << '\n';
  WriteAtomically(directory_ / "state" / NodeKey(node), output.str());
}

bool Store::Dispatch(const std::string& node, const State& state) {
  if (!state.action) return false;
  auto id = NodeKey(node) + "-" + std::to_string(state.sequence);
  auto path = directory_ / "actions" / (id + ".event");
  if (std::filesystem::exists(path)) return false;
  std::ostringstream output;
  output << ActionName(*state.action) << ' ' << node << ' '
         << state.dispatched_at << ' ' << id << '\n';
  WriteAtomically(path, output.str());
  if (*state.action == Action::Suspend)
    recent_suspend_.push_back(state.dispatched_at);
  if (*state.action == Action::Resume)
    recent_resume_.push_back(state.dispatched_at);
  return true;
}

unsigned Store::Recent(Action action, int64_t now) {
  auto& history = action == Action::Suspend ? recent_suspend_ : recent_resume_;
  while (!history.empty() && history.front() <= now - 60) history.pop_front();
  return history.size();
}

}  // namespace Ctld::power
