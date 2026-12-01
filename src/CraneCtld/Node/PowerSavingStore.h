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

#pragma once

#include <deque>
#include <filesystem>
#include <string>

#include "PowerSaving.h"

namespace Ctld::power {

// The state directory is owned by the controller. Each node has one durable
// state record and each dispatched action has one immutable receipt.
class Store {
 public:
  explicit Store(std::filesystem::path directory);
  State Load(const std::string& node) const;
  void Save(const std::string& node, const State& state) const;
  bool Dispatch(const std::string& node, const State& state);
  unsigned Recent(Action action, int64_t now);
  const std::filesystem::path& Directory() const { return directory_; }

 private:
  std::filesystem::path directory_;
  std::deque<int64_t> recent_suspend_, recent_resume_;
};

}  // namespace Ctld::power
