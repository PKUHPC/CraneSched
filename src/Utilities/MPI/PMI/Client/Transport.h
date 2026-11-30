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

#include <chrono>
#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace crane::pmi {

class Transport final {
 public:
  explicit Transport(int fd, std::chrono::seconds timeout);
  ~Transport();
  Transport(const Transport&) = delete;
  Transport& operator=(const Transport&) = delete;

  bool SendLine(std::string_view line);
  std::optional<std::string> ReceiveLine(size_t limit = 1024);
  bool SendFrame(std::string_view body);
  std::optional<std::string> ReceiveFrame();
  void Close();

 private:
  bool WriteAll(const void* data, size_t size);
  bool ReadAll(void* data, size_t size);

  std::string m_input_;
  int m_fd_;
  std::chrono::milliseconds m_timeout_;
};

}  // namespace crane::pmi
