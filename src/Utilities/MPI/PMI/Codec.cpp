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

#include "PMI/Codec.h"

namespace pmi::pmi1 {

std::optional<Fields> Codec::ParseLine(std::string_view line) {
  if (line.empty() || line.size() > kMaxLine || line.back() != '\n' ||
      line.find('\0') != std::string_view::npos ||
      line.find('\n') != line.size() - 1)
    return std::nullopt;
  line.remove_suffix(1);
  if (!line.empty() && line.back() == '\r') line.remove_suffix(1);

  Fields fields;
  while (!line.empty()) {
    while (!line.empty() && line.front() == ' ') line.remove_prefix(1);
    if (line.empty()) break;
    auto equal = line.find('=');
    auto key = line.substr(0, equal);
    if (equal == std::string_view::npos || key.empty() ||
        key.size() >= kMaxKey ||
        key.find_first_of(" \t\r") != std::string_view::npos)
      return std::nullopt;
    line.remove_prefix(equal + 1);
    std::string value;
    size_t end = 0;
    // PMI KVS puts carry value last. Open MPI s1 uses literal spaces for
    // base64 padding; retain the remainder instead of splitting that payload.
    // MPICH wire clients also accept backslash-escaped spaces in replies.
    while (end < line.size() && (key == "value" || line[end] != ' ')) {
      char ch = line[end++];
      if (ch == '\\') {
        if (end == line.size()) return std::nullopt;
        ch = line[end++];
      }
      if (ch == '\t' || ch == '\r' || value.size() + 1 >= kMaxValue)
        return std::nullopt;
      value.push_back(ch);
    }
    if (!fields.emplace(std::string(key), std::move(value)).second)
      return std::nullopt;
    line.remove_prefix(end);
  }
  if (!fields.contains("cmd")) return std::nullopt;
  return fields;
}

std::optional<std::string> Codec::EncodeLine(std::string_view command,
                                             const Fields& fields) {
  if (command.empty() || command.size() >= kMaxValue ||
      command.find_first_of(" =\t\r\n") != std::string_view::npos ||
      command.find('\0') != std::string_view::npos)
    return std::nullopt;

  std::string line = "cmd=";
  line += command;
  for (const auto& [key, value] : fields) {
    if (key.empty() || key.size() >= kMaxKey || value.size() >= kMaxValue ||
        key.find_first_of(" =\t\r\n") != std::string::npos ||
        key.find('\0') != std::string::npos ||
        value.find_first_of("\t\r\n") != std::string::npos ||
        value.find('\0') != std::string::npos)
      return std::nullopt;
    line.push_back(' ');
    line += key;
    line.push_back('=');
    for (char ch : value) {
      if (ch == ' ' || ch == '\\') line.push_back('\\');
      line.push_back(ch);
    }
  }
  line.push_back('\n');
  if (line.size() > kMaxLine) return std::nullopt;
  return line;
}

}  // namespace pmi::pmi1

namespace crane::pmi2 {
namespace {

std::optional<Fields> Parse(std::string_view input, char delimiter) {
  Fields fields;
  if (input.find('\0') != std::string_view::npos) return std::nullopt;
  size_t offset = 0;
  while (offset < input.size()) {
    while (offset < input.size() && input[offset] == delimiter) ++offset;
    if (offset == input.size()) break;

    const size_t key_begin = offset;
    while (offset < input.size() && input[offset] != '=' &&
           input[offset] != delimiter)
      ++offset;
    if (offset == key_begin || offset == input.size() || input[offset] != '=')
      return std::nullopt;
    std::string key(input.substr(key_begin, offset - key_begin));
    if (key.size() >= Codec::kMaxKey) return std::nullopt;
    ++offset;

    std::string value;
    while (offset < input.size()) {
      if (input[offset] != delimiter) {
        value.push_back(input[offset++]);
        continue;
      }
      if (delimiter == ';' && offset + 1 < input.size() &&
          input[offset + 1] == ';') {
        value.push_back(';');
        offset += 2;
        continue;
      }
      ++offset;
      break;
    }
    if (value.size() >= Codec::kMaxValue ||
        !fields.emplace(std::move(key), std::move(value)).second)
      return std::nullopt;
  }
  if (!fields.contains("cmd")) return std::nullopt;
  return fields;
}

}  // namespace

std::optional<Fields> Codec::ParseInit(std::string_view line) {
  if (line.ends_with('\n')) line.remove_suffix(1);
  return Parse(line, ' ');
}

std::optional<Fields> Codec::ParseFrame(std::string_view body) {
  return Parse(body, ';');
}

std::string Codec::EncodeInit(const Fields& fields) {
  std::string result;
  for (const auto& [key, value] : fields) {
    if (!result.empty()) result.push_back(' ');
    result += key;
    result.push_back('=');
    result += value;
  }
  result.push_back('\n');
  return result;
}

std::optional<std::string> Codec::EncodeFrame(const Fields& fields) {
  auto command = fields.find("cmd");
  if (command == fields.end() || command->second.empty() ||
      command->second.size() >= kMaxValue)
    return std::nullopt;
  std::string body = "cmd=" + command->second + ';';
  for (const auto& [key, value] : fields) {
    if (key == "cmd") continue;
    if (key.empty() || key.size() >= kMaxKey || value.size() >= kMaxValue ||
        key.find_first_of("=;") != std::string::npos)
      return std::nullopt;
    body += key;
    body.push_back('=');
    for (char ch : value) {
      body.push_back(ch);
      if (ch == ';') body.push_back(';');
    }
    body.push_back(';');
  }
  if (body.size() > kMaxFrame) return std::nullopt;
  return body;
}

}  // namespace crane::pmi2
