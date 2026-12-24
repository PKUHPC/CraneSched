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

#include "crane/String.h"

#include <absl/strings/str_split.h>
#include <absl/strings/strip.h>
#include <glob.h>
#include <pthread.h>

#include <cmath>
#include <cstddef>
#include <limits>

#include "crane/Logger.h"
namespace util {

uint32_t Crc32Of(std::string_view data, uint32_t seed) {
  uLong c = crc32(seed, Z_NULL, 0);
  return static_cast<uint32_t>(
      crc32(c, reinterpret_cast<const Bytef *>(data.data()),
            static_cast<uInt>(data.size())));
}

uint32_t Adler32Of(std::string_view data, uint32_t seed) {
  uLong a = adler32(seed, Z_NULL, 0);
  return static_cast<uint32_t>(
      adler32(a, reinterpret_cast<const Bytef *>(data.data()),
              static_cast<uInt>(data.size())));
}

std::string ReadFileIntoString(std::filesystem::path const &p) {
  std::ifstream file(p, std::ios::in | std::ios::binary);
  size_t sz = std::filesystem::file_size(p);
  std::string str(sz, '\0');
  file.read(&str[0], sz);
  return str;
}

std::string ReadableMemory(uint64_t memory_bytes) {
  if (memory_bytes < 1024)
    return fmt::format("{}B", memory_bytes);
  else if (memory_bytes < 1024 * 1024)
    return fmt::format("{}K", memory_bytes / 1024);
  else if (memory_bytes < 1024 * 1024 * 1024)
    return fmt::format("{}M", memory_bytes / 1024 / 1024);
  else
    return fmt::format("{}G", memory_bytes / 1024 / 1024 / 1024);
}

CraneExpected<uint64_t> ParseMemory(const std::string &mem) {
  static const LazyRE2 mem_regex = {R"((\d+)([KMBGT]))"};
  std::string num_str, unit;
  // Search rather than full-match, as this parser always did, so that forms
  // like "1GB" keep their meaning.
  if (!RE2::PartialMatch(mem, *mem_regex, &num_str, &unit))
    return std::unexpected{CraneErrCode::ERR_INVALID_MEM_FORMAT};

  uint64_t size = 0;
  std::from_chars_result parsed =
      std::from_chars(num_str.data(), num_str.data() + num_str.size(), size);
  if (parsed.ec != std::errc())
    return std::unexpected{CraneErrCode::ERR_INVALID_MEM_FORMAT};

  uint64_t multiplier = 1;
  switch (unit[0]) {
  case 'K':
    multiplier = 1024;
    break;
  case 'M':
    multiplier = 1024 * 1024;
    break;
  case 'G':
    multiplier = 1024 * 1024 * 1024;
    break;
  case 'T':
    multiplier = 1024ULL * 1024 * 1024 * 1024;
    break;
  }

  // Reject values that do not fit instead of wrapping around.
  if (size > std::numeric_limits<uint64_t>::max() / multiplier)
    return std::unexpected{CraneErrCode::ERR_INVALID_MEM_FORMAT};

  return size * multiplier;
}

std::optional<uint64_t> ParseMemStringAsByte(const std::string &mem) {
  static const LazyRE2 mem_regex = {R"(^([0-9]+(?:\.?[0-9]*))([MmGgKkB]?)$)"};
  std::string num_str, unit;
  if (!RE2::FullMatch(mem, *mem_regex, &num_str, &unit)) {
    CRANE_ERROR("invalid memory format: {}", mem);
    return std::nullopt;
  }

  double sz = 0.0;
  try {
    sz = std::stod(num_str);
  } catch (const std::exception &e) {
    CRANE_ERROR("invalid memory format: {}", mem);
    return std::nullopt;
  }

  if (unit.empty()) return sz * 1024 * 1024;

  uint64_t bytes = 0;
  switch (unit[0]) {
  case 'K':
  case 'k':
    bytes = sz * 1024;
    break;
  case 'M':
  case 'm':
    bytes = sz * 1024 * 1024;
    break;
  case 'G':
  case 'g':
    bytes = sz * 1024 * 1024 * 1024;
    break;
  case 'B':
  case 'b':
    bytes = sz;
    break;
  default:
    bytes = sz * 1024 * 1024;
  }

  return bytes;
}

bool ParseNodeList(const std::string &node_str,
                   std::list<std::string> *nodelist) {
  static const LazyRE2 brackets_regex = {R"(.*\[(.*)\])"};
  if (!RE2::PartialMatch(node_str, *brackets_regex)) {
    return false;
  }

  std::vector<std::string_view> unit_str_list = absl::StrSplit(node_str, ']');
  std::string_view end_str = unit_str_list[unit_str_list.size() - 1];
  unit_str_list.pop_back();
  std::list<std::string> res_list{""};
  static const LazyRE2 num_regex = {R"(\d+)"};
  static const LazyRE2 scope_regex = {R"(\d+-\d+)"};

  for (const auto &str : unit_str_list) {
    std::vector<std::string_view> node_num =
        absl::StrSplit(str, absl::ByAnyChar("[,"));
    std::list<std::string> unit_list;
    std::string_view head_str = node_num.front();
    size_t len = node_num.size();

    for (size_t i = 1; i < len; i++) {
      if (RE2::FullMatch(node_num[i], *num_regex)) {
        unit_list.emplace_back(fmt::format("{}{}", head_str, node_num[i]));
      } else if (RE2::FullMatch(node_num[i], *scope_regex)) {
        std::vector<std::string_view> loc_index =
            absl::StrSplit(node_num[i], '-');

        size_t l = loc_index[0].length();

        std::from_chars_result convert_result{};
        size_t start;
        convert_result =
            std::from_chars(loc_index[0].data(),
                            loc_index[0].data() + loc_index[0].size(), start);
        if (convert_result.ec != std::errc()) return false;

        size_t end;
        convert_result =
            std::from_chars(loc_index[1].data(),
                            loc_index[1].data() + loc_index[1].size(), end);
        if (convert_result.ec != std::errc()) return false;

        for (size_t j = start; j <= end; j++) {
          std::string s_num = fmt::format("{:0>{}}", std::to_string(j), l);
          unit_list.emplace_back(fmt::format("{}{}", head_str, s_num));
        }
      } else {
        // Format error
        return false;
      }
    }

    std::list<std::string> temp_list;
    for (const auto &left : res_list) {
      for (const auto &right : unit_list) {
        temp_list.emplace_back(fmt::format("{}{}", left, right));
      }
    }
    res_list.assign(temp_list.begin(), temp_list.end());
  }

  if (!end_str.empty()) {
    for (auto &str : res_list) {
      str += end_str;
    }
  }
  nodelist->insert(nodelist->end(), res_list.begin(), res_list.end());

  return true;
}

std::string ShortHostname(const std::string &hostname) {
  const auto dot_pos = hostname.find('.');
  return dot_pos == std::string::npos ? hostname : hostname.substr(0, dot_pos);
}

std::string TlsHostname(const std::string &hostname,
                        const std::string &domain_suffix) {
  if (!hostname.empty() && hostname.find('.') == std::string::npos &&
      !domain_suffix.empty())
    return fmt::format("{}.{}", hostname, domain_suffix);
  return hostname;
}

bool ParseHostList(const std::string &host_str,
                   std::list<std::string> *host_list) {
  std::string name_str;
  name_str.reserve(host_str.size());

  for (auto &i : host_str)
    if (i != ' ') name_str += i;  // remove all spaces

  name_str += ',';  // uniform end format
  std::string name_meta;
  std::list<std::string> str_list;

  std::string char_queue;
  for (const auto &c : name_str) {
    if (c == '[') {
      if (char_queue.empty()) {
        char_queue += c;
      } else {
        CRANE_ERROR("Illegal node name string format: duplicate brackets");
        return false;
      }
    } else if (c == ']') {
      if (char_queue.empty()) {
        CRANE_ERROR("Illegal node name string format: isolated bracket");
        return false;
      } else {
        name_meta += char_queue;
        name_meta += c;
        char_queue.clear();
      }
    } else if (c == ',') {
      if (char_queue.empty()) {
        str_list.emplace_back(name_meta);
        name_meta.clear();
      } else {
        char_queue += c;
      }
    } else {
      if (char_queue.empty()) {
        name_meta += c;
      } else {
        char_queue += c;
      }
    }
  }
  if (!char_queue.empty()) {
    CRANE_ERROR("Illegal node name string format: isolated bracket");
    return false;
  }

  // A hostlist's suffix is shared by every expanded element. Slurm permits
  // arbitrary suffixes (for example, "node[01-02]-gpu"), not only dot suffixes.
  static const LazyRE2 regex(R"(.*\[(.*)\].*)");
  for (auto &&str : str_list) {
    std::string str_s{absl::StripAsciiWhitespace(str)};
    if (str_s == "") continue;
    if (!RE2::FullMatch(str_s, *regex)) {
      host_list->emplace_back(str_s);
    } else {
      if (!ParseNodeList(str_s, host_list)) return false;
    }
  }
  return true;
}

bool HostNameListToStr_(std::list<std::string> &host_list,
                        std::list<std::string> *res_list) {
  std::unordered_map<std::string, std::vector<std::string>> host_map;
  bool res = true;

  size_t sz = host_list.size();
  if (sz == 0)
    return true;
  else if (sz == 1) {
    res_list->emplace_back(host_list.front());
    return true;
  }

  for (const auto &host : host_list) {
    if (host.empty()) continue;

    int start, end;
    if (FoundFirstNumberWithoutBrackets(host, &start, &end)) {
      res = false;
      std::string num_str = host.substr(start, end - start),
                  head_str = host.substr(0, start),
                  tail_str = host.substr(end, host.size());
      std::string key_str = fmt::format("{}<{}", head_str, tail_str);
      if (!host_map.contains(key_str)) {
        std::vector<std::string> list;
        host_map[key_str] = list;
      }
      host_map[key_str].emplace_back(num_str);
    } else {
      res_list->emplace_back(host);
    }
  }

  if (res) return true;

  for (auto &&iter : host_map) {
    std::string host_name_str;

    int delimiter_pos = 0;
    for (const auto &c : iter.first) {
      if (c == '<') {
        break;
      }
      delimiter_pos++;
    }
    host_name_str += iter.first.substr(0, delimiter_pos);  // head
    host_name_str += "[";

    std::sort(iter.second.begin(), iter.second.end(),
              [](std::string &a, std::string &b) {
                if (a.length() != b.length()) {
                  return a.length() < b.length();
                } else {
                  return stoi(a) < stoi(b);
                }
              });
    // delete duplicate elements
    auto new_end = std::unique(iter.second.begin(), iter.second.end());
    iter.second.erase(new_end, iter.second.end());

    int first = -1, last = -1, num;
    std::string first_str, last_str;
    for (const auto &num_str : iter.second) {
      num = stoi(num_str);
      if (first < 0) {  // init the head
        first = last = num;
        first_str = last_str = num_str;
        continue;
      }
      // A range is expanded with the width of its head, so a zero-padded
      // number of a different width must not be merged into it.
      if (num == last + 1 &&
          (num_str.front() != '0' ||
           num_str.length() == first_str.length())) {  // update the tail
        last++;
        last_str = num_str;
      } else {
        if (first == last) {
          host_name_str += first_str;
        } else {
          host_name_str += first_str;
          host_name_str += "-";
          host_name_str += last_str;
        }
        host_name_str += ",";
        first = last = num;
        first_str = last_str = num_str;
      }
    }
    if (first == last) {
      host_name_str += first_str;
    } else {
      host_name_str += first_str;
      host_name_str += "-";
      host_name_str += last_str;
    }
    host_name_str += fmt::format(
        "]{}",
        iter.first.substr(delimiter_pos + 1, iter.first.size()));  // tail
    res_list->emplace_back(host_name_str);
  }

  return res;
}

bool FoundFirstNumberWithoutBrackets(const std::string &input, int *start,
                                     int *end) {
  *start = *end = 0;
  size_t opens = 0;
  int i = 0;

  for (const auto &c : input) {
    if (c == '[') {
      opens++;
    } else if (c == ']') {
      opens--;
    } else {
      if (!opens) {
        if (!(*start) && c >= '0' && c <= '9') {
          *start = i;
        } else if (*start && (c < '0' || c > '9')) {
          *end = i;
          return true;
        }
      }
    }
    i++;
  }

  if (*start) {
    *end = i;
    return true;
  } else {
    return false;
  }
}

std::string RemoveBracketsWithoutDashOrComma(const std::string &input) {
  std::string output = input;
  std::size_t leftBracketPos = 0;
  while ((leftBracketPos = output.find('[', leftBracketPos)) !=
         std::string::npos) {
    std::size_t rightBracketPos = output.find(']', leftBracketPos);
    if (rightBracketPos == std::string::npos) {
      break;
    }
    std::string betweenBrackets =
        output.substr(leftBracketPos + 1, rightBracketPos - leftBracketPos - 1);
    if (betweenBrackets.find('-') == std::string::npos &&
        betweenBrackets.find(',') == std::string::npos) {
      output.erase(rightBracketPos, 1);
      output.erase(leftBracketPos, 1);
    } else {
      leftBracketPos = rightBracketPos + 1;
    }
  }
  return output;
}

void SetCurrentThreadName(const std::string &name) {
  // The thread name is not allowed to exceed 16 characters including '\0'.
  if (name.size() >= 16) {
    CRANE_ERROR("Thread name cannot exceed 16 character!");
    return;
  }

  auto err = pthread_setname_np(pthread_self(), name.c_str());
  if (err != 0) {
    CRANE_ERROR("Failed to set thread name: {}", std::strerror(err));
  }
}

bool ConvertStringToInt64(const std::string &s, int64_t *val) {
  std::from_chars_result convert_result{};
  convert_result = std::from_chars(s.data(), s.data() + s.size(), *val);
  return convert_result.ec == std::errc();
}

std::string ReadableGresMap(const GresMap &gres_map) {
  if (gres_map.empty()) return "None";

  std::vector<std::string> gres_str_vec;
  for (const auto &[name, gc] : gres_map) {
    // Format: name:total[:type:count[:type:count...]]
    // e.g., gpu:4:A100:2:V100:2 or npu:1
    std::string entry = fmt::format("{}:{}", name, gc.total);
    for (const auto &[type, cnt] : gc.specified) {
      entry += fmt::format(":{}:{}", type, cnt);
    }
    gres_str_vec.push_back(std::move(entry));
  }

  return absl::StrJoin(gres_str_vec, ",");
}

std::string ReadableResourceView(const ResourceView &resource) {
  return fmt::format("cpu:{},mem:{},gres:[{}]", resource.CpuCountDouble(),
                     ReadableMemory(resource.GetMemoryBytes()),
                     ReadableGresMap(resource.GetGresMap()));
}

std::string ReadableDresInNode(const DedicatedResourceInNode &dres) {
  if (dres.IsZero()) return "0";

  std::vector<std::string> parts;
  for (const auto &[device_name, type_slots_map] : dres.name_type_slots_map) {
    for (const auto &[device_type, slots] : type_slots_map.type_slots_map) {
      parts.emplace_back(
          fmt::format("{}:{}:{}", device_name, device_type, slots.size()));
    }
  }
  return absl::StrJoin(parts, ",");
}

std::string ReadableGrpcDresInNode(
    const crane::grpc::DedicatedResourceInNode &dres_in_node) {
  if (dres_in_node.name_type_map_size() == 0) return "None";

  std::vector<std::string> typed_device_str_vec;
  for (const auto &[dev_name, p] : dres_in_node.name_type_map()) {
    const auto &type_size_map = p.type_slots_map();

    for (const auto &[dev_type, slots] : type_size_map)
      typed_device_str_vec.push_back(
          fmt::format("{}:{}:{}", dev_name, dev_type, slots.slots_size()));
  }

  return absl::StrJoin(typed_device_str_vec, ",");
}

std::string GenerateCommaSeparatedString(const int val) {
  std::vector<int> val_vec;
  val_vec.reserve(val);
  for (int i = 0; i < val; ++i) {
    val_vec.push_back(i);
  }
  return absl::StrJoin(val_vec, ",");
}

uint32_t CalcConfigCRC32(const YAML::Node &config) {
  return Crc32Of(YAML::Dump(config));
}

std::string SlugDns1123(std::string_view s, size_t max_len) {
  if (max_len < 1) return "";

  static const re2::RE2 non_dns_regex("[^a-z0-9-]+");
  static const re2::RE2 edge_dash_regex("^-+|-+$");

  std::string str(s);
  absl::AsciiStrToLower(&str);

  // Replace any run of non [a-z0-9-] characters with single '-'
  // (also collapses consecutive invalid chars into one '-').
  re2::RE2::GlobalReplace(&str, non_dns_regex, "-");

  // Trim leading and trailing '-'
  re2::RE2::GlobalReplace(&str, edge_dash_regex, "");

  if (str.empty()) str = "x";
  if (str.size() > max_len) {
    str.resize(max_len);
    re2::RE2::GlobalReplace(&str, "-+$", "");
    if (str.empty()) str = "x";
  }

  return str;
}

std::string NormalizeClusterDomain(std::string domain) {
  absl::StripAsciiWhitespace(&domain);

  while (!domain.empty() && domain.front() == '.') domain.erase(domain.begin());
  while (!domain.empty() && domain.back() == '.') domain.pop_back();

  if (domain.empty()) domain = std::string(kDefaultContainerClusterDomain);
  return domain;
}

std::expected<CertPair, std::string> ParseCertificate(
    const std::string &cert_pem) {
  // Load the certificate content into a BIO (memory buffer).
  std::unique_ptr<BIO, decltype(&BIO_free)> bio(
      BIO_new_mem_buf(cert_pem.data(), static_cast<int>(cert_pem.size())),
      &BIO_free);
  if (!bio) return std::unexpected("Failed to create BIO");

  // Read a PEM-formatted certificate.
  std::unique_ptr<X509, decltype(&X509_free)> cert(
      PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr), &X509_free);
  if (!cert) return std::unexpected("Failed to parse PEM certificate");

  // Retrieve Subject information.
  X509_NAME *subject = X509_get_subject_name(cert.get());
  if (!subject) return std::unexpected("Failed to get subject name");

  int len = X509_NAME_get_text_by_NID(subject, NID_commonName, nullptr, 0);
  if (len <= 0) return std::unexpected("Failed to get common name");

  std::string cn(len, '\0');
  len = X509_NAME_get_text_by_NID(subject, NID_commonName, cn.data(), len + 1);
  if (len <= 0) return std::unexpected("Failed to get common name");

  ASN1_INTEGER *serial = X509_get_serialNumber(cert.get());
  if (!serial) return std::unexpected("Failed to get serial number");

  std::unique_ptr<BIGNUM, decltype(&BN_free)> bn(
      ASN1_INTEGER_to_BN(serial, nullptr), &BN_free);
  if (!bn) return std::unexpected("Failed to convert serial to BIGNUM");

  char *hex = BN_bn2hex(bn.get());
  if (!hex) return std::unexpected("Failed to convert serial to hex");

  std::string serial_number = std::string(hex);
  std::ranges::transform(serial_number, serial_number.begin(), ::tolower);
  std::string formatted_serial_number;
  for (size_t i = 0; i < serial_number.size(); ++i) {
    formatted_serial_number += serial_number[i];
    if (i % 2 == 1 && i != serial_number.size() - 1) {
      formatted_serial_number += ':';
    }
  }

  // free the memory
  OPENSSL_free(hex);

  return CertPair{cn, formatted_serial_number};
}

std::string StepIdsToString(const job_id_t job_id, const step_id_t step_id) {
  return fmt::format("{}.{}", job_id, step_id);
}

std::string StepIdPairToString(const std::pair<job_id_t, step_id_t> &step) {
  return StepIdsToString(step.first, step.second);
}

std::string StepToDIdString(const crane::grpc::StepToD &step_to_d) {
  return StepIdsToString(step_to_d.job_id(), step_to_d.step_id());
}

std::string StepStatusToString(const crane::grpc::JobStatus &status) {
  return std::string(Internal::CraneStepStatusStrArr[static_cast<int>(status)]);
}

int TimeStr2Mins(absl::string_view input) {
  input = absl::StripAsciiWhitespace(input);

  if (input.empty() || absl::EqualsIgnoreCase(input, "-1") ||
      absl::EqualsIgnoreCase(input, "INFINITE") ||
      absl::EqualsIgnoreCase(input, "UNLIMITED")) {
    return -1;
  }

  for (char c : input) {
    if (!(absl::ascii_isdigit(c) || c == ':' || c == '-' ||
          absl::ascii_isspace(c))) {
      return -1;
    }
  }

  int days = 0, hours = 0, mins = 0, secs = 0;
  std::vector<absl::string_view> parts;

  size_t dash_pos = input.find('-');
  absl::string_view time_part = input;
  if (dash_pos != absl::string_view::npos) {
    absl::string_view day_str = input.substr(0, dash_pos);
    if (!absl::SimpleAtoi(absl::StripAsciiWhitespace(day_str), &days))
      return -1;
    time_part = input.substr(dash_pos + 1);
  }

  for (auto p : absl::StrSplit(time_part, ':')) {
    parts.push_back(absl::StripAsciiWhitespace(p));
  }

  if (parts.size() > 3 || parts.empty()) return -1;

  auto parse = [](absl::string_view sv, int &out) {
    return absl::SimpleAtoi(sv, &out);
  };

  if (parts.size() == 3) {
    if (!parse(parts[0], hours) || !parse(parts[1], mins) ||
        !parse(parts[2], secs))
      return -1;
  } else if (parts.size() == 2) {
    if (!parse(parts[0], hours) || !parse(parts[1], mins)) return -1;
  } else if (parts.size() == 1) {
    if (!parse(parts[0], mins)) return -1;
  }

  return (days * 1440) + hours * 60 + mins + (secs > 0 ? 1 : 0);
}

void ParsePrologEpilogHookPaths(const std::string &log_hook_config,
                                const std::string &config_file_path,
                                std::vector<std::string> *result) {
  auto path_list = absl::StrSplit(log_hook_config, ",");
  std::filesystem::path base_dir =
      std::filesystem::path(config_file_path).parent_path();

  for (const auto &path : path_list) {
    absl::string_view trimmed = absl::StripAsciiWhitespace(path);
    if (trimmed.empty()) continue;

    std::filesystem::path p(trimmed);
    if (!p.is_absolute()) p = base_dir / p;
    std::string real_path = p.string();

    if (real_path.contains('*') || real_path.contains('?')) {
      glob_t globbuf;
      if (glob(real_path.c_str(), 0, nullptr, &globbuf) == 0) {
        for (size_t i = 0; i < globbuf.gl_pathc; ++i) {
          result->emplace_back(globbuf.gl_pathv[i]);
        }
      }
      globfree(&globbuf);
    } else {
      result->emplace_back(real_path);
    }
  }
  std::ranges::sort(*result, std::greater());
}

bool ConvertStringToGresMap(const std::string &s, GresMap *gres_map) {
  // Format: "name:count" or "name:type:count" or "name:unlimited"
  std::vector<std::string> items = absl::StrSplit(s, ":");
  std::string key = items[0];
  if (items.size() == 2) {
    if (items[1] == "unlimited") {
      gres_map->erase(key);
      return true;
    }
    uint64_t value;
    try {
      value = std::stoull(items[1]);
    } catch (const std::exception &e) {
      return false;
    }
    (*gres_map)[key].total = value;
  } else if (items.size() == 3) {
    std::string type = items[1];
    if (items[2] == "unlimited") {
      auto it = gres_map->find(key);
      if (it != gres_map->end()) {
        it->second.total -= it->second.specified[type];
        it->second.specified.erase(type);
        if (it->second.specified.empty() && it->second.total == 0)
          gres_map->erase(it);
      }
      return true;
    }
    uint64_t value;
    try {
      value = std::stoull(items[2]);
    } catch (const std::exception &e) {
      CRANE_ERROR("Failed to parse gres map string: {}", s);
      return false;
    }
    auto &gc = (*gres_map)[key];
    auto old = gc.specified[type];
    gc.specified[type] = value;
    gc.total -= old;
    gc.total += value;
  } else {
    CRANE_ERROR("Failed to parse gres map string: {}", s);
    return false;
  }
  return true;
}

bool ConvertStringToResourceView(const std::string &s, ResourceView *res) {
  if (s.empty()) {
    res->SetCpuCount(kUnlimitedCpu);
    res->SetMemoryBytes(kMaxJobMemoryBytes);
    res->SetMemorySwBytes(kMaxJobMemoryBytes);
    res->GetGresMap().clear();
    return true;
  }

  ResourceView tmp = *res;
  std::vector<std::string> items = absl::StrSplit(s, ",");
  for (const auto &item : items) {
    if (item.starts_with("gres/") && item.size() > 5) {
      if (!ConvertStringToGresMap(item.substr(5), &tmp.GetGresMap()))
        return false;
    } else {
      std::vector<std::string> kv = absl::StrSplit(item, ":");
      if (kv.size() == 2) {
        if (kv[0] == "cpu") {
          if (kv[1] == "unlimited") {
            tmp.SetCpuCount(kUnlimitedCpu);
            continue;
          }
          double cpu_count;
          try {
            cpu_count = std::stod(kv[1]);
          } catch (const std::exception &e) {
            return false;
          }
          if (!std::isfinite(cpu_count) || cpu_count < 0.0 ||
              std::signbit(cpu_count)) {
            return false;
          }
          tmp.SetCpuCount(cpu_t(cpu_count));
        } else if (kv[0] == "mem") {
          if (kv[1] == "unlimited") {
            tmp.SetMemoryBytes(kMaxJobMemoryBytes);
            tmp.SetMemorySwBytes(kMaxJobMemoryBytes);
            continue;
          }
          auto result = ParseMemStringAsByte(kv[1]);
          if (!result) return false;
          uint64_t value = result.value();
          if (value > kMaxJobMemoryBytes) {
            CRANE_ERROR(
                "Memory value {} exceeds the maximum allowed memory bytes {}",
                value, kMaxJobMemoryBytes);
            return false;
          }
          tmp.SetMemoryBytes(value);
          tmp.SetMemorySwBytes(value);
        } else {
          CRANE_ERROR("Unknown resource type: {}", kv[0]);
          return false;
        }
      } else {
        return false;
      }
    }
  }
  *res = std::move(tmp);
  return true;
}

std::string ReadableResourceInNodeV3(const ResourceInNodeV3 &res) {
  std::vector<std::string> parts;

  const auto &cpu_set = res.GetCpuSet();
  if (cpu_set.cpu_count > cpu_t{0}) {
    if (cpu_set.IsInteger()) {
      parts.push_back(
          fmt::format("cpu:[{}]", fmt::join(cpu_set.core_ids, ",")));
    } else {
      parts.push_back(
          fmt::format("cpu:{:.2f}", static_cast<double>(cpu_set.cpu_count)));
    }
  }

  if (res.GetMemoryBytes() > 0) {
    parts.push_back(
        fmt::format("mem:{}", ReadableMemory(res.GetMemoryBytes())));
  }

  const auto &gres = res.GetGres();
  if (!gres.IsZero()) {
    parts.push_back(fmt::format("gres:[{}]", ReadableDresInNode(gres)));
  }

  if (parts.empty()) return "None";
  return absl::StrJoin(parts, ",");
}

std::string ReadableResourceV3(const ResourceV3 &res) {
  if (res.IsZero()) return "None";

  std::vector<std::string> node_parts;
  for (const auto &[node_id, res_in_node] : res.EachNodeResMap()) {
    node_parts.push_back(fmt::format("{}:{{{}}}", node_id,
                                     ReadableResourceInNodeV3(res_in_node)));
  }

  return absl::StrJoin(node_parts, ";");
}

bool PartitionNodesProcess(const std::string &node_str,
                           const std::list<std::string> &host_list,
                           const std::string &part_name,
                           bool disallow_unknown_node,
                           std::unordered_set<std::string> *part_node_list) {
  auto act_nodes_str = absl::StripAsciiWhitespace(node_str);

  if (absl::EqualsIgnoreCase(act_nodes_str, "ALL")) {
    for (const auto &node : host_list) {
      part_node_list->emplace(node);
      CRANE_TRACE("Find node {} in partition {}", node, part_name);
    }
  } else {
    std::list<std::string> name_list;
    if (!util::ParseHostList(std::string(act_nodes_str), &name_list)) {
      CRANE_ERROR("Illegal node name string format.");
      return false;
    }

    if (name_list.empty()) {
      CRANE_WARN("No nodes in partition '{}'.", part_name);
    } else {
      const std::unordered_set<std::string> node_name_set(host_list.begin(),
                                                          host_list.end());
      for (const auto &node : name_list) {
        auto node_it = node_name_set.find(node);
        if (node_it != node_name_set.end()) {
          part_node_list->emplace(*node_it);
          CRANE_TRACE("Find node {} in partition {}", *node_it, part_name);
        } else {
          if (disallow_unknown_node) {
            CRANE_ERROR(
                "Unknown node '{}' found in partition '{}'. "
                "It must be defined in the Nodes section of the "
                "configuration file.",
                node, part_name);
            return false;
          } else {
            CRANE_WARN(
                "Node '{}' in partition '{}' is not defined in the Nodes "
                "section, skipped.",
                node, part_name);
          }
        }
      }
    }
  }

  return true;
}

}  // namespace util
