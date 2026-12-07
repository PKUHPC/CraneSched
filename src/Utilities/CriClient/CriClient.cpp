/**
 * Copyright (c) 2025 Peking University and Peking University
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

#include "crane/CriClient.h"

#include <grpcpp/client_context.h>

#include <algorithm>
#include <stdexcept>

#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "crane/GrpcHelper.h"
#include "crane/Lock.h"
#include "crane/Logger.h"
#include "crane/PublicHeader.h"
#include "crane/StateReason.h"
#include "cri/api.pb.h"
#include "protos/PublicDefs.pb.h"

namespace {

std::optional<std::string> CanonicalizePullPolicy_(
    const std::string& pull_policy) {
  const std::string normalized_base =
      absl::AsciiStrToLower(absl::StripAsciiWhitespace(pull_policy));
  if (normalized_base.empty()) return std::string{};

  std::string normalized = normalized_base;
  std::ranges::replace(normalized, '_', '-');

  if (normalized == "always") return std::string{"Always"};
  if (normalized == "never") return std::string{"Never"};
  if (normalized == "ifnotpresent" || normalized == "if-not-present") {
    return std::string{"IfNotPresent"};
  }

  return std::nullopt;
}

std::string FormatImageStatusFailure_(std::string_view image_name,
                                      const grpc::Status& status) {
  const std::string safe_image = util::SanitizeStateReason(image_name, 128);
  const std::string lower = absl::AsciiStrToLower(status.error_message());
  if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED ||
      absl::StrContains(lower, "deadline exceeded") ||
      absl::StrContains(lower, "timed out")) {
    return util::SanitizeStateReason(
        std::format("Timed out checking container image '{}'", safe_image));
  }
  if (status.error_code() == grpc::StatusCode::UNAVAILABLE ||
      absl::StrContains(lower, "unix://") ||
      absl::StrContains(lower, "containerd.sock") ||
      absl::StrContains(lower, "crio.sock") ||
      absl::StrContains(lower, "failed to connect to all addresses")) {
    return util::SanitizeStateReason(std::format(
        "Container runtime unavailable while checking image '{}'", safe_image));
  }
  if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED ||
      status.error_code() == grpc::StatusCode::PERMISSION_DENIED) {
    return util::SanitizeStateReason(std::format(
        "Permission denied while checking container image '{}'", safe_image));
  }
  if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT ||
      absl::StrContains(lower, "invalid reference format") ||
      absl::StrContains(lower, "invalid image")) {
    return util::SanitizeStateReason(
        std::format("Invalid container image reference '{}'", safe_image));
  }
  // Never echo raw CRI error messages into user-facing state_reason.
  return util::SanitizeStateReason(
      std::format("Failed to check container image '{}'", safe_image));
}

std::string FormatPullImageFailure_(std::string_view image_name,
                                    const grpc::Status& status,
                                    std::string_view password) {
  const std::string safe_image = util::SanitizeStateReason(image_name, 128);
  const std::string redacted =
      util::RedactSecretInText(status.error_message(), password);
  const std::string lower = absl::AsciiStrToLower(redacted);

  auto format_reason = [&](std::string_view detail) {
    return util::SanitizeStateReason(std::format(
        "Failed to pull container image '{}': {}", safe_image, detail));
  };

  if (status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED ||
      absl::StrContains(lower, "deadline exceeded") ||
      absl::StrContains(lower, "i/o timeout") ||
      absl::StrContains(lower, "timed out")) {
    return format_reason("request timed out");
  }
  if (absl::StrContains(lower, "unix://") ||
      absl::StrContains(lower, "containerd.sock") ||
      absl::StrContains(lower, "crio.sock") ||
      absl::StrContains(lower, "failed to connect to all addresses")) {
    return format_reason("container runtime unavailable");
  }
  if (status.error_code() == grpc::StatusCode::NOT_FOUND ||
      absl::StrContains(lower, "not found") ||
      absl::StrContains(lower, "manifest unknown") ||
      absl::StrContains(lower, "name unknown") ||
      absl::StrContains(lower, "no such image") ||
      absl::StrContains(lower, "does not exist")) {
    return format_reason("image or tag not found");
  }
  if (status.error_code() == grpc::StatusCode::UNAUTHENTICATED ||
      status.error_code() == grpc::StatusCode::PERMISSION_DENIED ||
      absl::StrContains(lower, "unauthorized") ||
      absl::StrContains(lower, "authentication required") ||
      absl::StrContains(lower, "pull access denied") ||
      absl::StrContains(lower, "access denied") ||
      absl::StrContains(lower, "forbidden") ||
      absl::StrContains(lower, "invalid username or password") ||
      absl::StrContains(lower, "status: 401") ||
      absl::StrContains(lower, "status: 403") ||
      absl::StrContains(lower, "401 unauthorized") ||
      absl::StrContains(lower, "403 forbidden")) {
    return format_reason("authentication failed or access denied");
  }
  if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT ||
      absl::StrContains(lower, "invalid reference format") ||
      absl::StrContains(lower, "invalid image")) {
    return format_reason("invalid image reference");
  }
  if (absl::StrContains(lower, "no space left")) {
    return format_reason("insufficient disk space on execution node");
  }
  if (status.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED ||
      absl::StrContains(lower, "toomanyrequests") ||
      absl::StrContains(lower, "rate limit")) {
    return format_reason("registry rate limit exceeded");
  }
  if (absl::StrContains(lower, "no such host")) {
    return format_reason("registry host not found");
  }
  if (absl::StrContains(lower, "x509:") || absl::StrContains(lower, "tls:")) {
    return format_reason("registry TLS verification failed");
  }
  if (status.error_code() == grpc::StatusCode::UNAVAILABLE ||
      absl::StrContains(lower, "connection refused") ||
      absl::StrContains(lower, "dial tcp") ||
      absl::StrContains(lower, "network is unreachable")) {
    return format_reason("unable to reach image registry");
  }

  // Strict allowlist fallback: never echo raw CRI/registry error text.
  return util::SanitizeStateReason(
      std::format("Failed to pull container image '{}'", safe_image));
}

}  // namespace

namespace cri {

CriClient::~CriClient() {
  // Stop event stream
  StopContainerEventStream();
}

void CriClient::InitChannelAndStub(const std::filesystem::path& runtime_service,
                                   const std::filesystem::path& image_service,
                                   CriClientConfig config) {
  if (!config.IsValid()) {
    throw std::invalid_argument(
        "CRI request timeout must be between 1 and 2147483647 seconds, "
        "and image pulling timeout must be between 1 and 3600 seconds");
  }
  m_config_ = config;
  m_event_stream_supported_ = true;

  if (runtime_service == image_service) {
    m_rs_channel_ = CreateUnixInsecureChannel(runtime_service);
    m_is_channel_ = m_rs_channel_;
  } else {
    m_rs_channel_ = CreateUnixInsecureChannel(runtime_service);
    m_is_channel_ = CreateUnixInsecureChannel(image_service);
  }

  m_rs_stub_ = api::RuntimeService::NewStub(m_rs_channel_);
  m_is_stub_ = api::ImageService::NewStub(m_is_channel_);
}

CraneExpectedRich<api::VersionResponse> CriClient::GetVersion() const {
  using api::VersionRequest;
  using api::VersionResponse;

  VersionRequest request{};
  VersionResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto status = m_rs_stub_->Version(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "query container runtime version",
        static_cast<int>(status.error_code()), status.error_message());
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response;
}

void CriClient::Version() const {
  auto version = GetVersion();
  if (!version.has_value()) {
    CRANE_ERROR("{}", version.error().description());
    return;
  }

  CRANE_TRACE(
      "CRI replied: runtime_name={}, runtime_version={}, "
      "runtime_api_version={}",
      version->runtime_name(), version->runtime_version(),
      version->runtime_api_version());
}

std::optional<std::pair<uint32_t, uint32_t>>
CriClient::ParseRuntimeVersionMajorMinor(std::string_view version) {
  if (version.starts_with('v')) version.remove_prefix(1);

  auto dot = version.find('.');
  if (dot == std::string_view::npos || dot == 0 || dot + 1 >= version.size())
    return std::nullopt;

  uint32_t major = 0;
  auto major_result =
      std::from_chars(version.data(), version.data() + dot, major);
  if (major_result.ec != std::errc{} ||
      major_result.ptr != version.data() + dot)
    return std::nullopt;

  auto minor_end = version.find('.', dot + 1);
  if (minor_end == std::string_view::npos) minor_end = version.size();
  if (minor_end == dot + 1) return std::nullopt;

  uint32_t minor = 0;
  auto minor_result = std::from_chars(version.data() + dot + 1,
                                      version.data() + minor_end, minor);
  if (minor_result.ec != std::errc{} ||
      minor_result.ptr != version.data() + minor_end)
    return std::nullopt;

  // A runtime version must include a numeric patch component.  Accepting only
  // major/minor would make incomplete responses such as `1.7` look valid.
  if (minor_end == version.size()) return std::nullopt;

  // Runtime versions may carry a semver patch and vendor suffix (for example
  // containerd's `2.3.2-k3s2`), but no arbitrary trailing text.
  auto is_identifier_char = [](char ch) {
    return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') ||
           (ch >= 'A' && ch <= 'Z') || ch == '-';
  };
  auto suffix = version.substr(minor_end);
  if (suffix.front() != '.') return std::nullopt;

  size_t patch_end = 1;
  while (patch_end < suffix.size() && suffix[patch_end] >= '0' &&
         suffix[patch_end] <= '9') {
    ++patch_end;
  }
  if (patch_end == 1) return std::nullopt;
  if (patch_end == suffix.size()) return std::pair{major, minor};

  char suffix_separator = suffix[patch_end];
  if (suffix_separator != '-' && suffix_separator != '+') return std::nullopt;
  auto qualifier = suffix.substr(patch_end + 1);
  if (qualifier.empty() || qualifier.front() == '.' || qualifier.back() == '.')
    return std::nullopt;

  if (suffix_separator == '-') {
    auto prerelease_label_end = qualifier.find('.');
    auto prerelease_label = qualifier.substr(0, prerelease_label_end);
    for (auto known_label : {"alpha", "beta", "dev", "pre", "preview", "rc"}) {
      std::string_view label{known_label};
      if (prerelease_label.size() < label.size() ||
          prerelease_label.substr(0, label.size()) != label)
        continue;
      auto numeric_suffix = prerelease_label.substr(label.size());
      if (numeric_suffix.empty()) return std::nullopt;
      bool all_numeric = true;
      for (char ch : numeric_suffix) {
        if (ch < '0' || ch > '9') {
          all_numeric = false;
          break;
        }
      }
      if (all_numeric) return std::nullopt;
    }
  }
  for (size_t i = 0; i < qualifier.size(); ++i) {
    char ch = qualifier[i];
    if (ch == '.') {
      if (i == 0 || i + 1 == qualifier.size() || qualifier[i - 1] == '.')
        return std::nullopt;
      continue;
    }
    if (!is_identifier_char(ch)) return std::nullopt;
  }

  return std::pair{major, minor};
}

bool CriClient::IsRuntimeVersionSupported(std::string_view version) {
  auto parsed = ParseRuntimeVersionMajorMinor(version);
  if (!parsed.has_value()) return false;

  const auto [major, minor] = parsed.value();
  return major > kCriMinRuntimeMajor ||
         (major == kCriMinRuntimeMajor && minor >= kCriMinRuntimeMinor);
}

void CriClient::RuntimeConfig() const {
  using api::RuntimeConfigRequest;
  using api::RuntimeConfigResponse;

  RuntimeConfigRequest request{};
  RuntimeConfigResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto status = m_rs_stub_->RuntimeConfig(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "query container runtime config", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI RuntimeConfig failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return;
  }

#ifdef linux
#  pragma push_macro("linux")
#  undef linux
#endif
  auto cg = response.linux().cgroup_driver();
#ifdef linux
#  pragma pop_macro("linux")
#endif

  CRANE_TRACE("CRI replied: cgroup_driver={}", api::CgroupDriver_Name(cg));
}

CraneExpectedRich<std::optional<std::string>> CriClient::LookupImageId_(
    const std::string& image_name) const {
  using api::ImageStatusRequest;
  using api::ImageStatusResponse;

  ImageStatusRequest request{};
  ImageStatusResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto* image = request.mutable_image();
  image->set_image(image_name);

  auto status = m_is_stub_->ImageStatus(&context, request, &response);
  if (!status.ok()) {
    std::string reason = FormatImageStatusFailure_(image_name, status);
    CRANE_ERROR("Failed to get image status: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  if (!response.has_image()) return std::optional<std::string>{std::nullopt};

  return std::optional<std::string>{response.image().id()};
}

std::optional<std::string> CriClient::GetImageId(
    const std::string& image_name) const {
  auto result = LookupImageId_(image_name);
  if (!result.has_value()) return std::nullopt;
  return *result;
}

CraneExpectedRich<std::string> CriClient::PullImage(
    const std::string& image_name, const std::string& username,
    const std::string& password, const std::string& pull_policy) const {
  using api::PullImageRequest;
  using api::PullImageResponse;

  // Determine and validate the effective pull policy
  auto canonical_policy_opt = CanonicalizePullPolicy_(pull_policy);
  if (!canonical_policy_opt.has_value()) {
    std::string reason = util::SanitizeStateReason(std::format(
        "Invalid image pull policy '{}' (supported: Always, IfNotPresent, "
        "Never)",
        pull_policy));
    CRANE_ERROR("{}", reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_INVALID_PARAM, std::move(reason)));
  }

  std::string effective_policy = std::move(*canonical_policy_opt);
  if (effective_policy.empty()) {
    // Smart default: Always for :latest or untagged, IfNotPresent for versioned
    const size_t slash_pos = image_name.find_last_of('/');
    const size_t colon_pos = image_name.find_last_of(':');
    const size_t at_pos = image_name.find_last_of('@');

    const bool has_digest = (at_pos != std::string::npos);
    const bool has_tag =
        !has_digest && (colon_pos != std::string::npos) &&
        (slash_pos == std::string::npos || colon_pos > slash_pos);

    if (!has_tag || (has_tag && image_name.substr(colon_pos + 1) == "latest")) {
      effective_policy = "Always";
      CRANE_TRACE(
          "Image {} uses default pull policy: Always (untagged or :latest)",
          image_name);
    } else {
      effective_policy = "IfNotPresent";
      CRANE_TRACE(
          "Image {} uses default pull policy: IfNotPresent (versioned tag)",
          image_name);
    }
  }

  // Handle "Never" policy
  if (effective_policy == "Never") {
    auto image_id = LookupImageId_(image_name);
    if (!image_id.has_value()) {
      return std::unexpected(image_id.error());
    }
    if (image_id->has_value()) {
      CRANE_TRACE("Using local image {} (pull policy: Never)", image_name);
      return std::move(image_id->value());
    }

    std::string reason = util::SanitizeStateReason(std::format(
        "Container image '{}' not found locally (pull policy: Never)",
        image_name));
    CRANE_ERROR("{}", reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  // Handle "IfNotPresent" policy
  if (effective_policy == "IfNotPresent") {
    auto image_id = LookupImageId_(image_name);
    if (image_id.has_value() && image_id->has_value()) {
      CRANE_TRACE("Using existing local image {} (pull policy: IfNotPresent)",
                  image_name);
      return std::move(image_id->value());
    }
    CRANE_TRACE(
        "Image {} not found locally, pulling from registry (pull policy: "
        "IfNotPresent)",
        image_name);
  }

  // Handle "Always" policy (or fallback for IfNotPresent when image not found)
  CRANE_TRACE("Pulling image {} from registry (pull policy: {})", image_name,
              effective_policy);

  PullImageRequest request{};
  PullImageResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.image_pulling_timeout);

  auto* image = request.mutable_image();
  image->set_image(image_name);

  auto* auth = request.mutable_auth();
  auth->set_username(username);
  auth->set_password(password);

  auto status = m_is_stub_->PullImage(&context, request, &response);
  if (!status.ok()) {
    std::string reason = FormatPullImageFailure_(image_name, status, password);
    CRANE_ERROR("CRI PullImage failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  if (response.image_ref().empty()) {
    std::string reason = util::SanitizeStateReason(std::format(
        "Failed to pull container image '{}': runtime returned empty image "
        "reference",
        image_name));
    CRANE_ERROR("{}", reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response.image_ref();
}

CraneExpectedRich<std::string> CriClient::RunPodSandbox(
    api::PodSandboxConfig* config) const {
  using api::RunPodSandboxRequest;
  using api::RunPodSandboxResponse;

  // Inject the config
  InjectConfig_(config);

  RunPodSandboxRequest request{};
  RunPodSandboxResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.mutable_config()->CopyFrom(*config);
  auto status = m_rs_stub_->RunPodSandbox(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "create pod sandbox", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI RunPodSandbox failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response.pod_sandbox_id();
}

CraneExpectedRich<void> CriClient::StopPodSandbox(
    const std::string& pod_sandbox_id) const {
  using api::StopPodSandboxRequest;
  using api::StopPodSandboxResponse;

  StopPodSandboxRequest request{};
  StopPodSandboxResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_pod_sandbox_id(pod_sandbox_id);
  auto status = m_rs_stub_->StopPodSandbox(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "stop pod sandbox", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI StopPodSandbox failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return {};
}

CraneExpectedRich<void> CriClient::RemovePodSandbox(
    const std::string& pod_sandbox_id) const {
  using api::RemovePodSandboxRequest;
  using api::RemovePodSandboxResponse;

  RemovePodSandboxRequest request{};
  RemovePodSandboxResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_pod_sandbox_id(pod_sandbox_id);
  auto status = m_rs_stub_->RemovePodSandbox(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "remove pod sandbox", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI RemovePodSandbox failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return {};
}

CraneExpectedRich<api::PodSandboxStatus> CriClient::GetPodSandboxStatus(
    const std::string& pod_sandbox_id, bool verbose) const {
  using api::PodSandboxStatusRequest;
  using api::PodSandboxStatusResponse;

  PodSandboxStatusRequest request{};
  PodSandboxStatusResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_pod_sandbox_id(pod_sandbox_id);
  request.set_verbose(verbose);

  auto status = m_rs_stub_->PodSandboxStatus(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "query pod sandbox status", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI PodSandboxStatus failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  if (!response.has_status()) {
    std::string reason =
        "Failed to query pod sandbox status: pod sandbox unavailable";
    CRANE_ERROR("CRI PodSandboxStatus returned empty status");
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response.status();
}

CraneExpectedRich<std::vector<api::PodSandbox>> CriClient::ListPodSandbox()
    const {
  using api::ListPodSandboxRequest;
  using api::ListPodSandboxResponse;

  ListPodSandboxRequest request{};
  ListPodSandboxResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto status = m_rs_stub_->ListPodSandbox(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "locate pod sandbox", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI ListPodSandbox failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  std::vector<api::PodSandbox> sandboxes;
  sandboxes.reserve(response.items_size());
  for (const auto& sandbox : response.items()) {
    sandboxes.push_back(sandbox);
  }

  CRANE_TRACE("Listed {} pod sandboxes", sandboxes.size());
  return sandboxes;
}

CraneExpectedRich<std::vector<api::PodSandbox>> CriClient::ListPodSandbox(
    const std::unordered_map<std::string, std::string>& label_selector) const {
  using api::ListPodSandboxRequest;
  using api::ListPodSandboxResponse;

  ListPodSandboxRequest request{};
  ListPodSandboxResponse response{};

  // Set up filter with label selector
  auto* filter = request.mutable_filter();
  auto* labels = filter->mutable_label_selector();
  for (const auto& [key, value] : label_selector) {
    (*labels)[key] = value;
  }

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto status = m_rs_stub_->ListPodSandbox(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "locate pod sandbox", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI ListPodSandbox by labels failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  std::vector<api::PodSandbox> sandboxes;
  sandboxes.reserve(response.items_size());
  for (const auto& sandbox : response.items()) {
    sandboxes.push_back(sandbox);
  }

  CRANE_TRACE("Listed {} pod sandboxes matching labels", sandboxes.size());
  return sandboxes;
}

CraneExpectedRich<std::string> CriClient::GetPodSandboxId(
    const std::unordered_map<std::string, std::string>& label_selector) const {
  auto sandboxes_expt = ListPodSandbox(label_selector);
  if (!sandboxes_expt) {
    return std::unexpected(sandboxes_expt.error());
  }

  const auto& sandboxes = sandboxes_expt.value();
  if (sandboxes.empty()) {
    std::string reason =
        "Failed to locate pod sandbox: pod sandbox unavailable";
    CRANE_ERROR("CRI GetPodSandboxId found no matching pod sandbox");
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  if (sandboxes.size() > 1) {
    std::string reason =
        "Failed to locate pod sandbox: pod sandbox unavailable";
    CRANE_ERROR(
        "CRI GetPodSandboxId found multiple ({}) matching pod sandboxes",
        sandboxes.size());
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return sandboxes.front().id();
}

CraneExpectedRich<std::string> CriClient::CreateContainer(
    const std::string& pod_id, const api::PodSandboxConfig& pod_config,
    api::ContainerConfig* config) const {
  using api::CreateContainerRequest;
  using api::CreateContainerResponse;

  // Inject the config
  InjectConfig_(config);

  CreateContainerRequest request{};
  CreateContainerResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_pod_sandbox_id(pod_id);
  request.mutable_sandbox_config()->CopyFrom(pod_config);
  request.mutable_config()->CopyFrom(*config);
  auto status = m_rs_stub_->CreateContainer(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "create container", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI CreateContainer failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response.container_id();
}

CraneExpectedRich<void> CriClient::StartContainer(
    const std::string& container_id) const {
  using api::StartContainerRequest;
  using api::StartContainerResponse;

  StartContainerRequest request{};
  StartContainerResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_container_id(container_id);
  auto status = m_rs_stub_->StartContainer(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "start container", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI StartContainer failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return {};
}

CraneExpectedRich<void> CriClient::StopContainer(
    const std::string& container_id, int64_t timeout) const {
  using api::StopContainerRequest;
  using api::StopContainerResponse;

  StopContainerRequest request{};
  StopContainerResponse response{};

  grpc::ClientContext context;
  // The runtime may spend the full grace period stopping the container.
  // Allow the configured RPC budget in addition to that intentional wait.
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout +
                       std::chrono::seconds{std::max<int64_t>(timeout, 0)});

  request.set_container_id(container_id);
  request.set_timeout(timeout);
  auto status = m_rs_stub_->StopContainer(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "stop container", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI StopContainer failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return {};
}

CraneExpectedRich<void> CriClient::RemoveContainer(
    const std::string& container_id) const {
  using api::RemoveContainerRequest;
  using api::RemoveContainerResponse;

  RemoveContainerRequest request{};
  RemoveContainerResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_container_id(container_id);
  auto status = m_rs_stub_->RemoveContainer(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "remove container", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI RemoveContainer failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return {};
}

CraneExpectedRich<std::string> CriClient::Attach(
    const std::string& container_id, bool tty, bool stdin, bool stdout,
    bool stderr) const {
  using api::AttachRequest;
  using api::AttachResponse;

  AttachRequest request;
  AttachResponse response;

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_container_id(container_id);
  request.set_tty(tty);
  request.set_stdin(stdin);
  request.set_stdout(stdout);
  request.set_stderr(stderr);

  auto status = m_rs_stub_->Attach(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "attach to container", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI Attach failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response.url();
}

CraneExpectedRich<std::string> CriClient::Exec(
    const std::string& container_id, const std::vector<std::string>& command,
    bool tty, bool stdin, bool stdout, bool stderr) const {
  using api::ExecRequest;
  using api::ExecResponse;

  ExecRequest request;
  ExecResponse response;

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  request.set_container_id(container_id);
  for (const auto& cmd : command) {
    request.add_cmd(cmd);
  }
  request.set_tty(tty);
  request.set_stdin(stdin);
  request.set_stdout(stdout);
  request.set_stderr(stderr);

  auto status = m_rs_stub_->Exec(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "exec in container", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI Exec failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return response.url();
}

// ===== Container Event Monitoring Implementation =====

void CriClient::StartContainerEventStream(ContainerEventCallback callback) {
  if (!m_event_stream_supported_) {
    CRANE_ERROR(
        "CRI runtime does not support GetContainerEvents; "
        "container event stream is disabled.");
    return;
  }

  // Stop existing stream if running
  StopContainerEventStream();

  if (!m_event_stream_supported_) {
    CRANE_ERROR(
        "CRI runtime does not support GetContainerEvents; "
        "container event stream is disabled.");
    return;
  }

  {
    util::lock_guard lock(m_event_callback_mutex_);
    m_event_callback_ = std::move(callback);
  }

  m_event_stream_stop_ = false;
  m_event_stream_thread_ = std::thread([this] { ContainerEventStreamLoop_(); });

  CRANE_TRACE("Container event stream started");
}

void CriClient::StopContainerEventStream() {
  if (m_event_stream_thread_.joinable()) {
    m_event_stream_stop_ = true;

    // Cancel the gRPC context to immediately unblock stream operations
    {
      util::lock_guard lock(m_event_stream_context_mutex_);
      if (m_event_stream_context_) {
        m_event_stream_context_->TryCancel();
      }
    }

    m_event_stream_thread_.join();
    CRANE_TRACE("Container event stream stopped");
  } else {
    CRANE_TRACE("Container event stream not running");
  }

  {
    util::lock_guard lock(m_event_callback_mutex_);
    m_event_callback_ = nullptr;
  }
}

bool CriClient::IsEventStreamActive() const {
  return m_event_stream_thread_.joinable() && !m_event_stream_stop_;
}

void CriClient::ContainerEventStreamLoop_() {
  using api::ContainerEventResponse;
  using api::GetEventsRequest;

  while (!m_event_stream_stop_) {
    std::shared_ptr<grpc::ClientContext> current_context;

    try {
      GetEventsRequest request{};

      // Create and store a cancellable context
      {
        util::lock_guard lock(m_event_stream_context_mutex_);
        m_event_stream_context_ = std::make_shared<grpc::ClientContext>();
        current_context = m_event_stream_context_;
      }

      CRANE_TRACE("Starting container event stream...");
      auto stream =
          m_rs_stub_->GetContainerEvents(current_context.get(), request);

      ContainerEventResponse response;
      while (stream->Read(&response) && !m_event_stream_stop_) {
        HandleContainerEvent_(response);
      }

      auto status = stream->Finish();
      if (!status.ok()) {
        if (status.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
          m_event_stream_supported_ = false;
        }
        if (!m_event_stream_stop_) {
          std::string reason = util::FormatCriLifecycleFailure(
              "read container event stream",
              static_cast<int>(status.error_code()), status.error_message());
          CRANE_ERROR("CRI GetContainerEvents failed: [gRPC:{}] {}",
                      static_cast<int>(status.error_code()), reason);
        }
        if (status.error_code() == grpc::StatusCode::UNIMPLEMENTED) {
          m_event_stream_stop_ = true;
        }
      }

    } catch (const std::exception& e) {
      if (!m_event_stream_stop_) {
        CRANE_ERROR("Exception in container event stream: {}",
                    util::FormatCriLifecycleFailure(
                        "read container event stream", e.what()));
      }
    }

    // Clear the shared context after each attempt
    {
      util::lock_guard lock(m_event_stream_context_mutex_);
      m_event_stream_context_.reset();
    }

    // Reconnection delay if not stopping
    if (!m_event_stream_stop_) {
      CRANE_INFO(
          "Container event stream disconnected, reconnecting in {} seconds...",
          kCriEventStreamReconnectInterval);
      std::this_thread::sleep_for(kCriEventStreamReconnectInterval);
    }
  }

  CRANE_TRACE("Container event stream loop ended");
}

void CriClient::HandleContainerEvent_(
    const api::ContainerEventResponse& event) {
  // Only propagate concerned events using label selection
  if (!event.pod_sandbox_status().labels().contains(kCriDefaultLabel)) return;

  // Invoke the callback if set
  util::lock_guard lock(m_event_callback_mutex_);
  if (m_event_callback_) {
    m_event_callback_(event);
  }
}

// ===== Active Container Status Query Implementation =====

CraneExpectedRich<std::vector<api::Container>> CriClient::ListContainers()
    const {
  using api::ListContainersRequest;
  using api::ListContainersResponse;

  ListContainersRequest request{};
  ListContainersResponse response{};

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto status = m_rs_stub_->ListContainers(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "list containers", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI ListContainers failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  std::vector<api::Container> containers;
  containers.reserve(response.containers_size());
  for (const auto& container : response.containers()) {
    containers.push_back(container);
  }

  CRANE_TRACE("Listed {} containers", containers.size());
  return containers;
}

CraneExpectedRich<std::vector<api::Container>> CriClient::ListContainers(
    const std::unordered_map<std::string, std::string>& label_selector) const {
  using api::ContainerFilter;
  using api::ListContainersRequest;
  using api::ListContainersResponse;

  ListContainersRequest request{};
  ListContainersResponse response{};

  // Set up filter with label selector
  auto* filter = request.mutable_filter();
  auto* labels = filter->mutable_label_selector();
  for (const auto& [key, value] : label_selector) {
    (*labels)[key] = value;
  }

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       m_config_.request_timeout);

  auto status = m_rs_stub_->ListContainers(&context, request, &response);
  if (!status.ok()) {
    std::string reason = util::FormatCriLifecycleFailure(
        "list containers", static_cast<int>(status.error_code()),
        status.error_message());
    CRANE_ERROR("CRI ListContainers by labels failed: [gRPC:{}] {}",
                static_cast<int>(status.error_code()), reason);
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  std::vector<api::Container> containers;
  containers.reserve(response.containers_size());
  for (const auto& container : response.containers()) {
    containers.push_back(container);
  }

  CRANE_TRACE("Listed {} containers matching labels", containers.size());
  return containers;
}

CraneExpectedRich<std::string> CriClient::GetContainerId(
    const std::unordered_map<std::string, std::string>& label_selector) const {
  auto containers_expt = ListContainers(label_selector);
  if (!containers_expt) {
    return std::unexpected(containers_expt.error());
  }

  const auto& containers = containers_expt.value();
  if (containers.size() == 0) {
    std::string reason = "Failed to locate container: container unavailable";
    CRANE_ERROR("CRI GetContainerId found no matching container");
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  if (containers.size() > 1) {
    std::string reason = "Failed to locate container: container unavailable";
    CRANE_ERROR("CRI GetContainerId found multiple ({}) matching containers",
                containers.size());
    return std::unexpected(
        FormatRichErr(CraneErrCode::ERR_CRI_GENERIC, std::move(reason)));
  }

  return containers.front().id();
}

}  // namespace cri
