// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <array>
#include <atomic>
#include <filesystem>
#include <functional>
#include <latch>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

// Include the implementation to exercise the actual CRI configuration and Pod
// state helpers without exposing a production interface solely for tests.
#include "../../src/Craned/Supervisor/TaskManager.cpp"

namespace Craned::Supervisor {

template <typename SecurityContext>
class ContainerIdentityTest : public ::testing::Test {};

using SecurityContexts =
    ::testing::Types<runtime::v1::LinuxSandboxSecurityContext,
                     runtime::v1::LinuxContainerSecurityContext>;
TYPED_TEST_SUITE(ContainerIdentityTest, SecurityContexts);

template <typename SecurityContext>
void AddMappings(SecurityContext* ctx) {
  auto* ns = ctx->mutable_namespace_options()->mutable_userns_options();
  ns->set_mode(runtime::v1::POD);
  auto* uid = ns->add_uids();
  uid->set_container_id(0);
  uid->set_host_id(100000);
  uid->set_length(65536);
  auto* gid = ns->add_gids();
  gid->set_container_id(0);
  gid->set_host_id(200000);
  gid->set_length(32768);
}

TYPED_TEST(ContainerIdentityTest, KeepsContainerRootSeparateFromHostIdentity) {
  TypeParam ctx;
  AddMappings(&ctx);
  ctx.add_supplemental_groups(1600);
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_userns(true);
  pod.set_run_as_user(0);
  pod.set_run_as_group(0);

  auto result =
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1500}, pod, &ctx);
  ASSERT_TRUE(result.has_value()) << result.error();
  EXPECT_EQ(ctx.run_as_user().value(), 0);
  EXPECT_EQ(ctx.run_as_group().value(), 0);
  EXPECT_EQ(ctx.supplemental_groups_size(), 0);
}

TYPED_TEST(ContainerIdentityTest, PreservesNonzeroUsernsIdentityAndMappings) {
  TypeParam ctx;
  AddMappings(&ctx);
  const auto original = ctx.namespace_options().SerializeAsString();
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_userns(true);
  pod.set_run_as_user(123);
  pod.set_run_as_group(456);
  auto result =
      SetContainerIdentity_(1000, std::array<gid_t, 1>{2000}, pod, &ctx);
  ASSERT_TRUE(result) << result.error();
  EXPECT_EQ(ctx.run_as_user().value(), 123);
  EXPECT_EQ(ctx.run_as_group().value(), 456);
  EXPECT_EQ(ctx.supplemental_groups_size(), 0);
  EXPECT_EQ(ctx.supplemental_groups_policy(), runtime::v1::Strict);
  EXPECT_EQ(ctx.namespace_options().SerializeAsString(), original);
  EXPECT_TRUE(SetContainerIdentity_(0, std::array<gid_t, 1>{0}, pod, &ctx));
}

TYPED_TEST(ContainerIdentityTest, ChecksUidAndGidAgainstTheirOwnRanges) {
  TypeParam ctx;
  AddMappings(&ctx);
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_userns(true);
  pod.set_run_as_user(65535);
  pod.set_run_as_group(32767);
  EXPECT_TRUE(
      SetContainerIdentity_(1000, std::array<gid_t, 1>{2000}, pod, &ctx));
  pod.set_run_as_user(65536);
  auto result =
      SetContainerIdentity_(1000, std::array<gid_t, 1>{2000}, pod, &ctx);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().find("UID is outside"), std::string::npos);
  pod.set_run_as_user(123);
  pod.set_run_as_group(32768);
  result = SetContainerIdentity_(1000, std::array<gid_t, 1>{2000}, pod, &ctx);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().find("GID is outside"), std::string::npos);
  // A root submitter must obey the same mapping bounds.
  EXPECT_FALSE(SetContainerIdentity_(0, std::array<gid_t, 1>{0}, pod, &ctx));
}

TYPED_TEST(ContainerIdentityTest, RejectsUsernsSupplementaryGroups) {
  TypeParam ctx;
  AddMappings(&ctx);
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_userns(true);
  pod.set_run_as_user(123);
  pod.set_run_as_group(456);
  auto result = SetContainerIdentity_(
      1000, std::array<gid_t, 3>{1000, 2000, 2001}, pod, &ctx);
  ASSERT_FALSE(result);
  EXPECT_NE(result.error().find("supplementary groups"), std::string::npos);
  EXPECT_TRUE(
      SetContainerIdentity_(1000, std::array<gid_t, 2>{2000, 2000}, pod, &ctx));
  EXPECT_EQ(ctx.run_as_group().value(), 456);
  EXPECT_EQ(ctx.supplemental_groups_size(), 0);
  EXPECT_EQ(ctx.supplemental_groups_policy(), runtime::v1::Strict);
}

TYPED_TEST(ContainerIdentityTest,
           PreservesHostEffectiveAndSupplementaryGroups) {
  TypeParam ctx;
  ctx.add_supplemental_groups(9999);
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_run_as_user(1000);
  pod.set_run_as_group(2000);
  auto result = SetContainerIdentity_(
      1000, std::array<gid_t, 3>{2000, 1000, 2001}, pod, &ctx);
  ASSERT_TRUE(result) << result.error();
  EXPECT_EQ(ctx.run_as_user().value(), 1000);
  EXPECT_EQ(ctx.run_as_group().value(), 2000);
  ASSERT_EQ(ctx.supplemental_groups_size(), 2);
  EXPECT_EQ(ctx.supplemental_groups(0), 1000);
  EXPECT_EQ(ctx.supplemental_groups(1), 2001);
  EXPECT_EQ(ctx.supplemental_groups_policy(), runtime::v1::Strict);
}

TYPED_TEST(ContainerIdentityTest, RejectsEmptyHostGroups) {
  TypeParam ctx;
  crane::grpc::PodJobAdditionalMeta pod;
  EXPECT_FALSE(SetContainerIdentity_(1000, {}, pod, &ctx));
  pod.set_userns(true);
  AddMappings(&ctx);
  EXPECT_FALSE(SetContainerIdentity_(1000, {}, pod, &ctx));
}

TYPED_TEST(ContainerIdentityTest, RequiresRootInBothMappings) {
  TypeParam ctx;
  AddMappings(&ctx);
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_userns(true);
  auto* mappings = ctx.mutable_namespace_options()->mutable_userns_options();
  mappings->mutable_uids(0)->set_container_id(1);
  EXPECT_FALSE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1500}, pod, &ctx));
  mappings->mutable_uids(0)->set_container_id(0);
  mappings->mutable_gids(0)->set_container_id(1);
  EXPECT_FALSE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1500}, pod, &ctx));
  // Root must also stay within the user namespace's mapping.
  EXPECT_FALSE(SetContainerIdentity_(0, std::array<gid_t, 1>{0}, pod, &ctx));
}

TYPED_TEST(ContainerIdentityTest, RejectsMissingMapping) {
  TypeParam ctx;
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_userns(true);
  EXPECT_FALSE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1500}, pod, &ctx));
  AddMappings(&ctx);
  ctx.mutable_namespace_options()->mutable_userns_options()->clear_gids();
  EXPECT_FALSE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1500}, pod, &ctx));
}

TYPED_TEST(ContainerIdentityTest, PreservesHostNamespaceRestrictions) {
  TypeParam ctx;
  crane::grpc::PodJobAdditionalMeta pod;
  pod.set_run_as_user(1500);
  pod.set_run_as_group(1600);
  EXPECT_FALSE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1500}, pod, &ctx));
  // A validated effective group need not be the NSS primary group.
  EXPECT_TRUE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1600}, pod, &ctx));
  pod.set_run_as_user(0);
  EXPECT_FALSE(
      SetContainerIdentity_(1500, std::array<gid_t, 1>{1600}, pod, &ctx));
  EXPECT_FALSE(SetContainerIdentity_(0, std::array<gid_t, 1>{0}, pod, &ctx));
}

class ContainerMountIdentityTest
    : public ::testing::TestWithParam<std::pair<uid_t, gid_t>> {};

TEST_P(ContainerMountIdentityTest, MapsHostOwnershipToContainerIdentity) {
  PasswordEntry pwd(getuid());
  ASSERT_TRUE(pwd.Valid());
  // Model newgrp: the effective group differs from the NSS primary group.
  const gid_t egid = pwd.Gid() == 2000 ? 2001 : 2000;
  const auto [run_as_uid, run_as_gid] = GetParam();
  cri::api::ContainerConfig config;
  auto* ctx = config.mutable_linux()->mutable_security_context();
  AddMappings(ctx);
  ctx->mutable_run_as_user()->set_value(run_as_uid);
  ctx->mutable_run_as_group()->set_value(run_as_gid);

  auto* input = config.add_mounts();
  input->set_host_path("/host/input");
  input->set_container_path("/input");
  input->set_readonly(true);
  input->set_propagation(cri::api::PROPAGATION_PRIVATE);
  auto* output = config.add_mounts();
  output->set_host_path("/host/output");
  output->set_container_path("/output");
  output->set_propagation(cri::api::PROPAGATION_BIDIRECTIONAL);
  const auto original_config = config.SerializeAsString();

  ASSERT_EQ(ApplyUserNsMountMappings_(pwd, egid, &config),
            CraneErrCode::SUCCESS);
  ASSERT_EQ(config.mounts_size(), 2);
  for (const auto& mount : config.mounts()) {
    SCOPED_TRACE(mount.container_path());
    ASSERT_EQ(mount.uidmappings_size(), 1);
    ASSERT_EQ(mount.gidmappings_size(), 1);
    // CRI mount container_id holds the source file's host ownership;
    // host_id holds the kernel ID visible as runAs in the user namespace.
    EXPECT_EQ(mount.uidmappings(0).container_id(), pwd.Uid());
    EXPECT_EQ(mount.uidmappings(0).host_id(), 100000 + run_as_uid);
    EXPECT_EQ(mount.uidmappings(0).length(), 1);
    EXPECT_EQ(mount.gidmappings(0).container_id(), egid);
    EXPECT_EQ(mount.gidmappings(0).host_id(), 200000 + run_as_gid);
    EXPECT_EQ(mount.gidmappings(0).length(), 1);
  }

  // Only mount mappings change; namespace mappings, runAs, paths and flags
  // must remain intact.
  for (auto& mount : *config.mutable_mounts()) {
    mount.clear_uidmappings();
    mount.clear_gidmappings();
  }
  EXPECT_EQ(config.SerializeAsString(), original_config);
}

INSTANTIATE_TEST_SUITE_P(
    Userns, ContainerMountIdentityTest,
    ::testing::Values(std::pair<uid_t, gid_t>{0, 0},
                      std::pair<uid_t, gid_t>{123, 456}),
    [](const ::testing::TestParamInfo<std::pair<uid_t, gid_t>>& info) {
      return info.param.first == 0 ? "Root" : "ExplicitUser";
    });

TEST(ContainerBindFsOffsetTest,
     ComputesPositiveAndNegativeSignedOffsetsAndSelectsCoveringRange) {
  cri::api::ContainerConfig config;
  auto* ctx = config.mutable_linux()->mutable_security_context();
  AddMappings(ctx);
  ctx->mutable_run_as_user()->set_value(0);
  ctx->mutable_run_as_group()->set_value(0);

  // Negative offsets when host UID or effective GID exceeds SubID start
  // (e.g. host UID 200000 with SubUID start 100000, or switched EGID 500000
  // with SubGID start 200000).
  auto negative = ComputeBindFsMountOffsets_(200000, 500000, *ctx);
  ASSERT_TRUE(negative.has_value()) << negative.error();
  EXPECT_EQ(negative->uid_offset, -100000);
  EXPECT_EQ(negative->gid_offset, -300000);

  // Select a second UID/GID mapping range with a non-zero container_id base.
  auto* ns = ctx->mutable_namespace_options()->mutable_userns_options();
  auto* second_uid = ns->add_uids();
  second_uid->set_container_id(70000);
  second_uid->set_host_id(300000);
  second_uid->set_length(1000);
  auto* second_gid = ns->add_gids();
  second_gid->set_container_id(40000);
  second_gid->set_host_id(400000);
  second_gid->set_length(1000);
  ctx->mutable_run_as_user()->set_value(70025);
  ctx->mutable_run_as_group()->set_value(40050);

  auto second_range = ComputeBindFsMountOffsets_(1000, 2001, *ctx);
  ASSERT_TRUE(second_range.has_value()) << second_range.error();
  EXPECT_EQ(second_range->uid_offset, 299025);
  EXPECT_EQ(second_range->gid_offset, 398049);
}

TEST(ContainerBindFsOffsetTest, RejectsUnsupportedBindFsIdDomainsAndBadConfig) {
  cri::api::ContainerConfig config;
  auto* ctx = config.mutable_linux()->mutable_security_context();
  AddMappings(ctx);
  ctx->mutable_run_as_user()->set_value(0);
  ctx->mutable_run_as_group()->set_value(0);

  EXPECT_FALSE(ComputeBindFsMountOffsets_(3000000000U, 2000, *ctx).has_value());
  EXPECT_FALSE(ComputeBindFsMountOffsets_(1000, 4294967294U, *ctx).has_value());

  // Mapped SubID exceeding bindfs's INT32_MAX limit must be rejected.
  ctx->mutable_namespace_options()
      ->mutable_userns_options()
      ->mutable_uids(0)
      ->set_host_id(bindfs::kBindFsMaxMappedId);
  ctx->mutable_run_as_user()->set_value(1);
  EXPECT_FALSE(ComputeBindFsMountOffsets_(1000, 2000, *ctx).has_value());

  // Negative run_as_user must be rejected.
  ctx->mutable_run_as_user()->set_value(-1);
  EXPECT_FALSE(ComputeBindFsMountOffsets_(1000, 2000, *ctx).has_value());

  // Missing run_as fields must be rejected.
  cri::api::ContainerConfig no_run_as_config;
  auto* no_run_as_ctx =
      no_run_as_config.mutable_linux()->mutable_security_context();
  AddMappings(no_run_as_ctx);
  EXPECT_FALSE(
      ComputeBindFsMountOffsets_(1000, 2000, *no_run_as_ctx).has_value());

  // Both run_as fields present, but GID mapping is missing.
  cri::api::ContainerConfig missing_gid_map;
  auto* missing_gid_ctx =
      missing_gid_map.mutable_linux()->mutable_security_context();
  missing_gid_ctx->mutable_run_as_user()->set_value(0);
  missing_gid_ctx->mutable_run_as_group()->set_value(0);
  auto* uid_only = missing_gid_ctx->mutable_namespace_options()
                       ->mutable_userns_options()
                       ->add_uids();
  uid_only->set_container_id(0);
  uid_only->set_host_id(100000);
  uid_only->set_length(65536);
  EXPECT_FALSE(
      ComputeBindFsMountOffsets_(1000, 2000, *missing_gid_ctx).has_value());
}

// A local CRI endpoint verifies the actual request and cleanup lifecycle
// without requiring a container runtime or spending the configured grace
// period.
#ifdef linux
#  pragma push_macro("linux")
#  undef linux
#endif
class ContainerTerminationTest : public ::testing::Test {
 protected:
  class RuntimeService : public cri::api::RuntimeService::Service {
   public:
    grpc::Status StopContainer(grpc::ServerContext* context,
                               const cri::api::StopContainerRequest* request,
                               cri::api::StopContainerResponse*) override {
      timeouts.push_back(request->timeout());
      rpc_budget = context->deadline() - std::chrono::system_clock::now();
      return fail_stop
                 ? grpc::Status(grpc::StatusCode::UNAVAILABLE, "stop failed")
                 : grpc::Status::OK;
    }
    grpc::Status RemoveContainer(grpc::ServerContext*,
                                 const cri::api::RemoveContainerRequest*,
                                 cri::api::RemoveContainerResponse*) override {
      ++remove_calls;
      return fail_remove
                 ? grpc::Status(grpc::StatusCode::UNAVAILABLE, "remove failed")
                 : grpc::Status::OK;
    }
    grpc::Status RunPodSandbox(
        grpc::ServerContext*, const cri::api::RunPodSandboxRequest* request,
        cri::api::RunPodSandboxResponse* response) override {
      last_pod_config = request->config();
      const auto id = std::format("pod-{}", ++run_pod_calls);
      last_pod_id = id;
      pods_[id] = request->config();
      response->set_pod_sandbox_id(id);
      return grpc::Status::OK;
    }
    grpc::Status PodSandboxStatus(
        grpc::ServerContext*, const cri::api::PodSandboxStatusRequest* request,
        cri::api::PodSandboxStatusResponse* response) override {
      auto it = pods_.find(request->pod_sandbox_id());
      if (it == pods_.end()) {
        return grpc::Status(grpc::StatusCode::NOT_FOUND, "sandbox not found");
      }
      auto* status = response->mutable_status();
      status->set_id(it->first);
      status->set_state(cri::api::PodSandboxState::SANDBOX_READY);
      *status->mutable_metadata() = it->second.metadata();
      *status->mutable_labels() = it->second.labels();
      if (override_status_ns.has_value()) {
        status->mutable_metadata()->set_namespace_(*override_status_ns);
      }
      if (override_status_uid.has_value()) {
        (*status->mutable_labels())[std::string(cri::kCriUidKey)] =
            *override_status_uid;
      }
      return grpc::Status::OK;
    }
    grpc::Status ListPodSandbox(
        grpc::ServerContext*, const cri::api::ListPodSandboxRequest* request,
        cri::api::ListPodSandboxResponse* response) override {
      for (const auto& [id, cfg] : pods_) {
        bool matches = true;
        if (request->has_filter()) {
          for (const auto& [k, v] : request->filter().label_selector()) {
            auto it = cfg.labels().find(k);
            if (it == cfg.labels().end() || it->second != v) {
              matches = false;
              break;
            }
          }
        }
        if (!matches) continue;
        auto* item = response->add_items();
        item->set_id(id);
        item->set_state(cri::api::PodSandboxState::SANDBOX_READY);
        *item->mutable_metadata() = cfg.metadata();
        *item->mutable_labels() = cfg.labels();
      }
      return grpc::Status::OK;
    }
    grpc::Status CreateContainer(
        grpc::ServerContext*, const cri::api::CreateContainerRequest* request,
        cri::api::CreateContainerResponse* response) override {
      last_create_pod_sandbox_id = request->pod_sandbox_id();
      last_create_sandbox_config = request->sandbox_config();
      last_create_container_config = request->config();
      response->set_container_id(std::format("ctr-{}", ++create_calls));
      return grpc::Status::OK;
    }
    grpc::Status StopPodSandbox(grpc::ServerContext*,
                                const cri::api::StopPodSandboxRequest*,
                                cri::api::StopPodSandboxResponse*) override {
      ++pod_stop_calls;
      std::function<void()> hook;
      {
        std::lock_guard<std::mutex> lk(hook_mtx_);
        hook = std::move(on_stop_pod_sandbox_);
      }
      if (hook) hook();
      return grpc::Status::OK;
    }
    void SetOneShotStopPodSandboxHook(std::function<void()> hook) {
      std::lock_guard<std::mutex> lk(hook_mtx_);
      on_stop_pod_sandbox_ = std::move(hook);
    }
    grpc::Status RemovePodSandbox(
        grpc::ServerContext*, const cri::api::RemovePodSandboxRequest* request,
        cri::api::RemovePodSandboxResponse*) override {
      ++pod_remove_calls;
      if (fail_pod_remove) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "pod remove failed");
      }
      pods_.erase(request->pod_sandbox_id());
      return grpc::Status::OK;
    }
    std::vector<int64_t> timeouts;
    std::chrono::system_clock::duration rpc_budget{};
    int remove_calls{0};
    int run_pod_calls{0};
    int create_calls{0};
    int pod_stop_calls{0};
    int pod_remove_calls{0};
    std::mutex hook_mtx_;
    std::function<void()> on_stop_pod_sandbox_;
    bool fail_stop{false};
    bool fail_remove{false};
    bool fail_pod_remove{false};
    std::optional<std::string> override_status_ns;
    std::optional<std::string> override_status_uid;
    std::string last_pod_id;
    std::string last_create_pod_sandbox_id;
    std::unordered_map<std::string, cri::api::PodSandboxConfig> pods_;
    cri::api::PodSandboxConfig last_pod_config;
    cri::api::PodSandboxConfig last_create_sandbox_config;
    cri::api::ContainerConfig last_create_container_config;
  } service_;

  class ImageService : public cri::api::ImageService::Service {
   public:
    grpc::Status PullImage(grpc::ServerContext*,
                           const cri::api::PullImageRequest*,
                           cri::api::PullImageResponse* response) override {
      response->set_image_ref("img-1");
      return grpc::Status::OK;
    }
  } image_service_;

  class RecordingCranedService final : public crane::grpc::Craned::Service {
   public:
    grpc::Status StepStatusChange(
        grpc::ServerContext*, const crane::grpc::StepStatusChangeRequest* req,
        crane::grpc::StepStatusChangeReply* reply) override {
      std::lock_guard<std::mutex> lk(mu);
      events.push_back(*req);
      reply->set_ok(true);
      return grpc::Status::OK;
    }
    std::mutex mu;
    std::vector<crane::grpc::StepStatusChangeRequest> events;
  };

  void SetUp() override {
    original_container_ = g_config.Container;
    original_kill_wait_ = g_config.KillWaitSec;
    original_globals_ = std::make_tuple(
        g_config.CraneBaseDir, g_config.JobId, g_config.StepId,
        g_config.CranedIdOfThisNode, g_config.JobCgStr, g_config.JobName,
        g_config.SupvCgroupPath, g_config.StepSpec);
    std::string pattern = "/tmp/crane-termination-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    directory_ = pattern;
    const auto endpoint = "unix:" + (directory_ / "cri.sock").string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&service_);
    builder.RegisterService(&image_service_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    g_config.Container.Enabled = true;
    g_config.Container.RuntimeEndpoint = endpoint;
    g_config.Container.ImageEndpoint = endpoint;
    g_config.Container.CriRequestTimeout = 1s;
    g_config.KillWaitSec = 30;
    g_config.CraneBaseDir = directory_ / "var_crane";
    g_config.JobId = 42;
    g_config.StepId = 0;
    g_config.CranedIdOfThisNode = "node01";
    g_config.JobCgStr = "job_42";
    g_config.JobName = "pod-test-job";
    g_config.SupvCgroupPath = "/sys/fs/cgroup/crane/job_42/step_0/system";
    ASSERT_TRUE(std::filesystem::create_directories(g_config.CraneBaseDir));

    pwd_.Init(getuid());
    ASSERT_TRUE(pwd_.Valid());
    step_ = MakeStep(42, 1, crane::grpc::COMMON, directory_ / "default_cwd",
                     1.0, {0}, Common::CgConstant::kCgMinMem);
  }

  void TearDown() override {
    step_.reset();
    g_craned_client.reset();
    if (server_) server_->Shutdown();
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
    g_config.Container = original_container_;
    g_config.KillWaitSec = original_kill_wait_;
    std::tie(g_config.CraneBaseDir, g_config.JobId, g_config.StepId,
             g_config.CranedIdOfThisNode, g_config.JobCgStr, g_config.JobName,
             g_config.SupvCgroupPath, g_config.StepSpec) =
        std::move(original_globals_);
  }

  StepToSupv MakeStepSpec(job_id_t jid, step_id_t sid,
                          crane::grpc::StepType type,
                          const std::filesystem::path& cwd, double cpus,
                          std::initializer_list<uint32_t> cpu_ids,
                          uint64_t mem_bytes,
                          std::string_view custom_label = "allowed") const {
    StepToSupv spec;
    spec.set_job_id(jid);
    spec.set_step_id(sid);
    spec.set_type(crane::grpc::Container);
    spec.set_step_type(type);
    spec.set_name("step");
    spec.set_cwd(cwd.string());
    spec.add_nodelist("node01");
    spec.add_task_node_list(0);
    spec.set_uid(pwd_.Uid());
    spec.add_gids(pwd_.Gid());
    spec.mutable_res()->set_cpu_count(cpus);
    for (uint32_t id : cpu_ids) spec.mutable_res()->add_cpu_ids(id);
    spec.mutable_res()->set_memory_bytes(mem_bytes);
    auto* pm = spec.mutable_pod_meta();
    pm->set_name("pod-sec");
    pm->set_userns(false);
    pm->set_run_as_user(pwd_.Uid());
    pm->set_run_as_group(pwd_.Gid());
    (*pm->mutable_labels())[std::string(cri::kCriDefaultLabel)] = "false";
    (*pm->mutable_labels())[std::string(cri::kCriJobIdKey)] = "99999";
    (*pm->mutable_labels())[std::string(cri::kCriUidKey)] =
        std::to_string(pwd_.Uid() + 1);
    (*pm->mutable_labels())["user.custom"] = std::string(custom_label);
    if (type != crane::grpc::DAEMON) {
      spec.mutable_container_meta()->mutable_image()->set_image(
          "busybox:latest");
    }
    return spec;
  }

  std::unique_ptr<StepInstance> MakeStep(const StepToSupv& spec) const {
    auto step = std::make_unique<StepInstance>(spec);
    step->pwd = pwd_;
    step->gids = {pwd_.Gid()};
    EXPECT_EQ(step->InitCriClient(), CraneErrCode::SUCCESS);
    return step;
  }

  std::unique_ptr<StepInstance> MakeStep(
      job_id_t jid, step_id_t sid, crane::grpc::StepType type,
      const std::filesystem::path& cwd, double cpus,
      std::initializer_list<uint32_t> cpu_ids, uint64_t mem_bytes,
      std::string_view custom_label = "allowed") const {
    EXPECT_TRUE(std::filesystem::create_directories(cwd) ||
                std::filesystem::is_directory(cwd));
    return MakeStep(MakeStepSpec(jid, sid, type, cwd, cpus, cpu_ids, mem_bytes,
                                 custom_label));
  }

  void EnsureDaemonPod() {
    if (!service_.pods_.empty()) return;
    g_config.StepId = 0;
    auto daemon =
        MakeStep(42, 0, crane::grpc::DAEMON, directory_ / "default_cwd", 1.0,
                 {0}, Common::CgConstant::kCgMinMem);
    PodInstance pod(daemon.get(), 0);
    EXPECT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
  }

  std::unique_ptr<ContainerInstance> MakeContainer(TaskFinalizeCause cause) {
    EnsureDaemonPod();
    g_config.StepId = 1;
    auto container = std::make_unique<ContainerInstance>(step_.get(), 0);
    EXPECT_EQ(container->Prepare(), CraneErrCode::SUCCESS);
    container->GetFinalInfo()->cause = cause;
    return container;
  }

  decltype(g_config.Container) original_container_;
  uint32_t original_kill_wait_{};
  std::tuple<std::filesystem::path, job_id_t, step_id_t, std::string,
             std::string, std::string, std::filesystem::path, StepToSupv>
      original_globals_;
  PasswordEntry pwd_;
  std::filesystem::path directory_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<StepInstance> step_;
};

TEST_F(ContainerTerminationTest,
       CancelAndLimitsShareGraceAndCleanupIsIdempotent) {
  for (auto cause : {TaskFinalizeCause::CANCELLED_BY_USER,
                     TaskFinalizeCause::TIMEOUT, TaskFinalizeCause::DEADLINE}) {
    SCOPED_TRACE(static_cast<int>(cause));
    service_.timeouts.clear();
    service_.remove_calls = 0;
    auto container = MakeContainer(cause);
    ASSERT_EQ(container->Kill(SIGTERM), CraneErrCode::SUCCESS);
    EXPECT_EQ(service_.timeouts, (std::vector<int64_t>{30}));
    EXPECT_GT(service_.rpc_budget, 30s);
    ASSERT_EQ(container->Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_EQ(service_.timeouts.size(), 1);
    EXPECT_EQ(service_.remove_calls, 1);
    EXPECT_EQ(container->GetFinalInfo()->cause, cause);
  }
}

TEST_F(ContainerTerminationTest, CleanupRetriesWithoutAnotherGracePeriod) {
  auto container = MakeContainer(TaskFinalizeCause::TIMEOUT);
  service_.fail_stop = true;
  service_.fail_remove = true;
  EXPECT_NE(container->Kill(SIGTERM), CraneErrCode::SUCCESS);
  service_.fail_stop = false;
  service_.fail_remove = false;
  ASSERT_EQ(container->Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.timeouts, (std::vector<int64_t>{30, 0}));
  EXPECT_EQ(service_.remove_calls, 2);
}

TEST_F(ContainerTerminationTest, TerminationPollRetriesFailedCriStop) {
  auto container = MakeContainer(TaskFinalizeCause::DEADLINE);
  auto& task = *container;
  step_->AddTaskInstance(0, std::move(container));
  const auto start = std::chrono::steady_clock::now();
  service_.fail_stop = true;
  service_.fail_remove = true;
  ASSERT_TRUE(step_->BeginTermination(TaskFinalizeCause::DEADLINE, 30, start));
  step_->CheckTermination(start + 29s);
  EXPECT_EQ(service_.timeouts, (std::vector<int64_t>{30}));
  step_->CheckTermination(start + 30s);
  EXPECT_TRUE(step_->IsWaitingForTermination());
  service_.fail_stop = false;
  service_.fail_remove = false;
  step_->CheckTermination(start + 30200ms);
  step_->CheckTermination(start + 30400ms);
  EXPECT_EQ(service_.timeouts, (std::vector<int64_t>{30, 0, 0}));
  EXPECT_EQ(service_.remove_calls, 3);
  EXPECT_FALSE(step_->IsWaitingForTermination());
  EXPECT_EQ(task.GetFinalInfo()->cause, TaskFinalizeCause::DEADLINE);
}

TEST_F(ContainerTerminationTest,
       KillPopulatesFallbackExitAndRealCriExitSupersedesFallback) {
  auto container = MakeContainer(TaskFinalizeCause::CANCELLED_BY_USER);
  auto& task = *container;
  const auto container_id = std::get<std::string>(*task.GetExecId());
  step_->AddTaskInstance(0, std::move(container));
  ASSERT_TRUE(task.HasLiveProcesses());

  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(
      step_->BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 30, start));
  EXPECT_FALSE(step_->IsWaitingForTermination());
  EXPECT_FALSE(task.HasLiveProcesses());
  ASSERT_TRUE(task.GetFinalInfo()->raw_exit.has_value());
  EXPECT_TRUE(task.GetFinalInfo()->raw_exit->is_terminated_by_signal);
  EXPECT_EQ(task.GetFinalInfo()->raw_exit->value, SIGTERM);

  // A placeholder CONTAINER_UNKNOWN status must NOT overwrite an existing
  // Kill() cancellation fallback (nor lock out a real CONTAINER_EXITED).
  cri::api::ContainerStatus unknown_status;
  unknown_status.set_id(container_id);
  unknown_status.set_state(cri::api::ContainerState::CONTAINER_UNKNOWN);
  unknown_status.set_exit_code(255);
  task.HandleContainerExited(unknown_status);
  ASSERT_TRUE(task.GetFinalInfo()->raw_exit.has_value());
  EXPECT_TRUE(task.GetFinalInfo()->raw_exit->is_terminated_by_signal);
  EXPECT_EQ(task.GetFinalInfo()->raw_exit->value, SIGTERM);

  // A subsequent real CONTAINER_EXITED status must replace the fallback and
  // lock against duplicate or late follow-up events.
  cri::api::ContainerStatus real_status;
  real_status.set_id(container_id);
  real_status.set_state(cri::api::ContainerState::CONTAINER_EXITED);
  real_status.set_exit_code(137);
  real_status.set_reason("OOMKilled");
  real_status.set_message("memory limit");
  task.HandleContainerExited(real_status);
  ASSERT_TRUE(task.GetFinalInfo()->raw_exit.has_value());
  EXPECT_TRUE(task.GetFinalInfo()->raw_exit->is_terminated_by_signal);
  EXPECT_EQ(task.GetFinalInfo()->raw_exit->value, SIGKILL);
  ASSERT_TRUE(task.GetFinalInfo()->oom_reason.has_value());

  cri::api::ContainerStatus dup_status;
  dup_status.set_id(container_id);
  dup_status.set_state(cri::api::ContainerState::CONTAINER_EXITED);
  dup_status.set_exit_code(0);
  task.HandleContainerExited(dup_status);
  EXPECT_TRUE(task.GetFinalInfo()->raw_exit->is_terminated_by_signal);
  EXPECT_EQ(task.GetFinalInfo()->raw_exit->value, SIGKILL);
}

TEST_F(ContainerTerminationTest,
       HandleContainerExitedPreservesHighExitCodesAndSignalRange) {
  struct Case {
    int32_t cri_exit_code;
    bool want_signaled;
    int32_t want_value;
  };
  for (const Case& tc : {
           Case{-1, false, 255},
           Case{128, false, 128},
           Case{129, true, SIGHUP},
           Case{137, true, SIGKILL},
           Case{191, true, 63},
           Case{192, false, 192},
           Case{196, false, 196},
           Case{255, false, 255},
           Case{324, false, 255},
           Case{1000, false, 255},
       }) {
    auto container = MakeContainer(TaskFinalizeCause::NORMAL);
    const auto exec_id = container->GetExecId();
    ASSERT_TRUE(exec_id.has_value());
    const auto* container_id = std::get_if<std::string>(&*exec_id);
    ASSERT_NE(container_id, nullptr);
    cri::api::ContainerStatus status;
    status.set_id(*container_id);
    status.set_state(cri::api::ContainerState::CONTAINER_EXITED);
    status.set_exit_code(tc.cri_exit_code);
    const auto& exit_info = container->HandleContainerExited(status);
    EXPECT_EQ(exit_info.is_terminated_by_signal, tc.want_signaled)
        << "cri_exit_code=" << tc.cri_exit_code;
    EXPECT_EQ(exit_info.value, tc.want_value)
        << "cri_exit_code=" << tc.cri_exit_code;
  }
}

TEST_F(ContainerTerminationTest, RejectsHostNetworkWithUserNamespace) {
  const auto cwd = directory_ / "host_net_userns_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(cwd));
  g_config.JobId = 43;
  g_config.StepId = 0;
  g_config.JobCgStr = "job_43";

  auto bad_spec = MakeStepSpec(43, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                               Common::CgConstant::kCgMinMem);
  bad_spec.mutable_pod_meta()->mutable_namespace_()->set_network(
      crane::grpc::PodJobAdditionalMeta::NODE);
  bad_spec.mutable_pod_meta()->set_userns(true);
  bad_spec.mutable_pod_meta()->set_run_as_user(0);
  bad_spec.mutable_pod_meta()->set_run_as_group(0);
  auto bad_step = MakeStep(bad_spec);
  PodInstance bad_pod(bad_step.get(), 0);
  EXPECT_EQ(bad_pod.Prepare(), CraneErrCode::ERR_INVALID_PARAM);

  auto ok_spec = bad_spec;
  ok_spec.mutable_pod_meta()->set_userns(false);
  ok_spec.mutable_pod_meta()->set_run_as_user(pwd_.Uid());
  ok_spec.mutable_pod_meta()->set_run_as_group(pwd_.Gid());
  auto ok_step = MakeStep(ok_spec);
  PodInstance ok_pod(ok_step.get(), 0);
  ASSERT_EQ(ok_pod.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(ok_pod.Spawn(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.last_pod_config.linux()
                .security_context()
                .namespace_options()
                .network(),
            cri::api::NamespaceMode::NODE);
}

TEST_F(ContainerTerminationTest,
       PodCleanupRetriesFailedRollbackRemoveAndStaysIdempotentAfterKill) {
  const auto state_base = g_config.CraneBaseDir;
  const auto cwd = directory_ / "cwd";
  g_config.JobCgStr = "crane/job_42";
  g_config.JobName = "pod-rollback-job";

  auto daemon_step = MakeStep(42, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                              Common::CgConstant::kCgMinMem);
  PodInstance pod(daemon_step.get(), 0);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);

  // Block pod.bin publish while making the initial rollback RemovePodSandbox
  // fail.
  const auto job_dir = state_base / kDefaultPodStateDir / "42";
  ASSERT_TRUE(std::filesystem::create_directories(job_dir / "pod.bin" / "blk"));
  service_.fail_pod_remove = true;
  EXPECT_EQ(pod.Spawn(), CraneErrCode::ERR_SYSTEM_ERR);
  EXPECT_EQ(service_.pod_stop_calls, 1);
  EXPECT_EQ(service_.pod_remove_calls, 1);
  ASSERT_TRUE(pod.GetExecId().has_value());
  EXPECT_FALSE(std::filesystem::exists(job_dir / "pod.lock"));

  // Failed-start finalization calls Cleanup(), which must retry CRI removal
  // once.
  service_.fail_pod_remove = false;
  EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_stop_calls, 2);
  EXPECT_EQ(service_.pod_remove_calls, 2);
  EXPECT_FALSE(pod.GetExecId().has_value());
  EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_remove_calls, 2);

  // Normal lifecycle: Kill() removes the sandbox once; Cleanup() deletes state
  // files, abandoned temp files, and the per-job directory without calling
  // RemovePodSandbox again.
  std::filesystem::remove_all(job_dir);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
  ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin"));
  {
    std::ofstream f1(job_dir / "pod.bin.craneX");
    std::ofstream f2(job_dir / "pod.lock.craneY");
    ASSERT_TRUE(f1.good() && f2.good());
  }
  ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin.craneX"));
  ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.lock.craneY"));
  ASSERT_EQ(pod.Kill(SIGTERM), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_stop_calls, 3);
  EXPECT_EQ(service_.pod_remove_calls, 3);
  EXPECT_TRUE(pod.GetExecId().has_value());
  ASSERT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_remove_calls, 3);
  EXPECT_FALSE(std::filesystem::exists(job_dir));
  EXPECT_TRUE(std::filesystem::is_directory(state_base / kDefaultPodStateDir));
}

TEST_F(ContainerTerminationTest,
       PodAndContainerPrepareEnforceIsolationCgroupLimitsAndPodLogDirectory) {
  const auto state_base = g_config.CraneBaseDir;
  const auto pod_cwd_1 = directory_ / "pod_cwd_1";
  const auto pod_cwd_2 = directory_ / "pod_cwd_2";
  const auto common_cwd = directory_ / "common_cwd";
  g_config.JobName = "pod-sec-job";

  // 1. Invalid JobCgStr is rejected during PodInstance::Prepare(), and overflow
  //    pool paths are accepted.
  auto daemon_step_1 = MakeStep(42, 0, crane::grpc::DAEMON, pod_cwd_1, 1.0, {0},
                                Common::CgConstant::kCgMinMem, "run-1");
  for (const char* bad_job_cg : {"", "/crane/job_42", "../job_42", "job_42/",
                                 "job_42//a", "job_42/.", "job_42/../x"}) {
    g_config.JobCgStr = bad_job_cg;
    PodInstance bad_pod(daemon_step_1.get(), 0);
    EXPECT_EQ(bad_pod.Prepare(), CraneErrCode::ERR_CGROUP) << bad_job_cg;
  }
  g_config.JobCgStr = "overflow/job_42";
  {
    PodInstance overflow_pod(daemon_step_1.get(), 0);
    ASSERT_EQ(overflow_pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(overflow_pod.Spawn(), CraneErrCode::SUCCESS);
    EXPECT_EQ(service_.last_pod_config.linux().cgroup_parent(),
              "/crane/overflow/job_42");
    ASSERT_EQ(overflow_pod.Kill(SIGTERM), CraneErrCode::SUCCESS);
    ASSERT_EQ(overflow_pod.Cleanup(), CraneErrCode::SUCCESS);
  }

  // 2. Valid PodInstance::Prepare() + Spawn(): trusted labels, cgroup_parent,
  //    private 0700/0600 state dir/files, empty user log dir.
  g_config.JobCgStr = "job_42";
  PodInstance pod(daemon_step_1.get(), 0);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
  const std::string first_pod_id = service_.last_pod_id;

  const auto first_user_log_dir = pod_cwd_1 / "42.out";
  ASSERT_TRUE(std::filesystem::is_directory(first_user_log_dir));
  EXPECT_TRUE(std::filesystem::is_empty(first_user_log_dir));
  EXPECT_EQ(
      service_.last_pod_config.labels().at(std::string(cri::kCriDefaultLabel)),
      "true");
  EXPECT_EQ(
      service_.last_pod_config.labels().at(std::string(cri::kCriJobIdKey)),
      "42");
  EXPECT_EQ(service_.last_pod_config.labels().at(std::string(cri::kCriUidKey)),
            std::to_string(pwd_.Uid()));
  EXPECT_EQ(service_.last_pod_config.labels().at("user.custom"), "run-1");
  EXPECT_EQ(service_.last_pod_config.log_directory(),
            first_user_log_dir.string());
  EXPECT_EQ(service_.last_pod_config.linux().cgroup_parent(), "/crane/job_42");

  const auto pod_root = state_base / kDefaultPodStateDir;
  const auto job_dir = pod_root / "42";
  const auto cfg_path = job_dir / "pod.bin";
  const auto lock_path = job_dir / "pod.lock";
  struct stat root_st{}, dir_st{}, cfg_st{}, lock_st{};
  ASSERT_EQ(stat(pod_root.c_str(), &root_st), 0);
  ASSERT_EQ(stat(job_dir.c_str(), &dir_st), 0);
  ASSERT_EQ(stat(cfg_path.c_str(), &cfg_st), 0);
  ASSERT_EQ(stat(lock_path.c_str(), &lock_st), 0);
  EXPECT_EQ(root_st.st_mode & 07777, 0700);
  EXPECT_EQ(dir_st.st_mode & 07777, 0700);
  EXPECT_EQ(cfg_st.st_mode & 07777, 0600);
  EXPECT_EQ(lock_st.st_mode & 07777, 0600);

  // Newly admitted run with distinct config atomically replaces stale
  // pod.bin/pod.lock and subsequent containers target the new sandbox/config.
  auto daemon_step_2 = MakeStep(42, 0, crane::grpc::DAEMON, pod_cwd_2, 1.0, {0},
                                Common::CgConstant::kCgMinMem, "run-2");
  PodInstance replacement(daemon_step_2.get(), 0);
  ASSERT_EQ(replacement.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(replacement.Spawn(), CraneErrCode::SUCCESS);
  const std::string second_pod_id = service_.last_pod_id;
  ASSERT_NE(second_pod_id, first_pod_id);
  EXPECT_EQ(std::distance(std::filesystem::directory_iterator(job_dir),
                          std::filesystem::directory_iterator{}),
            2);
  {
    std::ifstream lock_in(lock_path);
    std::string persisted_id;
    ASSERT_TRUE(static_cast<bool>(std::getline(lock_in, persisted_id)));
    EXPECT_EQ(persisted_id, second_pod_id);
  }
  const auto user_log_dir = pod_cwd_2 / "42.out";

  // 3. ContainerInstance::Prepare() from a DIFFERENT step cwd:
  //    - targets the replacement sandbox and its log_directory
  //    (<pod_cwd_2>/42.out)
  //    - applies CPU/cpuset/memory limits on CreateContainerRequest
  //    - overwrites any tampered pod.bin cgroup_parent with trusted JobCgStr
  g_config.StepId = 2;
  auto int_step = MakeStep(42, 2, crane::grpc::COMMON, common_cwd, 3.0,
                           {1, 2, 5}, 256ULL * 1024 * 1024);
  {
    ContainerInstance ctr(int_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
  }
  EXPECT_EQ(service_.last_create_pod_sandbox_id, second_pod_id);
  EXPECT_EQ(service_.last_create_sandbox_config.log_directory(),
            user_log_dir.string());
  EXPECT_EQ(service_.last_create_sandbox_config.labels().at("user.custom"),
            "run-2");
  EXPECT_TRUE(std::filesystem::exists(user_log_dir / "2.node01.log"));
  EXPECT_FALSE(std::filesystem::exists(first_user_log_dir / "2.node01.log"));
  EXPECT_FALSE(std::filesystem::exists(common_cwd / "42.out"));
  EXPECT_EQ(service_.last_create_container_config.log_path(), "2.node01.log");
  EXPECT_EQ(service_.last_create_sandbox_config.linux().cgroup_parent(),
            "/crane/job_42");
  const auto& int_res =
      service_.last_create_container_config.linux().resources();
  EXPECT_EQ(int_res.cpu_period(), 65536);
  EXPECT_EQ(int_res.cpu_quota(), 196608);
  EXPECT_EQ(int_res.cpuset_cpus(), "1-2,5");
  EXPECT_EQ(int_res.memory_limit_in_bytes(), 256LL * 1024 * 1024);
  EXPECT_EQ(int_res.memory_swap_limit_in_bytes(), 0);

  // Tamper pod.bin cgroup_parent on disk; ContainerInstance::Prepare() must
  // still overwrite it with trusted g_config.JobCgStr, and reject bad JobCgStr.
  {
    cri::api::PodSandboxConfig tampered = service_.last_pod_config;
    tampered.mutable_linux()->set_cgroup_parent("/crane/job_999");
    std::ofstream out(cfg_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(tampered.SerializeToOstream(&out));
  }
  ASSERT_EQ(chmod(cfg_path.c_str(), 0600), 0);
  {
    ContainerInstance ctr(int_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(service_.last_create_sandbox_config.linux().cgroup_parent(),
              "/crane/job_42");
  }
  g_config.JobCgStr = "../escape";
  {
    ContainerInstance ctr(int_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CGROUP);
  }
  g_config.JobCgStr = "overflow/job_42";
  auto frac_step = MakeStep(42, 3, crane::grpc::COMMON, common_cwd, 0.5, {},
                            10ULL * 1024 * 1024);
  g_config.StepId = 3;
  {
    ContainerInstance ctr(frac_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
  }
  EXPECT_EQ(service_.last_create_sandbox_config.linux().cgroup_parent(),
            "/crane/overflow/job_42");
  const auto& frac_res =
      service_.last_create_container_config.linux().resources();
  EXPECT_EQ(frac_res.cpu_period(), 65536);
  EXPECT_EQ(frac_res.cpu_quota(), 32768);
  EXPECT_TRUE(frac_res.cpuset_cpus().empty());
  EXPECT_EQ(frac_res.memory_limit_in_bytes(),
            static_cast<int64_t>(Common::CgConstant::kCgMinMem));

  // 4. Sandbox status ownership mismatches fail ContainerInstance::Prepare()
  //    before creating a log file or calling CreateContainer.
  g_config.StepId = 4;
  auto reject_step = MakeStep(42, 4, crane::grpc::COMMON, common_cwd, 1.0, {0},
                              Common::CgConstant::kCgMinMem);
  const int creates_before_reject = service_.create_calls;
  service_.override_status_uid = std::to_string(pwd_.Uid() + 1);
  {
    ContainerInstance ctr(reject_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
  }
  service_.override_status_uid.reset();
  service_.override_status_ns = "other-ns";
  {
    ContainerInstance ctr(reject_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
  }
  service_.override_status_ns.reset();
  EXPECT_EQ(service_.create_calls, creates_before_reject);
  EXPECT_FALSE(std::filesystem::exists(user_log_dir / "4.node01.log"));

  // 5. Fallback ListPodSandbox when pod.lock is missing still resolves the Pod
  //    using the persisted pod_config job_name (even when a decoy Pod with the
  //    same JobId/UID has a different job_name and g_config.JobName holds a
  //    distinct COMMON step name), including when the persisted job_name is
  //    empty and pod_meta supplies a conflicting user label.
  ASSERT_TRUE(std::filesystem::remove(lock_path));
  service_.pods_.erase(first_pod_id);
  {
    auto decoy_cfg = service_.pods_.at(second_pod_id);
    (*decoy_cfg.mutable_labels())[std::string(cri::kCriJobNameKey)] =
        "decoy-other-job";
    service_.pods_["pod-decoy-other-name"] = std::move(decoy_cfg);
  }
  g_config.JobName = "different-common-step-name";
  g_config.StepId = 5;
  auto fallback_step = MakeStep(42, 5, crane::grpc::COMMON, common_cwd, 1.0,
                                {0}, Common::CgConstant::kCgMinMem, "run-2");
  {
    ContainerInstance ctr(fallback_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
  }
  EXPECT_EQ(service_.last_create_pod_sandbox_id, second_pod_id);

  {
    auto saved_cfg = service_.pods_.at(second_pod_id);
    auto empty_name_cfg = saved_cfg;
    (*empty_name_cfg.mutable_labels())[std::string(cri::kCriJobNameKey)] = "";
    service_.pods_[second_pod_id] = empty_name_cfg;
    std::string serialized;
    ASSERT_TRUE(empty_name_cfg.SerializeToString(&serialized));
    auto dir_fd = util::os::OpenServiceDirectoryFd(AT_FDCWD, job_dir.c_str());
    ASSERT_TRUE(dir_fd.has_value());
    absl::Cleanup close_dir_fd = [&] { close(*dir_fd); };
    ASSERT_TRUE(
        util::os::WritePrivateFileAt(*dir_fd, job_dir, "pod.bin", serialized)
            .has_value());

    auto empty_step_spec =
        MakeStepSpec(42, 6, crane::grpc::COMMON, common_cwd, 1.0, {0},
                     Common::CgConstant::kCgMinMem, "run-2");
    (*empty_step_spec.mutable_pod_meta()
          ->mutable_labels())[std::string(cri::kCriJobNameKey)] =
        "decoy-other-job";
    g_config.StepId = 6;
    auto empty_step = std::make_unique<StepInstance>(empty_step_spec);
    empty_step->pwd.Init(getuid());
    ASSERT_TRUE(empty_step->pwd.Valid());
    ASSERT_EQ(empty_step->Prepare(), CraneErrCode::SUCCESS);
    ContainerInstance ctr(empty_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(service_.last_create_pod_sandbox_id, second_pod_id);

    service_.pods_[second_pod_id] = std::move(saved_cfg);
    service_.pods_.erase("pod-decoy-other-name");
  }

  // Permissive file mode (0644) and directory mode (0755) are rejected by
  // ContainerInstance::Prepare().
  ASSERT_EQ(chmod(cfg_path.c_str(), 0644), 0);
  {
    ContainerInstance ctr(frac_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  }
  ASSERT_EQ(chmod(cfg_path.c_str(), 0600), 0);
  ASSERT_EQ(chmod(job_dir.c_str(), 0755), 0);
  {
    ContainerInstance ctr(frac_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  }
  ASSERT_EQ(chmod(job_dir.c_str(), 0700), 0);

  ASSERT_EQ(replacement.Kill(SIGTERM), CraneErrCode::SUCCESS);
  ASSERT_EQ(replacement.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_FALSE(std::filesystem::exists(job_dir));
}

TEST_F(
    ContainerTerminationTest,
    DaemonInitPrologFailureAndPodShutdownKillFailureCleanUpAndReportCompleting) {
  RecordingCranedService craned_service;
  const auto craned_ep = "unix:" + (directory_ / "craned.sock").string();
  grpc::ServerBuilder craned_builder;
  craned_builder.AddListeningPort(craned_ep, grpc::InsecureServerCredentials());
  craned_builder.RegisterService(&craned_service);
  auto craned_server = craned_builder.BuildAndStart();
  ASSERT_NE(craned_server, nullptr);
  absl::Cleanup stop_craned = [&] {
    g_craned_client.reset();
    craned_server->Shutdown();
  };

  auto start_craned_client = [&] {
    g_craned_client = std::make_unique<CranedClient>();
    g_craned_client->InitChannelAndStub(craned_ep);
  };

  const auto job_dir = g_config.CraneBaseDir / kDefaultPodStateDir / "42";

  // 1. Pod starts cleanly, then node Prolog fails: FailDaemonInitAsync must
  //    stop/clean the Pod and local state before CRI teardown, and send
  //    Completing with final_status=Failed (EC_PROLOG_ERR) so craned forwards
  //    Completing to CraneCtld.
  {
    craned_service.events.clear();
    service_.pod_remove_calls = 0;
    const auto cwd = directory_ / "prolog_pod_cwd";
    ASSERT_TRUE(std::filesystem::create_directories(cwd));
    g_config.StepSpec = MakeStepSpec(42, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                                     Common::CgConstant::kCgMinMem);
    start_craned_client();
    TaskManager mgr;
    absl::Cleanup stop_mgr = [&] { mgr.Shutdown(); };
    ASSERT_EQ(mgr.ExecutePodInDaemonStepAsync().get(), CraneErrCode::SUCCESS);
    ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin"));
    mgr.FailDaemonInitAsync(ExitCode::EC_PROLOG_ERR,
                            "Prolog failed status=1:0");
    mgr.Wait();
    g_craned_client.reset();

    EXPECT_EQ(service_.pod_remove_calls, 1);
    EXPECT_FALSE(std::filesystem::exists(job_dir));
    ASSERT_EQ(craned_service.events.size(), 1U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[0].final_status(), StepStatus::Failed);
    EXPECT_EQ(craned_service.events[0].exit_code(), ExitCode::EC_PROLOG_ERR);
    EXPECT_EQ(craned_service.events[0].reason(), "Prolog failed status=1:0");
  }

  // 2. Native DAEMON (no pod_meta) fails Prolog: FailDaemonInitAsync sends
  //    Completing with final_status=Failed (EC_PROLOG_ERR).
  {
    craned_service.events.clear();
    StepToSupv native_spec;
    native_spec.set_job_id(42);
    native_spec.set_step_id(0);
    native_spec.set_type(crane::grpc::Batch);
    native_spec.set_step_type(crane::grpc::DAEMON);
    g_config.StepSpec = native_spec;
    start_craned_client();
    TaskManager mgr;
    absl::Cleanup stop_mgr = [&] { mgr.Shutdown(); };
    mgr.FailDaemonInitAsync(ExitCode::EC_PROLOG_ERR,
                            "Prolog failed status=2:0");
    mgr.Wait();
    g_craned_client.reset();

    ASSERT_EQ(craned_service.events.size(), 1U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[0].final_status(), StepStatus::Failed);
    EXPECT_EQ(craned_service.events[0].exit_code(), ExitCode::EC_PROLOG_ERR);
    EXPECT_EQ(craned_service.events[0].reason(), "Prolog failed status=2:0");
  }

  // 3. Normal DAEMON Pod shutdown when Kill() fails CRI RemovePodSandbox:
  //    must still route through FinalizeTaskAsync -> PodInstance::Cleanup()
  //    (retrying CRI removal and deleting local state) and preserve Failed +
  //    EC_RPC_ERR rather than Completed.
  {
    craned_service.events.clear();
    service_.pod_remove_calls = 0;
    const auto cwd = directory_ / "kill_fail_cwd";
    ASSERT_TRUE(std::filesystem::create_directories(cwd));
    g_config.StepSpec = MakeStepSpec(42, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                                     Common::CgConstant::kCgMinMem);
    start_craned_client();
    TaskManager mgr;
    absl::Cleanup stop_mgr = [&] { mgr.Shutdown(); };
    ASSERT_EQ(mgr.ExecutePodInDaemonStepAsync().get(), CraneErrCode::SUCCESS);
    mgr.SupervisorFinishInit(StepStatus::Running);
    ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin"));

    service_.fail_pod_remove = true;
    mgr.SetAllowDaemonShutdown();
    mgr.TerminatePodInDaemonStepAsync();
    mgr.Wait();
    g_craned_client.reset();
    service_.fail_pod_remove = false;

    EXPECT_EQ(service_.pod_remove_calls, 2);
    EXPECT_FALSE(std::filesystem::exists(job_dir));
    ASSERT_EQ(craned_service.events.size(), 2U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Running);
    EXPECT_EQ(craned_service.events[1].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[1].final_status(), StepStatus::Failed);
    EXPECT_EQ(craned_service.events[1].exit_code(), ExitCode::EC_RPC_ERR);
    EXPECT_NE(craned_service.events[1].reason().find("Failed to stop/remove"),
              std::string::npos);
  }

  // 4. Production SupervisorServiceImpl::ShutdownSupervisor RPC arriving while
  //    DAEMON is still Configuring (Pod created, before Running) must still
  //    stop/clean the Pod, remove private state, ignore a late
  //    SupervisorFinishInit(Running), and preserve an already-queued init
  //    failure without overwriting it to Completed.
  {
    craned_service.events.clear();
    service_.pod_remove_calls = 0;
    const auto cwd = directory_ / "configuring_shutdown_cwd";
    ASSERT_TRUE(std::filesystem::create_directories(cwd));
    g_config.StepSpec = MakeStepSpec(42, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                                     Common::CgConstant::kCgMinMem);
    start_craned_client();
    g_task_mgr = std::make_unique<TaskManager>();
    absl::Cleanup reset_task_mgr = [] {
      if (g_task_mgr) g_task_mgr->Shutdown();
      g_task_mgr.reset();
    };
    ASSERT_EQ(g_task_mgr->ExecutePodInDaemonStepAsync().get(),
              CraneErrCode::SUCCESS);
    ASSERT_EQ(g_task_mgr->GetStepStatus(), StepStatus::Configuring);
    ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin"));

    SupervisorServiceImpl supv_service;
    grpc::ServerContext rpc_ctx;
    crane::grpc::supervisor::ShutdownSupervisorRequest req;
    crane::grpc::supervisor::ShutdownSupervisorReply reply;
    ASSERT_TRUE(supv_service.ShutdownSupervisor(&rpc_ctx, &req, &reply).ok());
    EXPECT_TRUE(g_task_mgr->IsDaemonShutdownRequested());
    // Simulate Prolog finishing after shutdown was already requested.
    g_task_mgr->SupervisorFinishInit(StepStatus::Running);
    g_task_mgr->Wait();
    g_task_mgr.reset();
    g_craned_client.reset();

    EXPECT_EQ(service_.pod_remove_calls, 1);
    EXPECT_FALSE(std::filesystem::exists(job_dir));
    ASSERT_EQ(craned_service.events.size(), 1U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[0].final_status(), StepStatus::Completed);
    EXPECT_EQ(craned_service.events[0].exit_code(), 0U);
  }
  {
    craned_service.events.clear();
    service_.pod_remove_calls = 0;
    const auto cwd = directory_ / "configuring_prolog_race_cwd";
    ASSERT_TRUE(std::filesystem::create_directories(cwd));
    g_config.StepSpec = MakeStepSpec(42, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                                     Common::CgConstant::kCgMinMem);
    start_craned_client();
    g_task_mgr = std::make_unique<TaskManager>();
    absl::Cleanup reset_task_mgr = [] {
      if (g_task_mgr) g_task_mgr->Shutdown();
      g_task_mgr.reset();
    };
    ASSERT_EQ(g_task_mgr->ExecutePodInDaemonStepAsync().get(),
              CraneErrCode::SUCCESS);
    ASSERT_EQ(g_task_mgr->GetStepStatus(), StepStatus::Configuring);
    ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin"));

    // Deterministic race: ShutdownSupervisor starts Pod teardown first, and
    // FailDaemonInitAsync registers Prolog failure while StopPodSandbox is in
    // flight. ResolveFinishedTask_ must still commit Failed/EC_PROLOG_ERR.
    struct StopRaceState {
      std::latch stop_entered{1};
      std::latch release_stop{1};
      std::atomic_bool released{false};
      void Release() {
        if (!released.exchange(true)) release_stop.count_down();
      }
    };
    auto race = std::make_shared<StopRaceState>();
    service_.SetOneShotStopPodSandboxHook([race] {
      race->stop_entered.count_down();
      race->release_stop.wait();
    });
    absl::Cleanup clear_stop_hook = [&] {
      service_.SetOneShotStopPodSandboxHook(nullptr);
      race->Release();
    };

    grpc::Status rpc_status;
    std::thread rpc_thread([&] {
      SupervisorServiceImpl supv_service;
      grpc::ServerContext rpc_ctx;
      crane::grpc::supervisor::ShutdownSupervisorRequest req;
      crane::grpc::supervisor::ShutdownSupervisorReply reply;
      rpc_status = supv_service.ShutdownSupervisor(&rpc_ctx, &req, &reply);
    });
    race->stop_entered.wait();
    g_task_mgr->FailDaemonInitAsync(ExitCode::EC_PROLOG_ERR,
                                    "Prolog failed status=3:0");
    race->Release();
    rpc_thread.join();
    ASSERT_TRUE(rpc_status.ok());
    g_task_mgr->Wait();
    g_task_mgr.reset();
    g_craned_client.reset();

    EXPECT_EQ(service_.pod_remove_calls, 1);
    EXPECT_FALSE(std::filesystem::exists(job_dir));
    ASSERT_EQ(craned_service.events.size(), 1U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[0].final_status(), StepStatus::Failed);
    EXPECT_EQ(craned_service.events[0].exit_code(), ExitCode::EC_PROLOG_ERR);
    EXPECT_EQ(craned_service.events[0].reason(), "Prolog failed status=3:0");
  }
  {
    // Native DAEMON (no pod_meta) with FailDaemonInitAsync racing a separate
    // thread's ShutdownSupervisor RPC must still report Failed/EC_PROLOG_ERR.
    craned_service.events.clear();
    StepToSupv native_spec;
    native_spec.set_job_id(42);
    native_spec.set_step_id(0);
    native_spec.set_type(crane::grpc::Batch);
    native_spec.set_step_type(crane::grpc::DAEMON);
    g_config.StepSpec = native_spec;
    start_craned_client();
    g_task_mgr = std::make_unique<TaskManager>();
    absl::Cleanup reset_task_mgr = [] {
      if (g_task_mgr) g_task_mgr->Shutdown();
      g_task_mgr.reset();
    };

    grpc::Status rpc_status;
    std::latch rpc_ready(1);
    std::latch fire_shutdown(1);
    std::thread rpc_thread([&] {
      SupervisorServiceImpl supv_service;
      grpc::ServerContext rpc_ctx;
      crane::grpc::supervisor::ShutdownSupervisorRequest req;
      crane::grpc::supervisor::ShutdownSupervisorReply reply;
      rpc_ready.count_down();
      fire_shutdown.wait();
      rpc_status = supv_service.ShutdownSupervisor(&rpc_ctx, &req, &reply);
    });
    rpc_ready.wait();
    g_task_mgr->FailDaemonInitAsync(ExitCode::EC_PROLOG_ERR,
                                    "Prolog failed status=4:0");
    fire_shutdown.count_down();
    rpc_thread.join();
    ASSERT_TRUE(rpc_status.ok());
    g_task_mgr->Wait();
    g_task_mgr.reset();
    g_craned_client.reset();

    ASSERT_EQ(craned_service.events.size(), 1U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[0].final_status(), StepStatus::Failed);
    EXPECT_EQ(craned_service.events[0].exit_code(), ExitCode::EC_PROLOG_ERR);
    EXPECT_EQ(craned_service.events[0].reason(), "Prolog failed status=4:0");
  }
  {
    // Shutdown arriving before ExecutePodInDaemonStepAsync must neither create
    // a leaked Pod nor block the startup future.
    craned_service.events.clear();
    const int runs_before = service_.run_pod_calls;
    service_.pod_remove_calls = 0;
    const auto cwd = directory_ / "pre_pod_shutdown_cwd";
    ASSERT_TRUE(std::filesystem::create_directories(cwd));
    g_config.StepSpec = MakeStepSpec(42, 0, crane::grpc::DAEMON, cwd, 1.0, {0},
                                     Common::CgConstant::kCgMinMem);
    start_craned_client();
    g_task_mgr = std::make_unique<TaskManager>();
    absl::Cleanup reset_task_mgr = [] {
      if (g_task_mgr) g_task_mgr->Shutdown();
      g_task_mgr.reset();
    };

    SupervisorServiceImpl supv_service;
    grpc::ServerContext rpc_ctx;
    crane::grpc::supervisor::ShutdownSupervisorRequest req;
    crane::grpc::supervisor::ShutdownSupervisorReply reply;
    ASSERT_TRUE(supv_service.ShutdownSupervisor(&rpc_ctx, &req, &reply).ok());
    EXPECT_EQ(g_task_mgr->ExecutePodInDaemonStepAsync().get(),
              CraneErrCode::ERR_SHUTTING_DOWN);
    g_task_mgr->Wait();
    g_task_mgr.reset();
    g_craned_client.reset();

    EXPECT_EQ(service_.run_pod_calls, runs_before);
    EXPECT_EQ(service_.pod_remove_calls, 0);
    ASSERT_EQ(craned_service.events.size(), 1U);
    EXPECT_EQ(craned_service.events[0].new_status(), StepStatus::Completing);
    EXPECT_EQ(craned_service.events[0].final_status(), StepStatus::Completed);
  }
}

TEST(ContainerResourceConfigTest,
     HandlesContainerResourceEdgeAndErrorPathsAndClearsStaleFields) {
  crane::grpc::ResourceInNodeV3 zero_cpu;
  zero_cpu.set_cpu_count(0.0);
  zero_cpu.set_memory_bytes(Common::CgConstant::kCgMinMem);
  cri::api::LinuxContainerResources reused;
  reused.set_cpu_period(65536);
  reused.set_cpu_quota(131072);
  reused.set_cpuset_cpus("0-1");
  reused.set_memory_limit_in_bytes(123456);
  ASSERT_TRUE(SetContainerResources_(zero_cpu, &reused).has_value());
  EXPECT_EQ(reused.cpu_period(), 0);
  EXPECT_EQ(reused.cpu_quota(), 0);
  EXPECT_TRUE(reused.cpuset_cpus().empty());
  EXPECT_EQ(reused.memory_limit_in_bytes(),
            static_cast<int64_t>(Common::CgConstant::kCgMinMem));

  for (double bad_cpu : {-1.0, std::numeric_limits<double>::quiet_NaN(),
                         std::numeric_limits<double>::infinity(), 1e18, 1e-9}) {
    crane::grpc::ResourceInNodeV3 bad_res;
    bad_res.set_cpu_count(bad_cpu);
    bad_res.set_memory_bytes(Common::CgConstant::kCgMinMem);
    cri::api::LinuxContainerResources out;
    EXPECT_FALSE(SetContainerResources_(bad_res, &out).has_value());
  }

  crane::grpc::ResourceInNodeV3 huge_mem;
  huge_mem.set_cpu_count(1.0);
  huge_mem.set_memory_bytes(
      static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 1ULL);
  cri::api::LinuxContainerResources out;
  EXPECT_FALSE(SetContainerResources_(huge_mem, &out).has_value());
}

TEST(ContainerResourceConfigTest, AttributesContainerCriOomKilledStatus) {
  auto run_case = [&](int32_t exit_code, const char* cri_reason,
                      const char* cri_msg, TaskFinalizeCause cause,
                      StepStatus initial_status) {
    StepToSupv spec;
    spec.set_job_id(42);
    spec.set_step_id(1);
    spec.set_type(crane::grpc::JobType::Container);
    auto step = std::make_unique<StepInstance>(spec);
    ContainerInstance c(step.get(), 0);
    cri::api::ContainerStatus status;
    status.set_state(cri::api::ContainerState::CONTAINER_EXITED);
    status.set_exit_code(exit_code);
    status.set_reason(cri_reason);
    status.set_message(cri_msg);
    c.HandleContainerExited(status);
    auto* fi = c.GetFinalInfo();
    fi->cause = cause;
    step->RecordTaskResult(initial_status, static_cast<uint32_t>(exit_code),
                           std::nullopt, *fi);
    step->FinalizeOomStatus();
    return step->final_termination_status;
  };

  auto oom = run_case(137, "OOMKilled", "memory limit exceeded",
                      TaskFinalizeCause::NORMAL, StepStatus::Failed);
  EXPECT_EQ(oom.final_status_on_termination, StepStatus::OutOfMemory);
  EXPECT_NE(oom.final_reason_on_termination.find("OOMKilled"),
            std::string::npos);
  EXPECT_NE(oom.final_reason_on_termination.find("memory limit exceeded"),
            std::string::npos);

  auto non_oom = run_case(137, "Error", "killed externally",
                          TaskFinalizeCause::NORMAL, StepStatus::Failed);
  EXPECT_EQ(non_oom.final_status_on_termination, StepStatus::Failed);

  auto cancelled =
      run_case(137, "OOMKilled", "cancelled concurrently",
               TaskFinalizeCause::CANCELLED_BY_USER, StepStatus::Cancelled);
  EXPECT_EQ(cancelled.final_status_on_termination, StepStatus::Cancelled);

  // Follow-up CRI delete/unknown event without reason must not erase OOM.
  {
    StepToSupv spec;
    spec.set_job_id(42);
    spec.set_step_id(1);
    spec.set_type(crane::grpc::JobType::Container);
    auto step = std::make_unique<StepInstance>(spec);
    ContainerInstance c(step.get(), 0);
    cri::api::ContainerStatus oom_status;
    oom_status.set_state(cri::api::ContainerState::CONTAINER_EXITED);
    oom_status.set_exit_code(137);
    oom_status.set_reason("OOMKilled");
    oom_status.set_message("cgroup memory limit");
    c.HandleContainerExited(oom_status);

    cri::api::ContainerStatus deleted_status;
    deleted_status.set_state(cri::api::ContainerState::CONTAINER_UNKNOWN);
    deleted_status.set_exit_code(137);
    c.HandleContainerExited(deleted_status);

    step->RecordTaskResult(StepStatus::Failed, 137, std::nullopt,
                           *c.GetFinalInfo());
    step->FinalizeOomStatus();
    EXPECT_EQ(step->final_termination_status.final_status_on_termination,
              StepStatus::OutOfMemory);
    EXPECT_NE(step->final_termination_status.final_reason_on_termination.find(
                  "cgroup memory limit"),
              std::string::npos);
  }
}

TEST(PodSandboxValidationTest,
     ValidatesSandboxOwnershipStateLockAndLogResolution) {
  auto make_valid = [] {
    cri::api::PodSandboxStatus status;
    status.set_id("pod-trusted-42");
    status.set_state(cri::api::PodSandboxState::SANDBOX_READY);
    status.mutable_metadata()->set_namespace_(
        std::string(cri::kCriDefaultPodNamespace));
    auto* labels = status.mutable_labels();
    (*labels)[std::string(cri::kCriDefaultLabel)] = "true";
    (*labels)[std::string(cri::kCriJobIdKey)] = "42";
    (*labels)[std::string(cri::kCriUidKey)] = "1000";
    return status;
  };

  EXPECT_TRUE(ValidatePodSandboxStatus_(make_valid(), 42, 1000).has_value());
  EXPECT_FALSE(ValidatePodSandboxStatus_(make_valid(), 999, 1000).has_value());

  {
    auto bad_label = make_valid();
    (*bad_label.mutable_labels())[std::string(cri::kCriDefaultLabel)] = "false";
    EXPECT_FALSE(ValidatePodSandboxStatus_(bad_label, 42, 1000).has_value());
  }
  {
    auto not_ready = make_valid();
    not_ready.set_state(cri::api::PodSandboxState::SANDBOX_NOTREADY);
    EXPECT_FALSE(ValidatePodSandboxStatus_(not_ready, 42, 1000).has_value());
  }

  auto ok_id = ParsePodIdLockContent_("  pod-42\n");
  ASSERT_TRUE(ok_id.has_value());
  EXPECT_EQ(*ok_id, "pod-42");

  auto empty_id = ParsePodIdLockContent_(" \t\n");
  ASSERT_TRUE(empty_id.has_value());
  EXPECT_TRUE(empty_id->empty());

  EXPECT_FALSE(ParsePodIdLockContent_("pod-a pod-b").has_value());

  cri::api::PodSandboxConfig missing_log_dir;
  EXPECT_FALSE(
      ResolveContainerLogFile_(missing_log_dir, 2, "node0").has_value());
}
#ifdef linux
#  pragma pop_macro("linux")
#endif

}  // namespace Craned::Supervisor
