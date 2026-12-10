// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <array>
#include <filesystem>
#include <limits>
#include <tuple>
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
    : public ::testing::TestWithParam<std::pair<uid_t, gid_t>> {
 protected:
  static CraneErrCode ApplyMountMappings(const PasswordEntry& pwd, gid_t egid,
                                         cri::api::ContainerConfig* config) {
    return SetupIdMappedMounts_(pwd, egid, config);
  }
};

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

  ASSERT_EQ(ApplyMountMappings(pwd, egid, &config), CraneErrCode::SUCCESS);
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

// A local CRI endpoint verifies the actual request and cleanup lifecycle
// without requiring a container runtime or spending the configured grace
// period.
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
        grpc::ServerContext*, const cri::api::RunPodSandboxRequest*,
        cri::api::RunPodSandboxResponse* response) override {
      response->set_pod_sandbox_id(std::format("pod-{}", ++run_pod_calls));
      return grpc::Status::OK;
    }
    grpc::Status StopPodSandbox(grpc::ServerContext*,
                                const cri::api::StopPodSandboxRequest*,
                                cri::api::StopPodSandboxResponse*) override {
      ++pod_stop_calls;
      return grpc::Status::OK;
    }
    grpc::Status RemovePodSandbox(
        grpc::ServerContext*, const cri::api::RemovePodSandboxRequest*,
        cri::api::RemovePodSandboxResponse*) override {
      ++pod_remove_calls;
      return fail_pod_remove ? grpc::Status(grpc::StatusCode::UNAVAILABLE,
                                            "pod remove failed")
                             : grpc::Status::OK;
    }
    std::vector<int64_t> timeouts;
    std::chrono::system_clock::duration rpc_budget{};
    int remove_calls{0};
    int run_pod_calls{0};
    int pod_stop_calls{0};
    int pod_remove_calls{0};
    bool fail_stop{false};
    bool fail_remove{false};
    bool fail_pod_remove{false};
  } service_;

  void SetUp() override {
    original_container_ = g_config.Container;
    original_kill_wait_ = g_config.KillWaitSec;
    std::string pattern = "/tmp/crane-termination-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    directory_ = pattern;
    const auto endpoint = "unix:" + (directory_ / "cri.sock").string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);
    g_config.Container.Enabled = true;
    g_config.Container.RuntimeEndpoint = endpoint;
    g_config.Container.ImageEndpoint = endpoint;
    g_config.Container.CriRequestTimeout = 1s;
    g_config.KillWaitSec = 30;
    StepToSupv spec;
    step_ = std::make_unique<StepInstance>(spec);
    ASSERT_EQ(step_->InitCriClient(), CraneErrCode::SUCCESS);
  }

  void TearDown() override {
    step_.reset();
    if (server_) server_->Shutdown();
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
    g_config.Container = original_container_;
    g_config.KillWaitSec = original_kill_wait_;
  }

  std::unique_ptr<ContainerInstance> MakeContainer(TaskFinalizeCause cause) {
    auto container =
        std::make_unique<ContainerInstance>(step_.get(), 0, "container-id");
    container->GetFinalInfo()->cause = cause;
    return container;
  }

  decltype(g_config.Container) original_container_;
  uint32_t original_kill_wait_{};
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
       PodCleanupRetriesFailedRollbackRemoveAndStaysIdempotentAfterKill) {
  auto old_cfg =
      std::make_tuple(g_config.CraneBaseDir, g_config.JobId, g_config.StepId,
                      g_config.CranedIdOfThisNode, g_config.JobCgStr,
                      g_config.JobName, g_config.SupvCgroupPath);
  absl::Cleanup restore_cfg = [&] {
    std::tie(g_config.CraneBaseDir, g_config.JobId, g_config.StepId,
             g_config.CranedIdOfThisNode, g_config.JobCgStr, g_config.JobName,
             g_config.SupvCgroupPath) = std::move(old_cfg);
  };

  const auto state_base = directory_ / "var_crane";
  const auto cwd = directory_ / "cwd";
  ASSERT_TRUE(std::filesystem::create_directories(state_base));
  ASSERT_TRUE(std::filesystem::create_directories(cwd));

  g_config.CraneBaseDir = state_base;
  g_config.JobId = 42;
  g_config.StepId = 0;
  g_config.CranedIdOfThisNode = "node0";
  g_config.JobCgStr = "crane/job_42";
  g_config.JobName = "pod-rollback-job";
  g_config.SupvCgroupPath = "/sys/fs/cgroup/crane/job_42/step_0/system";

  StepToSupv spec;
  spec.set_job_id(42);
  spec.set_step_id(0);
  spec.set_type(crane::grpc::Container);
  spec.set_step_type(crane::grpc::DAEMON);
  spec.set_cwd(cwd.string());
  const PasswordEntry pwd(getuid());
  ASSERT_TRUE(pwd.Valid());
  spec.set_uid(pwd.Uid());
  spec.add_gids(pwd.Gid());
  spec.mutable_pod_meta()->set_name("pod-rollback");
  spec.mutable_pod_meta()->set_userns(false);
  spec.mutable_pod_meta()->set_run_as_user(pwd.Uid());
  spec.mutable_pod_meta()->set_run_as_group(pwd.Gid());

  auto daemon_step = std::make_unique<StepInstance>(spec);
  daemon_step->pwd = pwd;
  daemon_step->gids = {pwd.Gid()};
  ASSERT_EQ(daemon_step->InitCriClient(), CraneErrCode::SUCCESS);

  PodInstance pod(daemon_step.get(), 0);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);

  // Block pod.bin publish while making the initial rollback RemovePodSandbox
  // fail.
  const auto job_dir = state_base / kDefaultPodStateDir / "42";
  ASSERT_TRUE(std::filesystem::create_directories(job_dir / "pod.bin" / "blk"));
  service_.fail_pod_remove = true;
  EXPECT_EQ(pod.Spawn(), CraneErrCode::ERR_SYSTEM_ERR);
  EXPECT_EQ(service_.pod_remove_calls, 1);
  ASSERT_TRUE(pod.GetExecId().has_value());

  // Failed-start finalization calls Cleanup(), which must retry CRI removal
  // once.
  service_.fail_pod_remove = false;
  EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_remove_calls, 2);
  EXPECT_FALSE(pod.GetExecId().has_value());
  EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_remove_calls, 2);

  // Normal lifecycle: Kill() removes the sandbox once; Cleanup() only deletes
  // the local state directory without calling RemovePodSandbox again.
  std::filesystem::remove_all(job_dir);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
  ASSERT_TRUE(std::filesystem::exists(job_dir / "pod.bin"));
  ASSERT_EQ(pod.Kill(SIGTERM), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_remove_calls, 3);
  EXPECT_TRUE(pod.GetExecId().has_value());
  ASSERT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_EQ(service_.pod_remove_calls, 3);
  EXPECT_FALSE(std::filesystem::exists(job_dir));
}

#ifdef linux
#  pragma push_macro("linux")
#  undef linux
#endif
class ContainerCgroupConfigTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_fields_ = std::make_tuple(g_config.JobId, g_config.StepId,
                                  g_config.JobName, g_config.CranedIdOfThisNode,
                                  g_config.JobCgStr, g_config.SupvCgroupPath);
    std::string pattern = "/tmp/crane-cg-cfg-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    dir_ = pattern;
    g_config.JobName = "cg-job";
    g_config.CranedIdOfThisNode = "node01";
    const PasswordEntry pwd(getuid());
    ASSERT_TRUE(pwd.Valid());
    pod_meta_.set_run_as_user(pwd.Uid());
    pod_meta_.set_run_as_group(pwd.Gid());
  }

  void TearDown() override {
    std::tie(g_config.JobId, g_config.StepId, g_config.JobName,
             g_config.CranedIdOfThisNode, g_config.JobCgStr,
             g_config.SupvCgroupPath) = old_fields_;
    std::filesystem::remove_all(dir_);
  }

  std::unique_ptr<StepInstance> MakeStep(
      job_id_t jid, step_id_t sid, double cpus,
      std::initializer_list<uint32_t> cpu_ids, uint64_t mem_bytes) {
    StepToSupv spec;
    spec.set_job_id(jid);
    spec.set_step_id(sid);
    spec.set_type(crane::grpc::JobType::Container);
    spec.set_name("step");
    spec.set_cwd(dir_.string());
    spec.mutable_res()->set_cpu_count(cpus);
    for (uint32_t id : cpu_ids) spec.mutable_res()->add_cpu_ids(id);
    spec.mutable_res()->set_memory_bytes(mem_bytes);
    auto step = std::make_unique<StepInstance>(spec);
    step->pwd = PasswordEntry(getuid());
    step->gids = {step->pwd.Gid()};
    return step;
  }

  CraneErrCode BuildPod(StepInstance& step, cri::api::PodSandboxConfig* out) {
    cri::api::PodSandboxConfig cfg;
    auto err = BuildPodSandboxConfig_(step, dir_, pod_meta_, &cfg);
    if (err == CraneErrCode::SUCCESS && out) *out = std::move(cfg);
    return err;
  }

  CraneErrCode BuildContainer(StepInstance& step,
                              const cri::api::PodSandboxConfig& pod_cfg,
                              cri::api::LinuxContainerResources* out,
                              std::string* out_pod_cgroup_parent = nullptr) {
    cri::api::PodSandboxConfig effective_pod = pod_cfg;
    cri::api::ContainerConfig container_cfg;
    std::vector<std::unique_ptr<bindfs::IdMappedBindFs>> bindfs_mounts;
    auto err = BuildContainerConfig_(step, EnvMap{}, "img-1", "0.log", ca_meta_,
                                     &pod_meta_, &effective_pod, &container_cfg,
                                     &bindfs_mounts);
    if (err == CraneErrCode::SUCCESS) {
      if (out) *out = container_cfg.linux().resources();
      if (out_pod_cgroup_parent) {
        *out_pod_cgroup_parent = effective_pod.linux().cgroup_parent();
      }
    }
    return err;
  }

  std::filesystem::path dir_;
  std::tuple<job_id_t, step_id_t, std::string, std::string, std::string,
             std::string>
      old_fields_;
  crane::grpc::PodJobAdditionalMeta pod_meta_;
  crane::grpc::ContainerJobAdditionalMeta ca_meta_;
};

TEST_F(ContainerCgroupConfigTest,
       SetsCgroupfsParentAndStepLimitsForIntegerAndFractionalJobs) {
  // 1. Integer-core job: cgroup-root-relative /crane/job_42 parent + step
  //    CPU/cpuset/mem.
  g_config.JobId = 42;
  g_config.StepId = 1;
  g_config.JobCgStr = "job_42";
  g_config.SupvCgroupPath = "/sys/fs/cgroup/crane/job_42/step_0/system";
  auto int_step = MakeStep(42, 1, 3.0, {1, 2, 5}, 256ULL * 1024 * 1024);
  cri::api::PodSandboxConfig int_pod;
  cri::api::LinuxContainerResources int_res;
  ASSERT_EQ(BuildPod(*int_step, &int_pod), CraneErrCode::SUCCESS);
  EXPECT_EQ(int_pod.linux().cgroup_parent(), "/crane/job_42");
  ASSERT_EQ(BuildContainer(*int_step, int_pod, &int_res),
            CraneErrCode::SUCCESS);
  EXPECT_EQ(int_res.cpu_period(), 65536);
  EXPECT_EQ(int_res.cpu_quota(), 196608);
  EXPECT_EQ(int_res.cpuset_cpus(), "1-2,5");
  EXPECT_EQ(int_res.memory_limit_in_bytes(), 256LL * 1024 * 1024);
  EXPECT_EQ(int_res.memory_swap_limit_in_bytes(), 0);

  // 2. Fractional v2 job: /crane/overflow/job_77, empty cpuset, kCgMinMem
  //    floor.
  g_config.JobId = 77;
  g_config.JobCgStr = "overflow/job_77";
  g_config.SupvCgroupPath =
      "/sys/fs/cgroup/crane/overflow/job_77/step_0/system";
  auto frac_step = MakeStep(77, 1, 0.5, {}, 10ULL * 1024 * 1024);
  cri::api::PodSandboxConfig frac_pod;
  cri::api::LinuxContainerResources frac_res;
  ASSERT_EQ(BuildPod(*frac_step, &frac_pod), CraneErrCode::SUCCESS);
  EXPECT_EQ(frac_pod.linux().cgroup_parent(), "/crane/overflow/job_77");
  ASSERT_EQ(BuildContainer(*frac_step, frac_pod, &frac_res),
            CraneErrCode::SUCCESS);
  EXPECT_EQ(frac_res.cpu_period(), 65536);
  EXPECT_EQ(frac_res.cpu_quota(), 32768);
  EXPECT_TRUE(frac_res.cpuset_cpus().empty());
  EXPECT_EQ(frac_res.memory_limit_in_bytes(),
            static_cast<int64_t>(Common::CgConstant::kCgMinMem));
}

TEST_F(ContainerCgroupConfigTest,
       OverwritesTamperedPodCgroupParentFromTrustedJobConfig) {
  g_config.JobId = 42;
  g_config.StepId = 1;
  g_config.JobCgStr = "job_42";
  auto step = MakeStep(42, 1, 1.0, {0}, Common::CgConstant::kCgMinMem);

  for (const char* tampered :
       {"", "/", "/sys/fs/cgroup/crane/job_42", "/crane/job_999"}) {
    cri::api::PodSandboxConfig pod_cfg;
    pod_cfg.mutable_linux()->set_cgroup_parent(tampered);
    std::string effective_parent;
    ASSERT_EQ(BuildContainer(*step, pod_cfg, nullptr, &effective_parent),
              CraneErrCode::SUCCESS);
    EXPECT_EQ(effective_parent, "/crane/job_42");
  }

  g_config.JobCgStr = "../escape";
  cri::api::PodSandboxConfig pod_cfg;
  pod_cfg.mutable_linux()->set_cgroup_parent("/crane/job_42");
  EXPECT_EQ(BuildContainer(*step, pod_cfg, nullptr), CraneErrCode::ERR_CGROUP);
}

TEST_F(ContainerCgroupConfigTest, RejectsInvalidJobCgroupPath) {
  g_config.JobId = 42;
  g_config.StepId = 1;
  auto step = MakeStep(42, 1, 1.0, {0}, Common::CgConstant::kCgMinMem);
  for (const char* bad_job_cg : {"", "/crane/job_42", "../job_42", "job_42/",
                                 "job_42//a", "job_42/.", "job_42/../x"}) {
    g_config.JobCgStr = bad_job_cg;
    EXPECT_EQ(BuildPod(*step, nullptr), CraneErrCode::ERR_CGROUP);
  }
}

TEST_F(ContainerCgroupConfigTest,
       HandlesContainerResourceEdgeAndErrorPathsAndClearsStaleFields) {
  // Direct helper coverage for stale field reset + edge/invalid limits.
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

TEST_F(ContainerCgroupConfigTest, AttributesContainerCriOomKilledStatus) {
  auto run_case = [&](int32_t exit_code, const char* cri_reason,
                      const char* cri_msg, TaskFinalizeCause cause,
                      StepStatus initial_status) {
    auto step = MakeStep(42, 1, 1.0, {0}, Common::CgConstant::kCgMinMem);
    ContainerInstance c(step.get(), 0);
    cri::api::ContainerStatus status;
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
    auto step = MakeStep(42, 1, 1.0, {0}, Common::CgConstant::kCgMinMem);
    ContainerInstance c(step.get(), 0);
    cri::api::ContainerStatus oom_status;
    oom_status.set_exit_code(137);
    oom_status.set_reason("OOMKilled");
    oom_status.set_message("cgroup memory limit");
    c.HandleContainerExited(oom_status);

    cri::api::ContainerStatus deleted_status;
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

class PodStateUnitTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_cfg_ =
        std::make_tuple(g_config.CraneBaseDir, g_config.JobId, g_config.StepId,
                        g_config.JobName, g_config.CranedIdOfThisNode,
                        g_config.JobCgStr, g_config.SupvCgroupPath);
    std::string pattern = "/tmp/crane-pod-state-test-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
    cwd_ = root_ / "user_cwd";
    state_base_ = root_ / "var_crane";
    ASSERT_TRUE(std::filesystem::create_directories(cwd_));

    g_config.CraneBaseDir = state_base_;
    g_config.JobId = 42;
    g_config.StepId = 0;
    g_config.JobName = "pod-sec-job";
    g_config.CranedIdOfThisNode = "node01";
    g_config.JobCgStr = "job_42";
    g_config.SupvCgroupPath = "/sys/fs/cgroup/crane/job_42/step_0/system";

    const PasswordEntry pwd(getuid());
    ASSERT_TRUE(pwd.Valid());
    uid_ = pwd.Uid();
    pod_meta_.set_run_as_user(uid_);
    pod_meta_.set_run_as_group(pwd.Gid());
  }

  void TearDown() override {
    std::tie(g_config.CraneBaseDir, g_config.JobId, g_config.StepId,
             g_config.JobName, g_config.CranedIdOfThisNode, g_config.JobCgStr,
             g_config.SupvCgroupPath) = old_cfg_;
    if (!root_.empty()) std::filesystem::remove_all(root_);
  }

  std::unique_ptr<StepInstance> MakeDaemonStep() {
    StepToSupv spec;
    spec.set_job_id(g_config.JobId);
    spec.set_step_id(0);
    spec.set_type(crane::grpc::JobType::Container);
    spec.set_step_type(crane::grpc::StepType::DAEMON);
    spec.set_name(g_config.JobName);
    spec.set_cwd(cwd_.string());
    spec.add_nodelist(g_config.CranedIdOfThisNode);
    spec.add_task_node_list(0);
    spec.mutable_res()->set_cpu_count(1.0);
    spec.mutable_res()->set_memory_bytes(64ULL * 1024 * 1024);
    spec.mutable_pod_meta()->CopyFrom(pod_meta_);
    auto step = std::make_unique<StepInstance>(spec);
    step->pwd = PasswordEntry(uid_);
    step->gids = {step->pwd.Gid()};
    return step;
  }

  std::filesystem::path root_, cwd_, state_base_;
  uid_t uid_{0};
  crane::grpc::PodJobAdditionalMeta pod_meta_;
  std::tuple<std::filesystem::path, job_id_t, step_id_t, std::string,
             std::string, std::string, std::string>
      old_cfg_;
};

TEST_F(PodStateUnitTest,
       PersistsReplacesRollsBackRejectsPermissiveAndCleansPodState) {
  (*pod_meta_.mutable_labels())[std::string(cri::kCriDefaultLabel)] = "false";
  (*pod_meta_.mutable_labels())[std::string(cri::kCriJobIdKey)] = "99999";
  (*pod_meta_.mutable_labels())[std::string(cri::kCriUidKey)] = "0";
  (*pod_meta_.mutable_labels())["user.custom"] = "allowed";

  auto daemon_step = MakeDaemonStep();
  PodInstance pod(daemon_step.get(), 0);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);

  // User-visible log directory stays in <cwd>/<job_id>.out with no .bin/.lock.
  const auto user_log_dir = cwd_ / "42.out";
  ASSERT_TRUE(std::filesystem::is_directory(user_log_dir));
  EXPECT_TRUE(std::filesystem::is_empty(user_log_dir));

  // Trusted labels must not be overridden by user pod_meta labels.
  cri::api::PodSandboxConfig pod_config;
  ASSERT_EQ(BuildPodSandboxConfig_(*daemon_step, user_log_dir, pod_meta_,
                                   &pod_config),
            CraneErrCode::SUCCESS);
  EXPECT_EQ(pod_config.labels().at(std::string(cri::kCriDefaultLabel)), "true");
  EXPECT_EQ(pod_config.labels().at(std::string(cri::kCriJobIdKey)), "42");
  EXPECT_EQ(pod_config.labels().at(std::string(cri::kCriUidKey)),
            std::to_string(uid_));
  EXPECT_EQ(pod_config.labels().at("user.custom"), "allowed");
  EXPECT_EQ(pod_config.log_directory(), user_log_dir.string());

  ASSERT_EQ(
      PersistPodSandboxState_(state_base_, 42, "pod-trusted-42", pod_config),
      CraneErrCode::SUCCESS);

  // Internal pod.bin/pod.lock live in service-private 0700 per-job directory.
  const auto pod_root = state_base_ / kDefaultPodStateDir;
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

  auto read_pod_state = [&](cri::api::PodSandboxConfig* out_cfg,
                            std::string* out_id) -> bool {
    auto dir_fd_res = OpenVerifiedPodJobDir_(state_base_, 42, true);
    if (!dir_fd_res) return false;
    const int dir_fd = *dir_fd_res;
    absl::Cleanup close_dir = [dir_fd] { close(dir_fd); };
    auto cfg_bytes = ReadPrivatePodStateFile_(
        dir_fd, job_dir, kPodConfigFileName, kMaxPodConfigBytes);
    auto lock_bytes = ReadPrivatePodStateFile_(
        dir_fd, job_dir, kPodIdLockFileName, kMaxPodIdBytes);
    if (!cfg_bytes || !cfg_bytes->has_value() || !lock_bytes ||
        !lock_bytes->has_value()) {
      return false;
    }
    if (!out_cfg->ParseFromString(**cfg_bytes)) return false;
    *out_id = **lock_bytes;
    return true;
  };

  cri::api::PodSandboxConfig loaded_cfg;
  std::string loaded_id;
  ASSERT_TRUE(read_pod_state(&loaded_cfg, &loaded_id));
  EXPECT_EQ(loaded_id, "pod-trusted-42");
  EXPECT_EQ(loaded_cfg.log_directory(), user_log_dir.string());

  // A newly admitted run atomically replaces stale pod.bin/pod.lock leftovers
  // without leaving temporary files behind.
  ASSERT_EQ(PersistPodSandboxState_(state_base_, 42, "pod-replacement-42",
                                    pod_config),
            CraneErrCode::SUCCESS);
  EXPECT_EQ(std::distance(std::filesystem::directory_iterator(job_dir),
                          std::filesystem::directory_iterator{}),
            2);
  ASSERT_TRUE(read_pod_state(&loaded_cfg, &loaded_id));
  EXPECT_EQ(loaded_id, "pod-replacement-42");

  // Permissive file mode (0644) and directory modes (0755) are rejected.
  ASSERT_EQ(chmod(cfg_path.c_str(), 0644), 0);
  EXPECT_FALSE(read_pod_state(&loaded_cfg, &loaded_id));
  ASSERT_EQ(chmod(cfg_path.c_str(), 0600), 0);

  // Non-regular state entries (such as a FIFO with no writer) must fail
  // immediately without blocking in openat().
  const auto fifo_path = job_dir / "pod.fifo";
  ASSERT_EQ(mkfifo(fifo_path.c_str(), 0600), 0);
  {
    auto dir_fd_res = OpenVerifiedPodJobDir_(state_base_, 42, true);
    ASSERT_TRUE(dir_fd_res.has_value());
    const int dir_fd = *dir_fd_res;
    absl::Cleanup close_dir = [dir_fd] { close(dir_fd); };
    EXPECT_FALSE(ReadPrivatePodStateFile_(dir_fd, job_dir, "pod.fifo",
                                          kMaxPodConfigBytes)
                     .has_value());
  }
  ASSERT_EQ(unlink(fifo_path.c_str()), 0);

  // ResolveContainerLogFile_ derives the log file from PodSandboxConfig's
  // log_directory rather than a COMMON step's own cwd, and rejects empty
  // values.
  auto resolved_log = ResolveContainerLogFile_(loaded_cfg, 2, "node0");
  ASSERT_TRUE(resolved_log.has_value());
  EXPECT_EQ(*resolved_log, user_log_dir / "2.node0.log");
  cri::api::PodSandboxConfig missing_log_dir;
  EXPECT_FALSE(
      ResolveContainerLogFile_(missing_log_dir, 2, "node0").has_value());

  ASSERT_EQ(chmod(job_dir.c_str(), 0755), 0);
  EXPECT_FALSE(OpenVerifiedPodJobDir_(state_base_, 42, true).has_value());
  ASSERT_EQ(chmod(job_dir.c_str(), 0700), 0);

  ASSERT_EQ(chmod(pod_root.c_str(), 0755), 0);
  EXPECT_FALSE(OpenVerifiedPodJobDir_(state_base_, 42, true).has_value());
  ASSERT_EQ(chmod(pod_root.c_str(), 0700), 0);

  // Unpersisted PodInstance::Cleanup is a no-op; RemovePodJobStateDir_ removes
  // both state files, any abandoned mkostemp temp files, and the per-job
  // directory while preserving pod root.
  EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  EXPECT_TRUE(std::filesystem::exists(cfg_path));
  EXPECT_TRUE(std::filesystem::exists(lock_path));

  std::ofstream(job_dir / "pod.bin.craneX").close();
  std::ofstream(job_dir / "pod.lock.craneY").close();
  EXPECT_TRUE(RemovePodJobStateDir_(state_base_, 42));
  EXPECT_FALSE(std::filesystem::exists(job_dir));
  EXPECT_TRUE(std::filesystem::is_directory(pod_root));

  // If publishing pod.bin fails after pod.lock succeeds, rollback removes
  // pod.lock so no torn state pair remains.
  ASSERT_TRUE(std::filesystem::create_directories(cfg_path / "blocker"));
  EXPECT_EQ(
      PersistPodSandboxState_(state_base_, 42, "pod-failing-42", pod_config),
      CraneErrCode::ERR_SYSTEM_ERR);
  EXPECT_FALSE(std::filesystem::exists(lock_path));
  std::filesystem::remove_all(job_dir);
}

TEST(PodSandboxValidationTest, ValidatesSandboxOwnershipStateAndLockContent) {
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
  EXPECT_FALSE(ValidatePodSandboxStatus_(make_valid(), 42, 1001).has_value());

  {
    auto bad_label = make_valid();
    (*bad_label.mutable_labels())[std::string(cri::kCriDefaultLabel)] = "false";
    EXPECT_FALSE(ValidatePodSandboxStatus_(bad_label, 42, 1000).has_value());
  }
  {
    auto bad_ns = make_valid();
    bad_ns.mutable_metadata()->set_namespace_("default");
    EXPECT_FALSE(ValidatePodSandboxStatus_(bad_ns, 42, 1000).has_value());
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
}
#ifdef linux
#  pragma pop_macro("linux")
#endif

}  // namespace Craned::Supervisor
