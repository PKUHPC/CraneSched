// Copyright (c) 2026 Peking University and Peking University
// Changsha Institute for Computing and Digital Economy
// SPDX-License-Identifier: AGPL-3.0-or-later

#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <grp.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <sys/eventfd.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include <array>
#include <fstream>
#include <sstream>
#include <utility>

#include "crane/Logger.h"
// Logger.h must configure the log level before other spdlog headers.
#include <spdlog/sinks/ostream_sink.h>

// Include the implementation to exercise the actual CRI configuration code
// without exposing a production interface solely for tests.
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
    ContainerInstance container(nullptr, 0);
    return container.ApplyIdMappedMounts_(pwd, egid, config, false);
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

class CforedExitTest : public testing::Test {
 protected:
  void SetUp() override {
    client.m_stopped_ = true;
    client.m_ev_thread_.join();
    client.m_fwd_meta_map.try_emplace(0);
  }

  void Eof(bool stdout_stream) { client.HandleOutputStop_(0, stdout_stream); }
  bool Finish() { return client.FinishTaskIO_(0); }
  std::vector<uint32_t> ExitCodes() {
    std::vector<uint32_t> codes;
    CforedClient::FwdRequest req{.data = CforedClient::TaskFinishStatus{}};
    while (client.m_task_fwd_req_queue_.try_dequeue(req))
      codes.push_back(
          std::get<CforedClient::TaskFinishStatus>(req.data).exit_code);
    return codes;
  }
  void TearDown() override { client.m_fwd_meta_map.clear(); }

  CforedClient client;
};

TEST_F(CforedExitTest, FinalEofRacingWithProcessExitPublishesOnce) {
  Eof(true);
  Eof(false);
  client.TaskProcessStop(0, 7, false);
  EXPECT_TRUE(ExitCodes().empty());
  EXPECT_TRUE(Finish());
  EXPECT_FALSE(Finish());
  EXPECT_EQ(ExitCodes(), std::vector<uint32_t>{7});
}

namespace {

class TaskEnvironmentTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_node_ = g_config.CranedIdOfThisNode;
    original_env_ = g_config.JobEnv;
    original_slurm_ = g_config.EnableSlurmCompatibleEnv;
    auto hostname = util::os::GetHostname();
    ASSERT_TRUE(hostname);
    g_config.CranedIdOfThisNode = hostname.value() + "-scheduler-alias";
    g_config.JobEnv = {};
    g_config.EnableSlurmCompatibleEnv = false;

    spec_.set_type(crane::grpc::Batch);
    spec_.set_step_type(crane::grpc::PRIMARY);
    spec_.add_nodelist(g_config.CranedIdOfThisNode);
    spec_.add_task_node_list(0);
    (*spec_.mutable_env())["HOSTNAME"] = "submission-host";
    (*spec_.mutable_env())["ENVIRONMENT"] = "submission-environment";
  }

  void TearDown() override {
    g_config.CranedIdOfThisNode = std::move(original_node_);
    g_config.JobEnv = std::move(original_env_);
    g_config.EnableSlurmCompatibleEnv = original_slurm_;
  }

  StepToSupv spec_;

 private:
  std::string original_node_;
  EnvMap original_env_;
  bool original_slurm_{};
};

TEST_F(TaskEnvironmentTest, BatchHostnameUsesTheOperatingSystemName) {
  auto hostname = util::os::GetHostname();
  ASSERT_TRUE(hostname);
  ASSERT_NE(hostname.value(), g_config.CranedIdOfThisNode);
  for (bool pod : {false, true}) {
    spec_.set_type(pod ? crane::grpc::Container : crane::grpc::Batch);
    if (pod) spec_.mutable_batch_meta();
    StepInstance step(spec_);
    const auto env = step.GetStepProcessEnv();
    EXPECT_EQ(env.at("HOSTNAME"), hostname.value());
    EXPECT_EQ(env.at("ENVIRONMENT"), "BATCH");
  }
}

TEST_F(TaskEnvironmentTest, OtherStepsPreserveSubmittedHostname) {
  for (auto type :
       {crane::grpc::DAEMON, crane::grpc::PRIMARY, crane::grpc::COMMON}) {
    spec_.set_step_type(type);
    spec_.set_type(crane::grpc::Interactive);
    spec_.mutable_interactive_meta()->set_interactive_type(
        type == crane::grpc::PRIMARY ? crane::grpc::Calloc : crane::grpc::Crun);
    StepInstance step(spec_);
    const auto env = step.GetStepProcessEnv();
    EXPECT_EQ(env.at("HOSTNAME"), "submission-host");
    EXPECT_EQ(env.at("ENVIRONMENT"), "submission-environment");
    step.GetMutableStep().mutable_env()->clear();
    const auto empty_env = step.GetStepProcessEnv();
    EXPECT_FALSE(empty_env.contains("HOSTNAME"));
    EXPECT_FALSE(empty_env.contains("ENVIRONMENT"));
  }
}

class ScriptPermissionsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_directory_ = g_config.CraneScriptDir;
    old_job_ = g_config.JobId;
    old_step_ = g_config.StepId;
    old_umask_ = umask(0);
    std::string pattern = "/tmp/crane-script-permissions-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    directory_ = pattern;
    ASSERT_TRUE(util::os::EnsureServiceDirectory(directory_, 0755));
    g_config.CraneScriptDir = directory_;
    g_config.JobId = 42;
    g_config.StepId = 0;
    path_ = directory_ / "Crane-42.0.sh";
    spec_.set_type(crane::grpc::Batch);
    spec_.set_step_type(crane::grpc::PRIMARY);
    spec_.set_uid(geteuid());
    spec_.add_gids(getegid());
    spec_.set_sh_script("#!/bin/sh\nexit 0\n");
  }

  void TearDown() override {
    g_config.CraneScriptDir = std::move(old_directory_);
    g_config.JobId = old_job_;
    g_config.StepId = old_step_;
    umask(old_umask_);
    if (!directory_.empty()) std::filesystem::remove_all(directory_);
  }

  void CheckScript() {
    struct stat st{};
    ASSERT_EQ(stat(path_.c_str(), &st), 0);
    EXPECT_EQ(st.st_mode & 07777, 0700);
    EXPECT_EQ(st.st_uid, spec_.uid());
    EXPECT_EQ(st.st_gid, spec_.gids(0));
    std::ifstream input(path_);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(input), {}),
              spec_.sh_script());
    EXPECT_EQ(umask(0), 0);
    EXPECT_EQ(std::distance(std::filesystem::directory_iterator(directory_),
                            std::filesystem::directory_iterator{}),
              1);
  }

  StepToSupv spec_;
  std::filesystem::path directory_, path_;

 private:
  std::filesystem::path old_directory_;
  job_id_t old_job_{};
  step_id_t old_step_{};
  mode_t old_umask_{};
};

TEST_F(ScriptPermissionsTest,
       PrepareCreatesPrivateExecutableAndCleanupRemovesIt) {
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(step.script_path, path_);
  CheckScript();
  step.CleanUp();
  EXPECT_FALSE(std::filesystem::exists(path_));
}

TEST_F(ScriptPermissionsTest, ReplacesExistingScriptWithoutReusingItsInode) {
  std::ofstream(path_) << "old content";
  ASSERT_EQ(chmod(path_.c_str(), 0755), 0);
  struct stat before{};
  ASSERT_EQ(stat(path_.c_str(), &before), 0);
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  CheckScript();
  struct stat after{};
  ASSERT_EQ(stat(path_.c_str(), &after), 0);
  EXPECT_NE(before.st_ino, after.st_ino);
}

TEST_F(ScriptPermissionsTest, FailedPreparationRemovesUnpublishedFile) {
  spec_.clear_gids();
  StepInstance step(spec_);
  EXPECT_EQ(step.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  EXPECT_FALSE(step.script_path.has_value());
  EXPECT_TRUE(std::filesystem::is_empty(directory_));
}

TEST_F(ScriptPermissionsTest, ScriptExecutesAsTheJobUser) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root to test another UID";
  spec_.set_uid(65534);
  spec_.set_gids(0, 65534);
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  CheckScript();
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    if (setgroups(0, nullptr) != 0 || setgid(65534) != 0 || setuid(65534) != 0)
      _exit(2);
    execl("/bin/bash", "bash", "-c", path_.c_str(), nullptr);
    _exit(3);
  }
  int status{};
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}

TEST_F(ScriptPermissionsTest, OtherUserInJobGroupCannotReadScript) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root to test another UID";
  spec_.set_uid(65534);
  spec_.set_gids(0, 65534);
  StepInstance step(spec_);
  ASSERT_EQ(step.Prepare(), CraneErrCode::SUCCESS);
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    if (setgroups(0, nullptr) != 0 || setgid(65534) != 0 || setuid(65533) != 0)
      _exit(2);
    int fd = open(path_.c_str(), O_RDONLY);
    _exit(fd == -1 && errno == EACCES ? 0 : 1);
  }
  int status{};
  ASSERT_EQ(waitpid(pid, &status, 0), pid);
  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);
}
class ResidualTask : public ITaskInstance {
 public:
  using ITaskInstance::ITaskInstance;
  std::optional<TaskExecId> GetExecId() const override { return pid_t{123}; }
  CraneErrCode Kill(int sig) override {
    signals.push_back(sig);
    return result;
  }
  CraneErrCode Spawn() override { return CraneErrCode::SUCCESS; }
  CraneErrCode Prepare() override { return CraneErrCode::SUCCESS; }
  CraneErrCode Cleanup() override { return CraneErrCode::SUCCESS; }

  std::vector<int> signals;
  CraneErrCode result{CraneErrCode::SUCCESS};
};

class NonRecursiveCgroup : public Common::CgroupInterface {
 public:
  NonRecursiveCgroup()
      : Common::CgroupInterface("non-recursive-test-cgroup", nullptr) {}
  bool KillAllProcesses(int) override {
    ++parent_kill_calls;
    return true;
  }
  bool Empty() override { return true; }
  bool SetCpuCoreLimit(double) override { return false; }
  bool SetCpuShares(uint64_t) override { return false; }
  bool SetCpuSet(const std::unordered_set<uint32_t>&) override { return false; }
  bool SetCpusetMems(const std::string&) override { return false; }
  bool SetMemoryLimitBytes(uint64_t) override { return false; }
  bool SetMemorySwLimitBytes(uint64_t) override { return false; }
  bool SetMemorySoftLimitBytes(uint64_t) override { return false; }
  bool SetBlockioWeight(uint64_t) override { return false; }
  bool SetDeviceAccess(const std::unordered_set<SlotId>&, bool, bool,
                       bool) override {
    return false;
  }
  int parent_kill_calls{0};
  int subtree_kill_calls{0};
  bool KillSubtree() override {
    ++subtree_kill_calls;
    return false;
  }
};

TEST(CrunResidualCleanup, WaitsForLastExitAndRetriesFailedTaskCleanup) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Interactive);
  spec.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  StepInstance step(spec);
  auto first = std::make_unique<ResidualTask>(&step, 0);
  auto last = std::make_unique<ResidualTask>(&step, 1);
  auto& a = *first;
  auto& b = *last;
  step.AddTaskInstance(0, std::move(first));
  step.AddTaskInstance(1, std::move(last));
  step.step_user_cg = std::make_unique<Common::CgroupV1>("test", nullptr);

  a.GetFinalInfo()->raw_exit.emplace();
  step.CleanResidualProcesses();
  EXPECT_TRUE(a.signals.empty());
  EXPECT_TRUE(b.signals.empty());

  b.GetFinalInfo()->raw_exit.emplace();
  b.result = CraneErrCode::ERR_GENERIC_FAILURE;
  step.CleanResidualProcesses();
  EXPECT_EQ(a.signals, std::vector<int>{SIGKILL});
  EXPECT_EQ(b.signals, std::vector<int>{SIGKILL});

  b.result = CraneErrCode::SUCCESS;
  step.CleanResidualProcesses();
  step.CleanResidualProcesses();
  EXPECT_EQ(a.signals, (std::vector<int>{SIGKILL, SIGKILL}));
  EXPECT_EQ(b.signals, (std::vector<int>{SIGKILL, SIGKILL}));
}

TEST(CrunResidualCleanup, FallsBackWhenCgroupV2BackendIsNotRecursive) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Interactive);
  spec.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  process.GetFinalInfo()->raw_exit.emplace();
  step.AddTaskInstance(0, std::move(task));
  auto cgroup = std::make_unique<NonRecursiveCgroup>();
  auto& parent = *cgroup;
  step.step_user_cg = std::move(cgroup);

  step.CleanResidualProcesses();

  EXPECT_EQ(parent.subtree_kill_calls, 1);
  EXPECT_EQ(parent.parent_kill_calls, 0);
  EXPECT_EQ(process.signals, std::vector<int>{SIGKILL});
}

}  // namespace

namespace {

class OomTerminationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::string pattern =
        (std::filesystem::temp_directory_path() / "crane-oom-result-XXXXXX")
            .string();
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    root_ = pattern;
    job_ = root_ / "job";
    cg_ = job_ / "step_1/user";
    std::filesystem::create_directories(cg_);
    spec_.set_type(crane::grpc::Batch);
    spec_.set_step_type(crane::grpc::PRIMARY);
  }

  void TearDown() override { std::filesystem::remove_all(root_); }

  static void Write(const std::filesystem::path& path, std::string_view text) {
    std::ofstream file(path, std::ios::trunc);
    ASSERT_TRUE(file.is_open());
    file << text;
    ASSERT_TRUE(file.good());
  }

  void InitCounter(StepInstance& step) {
    Write(cg_ / "memory.events", "oom 0\noom_kill 0\n");
    ASSERT_TRUE(step.oom_monitor.Start(cg_, job_, true));
  }

  void Oom() { Write(cg_ / "memory.events", "oom 1\noom_kill 1\n"); }

  static TaskFinalInfo Exit(int value = 0, bool signaled = false) {
    return {.raw_exit = TaskExitInfo{.is_terminated_by_signal = signaled,
                                     .value = value}};
  }

  std::filesystem::path root_, job_, cg_;
  StepToSupv spec_;
};

TEST_F(OomTerminationTest, InitOomMonitorUsesCraneJobAncestor) {
  using Common::CgroupManager;
  auto old_version = CgroupManager::GetCgroupVersion();
  auto old_job = g_config.JobCgStr;
  auto old_logger = spdlog::default_logger();
  std::ostringstream messages;
  auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(messages);
  auto logger = std::make_shared<spdlog::logger>("oom-init-test", sink);
  absl::Cleanup restore = [&] {
    CgroupManager::SetCgroupVersion(old_version);
    g_config.JobCgStr = old_job;
    spdlog::set_default_logger(old_logger);
  };
  CgroupManager::SetCgroupVersion(Common::CgConstant::CgroupVersion::CGROUP_V1);
  g_config.JobCgStr = "job_" + root_.filename().string();
  Write(cg_ / "memory.oom_control", "oom_kill_disable 0\nunder_oom 0\n");
  Write(cg_ / "cgroup.event_control", "");
  logger->set_level(spdlog::level::warn);
  spdlog::set_default_logger(logger);

  StepInstance step(spec_);
  step.step_user_cg = std::make_unique<Common::CgroupV1>(cg_.string(), nullptr);
  step.InitOomMonitor();

  // The workload uses temporary files. The missing ancestor's diagnostic
  // identifies the actual path requested by the production initialization.
  EXPECT_NE(
      messages.str().find("/sys/fs/cgroup/memory/crane/" + g_config.JobCgStr),
      std::string::npos);
  std::ifstream registration(cg_ / "cgroup.event_control");
  int event_fd = -1;
  ASSERT_TRUE(registration >> event_fd);
  EXPECT_GE(event_fd, 0);
}

TEST_F(OomTerminationTest, OomWinsOverSuccessfulShellExitAndPreservesReason) {
  StepInstance step(spec_);
  InitCounter(step);
  Oom();
  // Exactly the result of a shell which prints its OOM-killed child's status
  // and then exits successfully. No synthetic signal/exit code is introduced.
  step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
  step.FinalizeOomStatus();
  const auto& result = step.final_termination_status;
  EXPECT_EQ(result.final_status_on_termination, StepStatus::OutOfMemory);
  EXPECT_EQ(result.max_exit_code, 0);
  EXPECT_NE(result.final_reason_on_termination.find("oom_kill"),
            std::string::npos);
}

TEST_F(OomTerminationTest, OomPreservesNonzeroAndSignalExitCodes) {
  for (bool signal : {false, true}) {
    StepInstance step(spec_);
    InitCounter(step);
    Oom();
    auto info = Exit(signal ? SIGKILL : 137, signal);
    uint32_t code = signal ? ExitCode::kTerminationSignalBase + SIGKILL : 137;
    step.RecordTaskResult(StepStatus::Failed, code, std::nullopt, info);
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              StepStatus::OutOfMemory);
    EXPECT_EQ(step.final_termination_status.max_exit_code, code);
  }
}

TEST_F(OomTerminationTest, OrdinaryExitAndSigkillAreNotEvidenceOfOom) {
  for (auto code :
       {0U, 137U, uint32_t(ExitCode::kTerminationSignalBase + SIGKILL)}) {
    StepInstance step(spec_);
    InitCounter(step);
    auto status = code == 0 ? StepStatus::Completed : StepStatus::Failed;
    step.RecordTaskResult(status, code, std::nullopt, Exit());
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              status);
    EXPECT_EQ(step.final_termination_status.max_exit_code, code);
  }
}

TEST_F(OomTerminationTest, MonitoringFailureDoesNotInventOom) {
  StepInstance step(spec_);
  InitCounter(step);
  std::filesystem::remove(cg_ / "memory.events");
  step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
  step.FinalizeOomStatus();
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Completed);
}

TEST_F(OomTerminationTest, OomIsAppliedAfterAllTaskResultsInEitherOrder) {
  for (bool oom_first : {false, true}) {
    StepInstance step(spec_);
    InitCounter(step);
    auto failure = [&] {
      TaskFinalInfo info{.cause = TaskFinalizeCause::TASK_SPAWN_FAILED};
      step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                            "spawn failure", info);
    };
    if (!oom_first) failure();
    Oom();
    step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
    if (oom_first) failure();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              StepStatus::Failed);
    step.FinalizeOomStatus();
    EXPECT_EQ(step.final_termination_status.final_status_on_termination,
              StepStatus::OutOfMemory);
    EXPECT_EQ(step.final_termination_status.max_exit_code,
              ExitCode::EC_SPAWN_FAILED);
    EXPECT_NE(step.final_termination_status.final_reason_on_termination.find(
                  "oom_kill"),
              std::string::npos);
  }
}

TEST_F(OomTerminationTest, ExplicitTerminationSkipsOomClassification) {
  for (const auto& [cause, status] :
       {std::pair{TaskFinalizeCause::CANCELLED_BY_USER, StepStatus::Cancelled},
        std::pair{TaskFinalizeCause::TIMEOUT, StepStatus::ExceedTimeLimit},
        std::pair{TaskFinalizeCause::DEADLINE, StepStatus::Deadline},
        std::pair{TaskFinalizeCause::CFORED_DISCONNECTED,
                  StepStatus::Failed}}) {
    for (bool oom_first : {false, true}) {
      StepInstance step(spec_);
      InitCounter(step);
      Oom();
      auto normal = [&] {
        step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
      };
      if (oom_first) normal();
      auto info = Exit(9, true);
      info.cause = cause;
      step.RecordTaskResult(status, 265, "explicit termination", info);
      if (!oom_first) normal();
      step.FinalizeOomStatus();
      EXPECT_EQ(step.final_termination_status.final_status_on_termination,
                status);
      EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
                "explicit termination");
    }
  }
}

TEST_F(OomTerminationTest, OomFinalizationPreservesExistingTaskAggregation) {
  for (bool with_oom : {false, true}) {
    for (bool timeout_first : {false, true}) {
      StepInstance step(spec_);
      InitCounter(step);
      if (with_oom) Oom();
      auto timeout = [&] {
        TaskFinalInfo info{.cause = TaskFinalizeCause::TIMEOUT};
        step.RecordTaskResult(StepStatus::ExceedTimeLimit,
                              ExitCode::EC_EXCEED_TIME_LIMIT, "time limit",
                              info);
      };
      if (timeout_first) timeout();
      TaskFinalInfo info{.cause = TaskFinalizeCause::TASK_SPAWN_FAILED};
      step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                            "spawn failure", info);
      if (!timeout_first) timeout();
      step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
      step.FinalizeOomStatus();
      // Keep the pre-OOM aggregation: last non-success status and the reason
      // accompanying the largest exit code. OOM must not rank these failures.
      EXPECT_EQ(
          step.final_termination_status.final_status_on_termination,
          timeout_first ? StepStatus::Failed : StepStatus::ExceedTimeLimit);
      EXPECT_EQ(step.final_termination_status.max_exit_code,
                ExitCode::EC_EXCEED_TIME_LIMIT);
      EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
                "time limit");
    }
  }
}

TEST_F(OomTerminationTest, StartupFailureWithoutNaturalExitIsNotOom) {
  StepInstance step(spec_);
  InitCounter(step);
  Oom();
  TaskFinalInfo info{.cause = TaskFinalizeCause::TASK_SPAWN_FAILED};
  step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                        "spawn failure", info);
  step.FinalizeOomStatus();
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Failed);
  EXPECT_EQ(step.final_termination_status.max_exit_code,
            ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
            "spawn failure");
}

TEST_F(OomTerminationTest, CallocKeepsExistingCompletionSemantics) {
  spec_.set_type(crane::grpc::Interactive);
  spec_.mutable_interactive_meta()->set_interactive_type(crane::grpc::Calloc);
  StepInstance step(spec_);
  InitCounter(step);
  Oom();
  step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
  step.FinalizeOomStatus();
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Completed);
}

TEST_F(OomTerminationTest, OldKernelNotificationHandlesShellExitZero) {
  for (const auto& [ancestor, later_local_oom] :
       {std::pair{false, false}, std::pair{true, false},
        std::pair{true, true}}) {
    for (bool primary : {false, true}) {
      spec_.set_step_type(primary ? crane::grpc::PRIMARY : crane::grpc::COMMON);
      spec_.set_type(primary ? crane::grpc::Batch : crane::grpc::Interactive);
      spec_.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
      StepInstance step(spec_);
      for (const auto& path : {job_, cg_}) {
        Write(path / "memory.oom_control", "oom_kill_disable 0\nunder_oom 0\n");
        Write(path / "cgroup.event_control", "");
      }
      ASSERT_TRUE(step.oom_monitor.Start(cg_, job_, false));
      auto notify = [&](const auto& path) {
        std::ifstream input(path / "cgroup.event_control");
        int fd = -1;
        input >> fd;
        ASSERT_GE(fd, 0);
        ASSERT_EQ(eventfd_write(fd, 1), 0);
      };
      notify(cg_);
      if (ancestor) notify(job_);
      if (later_local_oom) {
        EXPECT_TRUE(step.oom_monitor.Sample().workload.empty());
        notify(cg_);
      }
      step.RecordTaskResult(StepStatus::Completed, 0, std::nullopt, Exit());
      step.FinalizeOomStatus();
      EXPECT_EQ(step.final_termination_status.final_status_on_termination,
                !ancestor || later_local_oom || primary
                    ? StepStatus::OutOfMemory
                    : StepStatus::Completed);
      EXPECT_EQ(step.final_termination_status.max_exit_code, 0);
      EXPECT_FALSE(
          step.final_termination_status.final_reason_on_termination.empty());
      if (ancestor && !later_local_oom)
        EXPECT_NE(
            step.final_termination_status.final_reason_on_termination.find(
                "victim step is unknown"),
            std::string::npos);
    }
  }
}

}  // namespace

namespace {

// Use the real StepInstance termination state with a controllable clock. This
// catches premature SIGKILL, renewed grace periods and loss of timeout causes.
TEST(StepTermination, BatchAndInteractiveShareGracePeriodAndPreserveCause) {
  for (bool interactive : {false, true}) {
    for (auto cause :
         {TaskFinalizeCause::CANCELLED_BY_USER, TaskFinalizeCause::TIMEOUT,
          TaskFinalizeCause::DEADLINE}) {
      SCOPED_TRACE(static_cast<int>(cause));
      SCOPED_TRACE(interactive);
      StepToSupv spec;
      spec.set_type(interactive ? crane::grpc::Interactive
                                : crane::grpc::Batch);
      if (interactive)
        spec.mutable_interactive_meta()->set_interactive_type(
            crane::grpc::Crun);
      StepInstance step(spec);
      auto task = std::make_unique<ResidualTask>(&step, 0);
      auto& process = *task;
      step.AddTaskInstance(0, std::move(task));
      const auto start = std::chrono::steady_clock::now();

      ASSERT_TRUE(step.BeginTermination(cause, 30, start));
      EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
      EXPECT_EQ(process.GetFinalInfo()->cause, cause);
      step.CheckTermination(start + 29999ms);
      EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));

      // Neither a retry nor a different terminating cause extends the wait
      // or changes the reason already being acted on.
      EXPECT_FALSE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER,
                                         60, start + 29s));
      EXPECT_FALSE(
          step.BeginTermination(TaskFinalizeCause::TIMEOUT, 60, start + 29s));
      EXPECT_EQ(process.GetFinalInfo()->cause, cause);
      step.CheckTermination(start + 30s);
      step.CheckTermination(start + 90s);
      EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
      EXPECT_EQ(process.GetFinalInfo()->cause, cause);
    }
  }
}

TEST(StepTermination, SkipsExitedTasksAndOnlyEscalatesRemainingProcesses) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  StepInstance step(spec);
  auto first = std::make_unique<ResidualTask>(&step, 0);
  auto second = std::make_unique<ResidualTask>(&step, 1);
  auto already_exited = std::make_unique<ResidualTask>(&step, 2);
  auto& a = *first;
  auto& b = *second;
  auto& finished = *already_exited;
  finished.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 7};
  step.AddTaskInstance(0, std::move(first));
  step.AddTaskInstance(1, std::move(second));
  step.AddTaskInstance(2, std::move(already_exited));
  const auto start = std::chrono::steady_clock::now();

  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 10, start));
  a.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 0};
  step.CheckTermination(start + 10s);
  EXPECT_EQ(a.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  EXPECT_EQ(a.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
  EXPECT_EQ(b.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
  EXPECT_TRUE(finished.signals.empty());
  EXPECT_EQ(finished.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
  EXPECT_EQ(finished.GetFinalInfo()->raw_exit->value, 7);
}

TEST(StepTermination, SuccessfulEarlyExitCancelsEscalation) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(
      step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 30, start));
  process.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 0};
  step.CheckTermination(start + 1s);
  step.CheckTermination(start + 30s);
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  EXPECT_EQ(process.GetFinalInfo()->cause,
            TaskFinalizeCause::CANCELLED_BY_USER);
  // Cleanup may remove tasks before any further timer callback.
  step.RemoveTaskInstance(0);
  step.CheckTermination(start + 60s);
}

TEST(StepTermination, MinimumGraceAndSignalFailureStillReachSigkill) {
  for (uint32_t seconds : {0U, 4U, 5U, 60U}) {
    SCOPED_TRACE(seconds);
    StepToSupv spec;
    StepInstance step(spec);
    auto task = std::make_unique<ResidualTask>(&step, 0);
    auto& process = *task;
    process.result = CraneErrCode::ERR_GENERIC_FAILURE;
    step.AddTaskInstance(0, std::move(task));
    const auto start = std::chrono::steady_clock::now();
    const auto wait = seconds < 5 ? 5s : std::chrono::seconds(seconds);
    ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER,
                                      seconds, start));
    step.CheckTermination(start + wait - 1ms);
    EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
    process.result = CraneErrCode::SUCCESS;
    step.CheckTermination(start + wait);
    EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
  }
}

class NonProcessTerminationTask : public ResidualTask {
 public:
  using ResidualTask::ResidualTask;
  std::optional<TaskExecId> GetExecId() const override { return exec_id; }
  std::optional<TaskExecId> exec_id;
};

class LingeringTerminationTask : public ResidualTask {
 public:
  using ResidualTask::ResidualTask;
  bool HasLiveProcesses() const override {
    return ResidualTask::HasLiveProcesses() || lingering_process;
  }

  bool lingering_process{false};
};

TEST(StepTermination, MainExitDoesNotShortenGraceForLingeringProcesses) {
  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  StepInstance step(spec);
  auto task = std::make_unique<LingeringTerminationTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();

  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 30, start));
  process.GetFinalInfo()->raw_exit = TaskExitInfo{.value = 0};
  process.lingering_process = true;

  step.CheckTermination(start + 29s);
  EXPECT_TRUE(step.IsWaitingForTermination());
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  step.CheckTermination(start + 30s);
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
}

TEST(StepTermination, EmptyAllocationDoesNotNeedSignalsOrGrace) {
  StepToSupv spec;
  StepInstance step(spec);
  auto task = std::make_unique<NonProcessTerminationTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 30, start));
  step.CheckTermination(start + 60s);
  EXPECT_TRUE(process.signals.empty());
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(process.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
}

TEST(StepTermination,
     PendingRegistrationPreservesFirstCauseAndStartsGraceOnAck) {
  StepToSupv spec;
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(step.RequestTermination(TaskFinalizeCause::TIMEOUT),
            TaskFinalizeCause::TIMEOUT);
  EXPECT_TRUE(step.IsTerminating());
  EXPECT_FALSE(step.HasStartedTermination());
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(step.RequestTermination(TaskFinalizeCause::CANCELLED_BY_USER),
            TaskFinalizeCause::TIMEOUT);
  step.CheckTermination(start + 30s);
  EXPECT_TRUE(process.signals.empty());
  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 5,
                                    start + 30s));
  EXPECT_EQ(process.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
  step.CheckTermination(start + 34999ms);
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM}));
  step.CheckTermination(start + 35s);
  EXPECT_EQ(process.signals, (std::vector<int>{SIGCONT, SIGTERM, SIGKILL}));
}

TEST(StepTermination, RetriesFailedSigkillWithoutRenewingGrace) {
  StepToSupv spec;
  StepInstance step(spec);
  auto task = std::make_unique<ResidualTask>(&step, 0);
  auto& process = *task;
  step.AddTaskInstance(0, std::move(task));
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(step.BeginTermination(TaskFinalizeCause::TIMEOUT, 5, start));
  process.result = CraneErrCode::ERR_GENERIC_FAILURE;
  step.CheckTermination(start + 5s);
  EXPECT_TRUE(step.IsWaitingForTermination());
  EXPECT_FALSE(step.BeginTermination(TaskFinalizeCause::CANCELLED_BY_USER, 30,
                                     start + 5100ms));
  process.result = CraneErrCode::SUCCESS;
  step.CheckTermination(start + 5200ms);
  step.CheckTermination(start + 5400ms);
  EXPECT_EQ(process.signals,
            (std::vector<int>{SIGCONT, SIGTERM, SIGKILL, SIGKILL}));
  EXPECT_FALSE(step.IsWaitingForTermination());
  EXPECT_EQ(process.GetFinalInfo()->cause, TaskFinalizeCause::TIMEOUT);
}

}  // namespace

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
    std::vector<int64_t> timeouts;
    std::chrono::system_clock::duration rpc_budget{};
    int remove_calls{0};
    bool fail_stop{false};
    bool fail_remove{false};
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
    auto container = std::make_unique<ContainerInstance>(step_.get(), 0);
    container->m_container_id_ = "container-id";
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

class SuspendTimerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_spec_ = g_config.StepSpec;
    old_hooks_ = g_config.JobLifecycleHook;
    g_config.JobLifecycleHook.Epilogs.clear();
    g_config.StepSpec.Clear();
    g_config.StepSpec.set_type(crane::grpc::Batch);
    g_config.StepSpec.set_step_type(crane::grpc::PRIMARY);
    g_config.StepSpec.mutable_start_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()));
    g_config.StepSpec.mutable_time_limit()->set_seconds(1000);
    g_config.StepSpec.mutable_deadline_time()->set_seconds(
        absl::ToUnixSeconds(absl::Now()) + 900);
    manager_ = std::make_unique<TaskManager>();
    manager_->m_step_.GotNewStatus(StepStatus::Starting);
    manager_->m_step_.GotNewStatus(StepStatus::Running);
  }
  void TearDown() override {
    if (manager_) {
      manager_->Shutdown();
      manager_.reset();
    }
    g_config.StepSpec = old_spec_;
    g_config.JobLifecycleHook = old_hooks_;
  }
  void Change(std::optional<int64_t> limit, std::optional<int64_t> deadline,
              bool suspend = false, const std::string& token = {}) {
    auto future = manager_->ChangeStepTimeConstraintAsync(limit, deadline,
                                                          suspend, token);
    ASSERT_EQ(future.wait_for(2s), std::future_status::ready);
    ASSERT_EQ(future.get(), CraneErrCode::SUCCESS);
  }
  bool HasTimer() const {
    return manager_->m_step_.termination_timer != nullptr;
  }
  const StepToSupv& Spec() const { return manager_->m_step_.GetStep(); }
  std::unique_ptr<TaskManager> manager_;
  StepToSupv old_spec_;
  decltype(g_config.JobLifecycleHook) old_hooks_;
};

TEST_F(SuspendTimerTest, AbortRestoresCurrentConstraintsWithoutReplacingThem) {
  const auto deadline = Spec().deadline_time().seconds();
  Change(std::nullopt, std::nullopt, true, "attempt");
  EXPECT_FALSE(HasTimer());
  EXPECT_EQ(Spec().time_limit().seconds(), 1000);
  EXPECT_EQ(Spec().deadline_time().seconds(), deadline);
  // A concurrent operator update must survive rollback of suspend.
  Change(500, deadline - 100);
  Change(std::nullopt, std::nullopt, false, "attempt");
  EXPECT_TRUE(HasTimer());
  EXPECT_EQ(Spec().time_limit().seconds(), 500);
  EXPECT_EQ(Spec().deadline_time().seconds(), deadline - 100);
}

TEST_F(SuspendTimerTest, AbortedRequestCannotDisableTimerWhenItArrivesLate) {
  Change(std::nullopt, std::nullopt, false, "timed-out-attempt");
  EXPECT_TRUE(HasTimer());
  Change(std::nullopt, std::nullopt, true, "timed-out-attempt");
  EXPECT_TRUE(HasTimer());
  Change(std::nullopt, std::nullopt, true, "next-attempt");
  EXPECT_FALSE(HasTimer());
}

TEST(CranedTerminationRegistration,
     OldCranedDoesNotGrantUnprotectedTermination) {
  std::string pattern = "/tmp/crane-registration-XXXXXX";
  ASSERT_NE(mkdtemp(pattern.data()), nullptr);
  const std::filesystem::path directory(pattern);
  const auto endpoint = "unix:" + (directory / "craned.sock").string();
  crane::grpc::Craned::Service old_service;
  grpc::ServerBuilder builder;
  builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
  builder.RegisterService(&old_service);
  auto server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);
  {
    CranedClient client;
    client.InitChannelAndStub(endpoint);
    EXPECT_EQ(client.PrepareStepTermination(), CraneErrCode::ERR_RPC_FAILURE);
    client.Shutdown();
  }
  server->Shutdown();
  std::filesystem::remove_all(directory);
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
    PodInstance pod(&step, 0);
    auto err = pod.SetPodSandboxConfig_(pod_meta_);
    if (err == CraneErrCode::SUCCESS && out) *out = pod.m_pod_config_;
    return err;
  }

  CraneErrCode BuildContainer(StepInstance& step,
                              const cri::api::PodSandboxConfig& pod_cfg,
                              cri::api::LinuxContainerResources* out,
                              std::string* out_pod_cgroup_parent = nullptr) {
    ContainerInstance c(&step, 0);
    c.m_pod_config_ = pod_cfg;
    c.m_image_id_ = "img-1";
    c.m_log_file_ = "0.log";
    auto err = c.SetContainerConfig_(ca_meta_, &pod_meta_);
    if (err == CraneErrCode::SUCCESS) {
      if (out) *out = c.m_container_config_.linux().resources();
      if (out_pod_cgroup_parent) {
        *out_pod_cgroup_parent = c.m_pod_config_.linux().cgroup_parent();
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
#ifdef linux
#  pragma pop_macro("linux")
#endif

class BatchIoFdTest : public ::testing::Test {
 protected:
  void SetUp() override {
    original_job_id_ = g_config.JobId;
    original_node_ = g_config.CranedIdOfThisNode;
    original_slurm_env_ = g_config.EnableSlurmCompatibleEnv;
    original_job_env_ = g_config.JobEnv;
    g_config.JobId = 12345;
    g_config.CranedIdOfThisNode = "node-a";
    std::string pattern = "/tmp/crane-batch-io-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    dir_ = pattern;
  }

  void TearDown() override {
    g_config.JobId = original_job_id_;
    g_config.CranedIdOfThisNode = std::move(original_node_);
    g_config.EnableSlurmCompatibleEnv = original_slurm_env_;
    g_config.JobEnv = std::move(original_job_env_);
    if (!dir_.empty()) std::filesystem::remove_all(dir_);
  }

  void RunChildBatchIo(const std::string& out_pattern,
                       const std::string& err_pattern, bool append) {
    StepToSupv spec;
    spec.set_type(crane::grpc::Batch);
    spec.set_step_type(crane::grpc::PRIMARY);
    spec.set_cwd(dir_.string());
    spec.add_nodelist(g_config.CranedIdOfThisNode);
    spec.mutable_io_meta()->set_open_mode_append(append);

    StepInstance step(spec);
    ProcInstance proc(&step, 0);
    auto meta = std::make_unique<BatchInstanceMeta>();
    meta->parsed_output_file_pattern =
        proc.ParseFilePathPattern_(out_pattern, dir_.string(), true, nullptr);
    meta->parsed_error_file_pattern =
        proc.ParseFilePathPattern_(err_pattern, dir_.string(), false, nullptr);
    proc.m_meta_ = std::move(meta);

    pid_t pid = fork();
    ASSERT_NE(pid, -1);
    if (pid == 0) {
      if (proc.SetChildProcBatchFd_() != CraneErrCode::SUCCESS) _exit(2);
      constexpr char kOut[] = "stdout-line\n";
      constexpr char kErr[] = "stderr-line\n";
      if (write(STDOUT_FILENO, kOut, sizeof(kOut) - 1) != sizeof(kOut) - 1) {
        _exit(3);
      }
      if (write(STDERR_FILENO, kErr, sizeof(kErr) - 1) != sizeof(kErr) - 1) {
        _exit(4);
      }
      _exit(0);
    }
    int status = 0;
    ASSERT_EQ(waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
  }

  std::string ExpandPattern(const StepToSupv& spec,
                            const std::string& pattern) {
    StepInstance step(spec);
    ProcInstance proc(&step, 0);
    return proc.ParseFilePathPattern_(pattern, dir_.string(), true, nullptr);
  }

  std::string ReadAll(const std::filesystem::path& path) {
    std::ifstream in(path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  }

  job_id_t original_job_id_{};
  std::string original_node_;
  bool original_slurm_env_{};
  EnvMap original_job_env_;
  std::filesystem::path dir_;
};

TEST_F(BatchIoFdTest, ExpandedMatchingOutputAndErrorShareDescriptor) {
  RunChildBatchIo("slurm-%05j.out", "slurm-%j.out", false);
  EXPECT_EQ(ReadAll(dir_ / "slurm-12345.out"), "stdout-line\nstderr-line\n");
}

TEST_F(BatchIoFdTest, DistinctExpandedOutputAndErrorStaySeparate) {
  RunChildBatchIo("slurm-%05j.out", "slurm-%j.err", false);
  EXPECT_EQ(ReadAll(dir_ / "slurm-12345.out"), "stdout-line\n");
  EXPECT_EQ(ReadAll(dir_ / "slurm-12345.err"), "stderr-line\n");
}

TEST_F(BatchIoFdTest, ExpandsArrayBucketAndRestartCountTokens) {
  StepToSupv array_spec;
  array_spec.set_type(crane::grpc::Batch);
  array_spec.set_step_type(crane::grpc::PRIMARY);
  array_spec.set_cwd(dir_.string());
  array_spec.add_nodelist(g_config.CranedIdOfThisNode);
  array_spec.mutable_array_task()->set_array_job_id(500);
  array_spec.mutable_array_task()->set_task_id(17);
  array_spec.set_requeue_count(3);

  EXPECT_EQ(ExpandPattern(array_spec, "logs/%b/%02b-%r-%02r.out"),
            (dir_ / "logs/7/07-3-03.out").string());

  // Non-array jobs use Slurm's NO_VAL sentinel (UINT32_MAX - 1), whose mod-10
  // bucket is 4.
  StepToSupv plain_spec;
  plain_spec.set_type(crane::grpc::Batch);
  plain_spec.set_step_type(crane::grpc::PRIMARY);
  plain_spec.set_cwd(dir_.string());
  plain_spec.add_nodelist(g_config.CranedIdOfThisNode);
  plain_spec.set_requeue_count(0);

  EXPECT_EQ(ExpandPattern(plain_spec, "run-%b-%02b-%r.out"),
            (dir_ / "run-4-04-0.out").string());
}

TEST_F(BatchIoFdTest, InjectsSlurmRestartCountWhenSlurmEnvEnabled) {
  g_config.JobEnv.clear();

  StepToSupv spec;
  spec.set_type(crane::grpc::Batch);
  spec.set_step_type(crane::grpc::PRIMARY);
  spec.set_cwd(dir_.string());
  spec.add_nodelist(g_config.CranedIdOfThisNode);
  spec.set_requeue_count(0);

  g_config.EnableSlurmCompatibleEnv = true;
  {
    StepInstance step(spec);
    const auto env = step.GetStepProcessEnv();
    ASSERT_TRUE(env.contains("SLURM_RESTART_COUNT"));
    EXPECT_EQ(env.at("SLURM_RESTART_COUNT"), "0");
  }

  spec.set_requeue_count(2);
  (*spec.mutable_env())["SLURM_RESTART_COUNT"] = "99";
  {
    StepInstance step(spec);
    const auto env = step.GetStepProcessEnv();
    ASSERT_TRUE(env.contains("SLURM_RESTART_COUNT"));
    EXPECT_EQ(env.at("SLURM_RESTART_COUNT"), "2");
  }

  g_config.EnableSlurmCompatibleEnv = false;
  spec.mutable_env()->erase("SLURM_RESTART_COUNT");
  {
    StepInstance step(spec);
    const auto env = step.GetStepProcessEnv();
    EXPECT_FALSE(env.contains("SLURM_RESTART_COUNT"));
  }
}

class ProcExecArgvTest : public ::testing::Test {
 protected:
  static std::vector<std::string> BuildArgv(
      const StepToSupv& spec, const std::filesystem::path& script_path) {
    StepInstance step(spec);
    step.script_path = script_path;
    ProcInstance proc(&step, 0);
    return proc.GetChildProcExecArgv_();
  }
};

TEST_F(ProcExecArgvTest, UnifiesBatchAndCrunInvocationAndPreservesArguments) {
  StepToSupv batch_no_args;
  batch_no_args.set_type(crane::grpc::Batch);
  batch_no_args.set_step_type(crane::grpc::PRIMARY);
  EXPECT_EQ(BuildArgv(batch_no_args, "/tmp/Crane-1.0.sh"),
            (std::vector<std::string>{"/bin/bash", "-c", "\"$@\"", "/bin/bash",
                                      "/tmp/Crane-1.0.sh"}));

  StepToSupv batch_with_args;
  batch_with_args.set_type(crane::grpc::Batch);
  batch_with_args.set_step_type(crane::grpc::PRIMARY);
  batch_with_args.set_get_user_env(true);
  batch_with_args.mutable_batch_meta()->add_arguments("");
  batch_with_args.mutable_batch_meta()->add_arguments("two words");
  batch_with_args.mutable_batch_meta()->add_arguments("--flag");
  EXPECT_EQ(
      BuildArgv(batch_with_args, "/tmp/dir with space/Crane-2.0.sh"),
      (std::vector<std::string>{"/bin/bash", "--login", "-c", "\"$@\"",
                                "/bin/bash", "/tmp/dir with space/Crane-2.0.sh",
                                "", "two words", "--flag"}));

  StepToSupv crun_step;
  crun_step.set_type(crane::grpc::Interactive);
  crun_step.set_step_type(crane::grpc::COMMON);
  EXPECT_EQ(BuildArgv(crun_step, "/tmp/Crane-3.1.sh"),
            (std::vector<std::string>{"/bin/bash", "-c", "\"$@\"", "/bin/bash",
                                      "/tmp/Crane-3.1.sh"}));
}

}  // namespace Craned::Supervisor
