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
  bool HasStartedTasks() const {
    return client.m_has_started_tasks_.load(std::memory_order::acquire);
  }
  void PushNormalStderr(std::string_view text) {
    auto raw = std::make_unique<char[]>(text.size());
    std::memcpy(raw.get(), text.data(), text.size());
    client.TaskErrOutPutForward(std::move(raw), text.size());
  }
  void PushStdout(task_id_t task_id, size_t len, char fill,
                  bool enforce_queue_limit = true) {
    auto raw = std::make_unique<char[]>(len);
    std::memset(raw.get(), fill, len);
    client.TaskOutPutForward(task_id, std::move(raw), len, enforce_queue_limit);
  }
  size_t OutputQueueBytes() const {
    return client.m_output_queue_bytes_.load(std::memory_order::relaxed);
  }
  std::pair<size_t, size_t> DequeueStdoutChunkCounts() {
    size_t startup_seen = 0;
    size_t runtime_seen = 0;
    CforedClient::FwdRequest req{.data = CforedClient::TaskFinishStatus{}};
    while (client.m_task_fwd_req_queue_.try_dequeue(req)) {
      EXPECT_EQ(req.type, crane::grpc::StreamStepIORequest::TASK_OUTPUT);
      const auto& io = std::get<CforedClient::IOFwdRequest>(req.data);
      if (io.counts_toward_queue_limit) {
        client.m_output_queue_bytes_.fetch_sub(io.len,
                                               std::memory_order::relaxed);
        ++runtime_seen;
      } else {
        ++startup_seen;
      }
    }
    return {startup_seen, runtime_seen};
  }
  struct QueuedErrOutput {
    bool is_stdout{false};
    bool is_startup_diagnostic{false};
    std::string data;
  };
  std::vector<QueuedErrOutput> DequeueErrOutputs() {
    std::vector<QueuedErrOutput> out;
    CforedClient::FwdRequest req{.data = CforedClient::TaskFinishStatus{}};
    while (client.m_task_fwd_req_queue_.try_dequeue(req)) {
      EXPECT_EQ(req.type, crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT);
      const auto& io = std::get<CforedClient::IOFwdRequest>(req.data);
      out.push_back(QueuedErrOutput{
          .is_stdout = io.is_stdout,
          .is_startup_diagnostic = io.is_startup_diagnostic,
          .data = std::string(io.data.get(), io.len),
      });
    }
    return out;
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

TEST_F(CforedExitTest, StartupDiagnosticTaggedSeparatelyFromNormalStderr) {
  EXPECT_TRUE(HasStartedTasks());
  client.SetHasStartedTasks(false);
  EXPECT_FALSE(HasStartedTasks());

  client.TaskStartupDiagnosticForward("[Subprocess] Error: synthetic cwd\n");
  PushNormalStderr("plain\n");

  const auto outputs = DequeueErrOutputs();
  ASSERT_EQ(outputs.size(), 2U);
  EXPECT_FALSE(outputs[0].is_stdout);
  EXPECT_TRUE(outputs[0].is_startup_diagnostic);
  EXPECT_EQ(outputs[0].data, "[Subprocess] Error: synthetic cwd\n");

  EXPECT_FALSE(outputs[1].is_stdout);
  EXPECT_FALSE(outputs[1].is_startup_diagnostic);
  EXPECT_EQ(outputs[1].data, "plain\n");
}

TEST_F(CforedExitTest,
       StartupOutputExemptFromRuntimeQueueCapWithoutDisablingIt) {
  constexpr size_t kChunk = 64U * 1024U;
  // Uncounted startup chunks exceeding kMaxOutputQueueBytes (10 MiB) must all
  // enqueue without consuming the runtime queue budget.
  constexpr size_t kStartupChunks = 176U;  // 11 MiB
  for (size_t i = 0; i < kStartupChunks; ++i) {
    PushStdout(0, kChunk, 's', /*enforce_queue_limit=*/false);
  }
  EXPECT_EQ(OutputQueueBytes(), 0U);

  // Runtime output still enforces kMaxOutputQueueBytes (10 MiB) strictly.
  constexpr size_t kRuntimeCapChunks = kMaxOutputQueueBytes / kChunk;
  for (size_t i = 0; i < kRuntimeCapChunks + 2U; ++i) {
    PushStdout(0, kChunk, 'r');
  }
  EXPECT_EQ(OutputQueueBytes(), kMaxOutputQueueBytes);

  const auto [startup_seen, runtime_seen] = DequeueStdoutChunkCounts();
  EXPECT_EQ(startup_seen, kStartupChunks);
  EXPECT_EQ(runtime_seen, kRuntimeCapChunks);
  EXPECT_EQ(OutputQueueBytes(), 0U);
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

class FakeTaskCgroup final : public Common::CgroupInterface {
 public:
  explicit FakeTaskCgroup(const std::string& name = "fake-task-cg")
      : Common::CgroupInterface(name, nullptr) {}

  bool SetCpuCoreLimit(double) override { return true; }
  bool SetCpuShares(uint64_t) override { return true; }
  bool SetCpuSet(const std::unordered_set<uint32_t>&) override { return true; }
  bool SetCpusetMems(const std::string&) override { return true; }
  bool SetMemoryLimitBytes(uint64_t) override { return true; }
  bool SetMemorySwLimitBytes(uint64_t) override { return true; }
  bool SetMemorySoftLimitBytes(uint64_t) override { return true; }
  bool SetBlockioWeight(uint64_t) override { return true; }
  bool SetDeviceAccess(const std::unordered_set<SlotId>&, bool, bool,
                       bool) override {
    return true;
  }
  bool KillAllProcesses(int) override { return true; }
  bool Empty() override { return true; }
  void Destroy() override {}
  bool MigrateProcIn(pid_t) override { return migrate_ok; }

  bool migrate_ok{true};
};

class ProcStartupFailureTest : public ::testing::Test {
 protected:
  void SetUp() override {
    old_job_id_ = g_config.JobId;
    old_step_id_ = g_config.StepId;
    old_node_id_ = g_config.CranedIdOfThisNode;
    old_job_env_ = g_config.JobEnv;
    old_hooks_ = g_config.JobLifecycleHook;

    g_config.JobId = 777;
    g_config.StepId = 1;
    g_config.CranedIdOfThisNode = "crnd1";
    g_config.JobEnv.clear();
    g_config.JobLifecycleHook.TaskPrologs.clear();

    std::string pattern = "/tmp/crane-proc-startup-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    tmp_dir_ = pattern;
  }

  void TearDown() override {
    if (!tmp_dir_.empty()) std::filesystem::remove_all(tmp_dir_);
    g_config.JobId = old_job_id_;
    g_config.StepId = old_step_id_;
    g_config.CranedIdOfThisNode = old_node_id_;
    g_config.JobEnv = old_job_env_;
    g_config.JobLifecycleHook = old_hooks_;
  }

  std::filesystem::path CreateBatchScript(std::string_view content) {
    auto script = tmp_dir_ / "job.sh";
    std::ofstream out(script);
    out << content;
    out.close();
    EXPECT_EQ(chmod(script.c_str(), 0755), 0);
    return script;
  }

  std::unique_ptr<StepInstance> MakeBatchStep(const std::string& cwd,
                                              const std::string& out_pattern,
                                              const std::string& err_pattern,
                                              const std::string& script_path,
                                              bool open_mode_append = false,
                                              uid_t uid = geteuid(),
                                              gid_t gid = getegid()) {
    StepToSupv spec;
    spec.set_job_id(g_config.JobId);
    spec.set_step_id(g_config.StepId);
    spec.set_type(crane::grpc::Batch);
    spec.set_step_type(crane::grpc::PRIMARY);
    spec.set_uid(uid);
    spec.add_gids(gid);
    spec.set_cwd(cwd);
    spec.add_nodelist(g_config.CranedIdOfThisNode);
    spec.add_task_node_list(0);
    (*spec.mutable_task_res_map())[0];
    spec.mutable_io_meta()->set_open_mode_append(open_mode_append);
    if (!out_pattern.empty())
      spec.mutable_io_meta()->set_output_file_pattern(out_pattern);
    if (!err_pattern.empty())
      spec.mutable_io_meta()->set_error_file_pattern(err_pattern);

    auto step = std::make_unique<StepInstance>(spec);
    step->pwd.Init(uid);
    step->gids = {gid};
    step->script_path = script_path;
    return step;
  }

  void PrepareBatchProc(ProcInstance* proc) {
    auto meta = std::make_unique<BatchInstanceMeta>();
    meta->parsed_output_file_pattern = proc->ParseFilePathPattern_(
        proc->GetParentStep().io_meta().output_file_pattern(),
        proc->GetParentStep().cwd(), true, nullptr);
    meta->parsed_error_file_pattern = proc->ParseFilePathPattern_(
        proc->GetParentStep().io_meta().error_file_pattern(),
        proc->GetParentStep().cwd(), false, nullptr);
    meta->parsed_input_file_pattern = proc->ParseFilePathPattern_(
        proc->GetParentStep().io_meta().input_file_pattern(),
        proc->GetParentStep().cwd(), false, nullptr);
    proc->m_meta_ = std::move(meta);
    proc->m_executable_ = proc->m_parent_step_inst_->script_path->string();
    proc->m_task_cg_ = std::make_unique<FakeTaskCgroup>();
  }

  std::unique_ptr<StepInstance> MakeCrunStep(
      const std::string& cwd, const std::string& out_pattern,
      const std::string& err_pattern, const std::string& script_path,
      bool open_mode_append = false, uid_t uid = geteuid(),
      gid_t gid = getegid(), step_id_t step_id = 2,
      const std::string& task_prolog = "") {
    StepToSupv spec;
    spec.set_job_id(g_config.JobId);
    spec.set_step_id(step_id);
    spec.set_type(crane::grpc::Interactive);
    spec.set_step_type(crane::grpc::COMMON);
    spec.mutable_interactive_meta()->set_interactive_type(crane::grpc::Crun);
    spec.set_uid(uid);
    spec.add_gids(gid);
    spec.set_cwd(cwd);
    if (!task_prolog.empty()) spec.set_task_prolog(task_prolog);
    spec.add_nodelist(g_config.CranedIdOfThisNode);
    spec.add_task_node_list(0);
    (*spec.mutable_task_res_map())[0];
    spec.mutable_io_meta()->set_open_mode_append(open_mode_append);
    spec.mutable_io_meta()->set_output_file_pattern(out_pattern);
    spec.mutable_io_meta()->set_input_file_pattern(kCrunFwdNONE);
    spec.mutable_io_meta()->set_error_file_pattern(err_pattern);

    auto step = std::make_unique<StepInstance>(spec);
    step->pwd.Init(uid);
    step->gids = {gid};
    step->script_path = script_path;
    return step;
  }

  void PrepareCrunProc(ProcInstance* proc) {
    auto meta = std::make_unique<CrunInstanceMeta>();
    {
      auto [path, fwd] = proc->CrunParseFilePattern_(
          proc->GetParentStep().io_meta().output_file_pattern());
      meta->fwd_stdout = fwd;
      meta->parsed_output_file_pattern = path;
    }
    {
      auto [path, fwd] = proc->CrunParseFilePattern_(
          proc->GetParentStep().io_meta().input_file_pattern());
      meta->fwd_stdin = fwd;
      meta->parsed_input_file_pattern = path;
    }
    {
      auto [path, fwd] = proc->CrunParseFilePattern_(
          proc->GetParentStep().io_meta().error_file_pattern());
      meta->fwd_stderr = fwd;
      meta->parsed_error_file_pattern = path;
    }
    proc->m_meta_ = std::move(meta);
    proc->m_executable_ = proc->m_parent_step_inst_->script_path->string();
    proc->m_task_cg_ = std::make_unique<FakeTaskCgroup>();
  }

  static void SetFailingCpuAffinity(ProcInstance* proc) {
    ProcInstance::CpuAffinityState affinity;
    affinity.bind = true;
    affinity.requested = {0UL};
    affinity.effective = {0UL};
    proc->m_cpu_affinity_ = std::move(affinity);
  }

  static void ReapChild(ProcInstance* proc) {
    auto exec_id = proc->GetExecId();
    if (!exec_id.has_value()) return;
    const pid_t pid = std::get<pid_t>(*exec_id);
    int wstatus = 0;
    ASSERT_EQ(waitpid(pid, &wstatus, 0), pid);
    proc->HandleSigchld(pid, wstatus);
  }

  static std::string ReadFile(const std::filesystem::path& path) {
    std::ifstream in(path);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  }

  std::filesystem::path CreateNamedScript(const std::string& filename,
                                          const std::string& body) const {
    auto script = tmp_dir_ / filename;
    std::ofstream out(script);
    out << body;
    out.close();
    EXPECT_EQ(chmod(script.c_str(), 0755), 0);
    return script;
  }

  static void SetExecShellPath(ProcInstance* proc, std::string path) {
    proc->m_exec_shell_path_ = std::move(path);
  }

  struct CforedIoEntry {
    decltype(CforedClient::FwdRequest::type) type;
    bool is_startup_diagnostic{false};
    task_id_t task_id{0};
    std::string data;
  };

  static std::vector<CforedIoEntry> DequeueAllCforedOutputs(
      CforedClient* cfored) {
    std::vector<CforedIoEntry> result;
    CforedClient::FwdRequest req{.data = CforedClient::TaskFinishStatus{}};
    while (cfored->m_task_fwd_req_queue_.try_dequeue(req)) {
      if (req.type != crane::grpc::StreamStepIORequest::TASK_OUTPUT &&
          req.type != crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT) {
        continue;
      }
      const auto& io = std::get<CforedClient::IOFwdRequest>(req.data);
      if (io.is_stdout && io.counts_toward_queue_limit) {
        cfored->m_output_queue_bytes_.fetch_sub(io.len,
                                                std::memory_order::relaxed);
      }
      result.push_back(CforedIoEntry{
          .type = req.type,
          .is_startup_diagnostic = io.is_startup_diagnostic,
          .task_id = io.task_id,
          .data = std::string(io.data.get(), io.len),
      });
    }
    return result;
  }

  static std::vector<std::pair<bool, std::string>> DequeueCforedErrOutputs(
      CforedClient* cfored) {
    std::vector<std::pair<bool, std::string>> result;
    for (const auto& entry : DequeueAllCforedOutputs(cfored)) {
      if (entry.type != crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT)
        continue;
      result.emplace_back(entry.is_startup_diagnostic, entry.data);
    }
    return result;
  }

  static size_t OutputQueueBytes(const CforedClient* cfored) {
    return cfored->m_output_queue_bytes_.load(std::memory_order::relaxed);
  }

  static void ClearCforedFwdMetaForTest(CforedClient* cfored) {
    cfored->m_stopped_ = true;
    if (cfored->m_ev_thread_.joinable()) cfored->m_ev_thread_.join();
    absl::MutexLock lock(&cfored->m_mtx_);
    for (auto& [tid, meta] : cfored->m_fwd_meta_map) {
      if (meta.stdout_read != -1) close(std::exchange(meta.stdout_read, -1));
      if (meta.stderr_read != -1) close(std::exchange(meta.stderr_read, -1));
      if (meta.stdin_write != -1) close(std::exchange(meta.stdin_write, -1));
    }
    cfored->m_fwd_meta_map.clear();
  }

  job_id_t old_job_id_{};
  step_id_t old_step_id_{};
  std::string old_node_id_;
  EnvMap old_job_env_;
  decltype(g_config.JobLifecycleHook) old_hooks_;
  std::filesystem::path tmp_dir_;
};

TEST_F(ProcStartupFailureTest,
       MissingWorkdirPreservesCodeAndAvoidsSideEffects) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto missing_cwd = tmp_dir_ / "missing_workdir";
  auto step = MakeBatchStep(missing_cwd.string(), "", "", script.string());
  ProcInstance proc(step.get(), 0);
  PrepareBatchProc(&proc);

  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);

  const auto* fi = proc.GetFinalInfo();
  EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
  EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
            ExitCode::EC_SPAWN_FAILED);
  ASSERT_TRUE(fi->reason.has_value());
  EXPECT_NE(fi->reason->find("Failed to change working directory"),
            std::string::npos)
      << *fi->reason;
  EXPECT_NE(fi->reason->find(missing_cwd.string()), std::string::npos)
      << *fi->reason;
  // Must not create the missing directory or a file at the missing path.
  EXPECT_FALSE(std::filesystem::exists(missing_cwd));
}

TEST_F(ProcStartupFailureTest,
       MissingWorkdirWritesDiagnosticToConfiguredStderr) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto missing_cwd = tmp_dir_ / "missing_workdir";
  const auto err_file = tmp_dir_ / "configured.err";
  auto step = MakeBatchStep(missing_cwd.string(), "", err_file.string(),
                            script.string());
  ProcInstance proc(step.get(), 0);
  PrepareBatchProc(&proc);

  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);

  const auto* fi = proc.GetFinalInfo();
  EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
  EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
            ExitCode::EC_SPAWN_FAILED);
  ASSERT_TRUE(fi->reason.has_value());
  EXPECT_NE(fi->reason->find("Failed to change working directory"),
            std::string::npos);

  ASSERT_TRUE(std::filesystem::exists(err_file));
  const std::string err_text = ReadFile(err_file);
  EXPECT_NE(
      err_text.find("[Subprocess] Error: Failed to change working directory"),
      std::string::npos)
      << err_text;
  EXPECT_FALSE(std::filesystem::exists(missing_cwd));
}

TEST_F(ProcStartupFailureTest, MissingOutputDirReportsReasonAndWritesStderr) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto missing_out_dir = tmp_dir_ / "missing_out_dir";
  const auto out_file = missing_out_dir / "job.out";
  const auto err_file = tmp_dir_ / "job.err";
  auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                            err_file.string(), script.string());
  ProcInstance proc(step.get(), 0);
  PrepareBatchProc(&proc);

  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);

  const auto* fi = proc.GetFinalInfo();
  EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
  EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
            ExitCode::EC_SPAWN_FAILED);
  ASSERT_TRUE(fi->reason.has_value());
  EXPECT_NE(fi->reason->find("Failed to open output file"), std::string::npos)
      << *fi->reason;
  EXPECT_NE(fi->reason->find(out_file.string()), std::string::npos);
  EXPECT_FALSE(std::filesystem::exists(missing_out_dir));

  ASSERT_TRUE(std::filesystem::exists(err_file));
  const std::string err_text = ReadFile(err_file);
  EXPECT_NE(err_text.find("[Subprocess] Error: Failed to open output file"),
            std::string::npos)
      << err_text;
}

TEST_F(ProcStartupFailureTest, MissingStderrDirDoesNotCreateOrPolluteStdout) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto out_file = tmp_dir_ / "job.out";
  const auto missing_err_dir = tmp_dir_ / "missing_err_dir";
  const auto err_file = missing_err_dir / "job.err";
  auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                            err_file.string(), script.string());
  ProcInstance proc(step.get(), 0);
  PrepareBatchProc(&proc);

  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);

  const auto* fi = proc.GetFinalInfo();
  EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
  EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
            ExitCode::EC_SPAWN_FAILED);
  ASSERT_TRUE(fi->reason.has_value());
  EXPECT_NE(fi->reason->find("Failed to open error file"), std::string::npos)
      << *fi->reason;
  EXPECT_FALSE(std::filesystem::exists(missing_err_dir));
  EXPECT_FALSE(std::filesystem::exists(out_file));
}

TEST_F(ProcStartupFailureTest, NormalBatchJobSucceedsWithoutDiagnosticNoise) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\nprintf 'hello-normal\\n'\n");
  const auto out_file = tmp_dir_ / "ok.out";
  const auto err_file = tmp_dir_ / "ok.err";
  auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                            err_file.string(), script.string());
  ProcInstance proc(step.get(), 0);
  PrepareBatchProc(&proc);

  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);

  const auto* fi = proc.GetFinalInfo();
  EXPECT_EQ(fi->cause, TaskFinalizeCause::NORMAL);
  EXPECT_FALSE(fi->reason.has_value());
  ASSERT_TRUE(fi->raw_exit.has_value());
  EXPECT_FALSE(fi->raw_exit->is_terminated_by_signal);
  EXPECT_EQ(fi->raw_exit->value, 0U);
  EXPECT_EQ(ReadFile(out_file), "hello-normal\n");
  EXPECT_EQ(ReadFile(err_file), "");
}

TEST_F(ProcStartupFailureTest, MissingWorkdirPreservesExistingStdoutAndStderr) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto missing_cwd = tmp_dir_ / "missing_workdir";

  // 1. Without separate -e, existing absolute -o content must remain intact
  //    (not truncated or overwritten by diagnostics).
  const auto existing_out = tmp_dir_ / "existing.out";
  {
    std::ofstream out(existing_out);
    out << "prior-stdout-content\n";
  }
  {
    auto step = MakeBatchStep(missing_cwd.string(), existing_out.string(), "",
                              script.string(), /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(ReadFile(existing_out), "prior-stdout-content\n");
    EXPECT_FALSE(std::filesystem::exists(missing_cwd));
  }

  // 2. With separate existing -e, both existing -o and -e contents remain
  //    intact and -e receives the appended diagnostic line.
  const auto existing_err = tmp_dir_ / "existing.err";
  {
    std::ofstream err(existing_err);
    err << "prior-stderr-content\n";
  }
  {
    auto step = MakeBatchStep(missing_cwd.string(), existing_out.string(),
                              existing_err.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(ReadFile(existing_out), "prior-stdout-content\n");
    const std::string err_text = ReadFile(existing_err);
    EXPECT_TRUE(err_text.starts_with("prior-stderr-content\n")) << err_text;
    EXPECT_NE(
        err_text.find("[Subprocess] Error: Failed to change working directory"),
        std::string::npos)
        << err_text;
    EXPECT_FALSE(std::filesystem::exists(missing_cwd));
  }
}

TEST_F(ProcStartupFailureTest,
       MissingOutputDirPreservesExistingStderrAndWriteOnlyTargetWorks) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\nprintf 'ok-run\\n'\n");

  // Existing stderr must not be truncated when opening -o fails in default
  // truncate mode.
  const auto missing_out = tmp_dir_ / "no_such_dir" / "job.out";
  const auto existing_err = tmp_dir_ / "existing_keep.err";
  {
    std::ofstream err(existing_err);
    err << "keep-existing-err\n";
  }
  {
    auto step = MakeBatchStep(tmp_dir_.string(), missing_out.string(),
                              existing_err.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    const std::string err_text = ReadFile(existing_err);
    EXPECT_TRUE(err_text.starts_with("keep-existing-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to open output file"),
              std::string::npos)
        << err_text;
    EXPECT_FALSE(std::filesystem::exists(missing_out.parent_path()));
  }

  // Normal success path preserves both truncate (default) and append open
  // modes.
  const auto out_file = tmp_dir_ / "mode.out";
  const auto err_file = tmp_dir_ / "mode.err";
  {
    std::ofstream out(out_file);
    out << "stale-out\n";
    std::ofstream err(err_file);
    err << "stale-err\n";
  }
  {
    auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                              err_file.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);
    EXPECT_EQ(ReadFile(out_file), "ok-run\n");
    EXPECT_EQ(ReadFile(err_file), "");
  }
  {
    auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                              err_file.string(), script.string(),
                              /*open_mode_append=*/true);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);
    EXPECT_EQ(ReadFile(out_file), "ok-run\nok-run\n");
  }

  // Write-only (0200) stderr target succeeds under non-root DAC enforcement.
  if (struct passwd* pw = getpwnam("nobody"); pw != nullptr) {
    const auto wo_dir = tmp_dir_ / "wo_dir";
    ASSERT_TRUE(std::filesystem::create_directories(wo_dir));
    ASSERT_EQ(chmod(tmp_dir_.c_str(), 0755), 0);
    ASSERT_EQ(chown(wo_dir.c_str(), pw->pw_uid, pw->pw_gid), 0);
    const auto wo_script = wo_dir / "job.sh";
    {
      std::ofstream s(wo_script);
      s << "#!/bin/sh\nprintf 'wo-ok\\n'\n";
    }
    ASSERT_EQ(chmod(wo_script.c_str(), 0755), 0);
    ASSERT_EQ(chown(wo_script.c_str(), pw->pw_uid, pw->pw_gid), 0);
    const auto wo_out = wo_dir / "wo.out";
    const auto wo_err = wo_dir / "wo.err";
    {
      std::ofstream e(wo_err);
      e << "old\n";
    }
    ASSERT_EQ(chown(wo_err.c_str(), pw->pw_uid, pw->pw_gid), 0);
    ASSERT_EQ(chmod(wo_err.c_str(), 0200), 0);

    auto step = MakeBatchStep(wo_dir.string(), wo_out.string(), wo_err.string(),
                              wo_script.string(), /*open_mode_append=*/false,
                              pw->pw_uid, pw->pw_gid);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL)
        << proc.GetFinalInfo()->reason.value_or("");
    EXPECT_EQ(ReadFile(wo_out), "wo-ok\n");
    ASSERT_EQ(chmod(wo_err.c_str(), 0644), 0);
    EXPECT_EQ(ReadFile(wo_err), "");
  }
}

TEST_F(ProcStartupFailureTest,
       CrunLocalOutputFailureWritesSeparateStderrAndAvoidsStdoutCreation) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");

  // 1. Missing local stdout parent dir + valid existing separate local stderr:
  //    preserves existing stderr and appends diagnostic in the dropped child.
  const auto existing_err = tmp_dir_ / "crun_err.%t";
  const auto existing_err_resolved = tmp_dir_ / "crun_err.0";
  {
    std::ofstream err(existing_err_resolved);
    err << "prior-crun-err\n";
  }
  {
    auto step = MakeCrunStep(
        tmp_dir_.string(), (tmp_dir_ / "no_such_crun_out" / "out.%t").string(),
        existing_err.string(), script.string(), /*open_mode_append=*/false,
        geteuid(), getegid(), /*step_id=*/2);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("Failed to open output file"),
              std::string::npos);
    const std::string err_text = ReadFile(existing_err_resolved);
    EXPECT_TRUE(err_text.starts_with("prior-crun-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to open output file"),
              std::string::npos)
        << err_text;
    EXPECT_FALSE(std::filesystem::exists(tmp_dir_ / "no_such_crun_out"));
  }

  // 2. Valid local stdout + missing local stderr parent dir: stderr fails first
  //    so stdout file is never created.
  const auto crun_out = tmp_dir_ / "should_not_create.%t";
  const auto crun_out_resolved = tmp_dir_ / "should_not_create.0";
  {
    auto step = MakeCrunStep(
        tmp_dir_.string(), crun_out.string(),
        (tmp_dir_ / "no_such_crun_err" / "err.%t").string(), script.string(),
        /*open_mode_append=*/false, geteuid(), getegid(), /*step_id=*/3);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("Failed to open error file"),
              std::string::npos);
    EXPECT_FALSE(std::filesystem::exists(crun_out_resolved));
  }

  // 3. Missing cwd with an absolute local stdout path must fail chdir before
  //    opening stdout so no empty stdout file is created and existing content
  //    is preserved.
  const auto missing_cwd = tmp_dir_ / "missing_crun_cwd";
  const auto abs_out = tmp_dir_ / "abs_crun_out.%t";
  const auto abs_out_resolved = tmp_dir_ / "abs_crun_out.0";
  {
    auto step = MakeCrunStep(missing_cwd.string(), abs_out.string(),
                             kCrunFwdNONE, script.string(),
                             /*open_mode_append=*/false, geteuid(), getegid(),
                             /*step_id=*/4);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(
        proc.GetFinalInfo()->reason->find("Failed to change working directory"),
        std::string::npos);
    EXPECT_FALSE(std::filesystem::exists(abs_out_resolved));
  }
}

TEST_F(ProcStartupFailureTest, CrunLocalMissingOutputDirRecordsReason) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto missing_out = (tmp_dir_ / "no_such_crun_dir" / "out.%t").string();
  auto step = MakeCrunStep(tmp_dir_.string(), missing_out, kCrunFwdNONE,
                           script.string(), /*open_mode_append=*/true);

  ProcInstance proc(step.get(), 0);
  PrepareCrunProc(&proc);
  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);
  EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
  ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
  EXPECT_NE(proc.GetFinalInfo()->reason->find("Failed to open output file"),
            std::string::npos)
      << *proc.GetFinalInfo()->reason;
  EXPECT_NE(proc.GetFinalInfo()->reason->find("out.0"), std::string::npos);
}

TEST_F(ProcStartupFailureTest,
       CrunNormalLocalOutputUsesJobUserOwnershipAndModes) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  struct passwd* pw = getpwnam("nobody");
  if (pw == nullptr) GTEST_SKIP() << "Requires nobody user";

  const auto user_dir = tmp_dir_ / "crun_user_dir";
  ASSERT_TRUE(std::filesystem::create_directories(user_dir));
  ASSERT_EQ(chmod(tmp_dir_.c_str(), 0755), 0);
  ASSERT_EQ(chown(user_dir.c_str(), pw->pw_uid, pw->pw_gid), 0);

  const auto user_script = user_dir / "run.sh";
  {
    std::ofstream s(user_script);
    s << "#!/bin/sh\nprintf 'crun-out\\n'\nprintf 'crun-err\\n' >&2\n";
  }
  ASSERT_EQ(chmod(user_script.c_str(), 0755), 0);
  ASSERT_EQ(chown(user_script.c_str(), pw->pw_uid, pw->pw_gid), 0);

  const auto out_pat = (user_dir / "job_out.%t").string();
  const auto err_pat = (user_dir / "job_err.%t").string();
  const auto out_file = user_dir / "job_out.0";
  const auto err_file = user_dir / "job_err.0";

  // 1. Normal execution creates stdout/stderr owned by the job user.
  {
    auto step =
        MakeCrunStep(user_dir.string(), out_pat, err_pat, user_script.string(),
                     /*open_mode_append=*/false, pw->pw_uid, pw->pw_gid);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL)
        << proc.GetFinalInfo()->reason.value_or("");
    EXPECT_EQ(ReadFile(out_file), "crun-out\n");
    EXPECT_EQ(ReadFile(err_file), "crun-err\n");

    struct stat out_st{};
    struct stat err_st{};
    ASSERT_EQ(stat(out_file.c_str(), &out_st), 0);
    ASSERT_EQ(stat(err_file.c_str(), &err_st), 0);
    EXPECT_EQ(out_st.st_uid, pw->pw_uid);
    EXPECT_EQ(out_st.st_gid, pw->pw_gid);
    EXPECT_EQ(err_st.st_uid, pw->pw_uid);
    EXPECT_EQ(err_st.st_gid, pw->pw_gid);
  }

  // 2. Append mode preserves prior content and appends new output; write-only
  //    (0200) user-owned stderr works under job-user DAC.
  ASSERT_EQ(chmod(err_file.c_str(), 0200), 0);
  {
    auto step =
        MakeCrunStep(user_dir.string(), out_pat, err_pat, user_script.string(),
                     /*open_mode_append=*/true, pw->pw_uid, pw->pw_gid);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL)
        << proc.GetFinalInfo()->reason.value_or("");
    EXPECT_EQ(ReadFile(out_file), "crun-out\ncrun-out\n");
    ASSERT_EQ(chmod(err_file.c_str(), 0644), 0);
    EXPECT_EQ(ReadFile(err_file), "crun-err\ncrun-err\n");
  }

  // 3. Startup diagnostic on missing cwd is created/appended under the job
  //    user's UID/GID without touching existing stdout.
  const auto diag_err_pat = (user_dir / "diag_err.%t").string();
  const auto diag_err_file = user_dir / "diag_err.0";
  {
    auto step =
        MakeCrunStep((user_dir / "missing_cwd").string(), out_pat, diag_err_pat,
                     user_script.string(),
                     /*open_mode_append=*/false, pw->pw_uid, pw->pw_gid);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(ReadFile(out_file), "crun-out\ncrun-out\n");

    struct stat diag_st{};
    ASSERT_EQ(stat(diag_err_file.c_str(), &diag_st), 0);
    EXPECT_EQ(diag_st.st_uid, pw->pw_uid);
    EXPECT_EQ(diag_st.st_gid, pw->pw_gid);
    EXPECT_NE(ReadFile(diag_err_file)
                  .find("[Subprocess] Error: Failed to change working "
                        "directory"),
              std::string::npos);
  }
}

TEST_F(ProcStartupFailureTest,
       CpuAffinityFailurePreservesExistingStdoutAndStderr) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");

  // 1. Batch default truncate mode: CPU affinity failure must not truncate
  //    existing stdout or stderr, and appends diagnostic only to separate -e.
  const auto batch_out = tmp_dir_ / "affinity_batch.out";
  const auto batch_err = tmp_dir_ / "affinity_batch.err";
  {
    std::ofstream out(batch_out);
    out << "keep-batch-out\n";
    std::ofstream err(batch_err);
    err << "keep-batch-err\n";
  }
  {
    auto step = MakeBatchStep(tmp_dir_.string(), batch_out.string(),
                              batch_err.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    SetFailingCpuAffinity(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("CPU binding failed"),
              std::string::npos);
    EXPECT_EQ(ReadFile(batch_out), "keep-batch-out\n");
    const std::string err_text = ReadFile(batch_err);
    EXPECT_TRUE(err_text.starts_with("keep-batch-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: CPU binding failed"),
              std::string::npos)
        << err_text;
  }

  // 2. Batch without separate stderr: existing stdout stays untouched.
  {
    auto step = MakeBatchStep(tmp_dir_.string(), batch_out.string(), "",
                              script.string(), /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    SetFailingCpuAffinity(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(ReadFile(batch_out), "keep-batch-out\n");
  }

  // 3. Crun local output in truncate mode: CPU affinity failure preserves
  //    existing stdout and appends diagnostic to separate local stderr.
  const auto crun_out_pat = (tmp_dir_ / "affinity_crun.%t.out").string();
  const auto crun_err_pat = (tmp_dir_ / "affinity_crun.%t.err").string();
  const auto crun_out = tmp_dir_ / "affinity_crun.0.out";
  const auto crun_err = tmp_dir_ / "affinity_crun.0.err";
  {
    std::ofstream out(crun_out);
    out << "keep-crun-out\n";
    std::ofstream err(crun_err);
    err << "keep-crun-err\n";
  }
  {
    auto step = MakeCrunStep(tmp_dir_.string(), crun_out_pat, crun_err_pat,
                             script.string(), /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    SetFailingCpuAffinity(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("CPU binding failed"),
              std::string::npos);
    EXPECT_EQ(ReadFile(crun_out), "keep-crun-out\n");
    const std::string err_text = ReadFile(crun_err);
    EXPECT_TRUE(err_text.starts_with("keep-crun-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: CPU binding failed"),
              std::string::npos)
        << err_text;
  }
}

TEST_F(ProcStartupFailureTest,
       CrunForwardedStartupFailureEmitsOnlyTaggedStartupDiagnostic) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");
  const auto missing_cwd = tmp_dir_ / "missing_fwd_cwd";
  auto step = MakeCrunStep(missing_cwd.string(), kCrunFwdALL, kCrunFwdALL,
                           script.string(), /*open_mode_append=*/false);
  step->InitCforedClient();
  absl::Cleanup cleanup_cfored = [&] {
    if (auto* c = step->GetCforedClient(); c != nullptr) {
      ClearCforedFwdMetaForTest(c);
    }
  };

  ProcInstance proc(step.get(), 0);
  PrepareCrunProc(&proc);
  ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
  ReapChild(&proc);

  // Give libuv's pipe reader a brief window to surface any accidental raw
  // pipe writes from the child before shutting down CforedClient.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ClearCforedFwdMetaForTest(step->GetCforedClient());

  EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
  const auto err_outputs = DequeueCforedErrOutputs(step->GetCforedClient());
  ASSERT_EQ(err_outputs.size(), 1U);
  EXPECT_TRUE(err_outputs[0].first);
  EXPECT_NE(err_outputs[0].second.find(
                "[Subprocess] Error: Failed to change working directory"),
            std::string::npos)
      << err_outputs[0].second;
}

TEST_F(ProcStartupFailureTest,
       TaskPrologFailureReportsSpawnFailedAndPreservesOutputs) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateNamedScript(
      "task_prolog_job.sh",
      "#!/bin/sh\nprintf 'task:%s\\n' \"$CRANE_PROLOG_TEST\"\n");
  auto ok_prolog = CreateNamedScript(
      "ok_prolog.sh",
      "#!/bin/sh\nprintf 'export CRANE_PROLOG_TEST=hello_prolog\\n'\n"
      "printf 'print prolog-banner\\n'\n");
  auto fail_step_prolog =
      CreateNamedScript("fail_step_prolog.sh", "#!/bin/sh\nexit 9\n");
  auto fail_sys_prolog =
      CreateNamedScript("fail_sys_prolog.sh", "#!/bin/sh\nexit 7\n");

  g_config.JobLifecycleHook.MaxOutputSize = 8192;
  g_config.JobLifecycleHook.PrologTimeout = 10;

  // 1. Forwarded crun: succeeding system task prolog buffers print output, then
  //    failing step task prolog must report TASK_SPAWN_FAILED and emit ONLY the
  //    tagged startup diagnostic (zero normal stdout/stderr bytes).
  {
    g_config.JobLifecycleHook.TaskPrologs = {ok_prolog.string()};
    auto step =
        MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                     script.string(), /*open_mode_append=*/false, geteuid(),
                     getegid(), /*step_id=*/2, fail_step_prolog.string());
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ClearCforedFwdMetaForTest(step->GetCforedClient());

    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*proc.GetFinalInfo()),
              static_cast<uint32_t>(EXIT_FAILURE));
    const auto [crun_code, crun_sig] = TaskManager::ResolveCrunTaskExitStatus(
        *proc.GetFinalInfo(),
        TaskExitInfo{.pid = 1, .is_terminated_by_signal = true, .value = 9});
    EXPECT_EQ(crun_code, static_cast<uint32_t>(EXIT_FAILURE));
    EXPECT_FALSE(crun_sig);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(
        proc.GetFinalInfo()->reason->find("Failed to run step task prolog"),
        std::string::npos)
        << *proc.GetFinalInfo()->reason;

    const auto outputs = DequeueAllCforedOutputs(step->GetCforedClient());
    ASSERT_EQ(outputs.size(), 1U);
    EXPECT_EQ(outputs[0].type,
              crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT);
    EXPECT_TRUE(outputs[0].is_startup_diagnostic);
    EXPECT_NE(outputs[0].data.find(
                  "[Subprocess] Error: Failed to run step task prolog"),
              std::string::npos)
        << outputs[0].data;
  }

  // 2. Batch truncate mode: failing system task prolog must preserve existing
  //    stdout and append diagnostic to separate stderr without truncating it.
  {
    g_config.JobLifecycleHook.TaskPrologs = {fail_sys_prolog.string()};
    const auto out_file = tmp_dir_ / "prolog_fail.out";
    const auto err_file = tmp_dir_ / "prolog_fail.err";
    {
      std::ofstream out(out_file);
      out << "keep-prolog-out\n";
      std::ofstream err(err_file);
      err << "keep-prolog-err\n";
    }
    auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                              err_file.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*proc.GetFinalInfo()),
              static_cast<uint32_t>(EXIT_FAILURE));
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("Failed to run task prolog"),
              std::string::npos)
        << *proc.GetFinalInfo()->reason;
    EXPECT_EQ(ReadFile(out_file), "keep-prolog-out\n");
    const std::string err_text = ReadFile(err_file);
    EXPECT_TRUE(err_text.starts_with("keep-prolog-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to run task prolog"),
              std::string::npos)
        << err_text;
  }

  // 3. Succeeding task prolog in forwarded crun delivers exported env and
  //    buffered print output ahead of task stdout.
  {
    g_config.JobLifecycleHook.TaskPrologs = {ok_prolog.string()};
    auto step = MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                             script.string(), /*open_mode_append=*/false);
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ClearCforedFwdMetaForTest(step->GetCforedClient());

    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL)
        << proc.GetFinalInfo()->reason.value_or("");
    std::string combined_stdout;
    for (const auto& entry : DequeueAllCforedOutputs(step->GetCforedClient())) {
      EXPECT_FALSE(entry.is_startup_diagnostic);
      if (entry.type == crane::grpc::StreamStepIORequest::TASK_OUTPUT) {
        combined_stdout += entry.data;
      }
    }
    EXPECT_EQ(combined_stdout, "prolog-banner\ntask:hello_prolog\n");
  }
}

TEST_F(ProcStartupFailureTest,
       ExecvFailureAfterPrecheckReportsSpawnFailedWithoutNormalOutput) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";
  auto script = CreateBatchScript("#!/bin/sh\necho should-not-run\n");

  // 1. Pre-check failure (missing shell binary) preserves existing batch
  //    stdout and appends diagnostic to separate stderr.
  {
    const auto out_file = tmp_dir_ / "exec_precheck.out";
    const auto err_file = tmp_dir_ / "exec_precheck.err";
    {
      std::ofstream out(out_file);
      out << "keep-precheck-out\n";
      std::ofstream err(err_file);
      err << "keep-precheck-err\n";
    }
    auto step = MakeBatchStep(tmp_dir_.string(), out_file.string(),
                              err_file.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    SetExecShellPath(&proc, (tmp_dir_ / "no_such_shell_bin").string());
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*proc.GetFinalInfo()),
              static_cast<uint32_t>(EXIT_FAILURE));
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("Failed to execute task"),
              std::string::npos)
        << *proc.GetFinalInfo()->reason;
    EXPECT_EQ(ReadFile(out_file), "keep-precheck-out\n");
    const std::string err_text = ReadFile(err_file);
    EXPECT_TRUE(err_text.starts_with("keep-precheck-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to execute task"),
              std::string::npos)
        << err_text;
  }

  // 2. Post-precheck execv failure (executable file with nonexistent shebang
  //    interpreter) in forwarded crun with a succeeding prolog that writes
  //    stdout must still report TASK_SPAWN_FAILED, discard pre-exec pipe bytes,
  //    and emit ONLY the tagged startup diagnostic.
  {
    auto ok_prolog = CreateNamedScript(
        "pre_exec_prolog.sh",
        "#!/bin/sh\nprintf 'print pre-exec-prolog-line\\n'\n");
    auto bad_interp_shell = CreateNamedScript(
        "bad_interp_shell.sh", "#!/nonexistent_crane_interp_xyz\necho never\n");
    g_config.JobLifecycleHook.MaxOutputSize = 8192;
    g_config.JobLifecycleHook.PrologTimeout = 10;
    g_config.JobLifecycleHook.TaskPrologs = {ok_prolog.string()};

    auto step = MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                             script.string(), /*open_mode_append=*/false);
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    SetExecShellPath(&proc, bad_interp_shell.string());
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ClearCforedFwdMetaForTest(step->GetCforedClient());

    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*proc.GetFinalInfo()),
              static_cast<uint32_t>(EXIT_FAILURE));
    const auto [crun_code, crun_sig] = TaskManager::ResolveCrunTaskExitStatus(
        *proc.GetFinalInfo(),
        TaskExitInfo{.pid = 1, .is_terminated_by_signal = true, .value = 9});
    EXPECT_EQ(crun_code, static_cast<uint32_t>(EXIT_FAILURE));
    EXPECT_FALSE(crun_sig);
    ASSERT_TRUE(proc.GetFinalInfo()->reason.has_value());
    EXPECT_NE(proc.GetFinalInfo()->reason->find("Failed to execute task"),
              std::string::npos)
        << *proc.GetFinalInfo()->reason;

    const auto outputs = DequeueAllCforedOutputs(step->GetCforedClient());
    ASSERT_EQ(outputs.size(), 1U);
    EXPECT_EQ(outputs[0].type,
              crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT);
    EXPECT_TRUE(outputs[0].is_startup_diagnostic);
    EXPECT_NE(outputs[0].data.find("[Subprocess] Error: Failed to execute"),
              std::string::npos)
        << outputs[0].data;
  }
}

TEST_F(ProcStartupFailureTest,
       LargeNormalStartupPrologAndImmediateOutputChunkedWithoutLoss) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";

  // 1. > 4 MiB normal system task prolog output (exceeding gRPC's default
  //    4 MiB receive limit) must be chunked into <= 64 KiB messages and
  //    delivered in exact FIFO order ahead of normal task stdout/stderr.
  {
    constexpr size_t kLineCount = 5120;
    constexpr size_t kLineBodyLen = 1024;
    const auto payload_path = tmp_dir_ / "large_prolog_payload.txt";
    std::string expected_prolog_out;
    expected_prolog_out.reserve(kLineCount * (kLineBodyLen + 1));
    {
      std::ofstream out(payload_path, std::ios::binary);
      const std::string body(kLineBodyLen, 'p');
      for (size_t i = 0; i < kLineCount; ++i) {
        out << "print " << body << '\n';
        expected_prolog_out.append(body);
        expected_prolog_out.push_back('\n');
      }
    }
    const auto large_prolog =
        CreateNamedScript("large_ok_prolog.sh",
                          "#!/bin/sh\ncat '" + payload_path.string() + "'\n");
    const auto script = CreateNamedScript(
        "large_prolog_job.sh",
        "#!/bin/sh\nprintf 'stdout-tail\\n'\nprintf 'stderr-tail\\n' >&2\n");
    g_config.JobLifecycleHook.MaxOutputSize = 6 * 1024 * 1024;
    g_config.JobLifecycleHook.PrologTimeout = 10;
    g_config.JobLifecycleHook.TaskPrologs = {large_prolog.string()};

    auto step = MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                             script.string(), /*open_mode_append=*/false);
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);

    std::string combined_out;
    std::string combined_err;
    size_t max_chunk_len = 0;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (std::chrono::steady_clock::now() < deadline) {
      for (const auto& entry :
           DequeueAllCforedOutputs(step->GetCforedClient())) {
        EXPECT_FALSE(entry.is_startup_diagnostic);
        max_chunk_len = std::max(max_chunk_len, entry.data.size());
        if (entry.type == crane::grpc::StreamStepIORequest::TASK_OUTPUT) {
          combined_out += entry.data;
        } else if (entry.type ==
                   crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT) {
          combined_err += entry.data;
        }
      }
      if (combined_out.ends_with("stdout-tail\n") &&
          combined_err == "stderr-tail\n") {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_LE(max_chunk_len, 64U * 1024U);
    EXPECT_EQ(combined_out.size(), expected_prolog_out.size() + 12U);
    EXPECT_EQ(combined_out, expected_prolog_out + "stdout-tail\n");
    EXPECT_EQ(combined_err, "stderr-tail\n");
  }

  // 2. Immediate > 8 MiB post-exec stdout burst must not be dropped by the
  //    startup poll loop and must stay chunked under 64 KiB.
  {
    g_config.JobLifecycleHook.TaskPrologs.clear();
    constexpr size_t kBurstBytes = 9 * 1024 * 1024;
    const auto burst_path = tmp_dir_ / "burst_9m.txt";
    std::string expected_burst(kBurstBytes, 'q');
    expected_burst += "burst-end\n";
    {
      std::ofstream out(burst_path, std::ios::binary);
      out.write(expected_burst.data(),
                static_cast<std::streamsize>(expected_burst.size()));
    }
    const auto script = CreateNamedScript(
        "burst_9m_job.sh", "#!/bin/sh\ncat '" + burst_path.string() + "'\n");

    auto step = MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                             script.string(), /*open_mode_append=*/false);
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);

    std::string combined_out;
    size_t max_chunk_len = 0;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (std::chrono::steady_clock::now() < deadline) {
      for (const auto& entry :
           DequeueAllCforedOutputs(step->GetCforedClient())) {
        EXPECT_FALSE(entry.is_startup_diagnostic);
        max_chunk_len = std::max(max_chunk_len, entry.data.size());
        if (entry.type == crane::grpc::StreamStepIORequest::TASK_OUTPUT) {
          combined_out += entry.data;
        }
      }
      if (combined_out.size() >= expected_burst.size()) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);
    EXPECT_LE(max_chunk_len, 64U * 1024U);
    EXPECT_EQ(combined_out.size(), expected_burst.size());
    EXPECT_EQ(combined_out, expected_burst);
  }
}

TEST_F(ProcStartupFailureTest,
       MultiRankAndLargeStartupStdoutNotDroppedBeforeConsumerStarts) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";

  // 1. Default config (1 MiB per-hook limit): 16 local ranks each printing
  //    768 KiB in TaskPrologs (12 MiB total > 10 MiB runtime queue cap) plus
  //    per-rank post-exec stdout/stderr. All 16 ranks Spawn() before consumer
  //    draining begins (matching production EvGrpcExecuteStepCb_ ordering).
  {
    constexpr int kRanks = 16;
    constexpr size_t kPrologBytesPerRank = 768U * 1024U;
    std::vector<std::string> expected_stdout(kRanks);
    for (int rank = 0; rank < kRanks; ++rank) {
      const auto rank_file = tmp_dir_ / fmt::format("rank_prolog_{}.txt", rank);
      const std::string header = fmt::format("R{:02d}-START-", rank);
      const std::string trailer = fmt::format("-R{:02d}-END\n", rank);
      const char fill = static_cast<char>('a' + (rank % 26));
      std::string payload = header;
      payload.append(kPrologBytesPerRank - header.size() - trailer.size(),
                     fill);
      payload += trailer;
      ASSERT_EQ(payload.size(), kPrologBytesPerRank);
      {
        std::ofstream out(rank_file, std::ios::binary);
        out << "print " << payload;
      }
      expected_stdout[rank] = payload + fmt::format("body-rank-{}\n", rank);
    }

    const auto hook = CreateNamedScript(
        "multi_rank_prolog.sh", "#!/bin/sh\ncat '" + tmp_dir_.string() +
                                    "/rank_prolog_'\"$CRANE_PROCID\"'.txt'\n");
    const auto script = CreateNamedScript(
        "multi_rank_job.sh",
        "#!/bin/sh\nprintf 'body-rank-%s\\n' \"$CRANE_PROCID\"\n"
        "printf 'err-rank-%s\\n' \"$CRANE_PROCID\" >&2\n");
    g_config.JobLifecycleHook.MaxOutputSize = kDefaultPrologOutputSize;
    g_config.JobLifecycleHook.PrologTimeout = 15;
    g_config.JobLifecycleHook.TaskPrologs = {hook.string()};

    auto step = MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                             script.string(), /*open_mode_append=*/false);
    auto& spec = const_cast<StepToSupv&>(step->GetStep());
    for (int rank = 1; rank < kRanks; ++rank) {
      spec.add_task_node_list(0);
      (*spec.mutable_task_res_map())[rank];
    }
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    std::vector<std::unique_ptr<ProcInstance>> procs;
    procs.reserve(kRanks);
    for (int rank = 0; rank < kRanks; ++rank) {
      auto& proc =
          procs.emplace_back(std::make_unique<ProcInstance>(step.get(), rank));
      PrepareCrunProc(proc.get());
      ASSERT_EQ(proc->Spawn(), CraneErrCode::SUCCESS);
      EXPECT_EQ(proc->GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);
    }

    std::vector<std::string> observed_stdout(kRanks);
    std::string observed_stderr;
    size_t max_chunk_len = 0;
    auto drain = [&] {
      for (const auto& entry :
           DequeueAllCforedOutputs(step->GetCforedClient())) {
        EXPECT_FALSE(entry.is_startup_diagnostic);
        max_chunk_len = std::max(max_chunk_len, entry.data.size());
        if (entry.type == crane::grpc::StreamStepIORequest::TASK_OUTPUT) {
          ASSERT_LT(entry.task_id, static_cast<task_id_t>(kRanks));
          observed_stdout[entry.task_id] += entry.data;
        } else if (entry.type ==
                   crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT) {
          observed_stderr += entry.data;
        }
      }
    };

    drain();
    for (auto& proc : procs) {
      ReapChild(proc.get());
      ASSERT_TRUE(proc->GetFinalInfo()->raw_exit.has_value());
      EXPECT_EQ(proc->GetFinalInfo()->raw_exit->value, 0U);
    }

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (std::chrono::steady_clock::now() < deadline) {
      drain();
      bool all_done = true;
      for (int rank = 0; rank < kRanks; ++rank) {
        if (observed_stdout[rank].size() < expected_stdout[rank].size()) {
          all_done = false;
          break;
        }
      }
      if (all_done) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    ClearCforedFwdMetaForTest(step->GetCforedClient());
    drain();

    EXPECT_LE(max_chunk_len, 64U * 1024U);
    EXPECT_EQ(OutputQueueBytes(step->GetCforedClient()), 0U);
    for (int rank = 0; rank < kRanks; ++rank) {
      SCOPED_TRACE(rank);
      EXPECT_EQ(observed_stdout[rank].size(), expected_stdout[rank].size());
      EXPECT_EQ(observed_stdout[rank], expected_stdout[rank]);
      EXPECT_NE(observed_stderr.find(fmt::format("err-rank-{}\n", rank)),
                std::string::npos);
    }
  }

  // 2. Legal single-task control: 11 MiB prolog under MaxOutputSize=12 MiB
  //    plus post-exec stdout and stderr tail markers.
  {
    constexpr size_t kSinglePrologBytes = 11U * 1024U * 1024U;
    const auto data = tmp_dir_ / "single_11m_prolog.txt";
    std::string expected_prolog = "HEAD-11M-";
    expected_prolog.append(kSinglePrologBytes - expected_prolog.size() - 10U,
                           'p');
    expected_prolog += "-TAIL-11M\n";
    ASSERT_EQ(expected_prolog.size(), kSinglePrologBytes);
    {
      std::ofstream out(data, std::ios::binary);
      out << "print " << expected_prolog;
    }
    const auto hook = CreateNamedScript(
        "single_11m_prolog.sh", "#!/bin/sh\ncat '" + data.string() + "'\n");
    const auto script = CreateNamedScript(
        "single_11m_job.sh",
        "#!/bin/sh\nprintf 'stdout-tail\\n'\nprintf 'done\\n' >&2\n");
    g_config.JobLifecycleHook.MaxOutputSize = 12U * 1024U * 1024U;
    g_config.JobLifecycleHook.PrologTimeout = 15;
    g_config.JobLifecycleHook.TaskPrologs = {hook.string()};

    auto step = MakeCrunStep(tmp_dir_.string(), kCrunFwdALL, kCrunFwdALL,
                             script.string(), /*open_mode_append=*/false);
    step->InitCforedClient();
    absl::Cleanup cleanup_cfored = [&] {
      if (auto* c = step->GetCforedClient(); c != nullptr) {
        ClearCforedFwdMetaForTest(c);
      }
    };

    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    ASSERT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);
    ASSERT_TRUE(proc.GetFinalInfo()->raw_exit.has_value());
    EXPECT_EQ(proc.GetFinalInfo()->raw_exit->value, 0U);

    const std::string expected_out = expected_prolog + "stdout-tail\n";
    std::string observed_out;
    std::string observed_err;
    size_t max_chunk_len = 0;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (std::chrono::steady_clock::now() < deadline) {
      for (const auto& entry :
           DequeueAllCforedOutputs(step->GetCforedClient())) {
        EXPECT_FALSE(entry.is_startup_diagnostic);
        max_chunk_len = std::max(max_chunk_len, entry.data.size());
        if (entry.type == crane::grpc::StreamStepIORequest::TASK_OUTPUT) {
          EXPECT_EQ(entry.task_id, 0U);
          observed_out += entry.data;
        } else if (entry.type ==
                   crane::grpc::StreamStepIORequest::TASK_ERR_OUTPUT) {
          observed_err += entry.data;
        }
      }
      if (observed_out.size() == expected_out.size() &&
          observed_err == "done\n") {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_LE(max_chunk_len, 64U * 1024U);
    EXPECT_EQ(observed_out.size(), expected_out.size());
    EXPECT_EQ(observed_out, expected_out);
    EXPECT_EQ(observed_err, "done\n");
    EXPECT_EQ(OutputQueueBytes(step->GetCforedClient()), 0U);
  }
}

TEST_F(ProcStartupFailureTest,
       PreexistingLocalIoPathErrorPrecedesTaskPrologAndPreservesExitCodes) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";

  const auto body_marker = tmp_dir_ / "body_ran";
  const auto script = CreateNamedScript(
      "io_precedence_job.sh",
      "#!/bin/sh\nprintf 'ran' > '" + body_marker.string() + "'\n");
  const auto hook_marker = tmp_dir_ / "site_prolog_ran";

  // 1. Batch with missing output parent dir + separate writable stderr:
  //    fails BEFORE running TaskPrologs (whether hook would return 0 or 1),
  //    keeps exit code 324, preserves existing stderr and appends diagnostic.
  const auto missing_out = tmp_dir_ / "missing_parent" / "job.out";
  const auto existing_err = tmp_dir_ / "io_precedence.err";
  for (const int hook_rc : {0, 1}) {
    SCOPED_TRACE(hook_rc);
    std::filesystem::remove(hook_marker);
    std::filesystem::remove(body_marker);
    {
      std::ofstream err(existing_err);
      err << "prior-err\n";
    }
    const auto hook = CreateNamedScript("site_prolog.sh",
                                        "#!/bin/sh\nprintf 'invoked' > '" +
                                            hook_marker.string() + "'\nexit " +
                                            std::to_string(hook_rc) + "\n");
    g_config.JobLifecycleHook.TaskPrologs = {hook.string()};
    g_config.JobLifecycleHook.PrologTimeout = 10;

    auto step = MakeBatchStep(tmp_dir_.string(), missing_out.string(),
                              existing_err.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    const auto* fi = proc.GetFinalInfo();
    EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
              ExitCode::EC_SPAWN_FAILED);
    ASSERT_TRUE(fi->reason.has_value());
    EXPECT_NE(fi->reason->find("Failed to open output file"), std::string::npos)
        << *fi->reason;
    EXPECT_FALSE(std::filesystem::exists(hook_marker));
    EXPECT_FALSE(std::filesystem::exists(body_marker));
    EXPECT_FALSE(std::filesystem::exists(missing_out.parent_path()));
    const std::string err_text = ReadFile(existing_err);
    EXPECT_TRUE(err_text.starts_with("prior-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to open output file"),
              std::string::npos)
        << err_text;
  }

  // 2. Batch with valid existing stdout + missing stderr parent dir:
  //    fails BEFORE running failing TaskPrologs, keeps exit code 324,
  //    preserves existing stdout untouched.
  {
    std::filesystem::remove(hook_marker);
    const auto existing_out = tmp_dir_ / "keep_prior.out";
    {
      std::ofstream out(existing_out);
      out << "prior-stdout\n";
    }
    const auto missing_err = tmp_dir_ / "missing_err_parent" / "job.err";
    const auto fail_hook = CreateNamedScript(
        "site_prolog_fail.sh", "#!/bin/sh\nprintf 'invoked' > '" +
                                   hook_marker.string() + "'\nexit 1\n");
    g_config.JobLifecycleHook.TaskPrologs = {fail_hook.string()};

    auto step = MakeBatchStep(tmp_dir_.string(), existing_out.string(),
                              missing_err.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    const auto* fi = proc.GetFinalInfo();
    EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
              ExitCode::EC_SPAWN_FAILED);
    ASSERT_TRUE(fi->reason.has_value());
    EXPECT_NE(fi->reason->find("Failed to open error file"), std::string::npos)
        << *fi->reason;
    EXPECT_FALSE(std::filesystem::exists(hook_marker));
    EXPECT_EQ(ReadFile(existing_out), "prior-stdout\n");
  }

  // 3. Batch with valid I/O paths + failing TaskPrologs:
  //    hook DOES run, preserves existing stdout and stderr, appends diagnostic,
  //    and maps to legacy EXIT_FAILURE (1).
  {
    std::filesystem::remove(hook_marker);
    const auto valid_out = tmp_dir_ / "valid_prolog_fail.out";
    const auto valid_err = tmp_dir_ / "valid_prolog_fail.err";
    {
      std::ofstream out(valid_out);
      out << "prior-valid-out\n";
      std::ofstream err(valid_err);
      err << "prior-valid-err\n";
    }
    const auto fail_hook =
        CreateNamedScript("site_prolog_fail_valid_io.sh",
                          "#!/bin/sh\nprintf 'invoked' > '" +
                              hook_marker.string() + "'\nexit 1\n");
    g_config.JobLifecycleHook.TaskPrologs = {fail_hook.string()};

    auto step = MakeBatchStep(tmp_dir_.string(), valid_out.string(),
                              valid_err.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    const auto* fi = proc.GetFinalInfo();
    EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
              static_cast<uint32_t>(EXIT_FAILURE));
    ASSERT_TRUE(fi->reason.has_value());
    EXPECT_NE(fi->reason->find("Failed to run task prolog"), std::string::npos)
        << *fi->reason;
    EXPECT_TRUE(std::filesystem::exists(hook_marker));
    EXPECT_EQ(ReadFile(valid_out), "prior-valid-out\n");
    const std::string err_text = ReadFile(valid_err);
    EXPECT_TRUE(err_text.starts_with("prior-valid-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to run task prolog"),
              std::string::npos)
        << err_text;
  }

  // 4. Non-root existing read-only stdout (0444) + valid separate stderr +
  //    failing TaskPrologs: fails pre-check before hook, preserves read-only
  //    stdout, writes diagnostic to separate stderr, exits 324.
  if (struct passwd* pw = getpwnam("nobody"); pw != nullptr) {
    const auto ro_dir = tmp_dir_ / "ro_io_precedence";
    ASSERT_TRUE(std::filesystem::create_directories(ro_dir));
    ASSERT_EQ(chmod(tmp_dir_.c_str(), 0755), 0);
    ASSERT_EQ(chown(ro_dir.c_str(), pw->pw_uid, pw->pw_gid), 0);
    const auto ro_out = ro_dir / "readonly.out";
    const auto ro_err = ro_dir / "writable.err";
    const auto ro_marker = ro_dir / "hook_ran";
    const auto ro_script = ro_dir / "job.sh";
    const auto ro_hook = ro_dir / "hook.sh";
    {
      std::ofstream out(ro_out);
      out << "prior-ro-out\n";
      std::ofstream err(ro_err);
      err << "prior-ro-err\n";
      std::ofstream s(ro_script);
      s << "#!/bin/sh\nexit 0\n";
      std::ofstream h(ro_hook);
      h << "#!/bin/sh\nprintf 'invoked' > '" << ro_marker.string()
        << "'\nexit 1\n";
    }
    ASSERT_EQ(chown(ro_out.c_str(), pw->pw_uid, pw->pw_gid), 0);
    ASSERT_EQ(chmod(ro_out.c_str(), 0444), 0);
    ASSERT_EQ(chown(ro_err.c_str(), pw->pw_uid, pw->pw_gid), 0);
    ASSERT_EQ(chmod(ro_err.c_str(), 0644), 0);
    ASSERT_EQ(chown(ro_script.c_str(), pw->pw_uid, pw->pw_gid), 0);
    ASSERT_EQ(chmod(ro_script.c_str(), 0755), 0);
    ASSERT_EQ(chown(ro_hook.c_str(), pw->pw_uid, pw->pw_gid), 0);
    ASSERT_EQ(chmod(ro_hook.c_str(), 0755), 0);

    g_config.JobLifecycleHook.TaskPrologs = {ro_hook.string()};
    auto step = MakeBatchStep(ro_dir.string(), ro_out.string(), ro_err.string(),
                              ro_script.string(), /*open_mode_append=*/false,
                              pw->pw_uid, pw->pw_gid);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    const auto* fi = proc.GetFinalInfo();
    EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
              ExitCode::EC_SPAWN_FAILED);
    ASSERT_TRUE(fi->reason.has_value());
    EXPECT_NE(fi->reason->find("Failed to open output file"), std::string::npos)
        << *fi->reason;
    EXPECT_FALSE(std::filesystem::exists(ro_marker));
    EXPECT_EQ(ReadFile(ro_out), "prior-ro-out\n");
    const std::string err_text = ReadFile(ro_err);
    EXPECT_TRUE(err_text.starts_with("prior-ro-err\n")) << err_text;
    EXPECT_NE(err_text.find("[Subprocess] Error: Failed to open output file"),
              std::string::npos)
        << err_text;
  }

  // 5. Crun with missing local output dir + failing TaskPrologs:
  //    also fails pre-check before hook with exit code 324.
  {
    std::filesystem::remove(hook_marker);
    const auto fail_hook = CreateNamedScript(
        "crun_site_prolog_fail.sh", "#!/bin/sh\nprintf 'invoked' > '" +
                                        hook_marker.string() + "'\nexit 1\n");
    g_config.JobLifecycleHook.TaskPrologs = {fail_hook.string()};
    const auto crun_missing_out =
        (tmp_dir_ / "missing_crun_parent" / "out.%t").string();
    const auto crun_err = (tmp_dir_ / "crun_io_prec.%t.err").string();
    auto step = MakeCrunStep(tmp_dir_.string(), crun_missing_out, crun_err,
                             script.string(), /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareCrunProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    const auto* fi = proc.GetFinalInfo();
    EXPECT_EQ(fi->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*fi),
              ExitCode::EC_SPAWN_FAILED);
    ASSERT_TRUE(fi->reason.has_value());
    EXPECT_NE(fi->reason->find("Failed to open output file"), std::string::npos)
        << *fi->reason;
    EXPECT_FALSE(std::filesystem::exists(hook_marker));
    EXPECT_NE(ReadFile(tmp_dir_ / "crun_io_prec.0.err")
                  .find("[Subprocess] Error: Failed to open output file"),
              std::string::npos);
  }
}

TEST(PrologOutputParserTest, ParsesExportUnsetAndPrintWithoutRegex) {
  std::unordered_map<std::string, std::string> env{{"KEEP", "yes"},
                                                   {"DROP_ME", "gone"},
                                                   {"STAY", "ok"}};
  std::string out;
  const std::string input =
      "export FOO=bar\n"
      "export   _BAR_2  =  val=with=eq\n"
      "export EMPTY=\n"
      "export 1INVALID=no\n"
      "export NOEQ\n"
      "unset   DROP_ME  \n"
      "unset STAY extra\n"
      "print hello world\n"
      "print   trimmed-leading\n"
      "print \n"
      "print\n"
      "ignored line\n";
  util::os::ApplyPrologOutputToEnvAndBuffer(input, &env, &out);
  EXPECT_EQ(env["KEEP"], "yes");
  EXPECT_EQ(env["FOO"], "bar");
  EXPECT_EQ(env["_BAR_2"], "val=with=eq");
  EXPECT_EQ(env["EMPTY"], "");
  EXPECT_EQ(env["STAY"], "ok");
  EXPECT_FALSE(env.contains("DROP_ME"));
  EXPECT_FALSE(env.contains("1INVALID"));
  EXPECT_FALSE(env.contains("NOEQ"));
  EXPECT_EQ(out, "hello world\ntrimmed-leading\n\n");
}

TEST_F(ProcStartupFailureTest,
       BatchSameInodeAliasesShareDescriptorAndRespectSymlinkParent) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for setgroups/setresuid";

  // 1. dir_symlink/../target.log resolves to real_a/target.log rather than
  //    real_b/target.log; startup diagnostic must append to real_a/target.log
  //    while leaving real_b/target.log untouched.
  const auto real_a = tmp_dir_ / "real_a";
  const auto real_a_sub = real_a / "sub";
  const auto real_b = tmp_dir_ / "real_b";
  ASSERT_TRUE(std::filesystem::create_directories(real_a_sub));
  ASSERT_TRUE(std::filesystem::create_directories(real_b));
  const auto link_to_sub = real_b / "link_to_sub";
  std::filesystem::create_directory_symlink(real_a_sub, link_to_sub);

  const auto file_a = real_a / "target.log";
  const auto file_b = real_b / "target.log";
  {
    std::ofstream a(file_a);
    a << "prior-a\n";
    std::ofstream b(file_b);
    b << "prior-b\n";
  }
  {
    auto script = CreateBatchScript("#!/bin/sh\necho never\n");
    const std::string err_via_symlink_parent =
        link_to_sub.string() + "/../target.log";
    auto step =
        MakeBatchStep((tmp_dir_ / "missing_sym_cwd").string(), file_b.string(),
                      err_via_symlink_parent, script.string(),
                      /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);

    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(ReadFile(file_b), "prior-b\n");
    const std::string text_a = ReadFile(file_a);
    EXPECT_TRUE(text_a.starts_with("prior-a\n")) << text_a;
    EXPECT_NE(
        text_a.find("[Subprocess] Error: Failed to change working directory"),
        std::string::npos)
        << text_a;
  }

  // 2. Symlink alias pointing to the same inode as stdout must be recognized
  //    as shared: startup failure leaves it untouched, and normal execution
  //    shares one descriptor without overwriting earlier lines.
  const auto same_out = tmp_dir_ / "same_inode.out";
  const auto same_err_link = tmp_dir_ / "same_inode_link.err";
  {
    std::ofstream out(same_out);
    out << "prior-same\n";
  }
  std::filesystem::create_symlink(same_out, same_err_link);
  {
    auto script = CreateBatchScript("#!/bin/sh\necho never\n");
    auto step = MakeBatchStep((tmp_dir_ / "missing_alias_cwd").string(),
                              same_out.string(), same_err_link.string(),
                              script.string(), /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(ReadFile(same_out), "prior-same\n");
  }
  {
    auto script = CreateBatchScript(
        "#!/bin/sh\nprintf 'out-line\\n'\nprintf 'err-line\\n' >&2\n");
    auto step = MakeBatchStep(tmp_dir_.string(), same_out.string(),
                              same_err_link.string(), script.string(),
                              /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::NORMAL);
    EXPECT_EQ(ReadFile(same_out), "out-line\nerr-line\n");
  }

  // 3. Dangling symlink stderr targeting a non-existent stdout path must be
  //    recognized as the same target so startup failure does not create or
  //    pollute the stdout file through the symlink.
  const auto missing_out = tmp_dir_ / "dangling_target.out";
  const auto dangling_err_link = tmp_dir_ / "dangling_alias.err";
  std::filesystem::create_symlink(missing_out, dangling_err_link);
  {
    auto script = CreateBatchScript("#!/bin/sh\necho never\n");
    auto step = MakeBatchStep((tmp_dir_ / "missing_dangling_cwd").string(),
                              missing_out.string(), dangling_err_link.string(),
                              script.string(), /*open_mode_append=*/false);
    ProcInstance proc(step.get(), 0);
    PrepareBatchProc(&proc);
    ASSERT_EQ(proc.Spawn(), CraneErrCode::SUCCESS);
    ReapChild(&proc);
    EXPECT_EQ(proc.GetFinalInfo()->cause, TaskFinalizeCause::TASK_SPAWN_FAILED);
    EXPECT_EQ(TaskManager::ResolveSpawnFailureExitCode(*proc.GetFinalInfo()),
              ExitCode::EC_SPAWN_FAILED);
    EXPECT_FALSE(std::filesystem::exists(missing_out));
  }
}

TEST(StepTaskResultAggregation,
     PreservesReasonOnSameExitCodeAndClearsOnSuccess) {
  StepToSupv spec;
  StepInstance step(spec);
  TaskFinalInfo fi;
  step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED, "", fi);
  step.RecordTaskResult(StepStatus::Failed, ExitCode::EC_SPAWN_FAILED,
                        "Failed to open output file '/x/out': No such file",
                        fi);
  EXPECT_EQ(step.final_termination_status.max_exit_code,
            ExitCode::EC_SPAWN_FAILED);
  EXPECT_EQ(step.final_termination_status.final_status_on_termination,
            StepStatus::Failed);
  EXPECT_EQ(step.final_termination_status.final_reason_on_termination,
            "Failed to open output file '/x/out': No such file");

  StepInstance ok_step(spec);
  ok_step.RecordTaskResult(StepStatus::Completed, 0U,
                           "Daemon pod shutdown requested", fi);
  EXPECT_EQ(ok_step.final_termination_status.final_status_on_termination,
            StepStatus::Completed);
  EXPECT_TRUE(
      ok_step.final_termination_status.final_reason_on_termination.empty());
}

class ContainerStartupFailureTest : public ::testing::Test {
 protected:
  class RuntimeService : public cri::api::RuntimeService::Service {
   public:
    struct SandboxEntry {
      cri::api::PodSandboxConfig config;
      cri::api::PodSandboxState state{cri::api::PodSandboxState::SANDBOX_READY};
    };

    grpc::Status Version(grpc::ServerContext*, const cri::api::VersionRequest*,
                         cri::api::VersionResponse* response) override {
      if (!version_status.ok()) return version_status;
      response->set_runtime_name("containerd");
      response->set_runtime_version("1.7.0");
      response->set_runtime_api_version("v1");
      return grpc::Status::OK;
    }
    grpc::Status RunPodSandbox(
        grpc::ServerContext*, const cri::api::RunPodSandboxRequest* request,
        cri::api::RunPodSandboxResponse* response) override {
      if (on_run_pod) on_run_pod();
      if (!run_pod_status.ok()) return run_pod_status;
      std::lock_guard<std::mutex> lock(mu);
      sandboxes[pod_sandbox_id] = SandboxEntry{
          .config = request->config(),
          .state = cri::api::PodSandboxState::SANDBOX_READY,
      };
      response->set_pod_sandbox_id(pod_sandbox_id);
      return grpc::Status::OK;
    }
    grpc::Status GetContainerEvents(
        grpc::ServerContext*, const cri::api::GetEventsRequest*,
        grpc::ServerWriter<cri::api::ContainerEventResponse>* writer) override {
      if (event_to_emit.has_value()) {
        writer->Write(*event_to_emit);
      }
      return event_stream_status;
    }
    grpc::Status PodSandboxStatus(
        grpc::ServerContext*, const cri::api::PodSandboxStatusRequest* request,
        cri::api::PodSandboxStatusResponse* response) override {
      if (empty_pod_status) return grpc::Status::OK;
      std::lock_guard<std::mutex> lock(mu);
      auto it = sandboxes.find(request->pod_sandbox_id());
      if (it == sandboxes.end()) {
        return grpc::Status(grpc::StatusCode::NOT_FOUND,
                            "pod sandbox not found");
      }
      auto* status = response->mutable_status();
      status->set_id(it->first);
      status->set_state(it->second.state);
      status->mutable_metadata()->CopyFrom(it->second.config.metadata());
      status->mutable_labels()->insert(it->second.config.labels().begin(),
                                       it->second.config.labels().end());
      status->mutable_annotations()->insert(
          it->second.config.annotations().begin(),
          it->second.config.annotations().end());
#pragma push_macro("linux")
#undef linux
      if (it->second.config.has_linux() &&
          it->second.config.linux().has_security_context() &&
          it->second.config.linux()
              .security_context()
              .has_namespace_options()) {
        status->mutable_linux()
            ->mutable_namespaces()
            ->mutable_options()
            ->CopyFrom(it->second.config.linux()
                           .security_context()
                           .namespace_options());
      }
#pragma pop_macro("linux")
      return grpc::Status::OK;
    }
    grpc::Status ListPodSandbox(
        grpc::ServerContext*, const cri::api::ListPodSandboxRequest* request,
        cri::api::ListPodSandboxResponse* response) override {
      if (on_list_pod) return on_list_pod(request, response);
      if (!list_pod_status.ok()) return list_pod_status;
      std::lock_guard<std::mutex> lock(mu);
      const bool has_filter = request->has_filter();
      for (const auto& [id, entry] : sandboxes) {
        if (has_filter) {
          const auto& filter = request->filter();
          if (!filter.id().empty() && filter.id() != id) continue;
          if (filter.has_state() && filter.state().state() != entry.state) {
            continue;
          }
          bool labels_match = true;
          for (const auto& [k, v] : filter.label_selector()) {
            auto it = entry.config.labels().find(k);
            if (it == entry.config.labels().end() || it->second != v) {
              labels_match = false;
              break;
            }
          }
          if (!labels_match) continue;
        }
        auto* item = response->add_items();
        item->set_id(id);
        item->set_state(entry.state);
        item->mutable_metadata()->CopyFrom(entry.config.metadata());
        item->mutable_labels()->insert(entry.config.labels().begin(),
                                       entry.config.labels().end());
        item->mutable_annotations()->insert(entry.config.annotations().begin(),
                                            entry.config.annotations().end());
      }
      return grpc::Status::OK;
    }
    grpc::Status CreateContainer(
        grpc::ServerContext*, const cri::api::CreateContainerRequest* request,
        cri::api::CreateContainerResponse* response) override {
      {
        std::lock_guard<std::mutex> lock(mu);
        last_create_pod_id = request->pod_sandbox_id();
        last_create_pod_config = request->sandbox_config();
      }
      if (on_create) on_create();
      if (!create_status.ok()) return create_status;
      response->set_container_id(created_container_id);
      return grpc::Status::OK;
    }
    grpc::Status StartContainer(grpc::ServerContext*,
                                const cri::api::StartContainerRequest*,
                                cri::api::StartContainerResponse*) override {
      if (on_start) on_start();
      return start_status;
    }
    grpc::Status StopContainer(grpc::ServerContext*,
                               const cri::api::StopContainerRequest*,
                               cri::api::StopContainerResponse*) override {
      return stop_status;
    }
    grpc::Status RemoveContainer(grpc::ServerContext*,
                                 const cri::api::RemoveContainerRequest*,
                                 cri::api::RemoveContainerResponse*) override {
      return remove_status;
    }
    grpc::Status StopPodSandbox(grpc::ServerContext*,
                                const cri::api::StopPodSandboxRequest* request,
                                cri::api::StopPodSandboxResponse*) override {
      std::lock_guard<std::mutex> lock(mu);
      stopped_pod_ids.push_back(request->pod_sandbox_id());
      if (!stop_pod_status.ok()) return stop_pod_status;
      if (auto it = sandboxes.find(request->pod_sandbox_id());
          it != sandboxes.end()) {
        it->second.state = cri::api::PodSandboxState::SANDBOX_NOTREADY;
      }
      return grpc::Status::OK;
    }
    grpc::Status RemovePodSandbox(
        grpc::ServerContext*, const cri::api::RemovePodSandboxRequest* request,
        cri::api::RemovePodSandboxResponse*) override {
      std::lock_guard<std::mutex> lock(mu);
      removed_pod_ids.push_back(request->pod_sandbox_id());
      if (!remove_pod_status.ok()) return remove_pod_status;
      sandboxes.erase(request->pod_sandbox_id());
      return grpc::Status::OK;
    }
    std::mutex mu;
    std::unordered_map<std::string, SandboxEntry> sandboxes;
    std::string last_create_pod_id;
    cri::api::PodSandboxConfig last_create_pod_config;
    std::vector<std::string> stopped_pod_ids;
    std::vector<std::string> removed_pod_ids;
    bool empty_pod_status{false};
    std::string pod_sandbox_id{"pod-1"};
    std::string created_container_id{"cid-1"};
    std::optional<cri::api::ContainerEventResponse> event_to_emit;
    std::function<void()> on_run_pod;
    std::function<grpc::Status(const cri::api::ListPodSandboxRequest*,
                               cri::api::ListPodSandboxResponse*)>
        on_list_pod;
    std::function<void()> on_create;
    std::function<void()> on_start;
    grpc::Status version_status{grpc::Status::OK};
    grpc::Status run_pod_status{grpc::Status::OK};
    grpc::Status list_pod_status{grpc::Status::OK};
    grpc::Status event_stream_status{grpc::StatusCode::UNIMPLEMENTED,
                                     "events disabled in test"};
    grpc::Status create_status{grpc::Status::OK};
    grpc::Status start_status{grpc::Status::OK};
    grpc::Status stop_status{grpc::Status::OK};
    grpc::Status remove_status{grpc::Status::OK};
    grpc::Status stop_pod_status{grpc::Status::OK};
    grpc::Status remove_pod_status{grpc::Status::OK};
  } runtime_service_;

  class ImageService : public cri::api::ImageService::Service {
   public:
    grpc::Status ImageStatus(grpc::ServerContext*,
                             const cri::api::ImageStatusRequest*,
                             cri::api::ImageStatusResponse* response) override {
      if (!image_status_rpc.ok()) return image_status_rpc;
      if (!local_image_id.empty()) {
        response->mutable_image()->set_id(local_image_id);
      }
      return grpc::Status::OK;
    }
    grpc::Status PullImage(grpc::ServerContext*,
                           const cri::api::PullImageRequest*,
                           cri::api::PullImageResponse* response) override {
      if (!pull_status.ok()) return pull_status;
      response->set_image_ref(pulled_image_ref);
      return grpc::Status::OK;
    }
    grpc::Status image_status_rpc{grpc::Status::OK};
    grpc::Status pull_status{grpc::Status::OK};
    std::string local_image_id;
    std::string pulled_image_ref{"sha256:pulled"};
  } image_service_;

  void SetUp() override {
    original_container_ = g_config.Container;
    original_job_id_ = g_config.JobId;
    original_step_id_ = g_config.StepId;
    original_node_id_ = g_config.CranedIdOfThisNode;
    original_job_name_ = g_config.JobName;

    g_config.JobId = 888;
    g_config.StepId = 1;
    g_config.CranedIdOfThisNode = "crnd1";
    g_config.JobName = "con-job";

    std::string pattern = "/tmp/crane-cri-startup-XXXXXX";
    ASSERT_NE(mkdtemp(pattern.data()), nullptr);
    dir_ = pattern;
    const auto endpoint = "unix:" + (dir_ / "cri.sock").string();
    grpc::ServerBuilder builder;
    builder.AddListeningPort(endpoint, grpc::InsecureServerCredentials());
    builder.RegisterService(&runtime_service_);
    builder.RegisterService(&image_service_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    g_config.Container.Enabled = true;
    g_config.Container.RuntimeEndpoint = endpoint;
    g_config.Container.ImageEndpoint = endpoint;
    g_config.Container.CriRequestTimeout = 2s;
    g_config.Container.ImagePullingTimeout = 5s;

    // Persist a valid pod sandbox config & lock file under cwd/888.out/ via
    // PodInstance so CRI state and on-disk metadata match trusted inputs.
    auto init_pod_step = MakePodStep(dir_);
    PodInstance init_pod(init_pod_step.get(), 0);
    ASSERT_EQ(init_pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(init_pod.Spawn(), CraneErrCode::SUCCESS);
  }

  void TearDown() override {
    if (server_) server_->Shutdown();
    if (!dir_.empty()) std::filesystem::remove_all(dir_);
    g_config.Container = original_container_;
    g_config.JobId = original_job_id_;
    g_config.StepId = original_step_id_;
    g_config.CranedIdOfThisNode = original_node_id_;
    g_config.JobName = original_job_name_;
  }

  std::unique_ptr<StepInstance> MakeContainerStep(
      const std::string& image, const std::string& pull_policy,
      const std::string& password = "",
      const std::map<std::string, std::string>& mounts = {},
      std::optional<std::filesystem::path> cwd_override = std::nullopt,
      uid_t uid = geteuid(), std::vector<gid_t> gids = {}) {
    if (gids.empty()) gids.push_back(getegid());
    StepToSupv spec;
    spec.set_job_id(g_config.JobId);
    spec.set_step_id(g_config.StepId);
    spec.set_type(crane::grpc::Container);
    spec.set_step_type(crane::grpc::PRIMARY);
    spec.set_name("con-step");
    spec.set_uid(uid);
    for (gid_t g : gids) spec.add_gids(g);
    spec.set_cwd(cwd_override.has_value() ? cwd_override->string()
                                          : dir_.string());
    spec.add_nodelist(g_config.CranedIdOfThisNode);
    spec.add_task_node_list(0);
    (*spec.mutable_task_res_map())[0];
    auto* pod = spec.mutable_pod_meta();
    pod->set_userns(false);
    pod->set_run_as_user(uid);
    pod->set_run_as_group(gids.front());
    auto* ca = spec.mutable_container_meta();
    ca->mutable_image()->set_image(image);
    ca->mutable_image()->set_pull_policy(pull_policy);
    ca->mutable_image()->set_username("alice");
    ca->mutable_image()->set_password(password);
    for (const auto& [host, ctr] : mounts) {
      (*ca->mutable_mounts())[host] = ctr;
    }

    auto step = std::make_unique<StepInstance>(spec);
    step->pwd.Init(uid);
    step->gids = std::move(gids);
    EXPECT_EQ(step->InitCriClient(), CraneErrCode::SUCCESS);
    return step;
  }

  std::unique_ptr<StepInstance> MakePodStep(const std::filesystem::path& cwd,
                                            uid_t uid = geteuid(),
                                            std::vector<gid_t> gids = {}) {
    if (gids.empty()) gids.push_back(getegid());
    StepToSupv spec;
    spec.set_job_id(g_config.JobId);
    spec.set_step_id(kDaemonStepId);
    spec.set_type(crane::grpc::Container);
    spec.set_step_type(crane::grpc::DAEMON);
    spec.set_name("pod-step");
    spec.set_uid(uid);
    for (gid_t g : gids) spec.add_gids(g);
    spec.set_cwd(cwd.string());
    spec.add_nodelist(g_config.CranedIdOfThisNode);
    auto* pod = spec.mutable_pod_meta();
    pod->set_userns(false);
    pod->set_run_as_user(uid);
    pod->set_run_as_group(gids.front());

    auto step = std::make_unique<StepInstance>(spec);
    step->pwd.Init(uid);
    step->gids = std::move(gids);
    EXPECT_EQ(step->InitCriClient(), CraneErrCode::SUCCESS);
    return step;
  }

  static void SetPodForceNoLinkatForTest(PodInstance* pod, bool value) {
    pod->m_force_no_linkat_for_test_ = value;
  }

  static CraneErrCode BuildTrustedPodSandboxConfig(
      const StepInstance& step_inst,
      const crane::grpc::PodJobAdditionalMeta& pod_meta,
      const std::filesystem::path& log_dir,
      std::optional<std::string_view> pod_attempt,
      cri::api::PodSandboxConfig* out_config, std::string* error_reason) {
    return PodInstance::BuildPodSandboxConfig_(
        step_inst, pod_meta, log_dir, pod_attempt, out_config, error_reason);
  }

  decltype(g_config.Container) original_container_;
  job_id_t original_job_id_{};
  step_id_t original_step_id_{};
  std::string original_node_id_;
  std::string original_job_name_;
  std::filesystem::path dir_;
  std::unique_ptr<grpc::Server> server_;
};

TEST_F(ContainerStartupFailureTest, MissingImageReportsClearReason) {
  image_service_.pull_status = grpc::Status(
      grpc::StatusCode::NOT_FOUND,
      "failed to resolve reference \"registry.example/missing:v1\": "
      "registry.example/missing:v1: not found");
  auto step = MakeContainerStep("registry.example/missing:v1", "Always");
  ContainerInstance ctr(step.get(), 0);
  EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
  EXPECT_EQ(*ctr.GetFinalInfo()->reason,
            "Failed to pull container image 'registry.example/missing:v1': "
            "image or tag not found");
}

TEST_F(ContainerStartupFailureTest, PullPolicyNeverLocalMissReportsReason) {
  auto step = MakeContainerStep("local/missing:v1", "Never");
  ContainerInstance ctr(step.get(), 0);
  EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
  EXPECT_EQ(*ctr.GetFinalInfo()->reason,
            "Container image 'local/missing:v1' not found locally (pull "
            "policy: Never)");
}

TEST_F(ContainerStartupFailureTest, PullAuthFailureNeverLeaksPassword) {
  image_service_.pull_status = grpc::Status(
      grpc::StatusCode::UNAUTHENTICATED,
      "pull https://alice:top-secret-pw@reg.example/v2 failed: 401 "
      "Unauthorized (password=top-secret-pw)");
  auto step =
      MakeContainerStep("reg.example/private:v1", "Always", "top-secret-pw");
  ContainerInstance ctr(step.get(), 0);
  EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
  EXPECT_EQ(*ctr.GetFinalInfo()->reason,
            "Failed to pull container image 'reg.example/private:v1': "
            "authentication failed or access denied");
  EXPECT_EQ(ctr.GetFinalInfo()->reason->find("top-secret-pw"),
            std::string::npos);
}

TEST_F(ContainerStartupFailureTest, PullTimeoutAndRuntimeUnavailableRedacted) {
  image_service_.pull_status =
      grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED,
                   "context deadline exceeded pulling image");
  {
    auto step = MakeContainerStep("reg.example/slow:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to pull container image 'reg.example/slow:v1': request "
              "timed out");
  }

  image_service_.pull_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE,
                   "failed to connect to all addresses; "
                   "unix:///run/containerd/containerd.sock");
  {
    auto step = MakeContainerStep("reg.example/any:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to pull container image 'reg.example/any:v1': container "
              "runtime unavailable");
    EXPECT_EQ(ctr.GetFinalInfo()->reason->find("containerd.sock"),
              std::string::npos);
  }
}

TEST_F(ContainerStartupFailureTest, MissingMountAndStartFailureReportReasons) {
  const auto missing_mount = (dir_ / "does_not_exist").string();
  {
    auto step = MakeContainerStep("reg.example/ok:v1", "Always", "",
                                  {{missing_mount, "/data"}});
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_INVALID_PARAM);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_NE(ctr.GetFinalInfo()->reason->find("Container mount path"),
              std::string::npos);
    EXPECT_NE(ctr.GetFinalInfo()->reason->find(missing_mount),
              std::string::npos);
  }

  runtime_service_.start_status = grpc::Status(
      grpc::StatusCode::UNKNOWN,
      "failed to create containerd task: OCI runtime create failed: unable to "
      "start container process: exec: \"bad-entry\": executable file not found "
      "in $PATH: unknown");
  {
    auto step = MakeContainerStep("reg.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(ctr.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to start container: container executable not found");
  }
}

TEST_F(ContainerStartupFailureTest,
       PodPrepareMissingHostWorkdirDoesNotCreateDirectory) {
  const auto missing_cwd = dir_ / "missing_host_cwd";
  StepToSupv spec;
  spec.set_job_id(g_config.JobId);
  spec.set_step_id(kDaemonStepId);
  spec.set_type(crane::grpc::Container);
  spec.set_step_type(crane::grpc::DAEMON);
  spec.set_name("pod-step");
  spec.set_uid(geteuid());
  spec.add_gids(getegid());
  spec.set_cwd(missing_cwd.string());
  spec.add_nodelist(g_config.CranedIdOfThisNode);
  auto* pod = spec.mutable_pod_meta();
  pod->set_userns(false);
  pod->set_run_as_user(geteuid());
  pod->set_run_as_group(getegid());

  StepInstance step(spec);
  step.pwd.Init(geteuid());
  step.gids = {getegid()};
  ASSERT_EQ(step.InitCriClient(), CraneErrCode::SUCCESS);

  PodInstance pod_inst(&step, 0);
  EXPECT_EQ(pod_inst.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
  ASSERT_TRUE(pod_inst.GetFinalInfo()->reason.has_value());
  EXPECT_NE(pod_inst.GetFinalInfo()->reason->find("Working directory"),
            std::string::npos);
  EXPECT_FALSE(std::filesystem::exists(missing_cwd));
}

TEST_F(ContainerStartupFailureTest,
       ContainerPrepareFailureDoesNotCreateOrTruncateLogFile) {
  const auto log_file = dir_ / "888.out" / "1.crnd1.log";
  ASSERT_FALSE(std::filesystem::exists(log_file));

  // 1. Pull failure when log file does not exist must not create an empty log.
  image_service_.pull_status =
      grpc::Status(grpc::StatusCode::NOT_FOUND, "manifest unknown");
  {
    auto step = MakeContainerStep("registry.example/missing:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    EXPECT_FALSE(std::filesystem::exists(log_file));
  }

  // 2. Pull failure and mount failure when a prior log already exists must
  //    preserve the existing log contents.
  {
    std::ofstream existing(log_file);
    existing << "prior-container-log\n";
  }
  {
    auto step = MakeContainerStep("registry.example/missing:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    std::ifstream in(log_file);
    std::ostringstream ss;
    ss << in.rdbuf();
    EXPECT_EQ(ss.str(), "prior-container-log\n");
  }

  image_service_.pull_status = grpc::Status::OK;
  const auto missing_mount = (dir_ / "missing_mount").string();
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                  {{missing_mount, "/data"}});
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_INVALID_PARAM);
    std::ifstream in(log_file);
    std::ostringstream ss;
    ss << in.rdbuf();
    EXPECT_EQ(ss.str(), "prior-container-log\n");
  }
}

TEST_F(ContainerStartupFailureTest,
       EmptyPodSandboxStatusAndOpaqueStartErrorUseAllowlistedReasons) {
  // 1. CRI PodSandboxStatus returning OK without status payload must not echo
  //    the internal pod sandbox ID.
  runtime_service_.empty_pod_status = true;
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to query pod sandbox status: pod sandbox unavailable");
    EXPECT_EQ(ctr.GetFinalInfo()->reason->find("pod-1"), std::string::npos);
  }
  runtime_service_.empty_pod_status = false;

  // 2. Unclassified CRI pull and start errors fall back to fixed allowlisted
  //    reasons without raw runtime text or internal IDs.
  image_service_.pull_status =
      grpc::Status(grpc::StatusCode::UNKNOWN,
                   "unclassified backend detail /mnt/crane/placeholder");
  {
    auto step = MakeContainerStep("registry.example/opaque:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to pull container image 'registry.example/opaque:v1'");
  }
  image_service_.pull_status = grpc::Status::OK;

  runtime_service_.start_status =
      grpc::Status(grpc::StatusCode::UNKNOWN,
                   "unclassified shim detail /var/crane/placeholder cid-1");
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(ctr.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to start container: container runtime error");
    EXPECT_EQ(ctr.GetFinalInfo()->reason->find("cid-1"), std::string::npos);
  }
}

TEST_F(ContainerStartupFailureTest,
       ContainerLogRollbackOnlyReclaimsCreatedEmptyFile) {
  const auto log_file = dir_ / "888.out" / "1.crnd1.log";
  auto read_text = [](const std::filesystem::path& p) {
    std::ifstream in(p);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  };

  // 1. CreateContainer failure removes a newly created empty log file.
  runtime_service_.create_status =
      grpc::Status(grpc::StatusCode::UNKNOWN, "create failed placeholder");
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    EXPECT_FALSE(std::filesystem::exists(log_file));
  }

  // 2. CreateContainer failure preserves a newly created log file if the
  //    runtime already wrote diagnostic output into it.
  runtime_service_.on_create = [&] {
    std::ofstream out(log_file, std::ios::app);
    out << "runtime-create-diagnostic\n";
  };
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(std::filesystem::exists(log_file));
    EXPECT_EQ(read_text(log_file), "runtime-create-diagnostic\n");
  }
  runtime_service_.on_create = nullptr;
  ASSERT_TRUE(std::filesystem::remove(log_file));

  // 3. CreateContainer failure does not remove a replacement file with a
  //    different inode at the same path.
  runtime_service_.on_create = [&] {
    const auto replacement = dir_ / "888.out" / "replacement.tmp";
    {
      std::ofstream out(replacement);
      out << "concurrent-retry-log\n";
    }
    std::filesystem::rename(replacement, log_file);
  };
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(std::filesystem::exists(log_file));
    EXPECT_EQ(read_text(log_file), "concurrent-retry-log\n");
  }
  runtime_service_.on_create = nullptr;
  ASSERT_TRUE(std::filesystem::remove(log_file));

  // 4. CreateContainer failure preserves a pre-existing retry log file.
  {
    std::ofstream existing(log_file);
    existing << "prior-retry-log\n";
  }
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(std::filesystem::exists(log_file));
    EXPECT_EQ(read_text(log_file), "prior-retry-log\n");
  }
  ASSERT_TRUE(std::filesystem::remove(log_file));
  runtime_service_.create_status = grpc::Status::OK;

  // 5. StartContainer failure removes a newly created empty log file.
  runtime_service_.start_status =
      grpc::Status(grpc::StatusCode::UNKNOWN, "start failed placeholder");
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_TRUE(std::filesystem::exists(log_file));
    EXPECT_EQ(ctr.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
    EXPECT_FALSE(std::filesystem::exists(log_file));
  }

  // 6. StartContainer failure preserves a newly created log file once the
  //    runtime writes diagnostic lines to it.
  runtime_service_.on_start = [&] {
    std::ofstream out(log_file, std::ios::app);
    out << "runtime-start-diagnostic\n";
  };
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(ctr.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(std::filesystem::exists(log_file));
    EXPECT_EQ(read_text(log_file), "runtime-start-diagnostic\n");
  }
  runtime_service_.on_start = nullptr;

  // 7. StartContainer failure preserves a pre-existing retry log file.
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(ctr.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(std::filesystem::exists(log_file));
    EXPECT_EQ(read_text(log_file), "runtime-start-diagnostic\n");
  }

  // 8. Normal startup keeps the log file intact.
  ASSERT_TRUE(std::filesystem::remove(log_file));
  runtime_service_.start_status = grpc::Status::OK;
  {
    auto step = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr(step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(ctr.Spawn(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(std::filesystem::exists(log_file));
  }
}

TEST_F(ContainerStartupFailureTest,
       CriCleanupAndVersionProbeUseControlledErrors) {
  auto step = MakeContainerStep("registry.example/ok:v1", "Always");
  auto* cri = step->GetCriClient();

  runtime_service_.version_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE,
                   "failed to connect to all addresses; "
                   "unix:///run/containerd/containerd.sock");
  auto ver = cri->GetVersion();
  ASSERT_FALSE(ver.has_value());
  EXPECT_EQ(ver.error().description(),
            "Failed to query container runtime version: container runtime "
            "unavailable");
  EXPECT_EQ(ver.error().description().find("containerd.sock"),
            std::string::npos);

  runtime_service_.stop_status =
      grpc::Status(grpc::StatusCode::UNKNOWN,
                   "internal detail /var/crane/placeholder cid-secret-1");
  auto stop_res = cri->StopContainer("cid-secret-1", 5);
  ASSERT_FALSE(stop_res.has_value());
  EXPECT_EQ(stop_res.error().description(),
            "Failed to stop container: container runtime error");
  EXPECT_EQ(stop_res.error().description().find("cid-secret-1"),
            std::string::npos);

  runtime_service_.remove_status =
      grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED,
                   "context deadline exceeded for cid-secret-1");
  auto rm_res = cri->RemoveContainer("cid-secret-1");
  ASSERT_FALSE(rm_res.has_value());
  EXPECT_EQ(rm_res.error().description(),
            "Failed to remove container: request timed out");
  EXPECT_EQ(rm_res.error().description().find("cid-secret-1"),
            std::string::npos);

  runtime_service_.stop_pod_status = grpc::Status(
      grpc::StatusCode::UNKNOWN,
      "internal sandbox detail /mnt/crane/placeholder pod-secret-1");
  auto stop_pod_res = cri->StopPodSandbox("pod-secret-1");
  ASSERT_FALSE(stop_pod_res.has_value());
  EXPECT_EQ(stop_pod_res.error().description(),
            "Failed to stop pod sandbox: container runtime error");
  EXPECT_EQ(stop_pod_res.error().description().find("pod-secret-1"),
            std::string::npos);

  runtime_service_.remove_pod_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE,
                   "connection refused on "
                   "unix:///run/containerd/containerd.sock pod-secret-1");
  auto rm_pod_res = cri->RemovePodSandbox("pod-secret-1");
  ASSERT_FALSE(rm_pod_res.has_value());
  EXPECT_EQ(rm_pod_res.error().description(),
            "Failed to remove pod sandbox: container runtime unavailable");
  EXPECT_EQ(rm_pod_res.error().description().find("pod-secret-1"),
            std::string::npos);
}

TEST_F(ContainerStartupFailureTest,
       ContainerHostLogEnforcesJobIdentityAndExecutionGroups) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for job-identity drop";
  struct passwd* pw = getpwnam("nobody");
  if (pw == nullptr) GTEST_SKIP() << "Requires nobody user";

  const uid_t job_uid = pw->pw_uid;
  const gid_t nss_gid = pw->pw_gid;
  const gid_t exec_egid = (nss_gid == 43210) ? 43212 : 43210;
  const gid_t supp_gid = (nss_gid == 43211) ? 43213 : 43211;
  const std::vector<gid_t> exec_gids{exec_egid, supp_gid};

  ASSERT_EQ(chmod(dir_.c_str(), 0755), 0);

  // 1. Unwritable/untraversable cwd owned by root (0700) must fail under the
  //    job identity without creating <job_id>.out.
  const auto blocked_cwd = dir_ / "root_only_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(blocked_cwd));
  ASSERT_EQ(chmod(blocked_cwd.c_str(), 0700), 0);
  {
    auto pod_step = MakePodStep(blocked_cwd, job_uid, exec_gids);
    PodInstance pod_inst(pod_step.get(), 0);
    EXPECT_EQ(pod_inst.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    EXPECT_FALSE(std::filesystem::exists(blocked_cwd / "888.out"));
  }

  // 2. Directory accessible ONLY via supplementary execution group (root:supp
  //    0770) allows PodInstance and ContainerInstance to create <job_id>.out,
  //    pod metadata, and new container log owned by (job_uid, exec_egid) rather
  //    than NSS primary GID.
  const auto group_cwd = dir_ / "group_shared_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(group_cwd));
  ASSERT_EQ(chown(group_cwd.c_str(), 0, supp_gid), 0);
  ASSERT_EQ(chmod(group_cwd.c_str(), 0770), 0);

  {
    auto pod_step = MakePodStep(group_cwd, job_uid, exec_gids);
    PodInstance pod_inst(pod_step.get(), 0);
    ASSERT_EQ(pod_inst.Prepare(), CraneErrCode::SUCCESS)
        << pod_inst.GetFinalInfo()->reason.value_or("");
    ASSERT_EQ(pod_inst.Spawn(), CraneErrCode::SUCCESS)
        << pod_inst.GetFinalInfo()->reason.value_or("");

    struct stat dir_st{};
    ASSERT_EQ(stat((group_cwd / "888.out").c_str(), &dir_st), 0);
    EXPECT_EQ(dir_st.st_uid, job_uid);
    EXPECT_EQ(dir_st.st_gid, exec_egid);
    EXPECT_NE(dir_st.st_gid, nss_gid);
    EXPECT_EQ(dir_st.st_mode & 0777, 0700);

    struct stat cfg_st{};
    ASSERT_EQ(stat((group_cwd / "888.out" / ".crnd1.bin").c_str(), &cfg_st), 0);
    EXPECT_EQ(cfg_st.st_uid, job_uid);
    EXPECT_EQ(cfg_st.st_gid, exec_egid);
    EXPECT_EQ(cfg_st.st_mode & 0777, 0600);
  }

  const auto log_file = group_cwd / "888.out" / "1.crnd1.log";
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, group_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    ASSERT_EQ(ctr.Spawn(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");

    struct stat log_st{};
    ASSERT_EQ(stat(log_file.c_str(), &log_st), 0);
    EXPECT_EQ(log_st.st_uid, job_uid);
    EXPECT_EQ(log_st.st_gid, exec_egid);
    EXPECT_NE(log_st.st_gid, nss_gid);
    EXPECT_EQ(log_st.st_mode & 0777, 0600);
  }

  // 3. Reusing an existing job-owned log preserves its content, mode, and
  //    group ownership (must not rewrite mode to 0600 or group to NSS/egid).
  {
    std::ofstream out(log_file, std::ios::trunc);
    out << "prior-user-log\n";
  }
  ASSERT_EQ(chown(log_file.c_str(), job_uid, supp_gid), 0);
  ASSERT_EQ(chmod(log_file.c_str(), 0640), 0);
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, group_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    ASSERT_EQ(ctr.Spawn(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");

    struct stat log_st{};
    ASSERT_EQ(stat(log_file.c_str(), &log_st), 0);
    EXPECT_EQ(log_st.st_uid, job_uid);
    EXPECT_EQ(log_st.st_gid, supp_gid);
    EXPECT_EQ(log_st.st_mode & 0777, 0640);
    std::ifstream in(log_file);
    std::ostringstream ss;
    ss << in.rdbuf();
    EXPECT_EQ(ss.str(), "prior-user-log\n");
  }

  // 4. Read-only existing log (0400) is rejected under job DAC without
  //    changing content or permissions.
  ASSERT_EQ(chmod(log_file.c_str(), 0400), 0);
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, group_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    struct stat log_st{};
    ASSERT_EQ(stat(log_file.c_str(), &log_st), 0);
    EXPECT_EQ(log_st.st_mode & 0777, 0400);
  }
  ASSERT_EQ(chmod(log_file.c_str(), 0640), 0);

  // 5. Pre-existing <job_id>.out owned by another user (root) is rejected.
  const auto foreign_cwd = dir_ / "foreign_dir_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(foreign_cwd / "888.out"));
  ASSERT_EQ(chmod(foreign_cwd.c_str(), 0755), 0);
  ASSERT_EQ(chmod((foreign_cwd / "888.out").c_str(), 0755), 0);
  {
    auto pod_step = MakePodStep(foreign_cwd, job_uid, exec_gids);
    PodInstance pod_inst(pod_step.get(), 0);
    EXPECT_EQ(pod_inst.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(pod_inst.GetFinalInfo()->reason.has_value());
    EXPECT_NE(
        pod_inst.GetFinalInfo()->reason->find("unexpected directory owner"),
        std::string::npos)
        << *pod_inst.GetFinalInfo()->reason;
  }
}

TEST_F(ContainerStartupFailureTest,
       ConcurrentContainerLogReusePreventsEmptyRollback) {
  const auto log_file = dir_ / "888.out" / "1.crnd1.log";
  ASSERT_FALSE(std::filesystem::exists(log_file));

  // Case 1: Attempt A creates empty log, Attempt B concurrently reuses the
  // exact same empty inode (nlink==1, size==0) before Attempt A's
  // CreateContainer fails. Attempt A must observe Attempt B's shared flock and
  // preserve the file.
  std::unique_ptr<StepInstance> step_b;
  std::unique_ptr<ContainerInstance> ctr_b;
  bool invoked_b = false;
  runtime_service_.create_status =
      grpc::Status(grpc::StatusCode::UNKNOWN, "create failed placeholder");
  runtime_service_.on_create = [&] {
    if (invoked_b) return;
    invoked_b = true;
    runtime_service_.create_status = grpc::Status::OK;
    step_b = MakeContainerStep("registry.example/ok:v1", "Always");
    ctr_b = std::make_unique<ContainerInstance>(step_b.get(), 0);
    ASSERT_EQ(ctr_b->Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(ctr_b->Spawn(), CraneErrCode::SUCCESS);
    // Restore failing status for Attempt A's CreateContainer return.
    runtime_service_.create_status =
        grpc::Status(grpc::StatusCode::UNKNOWN, "create failed placeholder");
  };

  struct stat before_st{};
  {
    auto step_a = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr_a(step_a.get(), 0);
    EXPECT_EQ(ctr_a.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
  }
  runtime_service_.on_create = nullptr;
  runtime_service_.create_status = grpc::Status::OK;

  ASSERT_TRUE(std::filesystem::exists(log_file));
  ASSERT_EQ(stat(log_file.c_str(), &before_st), 0);
  EXPECT_EQ(before_st.st_size, 0);

  // Releasing Attempt B and deleting the log resets cleanly.
  ctr_b.reset();
  step_b.reset();
  ASSERT_TRUE(std::filesystem::remove(log_file));

  // Case 2: Attempt A's StartContainer fails while Attempt B holds a shared
  // flock on the same empty inode. Attempt A must preserve the file.
  invoked_b = false;
  runtime_service_.start_status =
      grpc::Status(grpc::StatusCode::UNKNOWN, "start failed placeholder");
  runtime_service_.on_start = [&] {
    if (invoked_b) return;
    invoked_b = true;
    runtime_service_.start_status = grpc::Status::OK;
    step_b = MakeContainerStep("registry.example/ok:v1", "Always");
    ctr_b = std::make_unique<ContainerInstance>(step_b.get(), 0);
    ASSERT_EQ(ctr_b->Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(ctr_b->Spawn(), CraneErrCode::SUCCESS);
    runtime_service_.start_status =
        grpc::Status(grpc::StatusCode::UNKNOWN, "start failed placeholder");
  };
  {
    auto step_a = MakeContainerStep("registry.example/ok:v1", "Always");
    ContainerInstance ctr_a(step_a.get(), 0);
    ASSERT_EQ(ctr_a.Prepare(), CraneErrCode::SUCCESS);
    EXPECT_EQ(ctr_a.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
  }
  runtime_service_.on_start = nullptr;
  runtime_service_.start_status = grpc::Status::OK;

  EXPECT_TRUE(std::filesystem::exists(log_file));
  ctr_b.reset();
  step_b.reset();
}

TEST_F(ContainerStartupFailureTest,
       PodPrepareFailurePreservesUnownedMetadataAndCleanupIsScoped) {
  const auto cfg_path = dir_ / "888.out" / ".crnd1.bin";
  const auto lock_path = dir_ / "888.out" / ".crnd1.lock";
  ASSERT_TRUE(std::filesystem::exists(cfg_path));
  ASSERT_TRUE(std::filesystem::exists(lock_path));

  auto read_bytes = [](const std::filesystem::path& p) {
    std::ifstream in(p, std::ios::binary);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  };
  const std::string orig_cfg = read_bytes(cfg_path);
  const std::string orig_lock = read_bytes(lock_path);

  // 1. Pod Prepare fails because config already exists; subsequent Cleanup()
  //    must NOT delete the pre-existing metadata belonging to another attempt.
  {
    auto step = MakePodStep(dir_);
    PodInstance pod(step.get(), 0);
    EXPECT_EQ(pod.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(pod.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*pod.GetFinalInfo()->reason,
              "Pod configuration file already exists");
    EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(std::filesystem::exists(cfg_path));
    EXPECT_TRUE(std::filesystem::exists(lock_path));
    EXPECT_EQ(read_bytes(cfg_path), orig_cfg);
    EXPECT_EQ(read_bytes(lock_path), orig_lock);
  }

  // 2. Normal Pod Prepare + Spawn publishes its own metadata and Cleanup()
  //    removes those files.
  const auto fresh_cwd = dir_ / "fresh_pod_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(fresh_cwd));
  const auto fresh_cfg = fresh_cwd / "888.out" / ".crnd1.bin";
  const auto fresh_lock = fresh_cwd / "888.out" / ".crnd1.lock";
  {
    auto step = MakePodStep(fresh_cwd);
    PodInstance pod(step.get(), 0);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
    ASSERT_TRUE(std::filesystem::exists(fresh_cfg));
    ASSERT_TRUE(std::filesystem::exists(fresh_lock));
    EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_FALSE(std::filesystem::exists(fresh_cfg));
    EXPECT_FALSE(std::filesystem::exists(fresh_lock));
  }

  // 3. If a published config file is later replaced by a new inode, the older
  //    attempt's Cleanup() must preserve the replacement inode.
  {
    auto step = MakePodStep(fresh_cwd);
    PodInstance pod(step.get(), 0);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
    ASSERT_TRUE(std::filesystem::exists(fresh_cfg));

    const auto replacement = fresh_cwd / "888.out" / ".crnd1.bin.new";
    {
      std::ofstream out(replacement, std::ios::binary);
      out << "newer-attempt-config";
    }
    std::filesystem::rename(replacement, fresh_cfg);

    EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(std::filesystem::exists(fresh_cfg));
    EXPECT_EQ(read_bytes(fresh_cfg), "newer-attempt-config");
    EXPECT_FALSE(std::filesystem::exists(fresh_lock));
  }
}

TEST_F(ContainerStartupFailureTest,
       CriDaemonLogsSuppressRawRuntimeIdsLabelsAndExceptions) {
  std::ostringstream log_stream;
  auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(log_stream);
  auto logger = spdlog::default_logger();
  const auto prev_level = logger->level();
  logger->sinks().push_back(sink);
  logger->set_level(spdlog::level::trace);
  absl::Cleanup restore_logger = [&] {
    auto& sinks = logger->sinks();
    sinks.erase(std::remove(sinks.begin(), sinks.end(), sink), sinks.end());
    logger->set_level(prev_level);
  };

  // 1. Malformed numeric CRI label must not echo raw label value.
  cri::api::ContainerStatus bad_label_status;
  (*bad_label_status.mutable_labels())[std::string(cri::kCriJobIdKey)] =
      "raw-label-placeholder-42";
  EXPECT_FALSE(cri::CriClient::ParseAndCompareLabel(
      bad_label_status, std::string(cri::kCriJobIdKey), job_id_t{888}));

  // 2. Event stream callback exception must use controlled CRI failure
  //    classification rather than echoing raw exception text.
  auto step = MakeContainerStep("registry.example/ok:v1", "Always");
  auto* cri = step->GetCriClient();
  cri::api::ContainerEventResponse ev;
  (*ev.mutable_pod_sandbox_status()
        ->mutable_labels())[std::string(cri::kCriDefaultLabel)] = "true";
  ev.set_container_event_type(
      cri::api::ContainerEventType::CONTAINER_STOPPED_EVENT);
  runtime_service_.event_to_emit = ev;
  runtime_service_.event_stream_status =
      grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                   "raw-event-grpc-detail /var/crane/placeholder");
  std::atomic<bool> callback_invoked{false};
  cri->StartContainerEventStream([&](const cri::api::ContainerEventResponse&) {
    callback_invoked.store(true);
    throw std::runtime_error(
        "raw-exception-placeholder /var/crane/secret-path");
  });
  for (int i = 0; i < 100 && !callback_invoked.load(); ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  cri->StopContainerEventStream();
  runtime_service_.event_to_emit.reset();
  EXPECT_TRUE(callback_invoked.load());

  // 3. Cleanup/version/lifecycle calls must not emit raw IDs or raw gRPC text
  //    into daemon logs.
  runtime_service_.pod_sandbox_id = "pod-raw-secret-99";
  runtime_service_.stop_status = grpc::Status(
      grpc::StatusCode::UNKNOWN,
      "raw-stop-detail /run/containerd/containerd.sock cid-raw-99");
  (void)cri->StopContainer("cid-raw-99", 5);
  runtime_service_.remove_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE,
                   "unix:///run/containerd/containerd.sock cid-raw-99");
  (void)cri->RemoveContainer("cid-raw-99");

  const auto pod_cwd = dir_ / "pod_log_audit";
  ASSERT_TRUE(std::filesystem::create_directories(pod_cwd));
  {
    auto pod_step = MakePodStep(pod_cwd);
    PodInstance pod(pod_step.get(), 0);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);

    runtime_service_.created_container_id = "cid-raw-99";
    auto ctr_step =
        MakeContainerStep("registry.example/ok:v1", "Always", "", {}, pod_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(ctr.Spawn(), CraneErrCode::SUCCESS);
    (void)ctr.Cleanup();

    ASSERT_EQ(pod.Kill(SIGKILL), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
  }

  logger->flush();
  const std::string captured = log_stream.str();
  EXPECT_EQ(captured.find("raw-label-placeholder-42"), std::string::npos)
      << captured;
  EXPECT_EQ(captured.find("raw-exception-placeholder"), std::string::npos)
      << captured;
  EXPECT_EQ(captured.find("/var/crane/secret-path"), std::string::npos)
      << captured;
  EXPECT_EQ(captured.find("raw-event-grpc-detail"), std::string::npos)
      << captured;
  EXPECT_EQ(captured.find("raw-stop-detail"), std::string::npos) << captured;
  EXPECT_EQ(captured.find("cid-raw-99"), std::string::npos) << captured;
  EXPECT_EQ(captured.find("pod-raw-secret-99"), std::string::npos) << captured;
  EXPECT_EQ(captured.find("containerd.sock"), std::string::npos) << captured;
  EXPECT_NE(captured.find("Failed to read container event stream: container "
                          "runtime error"),
            std::string::npos)
      << captured;
}

TEST_F(ContainerStartupFailureTest,
       PodPrepareRejectsOrphanLockAndRenameat2FallbackWorks) {
  auto read_bytes = [](const std::filesystem::path& p) {
    std::ifstream in(p, std::ios::binary);
    std::ostringstream ss;
    ss << in.rdbuf();
    return ss.str();
  };

  // 1. Orphan .lock without .bin must be rejected by Prepare() and preserved
  //    by Cleanup().
  const auto orphan_cwd = dir_ / "orphan_lock_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(orphan_cwd / "888.out"));
  const auto orphan_lock = orphan_cwd / "888.out" / ".crnd1.lock";
  {
    std::ofstream out(orphan_lock);
    out << "stale-pod-id";
  }
  {
    auto step = MakePodStep(orphan_cwd);
    PodInstance pod(step.get(), 0);
    EXPECT_EQ(pod.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(pod.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*pod.GetFinalInfo()->reason,
              "Pod metadata lock file already exists");
    EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(std::filesystem::exists(orphan_lock));
    EXPECT_EQ(read_bytes(orphan_lock), "stale-pod-id");
    EXPECT_FALSE(
        std::filesystem::exists(orphan_cwd / "888.out" / ".crnd1.bin"));
  }

  // 2. Forcing renameat2(RENAME_NOREPLACE) fallback publishes both .bin and
  //    .lock atomically without direct-write fallback.
  const auto fallback_cwd = dir_ / "renameat2_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(fallback_cwd));
  runtime_service_.pod_sandbox_id = "pod-renameat2";
  {
    auto pod_step = MakePodStep(fallback_cwd);
    PodInstance pod(pod_step.get(), 0);
    SetPodForceNoLinkatForTest(&pod, true);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(
        std::filesystem::exists(fallback_cwd / "888.out" / ".crnd1.bin"));
    EXPECT_TRUE(
        std::filesystem::exists(fallback_cwd / "888.out" / ".crnd1.lock"));

    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, fallback_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    EXPECT_EQ(runtime_service_.last_create_pod_id, "pod-renameat2");

    ASSERT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_FALSE(
        std::filesystem::exists(fallback_cwd / "888.out" / ".crnd1.bin"));
    EXPECT_FALSE(
        std::filesystem::exists(fallback_cwd / "888.out" / ".crnd1.lock"));
  }

  // 3. Mid-spawn .lock race during RunPodSandbox fails atomic pair publish
  //    without leaving .bin, preserves the racing .lock, and stops/removes the
  //    newly created sandbox.
  const auto race_cwd = dir_ / "mid_spawn_race_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(race_cwd));
  const auto race_lock = race_cwd / "888.out" / ".crnd1.lock";
  const auto race_cfg = race_cwd / "888.out" / ".crnd1.bin";
  runtime_service_.pod_sandbox_id = "pod-race-new";
  runtime_service_.stopped_pod_ids.clear();
  runtime_service_.removed_pod_ids.clear();
  {
    auto pod_step = MakePodStep(race_cwd);
    PodInstance pod(pod_step.get(), 0);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    runtime_service_.on_run_pod = [&] {
      std::ofstream out(race_lock);
      out << "racing-pod-id";
    };
    EXPECT_EQ(pod.Spawn(), CraneErrCode::ERR_SYSTEM_ERR);
    runtime_service_.on_run_pod = nullptr;

    EXPECT_FALSE(std::filesystem::exists(race_cfg));
    ASSERT_TRUE(std::filesystem::exists(race_lock));
    EXPECT_EQ(read_bytes(race_lock), "racing-pod-id");
    EXPECT_NE(std::find(runtime_service_.stopped_pod_ids.begin(),
                        runtime_service_.stopped_pod_ids.end(), "pod-race-new"),
              runtime_service_.stopped_pod_ids.end());
    EXPECT_NE(std::find(runtime_service_.removed_pod_ids.begin(),
                        runtime_service_.removed_pod_ids.end(), "pod-race-new"),
              runtime_service_.removed_pod_ids.end());
  }
}

TEST_F(ContainerStartupFailureTest,
       ContainerLoadVerifiesTrustedCriStateAndRejectsTamperedMetadata) {
  const auto verify_cwd = dir_ / "verify_cri_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(verify_cwd));
  runtime_service_.pod_sandbox_id = "pod-attempt-1";

  auto pod_step = MakePodStep(verify_cwd);
  PodInstance pod(pod_step.get(), 0);
  ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
  ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);

  const auto cfg_path = verify_cwd / "888.out" / ".crnd1.bin";
  const auto lock_path = verify_cwd / "888.out" / ".crnd1.lock";
  cri::api::PodSandboxConfig orig_cfg;
  {
    std::ifstream in(cfg_path, std::ios::binary);
    ASSERT_TRUE(orig_cfg.ParseFromIstream(&in));
  }
  auto write_cfg = [&](const cri::api::PodSandboxConfig& cfg) {
    std::ofstream out(cfg_path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(cfg.SerializeToOstream(&out));
  };

  // 1. Cross-attempt .bin (different pod_attempt annotation) vs Ready sandbox
  //    in .lock must be rejected.
  {
    auto cross_cfg = orig_cfg;
    (*cross_cfg.mutable_annotations())[std::string(
        PodInstance::kPodAttemptAnnotationKey)] = "different-attempt-id";
    write_cfg(cross_cfg);
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, verify_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Pod sandbox metadata does not match active pod attempt");
  }

  // 2. Tampered .bin log_directory or namespace_options must be rejected.
  {
    auto tampered_log_cfg = orig_cfg;
    tampered_log_cfg.set_log_directory("/tmp/tampered-log-dir");
    write_cfg(tampered_log_cfg);
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, verify_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Pod sandbox metadata does not match job configuration");
  }
  {
    auto tampered_ns_cfg = orig_cfg;
    tampered_ns_cfg.mutable_linux()
        ->mutable_security_context()
        ->mutable_namespace_options()
        ->set_network(cri::api::NamespaceMode::NODE);
    write_cfg(tampered_ns_cfg);
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, verify_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Pod sandbox metadata does not match job configuration");
  }

  // 3. Restored .bin + .lock pointing to another job's Ready sandbox must be
  //    rejected.
  write_cfg(orig_cfg);
  {
    cri::api::PodSandboxConfig other_cfg = orig_cfg;
    other_cfg.mutable_metadata()->set_name("job-999-crnd1");
    other_cfg.mutable_metadata()->set_uid("other-job-uid");
    (*other_cfg.mutable_labels())[std::string(cri::kCriJobIdKey)] = "999";
    {
      std::lock_guard<std::mutex> lock(runtime_service_.mu);
      runtime_service_.sandboxes["pod-other-job"] =
          RuntimeService::SandboxEntry{
              .config = other_cfg,
              .state = cri::api::PodSandboxState::SANDBOX_READY,
          };
    }
    {
      std::ofstream lock_out(lock_path, std::ios::trunc);
      lock_out << "pod-other-job";
    }
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, verify_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Pod sandbox metadata does not match active pod sandbox");
  }

  // 4. Missing .lock resolves uniquely via trusted CRI query and passes the
  //    trusted PodSandboxConfig to CreateContainer.
  ASSERT_TRUE(std::filesystem::remove(lock_path));
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, verify_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    EXPECT_EQ(runtime_service_.last_create_pod_id, "pod-attempt-1");
    EXPECT_EQ(runtime_service_.last_create_pod_config.log_directory(),
              (verify_cwd / "888.out").string());
  }

  // 5. Missing .lock with multiple Ready matching sandboxes is rejected rather
  //    than guessing.
  {
    std::lock_guard<std::mutex> lock(runtime_service_.mu);
    runtime_service_.sandboxes["pod-attempt-1-dup"] =
        RuntimeService::SandboxEntry{
            .config = orig_cfg,
            .state = cri::api::PodSandboxState::SANDBOX_READY,
        };
  }
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, verify_cwd);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Multiple active pod sandboxes match job metadata");
  }
}

TEST_F(ContainerStartupFailureTest,
       LegacyRootOwnedPodMetadataWorksWithTrustedCriVerification) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for job-identity drop";
  struct passwd* pw = getpwnam("nobody");
  if (pw == nullptr) GTEST_SKIP() << "Requires nobody user";

  const uid_t job_uid = pw->pw_uid;
  const gid_t exec_egid = (pw->pw_gid == 43210) ? 43212 : 43210;
  const std::vector<gid_t> exec_gids{exec_egid};

  ASSERT_EQ(chmod(dir_.c_str(), 0755), 0);
  const auto legacy_cwd = dir_ / "legacy_upgrade_cwd";
  const auto legacy_out = legacy_cwd / "888.out";
  ASSERT_TRUE(std::filesystem::create_directories(legacy_out));
  ASSERT_EQ(chown(legacy_cwd.c_str(), job_uid, exec_egid), 0);
  ASSERT_EQ(chmod(legacy_cwd.c_str(), 0755), 0);
  ASSERT_EQ(chown(legacy_out.c_str(), job_uid, exec_egid), 0);
  ASSERT_EQ(chmod(legacy_out.c_str(), 0700), 0);

  auto pod_step = MakePodStep(legacy_cwd, job_uid, exec_gids);
  cri::api::PodSandboxConfig legacy_cfg;
  std::string build_err;
  ASSERT_EQ(BuildTrustedPodSandboxConfig(
                *pod_step, pod_step->GetStep().pod_meta(), legacy_out,
                /*pod_attempt=*/std::nullopt, &legacy_cfg, &build_err),
            CraneErrCode::SUCCESS)
      << build_err;

  const auto cfg_path = legacy_out / ".crnd1.bin";
  const auto lock_path = legacy_out / ".crnd1.lock";
  {
    std::ofstream out(cfg_path, std::ios::binary);
    ASSERT_TRUE(legacy_cfg.SerializeToOstream(&out));
  }
  {
    std::ofstream out(lock_path);
    out << "pod-legacy-1";
  }
  // Legacy release layout: root:root 0644 files inside job-owned <job_id>.out.
  ASSERT_EQ(chown(cfg_path.c_str(), 0, 0), 0);
  ASSERT_EQ(chmod(cfg_path.c_str(), 0644), 0);
  ASSERT_EQ(chown(lock_path.c_str(), 0, 0), 0);
  ASSERT_EQ(chmod(lock_path.c_str(), 0644), 0);

  {
    std::lock_guard<std::mutex> lock(runtime_service_.mu);
    runtime_service_.sandboxes.clear();
    runtime_service_.sandboxes["pod-legacy-1"] = RuntimeService::SandboxEntry{
        .config = legacy_cfg,
        .state = cri::api::PodSandboxState::SANDBOX_READY,
    };
  }

  // 1. Valid legacy root-owned metadata + matching legacy Ready CRI sandbox
  //    succeeds cleanly during rolling upgrade.
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    ASSERT_EQ(ctr.Spawn(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    EXPECT_EQ(runtime_service_.last_create_pod_id, "pod-legacy-1");
  }

  // 2. Legacy .bin (no pod_attempt) must not match a new CRI sandbox carrying
  //    pod_attempt.
  {
    std::lock_guard<std::mutex> lock(runtime_service_.mu);
    (*runtime_service_.sandboxes["pod-legacy-1"]
          .config.mutable_annotations())[std::string(
        PodInstance::kPodAttemptAnnotationKey)] = "new-attempt-token";
  }
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Pod sandbox metadata does not match active pod attempt");
  }

  // 3. Multiple Ready legacy sandboxes without pod_attempt are rejected.
  {
    std::lock_guard<std::mutex> lock(runtime_service_.mu);
    runtime_service_.sandboxes["pod-legacy-1"].config = legacy_cfg;
    runtime_service_.sandboxes["pod-legacy-2"] = RuntimeService::SandboxEntry{
        .config = legacy_cfg,
        .state = cri::api::PodSandboxState::SANDBOX_READY,
    };
  }
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Multiple active pod sandboxes match job metadata");
  }

  // 4. One legacy Ready sandbox + one new attempt-tagged Ready sandbox for the
  //    same job must be rejected as ambiguous (both with and without .lock).
  {
    std::lock_guard<std::mutex> lock(runtime_service_.mu);
    runtime_service_.sandboxes.clear();
    runtime_service_.sandboxes["pod-legacy-1"] = RuntimeService::SandboxEntry{
        .config = legacy_cfg,
        .state = cri::api::PodSandboxState::SANDBOX_READY,
    };
    cri::api::PodSandboxConfig tagged_cfg = legacy_cfg;
    (*tagged_cfg.mutable_annotations())[std::string(
        PodInstance::kPodAttemptAnnotationKey)] = "new-attempt-token";
    runtime_service_.sandboxes["pod-new-2"] = RuntimeService::SandboxEntry{
        .config = std::move(tagged_cfg),
        .state = cri::api::PodSandboxState::SANDBOX_READY,
    };
  }
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Multiple active pod sandboxes match job metadata");
  }
  ASSERT_TRUE(std::filesystem::remove(lock_path));
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Multiple active pod sandboxes match job metadata");
  }
  {
    std::ofstream out(lock_path);
    out << "pod-legacy-1";
  }
  ASSERT_EQ(chown(lock_path.c_str(), 0, 0), 0);
  ASSERT_EQ(chmod(lock_path.c_str(), 0644), 0);

  // 5. Legacy uniqueness reconciliation must reject ListPodSandbox errors,
  //    empty Ready lists, and mismatched sandbox IDs instead of bypassing.
  {
    std::lock_guard<std::mutex> lock(runtime_service_.mu);
    runtime_service_.sandboxes.clear();
    runtime_service_.sandboxes["pod-legacy-1"] = RuntimeService::SandboxEntry{
        .config = legacy_cfg,
        .state = cri::api::PodSandboxState::SANDBOX_READY,
    };
  }
  runtime_service_.list_pod_status =
      grpc::Status(grpc::StatusCode::UNAVAILABLE, "cri list temporarily down");
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_NE(ctr.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
  }
  runtime_service_.list_pod_status = grpc::Status::OK;

  runtime_service_.on_list_pod = [](const cri::api::ListPodSandboxRequest*,
                                    cri::api::ListPodSandboxResponse*) {
    return grpc::Status::OK;  // Empty list despite PodSandboxStatus hit.
  };
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to locate pod sandbox: pod sandbox unavailable");
  }

  runtime_service_.on_list_pod = [&legacy_cfg](
                                     const cri::api::ListPodSandboxRequest*,
                                     cri::api::ListPodSandboxResponse* resp) {
    auto* item = resp->add_items();
    item->set_id("pod-legacy-other");
    item->set_state(cri::api::PodSandboxState::SANDBOX_READY);
    item->mutable_metadata()->CopyFrom(legacy_cfg.metadata());
    item->mutable_labels()->insert(legacy_cfg.labels().begin(),
                                   legacy_cfg.labels().end());
    item->mutable_annotations()->insert(legacy_cfg.annotations().begin(),
                                        legacy_cfg.annotations().end());
    return grpc::Status::OK;
  };
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_CRI_GENERIC);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Pod sandbox metadata does not match active pod sandbox");
  }
  runtime_service_.on_list_pod = nullptr;

  // 6. Third-party non-root owner on .bin is rejected.
  const uid_t foreign_uid = (job_uid == 1) ? 2 : 1;
  ASSERT_EQ(chown(cfg_path.c_str(), foreign_uid, 0), 0);
  {
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, legacy_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    EXPECT_EQ(ctr.Prepare(), CraneErrCode::ERR_SYSTEM_ERR);
    ASSERT_TRUE(ctr.GetFinalInfo()->reason.has_value());
    EXPECT_EQ(*ctr.GetFinalInfo()->reason,
              "Failed to read pod sandbox metadata: unexpected file owner");
  }
}

TEST_F(ContainerStartupFailureTest,
       CleanupAndContainerLogRollbackEnforceJobIdentityOnUnlink) {
  if (geteuid() != 0) GTEST_SKIP() << "Requires root for job-identity drop";
  struct passwd* pw = getpwnam("nobody");
  if (pw == nullptr) GTEST_SKIP() << "Requires nobody user";

  const uid_t job_uid = pw->pw_uid;
  const gid_t exec_egid = (pw->pw_gid == 43210) ? 43212 : 43210;
  const std::vector<gid_t> exec_gids{exec_egid};
  ASSERT_EQ(chmod(dir_.c_str(), 0755), 0);

  // 1. PodInstance::Cleanup() must run unlinkat under the job user's identity
  //    so chmod 0500 on <job_id>.out prevents deletion instead of succeeding
  //    via root CAP_DAC_OVERRIDE.
  const auto pod_ro_cwd = dir_ / "pod_ro_cleanup_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(pod_ro_cwd));
  ASSERT_EQ(chown(pod_ro_cwd.c_str(), job_uid, exec_egid), 0);
  ASSERT_EQ(chmod(pod_ro_cwd.c_str(), 0755), 0);
  const auto pod_ro_dir = pod_ro_cwd / "888.out";
  absl::Cleanup restore_pod_dir = [&] {
    (void)chmod(pod_ro_dir.c_str(), 0700);
  };
  {
    runtime_service_.pod_sandbox_id = "pod-ro-cleanup";
    auto pod_step = MakePodStep(pod_ro_cwd, job_uid, exec_gids);
    PodInstance pod(pod_step.get(), 0);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);
    ASSERT_EQ(chmod(pod_ro_dir.c_str(), 0500), 0);
    EXPECT_EQ(pod.Cleanup(), CraneErrCode::SUCCESS);
    EXPECT_TRUE(std::filesystem::exists(pod_ro_dir / ".crnd1.bin"));
    EXPECT_TRUE(std::filesystem::exists(pod_ro_dir / ".crnd1.lock"));
  }

  // 2. Container log rollback must also run unlinkat under the job user's
  //    identity; making <job_id>.out read-only (0500) before StartContainer
  //    fails must block unlink under nobody instead of bypassing via root.
  const auto ctr_ro_cwd = dir_ / "ctr_ro_rollback_cwd";
  ASSERT_TRUE(std::filesystem::create_directories(ctr_ro_cwd));
  ASSERT_EQ(chown(ctr_ro_cwd.c_str(), job_uid, exec_egid), 0);
  ASSERT_EQ(chmod(ctr_ro_cwd.c_str(), 0755), 0);
  const auto ctr_ro_dir = ctr_ro_cwd / "888.out";
  const auto ctr_ro_log = ctr_ro_dir / "1.crnd1.log";
  absl::Cleanup restore_ctr_dir = [&] {
    (void)chmod(ctr_ro_dir.c_str(), 0700);
  };
  {
    runtime_service_.pod_sandbox_id = "pod-ctr-ro-rollback";
    auto pod_step = MakePodStep(ctr_ro_cwd, job_uid, exec_gids);
    PodInstance pod(pod_step.get(), 0);
    ASSERT_EQ(pod.Prepare(), CraneErrCode::SUCCESS);
    ASSERT_EQ(pod.Spawn(), CraneErrCode::SUCCESS);

    runtime_service_.start_status =
        grpc::Status(grpc::StatusCode::UNKNOWN, "start failed placeholder");
    runtime_service_.on_start = [&] {
      ASSERT_EQ(chmod(ctr_ro_dir.c_str(), 0500), 0);
    };
    auto ctr_step = MakeContainerStep("registry.example/ok:v1", "Always", "",
                                      {}, ctr_ro_cwd, job_uid, exec_gids);
    ContainerInstance ctr(ctr_step.get(), 0);
    ASSERT_EQ(ctr.Prepare(), CraneErrCode::SUCCESS)
        << ctr.GetFinalInfo()->reason.value_or("");
    ASSERT_TRUE(std::filesystem::exists(ctr_ro_log));
    EXPECT_EQ(ctr.Spawn(), CraneErrCode::ERR_CRI_GENERIC);
    runtime_service_.on_start = nullptr;
    runtime_service_.start_status = grpc::Status::OK;

    // File must still exist because nobody cannot unlink inside 0500 dir.
    EXPECT_TRUE(std::filesystem::exists(ctr_ro_log));
  }
}

}  // namespace Craned::Supervisor
