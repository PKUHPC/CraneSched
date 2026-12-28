#include "cri/api.pb.h"
// CRI signal enums must be included before system signal macros.

#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <csignal>
#include <filesystem>
#include <format>
#include <fstream>
#include <set>

#include "CgroupV2Fs.h"

namespace {

using Craned::Common::CG_V2_REQUIRED_CONTROLLERS;
using Craned::Common::CgroupManager;
using Craned::Common::CgroupV2CleanupMode;
using Craned::Common::CgroupV2FsBackend;
using Craned::Common::CgConstant::ControllerFile;

std::atomic<uint64_t> g_temp_id{0};

void WriteText(const std::filesystem::path& path, std::string_view text) {
  std::ofstream ofs(path, std::ios::trunc);
  ASSERT_TRUE(ofs.is_open()) << path;
  ofs << text;
  ASSERT_TRUE(ofs.good()) << path;
}

std::string ReadText(const std::filesystem::path& path) {
  std::ifstream ifs(path);
  EXPECT_TRUE(ifs.is_open()) << path;
  return {std::istreambuf_iterator<char>(ifs),
          std::istreambuf_iterator<char>()};
}

class FakeCgroupFs {
 public:
  FakeCgroupFs() {
    root_ = std::filesystem::temp_directory_path() /
            std::format("crane_cgroup_v2_fs_test_{}_{}", getpid(),
                        g_temp_id.fetch_add(1));
    std::filesystem::create_directories(root_);
    PrepareNode(root_);
  }

  ~FakeCgroupFs() {
    std::error_code ec;
    std::filesystem::remove_all(root_, ec);
  }

  const std::filesystem::path& Root() const { return root_; }

  void PrepareNode(const std::filesystem::path& path,
                   std::string_view subtree_control = "") {
    std::filesystem::create_directories(path);
    WriteText(path / "cgroup.controllers", "cpu memory io cpuset pids\n");
    WriteText(path / "cgroup.subtree_control", subtree_control);
    WriteText(path / "cgroup.events", "populated 0\n");
    WriteText(path / "cgroup.procs", "");
  }

 private:
  std::filesystem::path root_;
};

TEST(CgroupV2FsBackendTest, ScanPreservesStepParentAndSubgroupPaths) {
  using Craned::Common::CgroupManager;
  using Craned::Common::StepSubgroup;
  FakeCgroupFs fs;
  std::filesystem::create_directories(fs.Root() / "job_1/step_0/system");
  std::filesystem::create_directories(fs.Root() / "job_1/step_1");
  std::filesystem::create_directories(fs.Root() /
                                      "overflow/job_2/step_0/system");
  std::filesystem::create_directories(fs.Root() /
                                      "overflow/job_2/step_0/user/task_0");

  const auto scanned = CgroupManager::GetIdsFromCgroupV2_(fs.Root());
  EXPECT_TRUE(
      scanned.contains({1, 0, StepSubgroup::None, std::nullopt, false}));
  EXPECT_TRUE(
      scanned.contains({1, 0, StepSubgroup::System, std::nullopt, false}));
  EXPECT_FALSE(
      scanned.contains({1, 0, StepSubgroup::User, std::nullopt, false}));
  EXPECT_TRUE(scanned.contains({2, 0, StepSubgroup::User, std::nullopt, true}));

  std::set<std::string> paths;
  std::set<std::string> recovery_paths;
  for (const auto& ids : scanned) {
    auto path = CgroupManager::CgroupStrByParsedIds(ids);
    paths.insert(path);
    if (CgroupManager::IsCranedRecoveryCandidate(ids))
      recovery_paths.insert(path);
  }
  const std::set<std::string> expected{"job_1",
                                       "job_1/step_0",
                                       "job_1/step_0/system",
                                       "job_1/step_1",
                                       "overflow/job_2",
                                       "overflow/job_2/step_0",
                                       "overflow/job_2/step_0/system",
                                       "overflow/job_2/step_0/user",
                                       "overflow/job_2/step_0/user/task_0"};
  EXPECT_EQ(paths, expected);
  const std::set<std::string> expected_recovery{
      "job_1", "job_1/step_0/system", "overflow/job_2",
      "overflow/job_2/step_0/system", "overflow/job_2/step_0/user"};
  EXPECT_EQ(recovery_paths, expected_recovery);
}

TEST(CgroupV2FsBackendTest, CreateOrOpenMergesControllerEnableAndUsesCache) {
  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");

  CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
  ASSERT_TRUE(backend.Probe(CG_V2_REQUIRED_CONTROLLERS));

  auto result =
      backend.CreateOrOpen("crane/job_1", CG_V2_REQUIRED_CONTROLLERS, false);
  ASSERT_TRUE(result.has_value());
  EXPECT_TRUE(std::filesystem::exists(fs.Root() / "crane/job_1"));
  EXPECT_EQ("+cpu +memory +io +cpuset +pids",
            ReadText(fs.Root() / "cgroup.subtree_control"));
  EXPECT_EQ("+cpu +memory +io +cpuset +pids",
            ReadText(fs.Root() / "crane/cgroup.subtree_control"));

  std::filesystem::remove(fs.Root() / "crane/cgroup.subtree_control");
  result =
      backend.CreateOrOpen("crane/job_2", CG_V2_REQUIRED_CONTROLLERS, false);
  EXPECT_TRUE(result.has_value());
  EXPECT_TRUE(std::filesystem::exists(fs.Root() / "crane/job_2"));
}

TEST(CgroupV2FsBackendTest, InodeChangeInvalidatesControllerCache) {
  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");

  CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
  ASSERT_TRUE(backend.Probe(CG_V2_REQUIRED_CONTROLLERS));
  ASSERT_TRUE(
      backend.CreateOrOpen("crane/job_1", CG_V2_REQUIRED_CONTROLLERS, false)
          .has_value());

  // Keep the old inode alive so a regular filesystem cannot reuse it.
  std::filesystem::rename(fs.Root() / "crane", fs.Root() / "crane-retired");
  fs.PrepareNode(fs.Root() / "crane");

  struct stat retired_stat{};
  struct stat current_stat{};
  ASSERT_EQ(::stat((fs.Root() / "crane-retired").c_str(), &retired_stat), 0);
  ASSERT_EQ(::stat((fs.Root() / "crane").c_str(), &current_stat), 0);
  ASSERT_EQ(retired_stat.st_dev, current_stat.st_dev);
  ASSERT_NE(retired_stat.st_ino, current_stat.st_ino);

  EXPECT_TRUE(
      backend.CreateOrOpen("crane/job_2", CG_V2_REQUIRED_CONTROLLERS, false)
          .has_value());
  EXPECT_EQ("+cpu +memory +io +cpuset +pids",
            ReadText(fs.Root() / "crane/cgroup.subtree_control"));
}

TEST(CgroupV2FsBackendTest, DirectResourceWriteAndMigrationUseCgroupFiles) {
  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");
  fs.PrepareNode(fs.Root() / "crane/job_1");
  WriteText(fs.Root() / "crane/job_1/cpu.max", "");

  CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
  ASSERT_TRUE(backend.WriteControllerFile(
      "crane/job_1", ControllerFile::CPU_MAX_V2, "1000 65536"));
  EXPECT_EQ("1000 65536", ReadText(fs.Root() / "crane/job_1/cpu.max"));

  ASSERT_TRUE(backend.MigrateProcIn("crane/job_1", 12345));
  EXPECT_EQ("12345", ReadText(fs.Root() / "crane/job_1/cgroup.procs"));
}

TEST(CgroupV2FsBackendTest, SigkillUsesCgroupKillButSigtermDoesNot) {
  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");
  fs.PrepareNode(fs.Root() / "crane/job_1");
  WriteText(fs.Root() / "crane/job_1/cgroup.kill", "");

  CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
  ASSERT_TRUE(backend.KillAllProcesses("crane/job_1", SIGKILL));
  EXPECT_EQ("1", ReadText(fs.Root() / "crane/job_1/cgroup.kill"));

  WriteText(fs.Root() / "crane/job_1/cgroup.kill", "");
  ASSERT_TRUE(backend.KillAllProcesses("crane/job_1", SIGTERM));
  EXPECT_EQ("", ReadText(fs.Root() / "crane/job_1/cgroup.kill"));
}

TEST(CgroupV2FsBackendTest, AsyncJanitorDrainsQueuedRmdir) {
  FakeCgroupFs fs;
  auto path = fs.Root() / "crane/job_1";
  std::filesystem::create_directories(path);

  CgroupV2FsBackend backend(CgroupV2CleanupMode::ASYNC_RMDIR, fs.Root());
  ASSERT_TRUE(backend.Destroy("crane/job_1"));
  EXPECT_TRUE(backend.DrainJanitor(std::chrono::seconds{2}));
  EXPECT_FALSE(std::filesystem::exists(path));
}

TEST(CgroupManagerHelperTest,
     CollectCgroupTreeProcsFindsNestedContainerPidsAndSkipsSymlinks) {
  FakeCgroupFs fs;
  const auto job_dir = fs.Root() / "crane/job_42";
  const auto container_dir = job_dir / "deadbeef01";
  const auto nested_dir = container_dir / "init";
  const auto external_dir = fs.Root() / "external";
  std::filesystem::create_directories(nested_dir);
  std::filesystem::create_directories(external_dir);
  WriteText(job_dir / "cgroup.procs", "");
  WriteText(container_dir / "cgroup.procs", "1001\n1002\n");
  WriteText(nested_dir / "cgroup.procs", "1002\n1003\n");
  WriteText(external_dir / "cgroup.procs", "9999\n");
  std::filesystem::create_directory_symlink(external_dir, job_dir / "link");

  std::set<pid_t> pids;
  ASSERT_TRUE(CgroupManager::CollectCgroupTreeProcs(job_dir, &pids));
  EXPECT_EQ(pids, (std::set<pid_t>{1001, 1002, 1003}));

  // Missing root is treated as empty; existing dir missing cgroup.procs fails.
  std::set<pid_t> missing_pids;
  EXPECT_TRUE(CgroupManager::CollectCgroupTreeProcs(fs.Root() / "crane/job_999",
                                                    &missing_pids));
  EXPECT_TRUE(missing_pids.empty());

  const auto broken_dir = fs.Root() / "crane/broken";
  std::filesystem::create_directories(broken_dir);
  EXPECT_FALSE(
      CgroupManager::CollectCgroupTreeProcs(broken_dir, &missing_pids));
}

TEST(CgroupManagerHelperTest,
     ParseIdsFromProcCgroupLineMatchesNativeAndContainerSubpaths) {
  {
    auto [job, step, subgroup, task, overflow] =
        CgroupManager::ParseIdsFromProcCgroupLine(
            "0::/crane/job_42/step_1/user/task_0");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(*job, 42U);
    ASSERT_TRUE(step.has_value());
    EXPECT_EQ(*step, 1U);
    EXPECT_EQ(subgroup, Craned::Common::StepSubgroup::User);
    ASSERT_TRUE(task.has_value());
    EXPECT_EQ(*task, 0U);
    EXPECT_FALSE(overflow);
  }
  {
    auto [job, step, subgroup, task, overflow] =
        CgroupManager::ParseIdsFromProcCgroupLine(
            "0::/crane/job_42/abc123def456");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(*job, 42U);
    EXPECT_FALSE(step.has_value());
    EXPECT_EQ(subgroup, Craned::Common::StepSubgroup::None);
    EXPECT_FALSE(task.has_value());
    EXPECT_FALSE(overflow);
  }
  {
    auto [job, step, subgroup, task, overflow] =
        CgroupManager::ParseIdsFromProcCgroupLine(
            "0::/crane/overflow/job_77/abc123def456/init");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(*job, 77U);
    EXPECT_FALSE(step.has_value());
    EXPECT_TRUE(overflow);
  }
  {
    auto [job, step, subgroup, task, overflow] =
        CgroupManager::ParseIdsFromProcCgroupLine(
            "0::/crane/job_42/abc123def456/job_99");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(*job, 42U);
    EXPECT_FALSE(step.has_value());
    EXPECT_FALSE(overflow);
  }
  {
    auto [job, step, subgroup, task, overflow] =
        CgroupManager::ParseIdsFromProcCgroupLine(
            "4:cpu,cpuacct:/crane/job_42/crio-abcdef");
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(*job, 42U);
    EXPECT_FALSE(step.has_value());
    EXPECT_FALSE(overflow);
  }
  for (const char* non_crane :
       {"0::/system.slice/job_42", "0::/system.slice/job_42/foo",
        "0::/system.slice/job_42/step_1/user/task_0",
        "0::/system.slice/foo:/crane/job_42/abc", "0::/crane/other/job_42",
        "0::/crane/other/job_42/abc",
        "1:name=systemd:/system.slice/containerd"}) {
    auto parsed = CgroupManager::ParseIdsFromProcCgroupLine(non_crane);
    EXPECT_FALSE(std::get<0>(parsed).has_value()) << non_crane;
  }
}

TEST(CgroupV2FsBackendTest, ProbeEnablesPidsAndWritesPidsMax) {
  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");

  CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
  ASSERT_TRUE(backend.Probe(CG_V2_REQUIRED_CONTROLLERS));
  EXPECT_EQ("+cpu +memory +io +cpuset +pids",
            ReadText(fs.Root() / "cgroup.subtree_control"));

  auto result =
      backend.CreateOrOpen("crane/job_9", CG_V2_REQUIRED_CONTROLLERS, false);
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ("+cpu +memory +io +cpuset +pids",
            ReadText(fs.Root() / "crane/cgroup.subtree_control"));

  WriteText(fs.Root() / "crane/job_9/pids.max", "max\n");
  ASSERT_TRUE(backend.WriteControllerFile("crane/job_9",
                                          ControllerFile::PIDS_MAX_V2, "1024"));
  EXPECT_EQ("1024", ReadText(fs.Root() / "crane/job_9/pids.max"));
}

TEST(CgroupV2FsBackendTest, ProbeFailsWhenPidsUnavailable) {
  using Craned::Common::ControllerFlags;
  using Craned::Common::CgConstant::Controller;
  {
    FakeCgroupFs fs;
    WriteText(fs.Root() / "cgroup.controllers", "cpu memory io cpuset\n");

    CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
    EXPECT_FALSE(backend.Probe(CG_V2_REQUIRED_CONTROLLERS));
    EXPECT_EQ("", ReadText(fs.Root() / "cgroup.subtree_control"));
  }
  {
    FakeCgroupFs fs;
    const auto without_pids = CG_V2_REQUIRED_CONTROLLERS &
                              ~ControllerFlags{Controller::PIDS_CONTROLLER_V2};

    CgroupV2FsBackend backend(CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
    EXPECT_FALSE(backend.Probe(without_pids));
    EXPECT_EQ("", ReadText(fs.Root() / "cgroup.subtree_control"));
  }
}

TEST(CgroupPidsPolicyTest, ComputesScaledClampedAndDisabledLimits) {
  using Craned::Common::CgroupPidsPolicy;
  using Craned::Common::ComputeCgroupPidsMax;

  // Default policy: 1024 per CPU, floor 512, no upper cap.
  const CgroupPidsPolicy defaults{};
  EXPECT_EQ(ComputeCgroupPidsMax(0.02, defaults), 512U);
  EXPECT_EQ(ComputeCgroupPidsMax(0.5, defaults), 512U);
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, defaults), 1024U);
  EXPECT_EQ(ComputeCgroupPidsMax(2.0, defaults), 2048U);
  EXPECT_EQ(ComputeCgroupPidsMax(1.5, defaults), 1536U);
  EXPECT_EQ(ComputeCgroupPidsMax(0.0, defaults), 512U);

  // Scaled with upper cap.
  const CgroupPidsPolicy capped{
      .constrain_pids = true,
      .pids_max_per_cpu = 1024,
      .min_pids_max = 512,
      .max_pids_max = 4096,
  };
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, capped), 1024U);
  EXPECT_EQ(ComputeCgroupPidsMax(8.0, capped), 4096U);

  // Fixed limit (per_cpu = 0) via MinPidsMax or MaxPidsMax.
  const CgroupPidsPolicy fixed{
      .constrain_pids = true,
      .pids_max_per_cpu = 0,
      .min_pids_max = 256,
      .max_pids_max = 0,
  };
  EXPECT_EQ(ComputeCgroupPidsMax(4.0, fixed), 256U);
  const CgroupPidsPolicy fixed_max{
      .constrain_pids = true,
      .pids_max_per_cpu = 0,
      .min_pids_max = 0,
      .max_pids_max = 256,
  };
  EXPECT_EQ(ComputeCgroupPidsMax(4.0, fixed_max), 256U);

  // Scaled without floor.
  const CgroupPidsPolicy no_floor{
      .constrain_pids = true,
      .pids_max_per_cpu = 64,
      .min_pids_max = 0,
      .max_pids_max = 0,
  };
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, no_floor), 64U);
  EXPECT_EQ(ComputeCgroupPidsMax(2.0, no_floor), 128U);
  EXPECT_FALSE(ComputeCgroupPidsMax(0.0, no_floor).has_value());

  // Disabled policy yields std::nullopt. ParseCranedConfig rejects
  // constrain_pids=true with all three limits equal to 0, while
  // ComputeCgroupPidsMax defensively returns std::nullopt for direct callers.
  const CgroupPidsPolicy disabled{.constrain_pids = false};
  EXPECT_FALSE(ComputeCgroupPidsMax(4.0, disabled).has_value());
  const CgroupPidsPolicy all_zero{
      .constrain_pids = true,
      .pids_max_per_cpu = 0,
      .min_pids_max = 0,
      .max_pids_max = 0,
  };
  EXPECT_FALSE(ComputeCgroupPidsMax(4.0, all_zero).has_value());

  // Large scaled or minimum values clamp to Linux 64-bit PID_MAX_LIMIT.
  const CgroupPidsPolicy huge{
      .constrain_pids = true,
      .pids_max_per_cpu = 100000,
      .min_pids_max = 512,
      .max_pids_max = 0,
  };
  EXPECT_EQ(ComputeCgroupPidsMax(64.0, huge), 4194304U);
  const CgroupPidsPolicy huge_min{
      .constrain_pids = true,
      .pids_max_per_cpu = 0,
      .min_pids_max = 5000000,
      .max_pids_max = 0,
  };
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, huge_min), 4194304U);
}

}  // namespace
