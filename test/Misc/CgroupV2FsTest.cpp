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
#include <functional>
#include <map>
#include <set>

#include "CgroupV2Fs.h"
#include "DeviceManager.h"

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

TEST(CgroupPidsMaxTest, ComputesScaledClampedAndDisabledLimits) {
  using Craned::Common::ComputeCgroupPidsMax;

  // Default per-CPU scaling (1024) with internal floor (kCgMinPidsMax = 512).
  EXPECT_EQ(ComputeCgroupPidsMax(0.02, 1024), 512U);
  EXPECT_EQ(ComputeCgroupPidsMax(0.5, 1024), 512U);
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, 1024), 1024U);
  EXPECT_EQ(ComputeCgroupPidsMax(1.5, 1024), 1536U);
  EXPECT_EQ(ComputeCgroupPidsMax(2.0, 1024), 2048U);
  EXPECT_EQ(ComputeCgroupPidsMax(0.0, 1024), 512U);
  EXPECT_EQ(ComputeCgroupPidsMax(-1.0, 1024), 512U);

  // Custom per-CPU values above and below the internal floor.
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, 600), 600U);
  EXPECT_EQ(ComputeCgroupPidsMax(2.0, 600), 1200U);
  EXPECT_EQ(ComputeCgroupPidsMax(1.0, 100), 512U);

  // 0 disables pids.max limiting (unconstrained).
  EXPECT_FALSE(ComputeCgroupPidsMax(1.0, 0).has_value());
  EXPECT_FALSE(ComputeCgroupPidsMax(64.0, 0).has_value());

  // Large scaled values clamp directly to Linux 64-bit PID_MAX_LIMIT (2^22).
  EXPECT_EQ(ComputeCgroupPidsMax(64.0, 100000), 4194304U);
  EXPECT_EQ(ComputeCgroupPidsMax(1e300, std::numeric_limits<uint64_t>::max()),
            4194304U);
}

TEST(CgroupSwapLimitTest, ComputeCgroupSwapLimitBytesHandlesPolicyAndBounds) {
  using Craned::Common::CgroupSwapPolicy;
  using Craned::Common::ComputeCgroupSwapLimitBytes;

  constexpr uint64_t k300M = 300ULL * 1024 * 1024;
  constexpr uint64_t k400M = 400ULL * 1024 * 1024;

  // Default policy: ConstrainSwapSpace=true, AllowedSwapSpace=0 -> swap = memsw
  // - mem.
  const CgroupSwapPolicy default_policy{};
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k300M, default_policy), 0ULL);
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, 0, default_policy), 0ULL);
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k400M, default_policy),
            100ULL * 1024 * 1024);
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(0, 0, default_policy), std::nullopt);
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(0, k300M, default_policy),
            std::nullopt);

  // AllowedSwapSpace percentage applies to memory_bytes without premature
  // division rounding.
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k300M,
                                        {.constrain_swap_space = true,
                                         .allowed_swap_space_percent = 21.0}),
            66060288ULL);
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k300M,
                                        {.constrain_swap_space = true,
                                         .allowed_swap_space_percent = 50.0}),
            150ULL * 1024 * 1024);
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k300M,
                                        {.constrain_swap_space = true,
                                         .allowed_swap_space_percent = 100.0}),
            k300M);
  // Overflow safety near UINT64_MAX.
  constexpr uint64_t kNearMax = std::numeric_limits<uint64_t>::max() - 1024ULL;
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(kNearMax, kNearMax,
                                        {.constrain_swap_space = true,
                                         .allowed_swap_space_percent = 100.0}),
            1024ULL);
  // Explicit memsw - mem larger than AllowedSwapSpace is preserved.
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k400M,
                                        {.constrain_swap_space = true,
                                         .allowed_swap_space_percent = 10.0}),
            100ULL * 1024 * 1024);

  // ConstrainSwapSpace=false leaves swap unconstrained.
  EXPECT_EQ(ComputeCgroupSwapLimitBytes(k300M, k300M,
                                        {.constrain_swap_space = false,
                                         .allowed_swap_space_percent = 50.0}),
            std::nullopt);
}

TEST(CgroupSwapLimitTest,
     CgroupV2AllocateWritesSwapDeltaAndLeavesMemoryHighUnset) {
  using Craned::Common::CgroupSwapPolicy;
  using Craned::Common::CgroupV2;
  using Craned::Common::ResourceInNodeV3Allocator;

  const auto saved_policy = CgroupManager::SwapPolicy();
  const auto saved_constrain_env =
      std::getenv("CRANE_CGROUP_CONSTRAIN_SWAP_SPACE")
          ? std::optional<std::string>(
                std::getenv("CRANE_CGROUP_CONSTRAIN_SWAP_SPACE"))
          : std::nullopt;
  const auto saved_allowed_env = std::getenv("CRANE_CGROUP_ALLOWED_SWAP_SPACE")
                                     ? std::optional<std::string>(std::getenv(
                                           "CRANE_CGROUP_ALLOWED_SWAP_SPACE"))
                                     : std::nullopt;
  struct RestorePolicy {
    CgroupSwapPolicy policy;
    std::optional<std::string> constrain_env;
    std::optional<std::string> allowed_env;
    ~RestorePolicy() {
      CgroupManager::ConfigureSwapPolicy(policy);
      if (constrain_env.has_value()) {
        setenv("CRANE_CGROUP_CONSTRAIN_SWAP_SPACE", constrain_env->c_str(), 1);
      } else {
        unsetenv("CRANE_CGROUP_CONSTRAIN_SWAP_SPACE");
      }
      if (allowed_env.has_value()) {
        setenv("CRANE_CGROUP_ALLOWED_SWAP_SPACE", allowed_env->c_str(), 1);
      } else {
        unsetenv("CRANE_CGROUP_ALLOWED_SWAP_SPACE");
      }
    }
  } restore{saved_policy, saved_constrain_env, saved_allowed_env};

  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");
  fs.PrepareNode(fs.Root() / "crane/job_1");
  const auto cg_dir = fs.Root() / "crane/job_1";
  WriteText(cg_dir / "memory.max", "");
  WriteText(cg_dir / "memory.swap.max", "");
  WriteText(cg_dir / "memory.high", "max");

  auto backend = std::make_shared<CgroupV2FsBackend>(
      CgroupV2CleanupMode::SYNC_RMDIR, fs.Root());
  CgroupV2 cg("crane/job_1", nullptr, 0, backend);

  constexpr uint64_t k300M = 300ULL * 1024 * 1024;
  ResourceInNodeV3 res;
  res.SetMemoryBytes(k300M);
  res.SetMemorySwBytes(k300M);

  // Default policy: memory.max=300M, memory.swap.max=0, memory.high untouched.
  CgroupManager::ConfigureSwapPolicy({true, 0.0});
  ASSERT_TRUE(ResourceInNodeV3Allocator::Allocate(res, &cg, false, false));
  EXPECT_EQ(ReadText(cg_dir / "memory.max"), std::to_string(k300M));
  EXPECT_EQ(ReadText(cg_dir / "memory.swap.max"), "0");
  EXPECT_EQ(ReadText(cg_dir / "memory.high"), "max");

  // AllowedSwapSpace=50% allows 150 MiB of swap and updates env vars for
  // csupervisor inheritance.
  WriteText(cg_dir / "memory.max", "");
  WriteText(cg_dir / "memory.swap.max", "");
  CgroupManager::ConfigureSwapPolicy({true, 50.0});
  EXPECT_STREQ(std::getenv("CRANE_CGROUP_CONSTRAIN_SWAP_SPACE"), "1");
  EXPECT_STREQ(std::getenv("CRANE_CGROUP_ALLOWED_SWAP_SPACE"), "50");
  ASSERT_TRUE(ResourceInNodeV3Allocator::Allocate(res, &cg, false, false));
  EXPECT_EQ(ReadText(cg_dir / "memory.max"), std::to_string(k300M));
  EXPECT_EQ(ReadText(cg_dir / "memory.swap.max"),
            std::to_string(150ULL * 1024 * 1024));
  EXPECT_EQ(ReadText(cg_dir / "memory.high"), "max");

  // ConstrainSwapSpace=false leaves memory.swap.max untouched.
  WriteText(cg_dir / "memory.max", "");
  WriteText(cg_dir / "memory.swap.max", "max");
  CgroupManager::ConfigureSwapPolicy({false, 50.0});
  ASSERT_TRUE(ResourceInNodeV3Allocator::Allocate(res, &cg, false, false));
  EXPECT_EQ(ReadText(cg_dir / "memory.max"), std::to_string(k300M));
  EXPECT_EQ(ReadText(cg_dir / "memory.swap.max"), "max");
  EXPECT_EQ(ReadText(cg_dir / "memory.high"), "max");

  // Task with no per-task memory limit (0) does not write memory/swap files.
  WriteText(cg_dir / "memory.max", "max");
  WriteText(cg_dir / "memory.swap.max", "max");
  CgroupManager::ConfigureSwapPolicy({true, 0.0});
  ResourceInNodeV3 zero_mem;
  ASSERT_TRUE(ResourceInNodeV3Allocator::Allocate(zero_mem, &cg, false, false));
  EXPECT_EQ(ReadText(cg_dir / "memory.max"), "max");
  EXPECT_EQ(ReadText(cg_dir / "memory.swap.max"), "max");
  EXPECT_EQ(ReadText(cg_dir / "memory.high"), "max");
}

TEST(SharedDeviceDiscoveryTest, ExplicitRegionProbeAndFailClosed) {
  using namespace Craned::Common;
  FakeCgroupFs fs;
  auto saved_devices = std::move(g_this_node_device);
  auto saved_shared = std::move(g_this_node_shared_devices);
  struct Restore {
    decltype(g_this_node_device)& devices;
    decltype(g_this_node_shared_devices)& shared;
    ~Restore() {
      g_this_node_device = std::move(devices);
      g_this_node_shared_devices = std::move(shared);
    }
  } restore{saved_devices, saved_shared};

  auto dev =
      DeviceManager::ConstructDevice("gpu", "a100", {"/dev/nvidia5"}, Nvidia);
  dev->slot_id = "/dev/nvidia5";
  dev->pci_addr = "0000:05:00.0";
  dev->visibility_id = "5";
  g_this_node_device.emplace(dev->slot_id, std::move(dev));
  WriteText(fs.Root() / "dmem.capacity", "gpu/0000:05:00.0/vidmem 65536\n");

  auto inventory = NormalizeSharedDevices(
      {{"/dev/nvidia5", "a100", "gpu/0000:05:00.0/vidmem"}},
      {{"", {"/dev/nvidia5"}, 16}}, true);
  ASSERT_TRUE(DeviceManager::DiscoverSharedDevices(
      &inventory, fs.Root() / "dmem.capacity"));
  EXPECT_EQ(inventory.begin()->second.discovery_state(),
            crane::grpc::SHARED_DEVICE_USABLE);
  EXPECT_EQ(inventory.begin()->second.capacity_bytes(), 65536);
  EXPECT_EQ(inventory.begin()->second.quota_bytes(), 65536);

  inventory.begin()->second.set_region("missing/region");
  EXPECT_FALSE(DeviceManager::DiscoverSharedDevices(
      &inventory, fs.Root() / "dmem.capacity"));

  auto excluded = NormalizeSharedDevices({{"/dev/nvidia5", "a100", "off"}},
                                         {{"", {"/dev/nvidia5"}, 16}}, true);
  ASSERT_TRUE(DeviceManager::DiscoverSharedDevices(
      &excluded, fs.Root() / "dmem.capacity"));
  EXPECT_EQ(excluded.begin()->second.discovery_state(),
            crane::grpc::SHARED_DEVICE_EXCLUDED);
}

TEST(DmemFilesystemTest, WritesMaxBeforeMinAndRefusesMissingFiles) {
  FakeCgroupFs fs;
  const auto target = fs.Root();
  const std::map<std::string, uint64_t> quota{{"gpu/0000:05:00/vidmem", 12345}};
  WriteText(target / "dmem.min", "sentinel");
  EXPECT_FALSE(CgroupV2FsBackend::ApplyDmem(target, quota, false));
  EXPECT_EQ(ReadText(target / "dmem.min"), "sentinel");
  EXPECT_FALSE(std::filesystem::exists(target / "dmem.max"));
  WriteText(target / "dmem.max", "");
  std::filesystem::remove(target / "dmem.min");
  EXPECT_FALSE(CgroupV2FsBackend::ApplyDmem(target, quota, false));
  EXPECT_EQ(ReadText(target / "dmem.max"), "gpu/0000:05:00/vidmem 12345");
  EXPECT_FALSE(std::filesystem::exists(target / "dmem.min"));
  WriteText(target / "dmem.min", "");
  EXPECT_TRUE(CgroupV2FsBackend::ApplyDmem(target, quota, false));
}

TEST(DmemFilesystemTest, RecoveryChecksEveryRegionWithoutRewriting) {
  FakeCgroupFs fs;
  WriteText(fs.Root() / "dmem.max", "gpu/a 4096\ngpu/b 8192\n");
  WriteText(fs.Root() / "dmem.min", "gpu/a 4096\ngpu/b 8191\n");
  const std::map<std::string, uint64_t> quota{{"gpu/a", 4096}, {"gpu/b", 8192}};
  EXPECT_FALSE(CgroupV2FsBackend::ApplyDmem(fs.Root(), quota, true));
  EXPECT_EQ(ReadText(fs.Root() / "dmem.min"), "gpu/a 4096\ngpu/b 8191\n");
  WriteText(fs.Root() / "dmem.min", "gpu/a 4096\ngpu/b 8192\n");
  EXPECT_TRUE(CgroupV2FsBackend::ApplyDmem(fs.Root(), quota, true));
  EXPECT_FALSE(CgroupV2FsBackend::ApplyDmem(fs.Root(), {{"gpu/c", 1}}, true));
}

TEST(DmemFilesystemTest, InvalidRegionAndZeroQuotaNeverWrite) {
  FakeCgroupFs fs;
  WriteText(fs.Root() / "dmem.max", "gpu/a 4096\n");
  WriteText(fs.Root() / "dmem.min", "gpu/a 4096\n");
  EXPECT_FALSE(
      CgroupV2FsBackend::ApplyDmem(fs.Root(), {{"gpu/a\ngpu/b", 1}}, false));
  EXPECT_FALSE(CgroupV2FsBackend::ApplyDmem(fs.Root(), {{"gpu/a", 0}}, false));
  EXPECT_FALSE(
      CgroupV2FsBackend::ApplyDmem(fs.Root(), {{"gpu/a", UINT64_MAX}}, false));
  EXPECT_EQ(ReadText(fs.Root() / "dmem.max"), "gpu/a 4096\n");
  EXPECT_EQ(ReadText(fs.Root() / "dmem.min"), "gpu/a 4096\n");
}

TEST(DmemFilesystemTest, AncestorSubtreeEnablesDmemOnlyWhenAvailable) {
  FakeCgroupFs fs;
  fs.PrepareNode(fs.Root() / "crane");
  const auto target = fs.Root() / "crane/job_1";
  std::filesystem::create_directories(target);
  WriteText(fs.Root() / "cgroup.controllers",
            "cpu memory io cpuset pids dmem\n");
  WriteText(fs.Root() / "crane/cgroup.controllers",
            "cpu memory io cpuset pids dmem\n");
  EXPECT_TRUE(CgroupV2FsBackend::PrepareDmemAncestors(fs.Root(), target));
  EXPECT_EQ(ReadText(fs.Root() / "cgroup.subtree_control"), "+dmem");
  EXPECT_EQ(ReadText(fs.Root() / "crane/cgroup.subtree_control"), "+dmem");

  FakeCgroupFs unavailable;
  unavailable.PrepareNode(unavailable.Root() / "crane");
  std::filesystem::create_directories(unavailable.Root() / "crane/job_1");
  EXPECT_FALSE(CgroupV2FsBackend::PrepareDmemAncestors(
      unavailable.Root(), unavailable.Root() / "crane/job_1"));
  EXPECT_EQ(ReadText(unavailable.Root() / "cgroup.subtree_control"), "");
}

TEST(SharedDeviceEnvironmentTest, ClearsInheritedQuotaAndUsesExactSnapshot) {
  using Craned::Common::DeviceManager;
  Craned::Common::EnvMap env{{"SLURM_SHARDS_ON_NODE", "999"},
                             {"SLURM_SHARD_MEM_PER_GPU", "fake=999M"}};
  crane::grpc::ResourceInNodeV3 resource;
  DeviceManager::SetShardEnv(resource, true, &env);
  EXPECT_FALSE(env.contains("SLURM_SHARDS_ON_NODE"));
  EXPECT_FALSE(env.contains("SLURM_SHARD_MEM_PER_GPU"));
  auto& allocation = (*resource.mutable_shared_devices())["/dev/nvidia5"];
  allocation.set_shard_count(4);
  allocation.set_pci_addr("0000:05:00.0");
  allocation.set_quota_bytes(3 * 1048576ULL + 77);
  DeviceManager::SetShardEnv(resource, true, &env);
  EXPECT_EQ(env.at("SLURM_SHARDS_ON_NODE"), "4");
  EXPECT_EQ(env.at("SLURM_SHARD_MEM_PER_GPU"), "0000:05:00.0=3M");
  DeviceManager::SetShardEnv(resource, false, &env);
  EXPECT_FALSE(env.contains("SLURM_SHARDS_ON_NODE"));
  EXPECT_FALSE(env.contains("SLURM_SHARD_MEM_PER_GPU"));
}

TEST(SharedDeviceEnvironmentTest, SharedSlotsFeedPhysicalEnvAndAllocatedSlots) {
  using namespace Craned::Common;
  auto saved = std::move(g_this_node_device);
  struct Restore {
    decltype(g_this_node_device)& original;
    ~Restore() { g_this_node_device = std::move(original); }
  } restore{saved};
  auto dev =
      DeviceManager::ConstructDevice("gpu", "a100", {"/dev/nvidia5"}, Nvidia);
  dev->slot_id = "/dev/nvidia5";
  dev->visibility_id = "5";
  g_this_node_device.emplace(dev->slot_id, std::move(dev));
  crane::grpc::ResourceInNodeV3 resource;
  auto& shared = (*resource.mutable_shared_devices())["/dev/nvidia5"];
  shared.set_type("a100");
  shared.set_shard_count(4);
  const auto env = DeviceManager::GetDevEnvMapByResInNode(resource);
  EXPECT_EQ(env.at("CUDA_VISIBLE_DEVICES"), "0");
  EXPECT_EQ(DeviceManager::AllocatedSlots(resource).size(), 1);
  EXPECT_TRUE(DeviceManager::AllocatedSlots(resource).contains("/dev/nvidia5"));
}

TEST(SharedCgroupSnapshotTest,
     RecoveryRejectsQuotaChangesAndRecreatedDirectory) {
  using namespace Craned::Common;
  FakeCgroupFs fs;
  const auto old_marker = CgroupManager::shard_failure_marker;
  struct Restore {
    std::filesystem::path path;
    ~Restore() { CgroupManager::shard_failure_marker = std::move(path); }
  } restore{old_marker};
  CgroupManager::shard_failure_marker = fs.Root() / "shard-launch-blocked";
  const auto group = fs.Root() / "job_9";
  std::filesystem::create_directory(group);
  CgroupV1 cg(group.string(), nullptr);
  crane::grpc::ResourceInNodeV3 resource;
  auto& allocation = (*resource.mutable_shared_devices())["/dev/nvidia5"];
  allocation.set_slot_id("/dev/nvidia5");
  allocation.set_shard_total(16);
  allocation.set_shard_count(2);
  allocation.set_capacity_bytes(65536);
  allocation.set_quota_bytes(8192);
  allocation.set_region("gpu/5");
  EXPECT_FALSE(CgroupManager::SharedCgroupSnapshot(&cg, resource, true));
  ASSERT_TRUE(CgroupManager::SharedCgroupSnapshot(&cg, resource, false));
  EXPECT_TRUE(CgroupManager::SharedCgroupSnapshot(&cg, resource, true));
  allocation.set_quota_bytes(8193);
  EXPECT_FALSE(CgroupManager::SharedCgroupSnapshot(&cg, resource, true));
  allocation.set_quota_bytes(8192);
  std::filesystem::rename(group, fs.Root() / "old-job_9");
  std::filesystem::create_directory(group);
  EXPECT_FALSE(CgroupManager::SharedCgroupSnapshot(&cg, resource, true));
}

TEST(SharedLaunchGuardTest, DurableMarkerBlocksAfterProcessLatchReset) {
  FakeCgroupFs fs;
  const auto old_marker = CgroupManager::shard_failure_marker;
  const bool old_latch = CgroupManager::shard_launch_blocked.load();
  const bool old_pending = CgroupManager::shard_drain_pending.load();
  auto old_handler = std::move(CgroupManager::shard_failure_handler);
  struct Restore {
    std::filesystem::path marker;
    bool latch;
    bool pending;
    std::function<bool(const std::string&)> handler;
    ~Restore() {
      CgroupManager::shard_failure_marker = std::move(marker);
      CgroupManager::shard_launch_blocked.store(latch);
      CgroupManager::shard_drain_pending.store(pending);
      CgroupManager::shard_failure_handler = std::move(handler);
    }
  } restore{old_marker, old_latch, old_pending, std::move(old_handler)};
  CgroupManager::shard_failure_marker = fs.Root() / "shard-launch-blocked";
  CgroupManager::shard_launch_blocked.store(false);
  bool blocked_before_rpc = false;
  CgroupManager::shard_failure_handler = [&](const std::string&) {
    blocked_before_rpc =
        CgroupManager::ShardLaunchBlocked() &&
        std::filesystem::exists(CgroupManager::shard_failure_marker);
    return true;
  };
  CgroupManager::BlockShardLaunches("partial min write");
  EXPECT_TRUE(blocked_before_rpc);
  CgroupManager::shard_launch_blocked.store(false);  // Another daemon process.
  EXPECT_TRUE(CgroupManager::ShardLaunchBlocked());
  EXPECT_TRUE(CgroupManager::shard_drain_pending.load());
  EXPECT_EQ(ReadText(CgroupManager::shard_failure_marker),
            std::string(kShardQuarantineReasonPrefix) + "partial min write");
}

TEST(SharedLaunchGuardTest,
     FailedMarkerWriteRetainsLatchAndControllerQuarantineAcrossRestart) {
  FakeCgroupFs fs;
  const auto old_marker = CgroupManager::shard_failure_marker;
  const bool old_latch = CgroupManager::shard_launch_blocked.load();
  const bool old_pending = CgroupManager::shard_drain_pending.load();
  auto old_handler = std::move(CgroupManager::shard_failure_handler);
  struct Restore {
    std::filesystem::path marker;
    bool latch;
    bool pending;
    std::function<bool(const std::string&)> handler;
    ~Restore() {
      CgroupManager::shard_failure_marker = std::move(marker);
      CgroupManager::shard_launch_blocked.store(latch);
      CgroupManager::shard_drain_pending.store(pending);
      CgroupManager::shard_failure_handler = std::move(handler);
    }
  } restore{old_marker, old_latch, old_pending, std::move(old_handler)};
  CgroupManager::shard_failure_marker =
      fs.Root() / "missing-dir" / "shard-launch-blocked";
  CgroupManager::shard_launch_blocked.store(false);
  CgroupManager::shard_drain_pending.store(false);
  bool handler_called = false;
  CgroupManager::shard_failure_handler = [&](const std::string&) {
    handler_called = true;
    return false;
  };
  CgroupManager::BlockShardLaunches("local marker write failed");
  EXPECT_TRUE(handler_called);
  EXPECT_TRUE(CgroupManager::ShardLaunchBlocked());
  EXPECT_TRUE(CgroupManager::shard_drain_pending.load());
  EXPECT_FALSE(std::filesystem::exists(CgroupManager::shard_failure_marker));

  // Simulate a restarted Craned receiving the controller-held quarantine state.
  CgroupManager::shard_launch_blocked.store(false);
  CgroupManager::SetShardLaunchBlockedFromController();
  EXPECT_TRUE(CgroupManager::ShardLaunchBlocked());
  EXPECT_FALSE(CgroupManager::shard_drain_pending.load());
}

}  // namespace
